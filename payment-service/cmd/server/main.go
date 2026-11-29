package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"payment-service/internal/handler"
	"payment-service/internal/kafka"
	"payment-service/internal/store"
	"payment-service/internal/telemetry"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"

	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	connString := os.Getenv("DATABASE_URL")
	if connString == "" {
		log.Fatal("DATABASE_URL environment variable is not set")
	}

	// 1. Trap SIGINT and SIGTERM
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		slog.Error("Failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	telemetry.TrackDBPoolStats(ctx, pool)

	dlqWriter := &kafkago.Writer{
		// kafka doesn't use http, kafka.TCP tells the net package to open a socket at this port
		Addr: kafkago.TCP("kafka:9094"),
		// this is the shared topic where all broken messages are going to be read from
		Topic: "dead-letter-events",
		// in case of multiple partitions, leastBytes ensures messages are distributed evenly based on payload size
		Balancer: &kafkago.LeastBytes{},

		// DLQ safety: only report success once the broker has confirmed the write.
		RequiredAcks: kafkago.RequireAll,
		Async:        false,

		// Default batching waits up to 1s per message, which slows the consumer on every poison pill.
		BatchTimeout: 10 * time.Millisecond,

		// Fail fast so the consumer's CRITICAL log fires instead of blocking.
		MaxAttempts: 3,
	}

	defer func() {
		if err := dlqWriter.Close(); err != nil {
			slog.Error("Failed to close DLQ writer", "error", err)
		}
	}()

	queries := store.New(pool)
	paymentHandler := handler.NewPaymentHandler(queries)

	// 2. Start Kafka background workers with cancellable ctx
	consumer := kafka.NewConsumer("kafka:9094", "inventory-events", "payment-inventory-group", queries, pool, dlqWriter)
	publisher := kafka.NewPublisher(queries, "payment-events", "kafka:9094", pool)

	var wg sync.WaitGroup
	wg.Add(2)
	// wait for the consumers/publisher to finish
	go func() {
		defer wg.Done()
		consumer.Start(ctx)
	}()

	go func() {
		defer wg.Done()
		publisher.Start(ctx)
	}()

	shutdownTracer := telemetry.InitTracer(ctx, "payment-service") // change per service
	defer shutdownTracer(context.Background())

	// 3. Register routes on router FIRST
	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(telemetry.PromMiddleware())
	router.GET("/payments/:id", paymentHandler.GetPaymentByID)
	router.GET("/payments", paymentHandler.GetPaymentsByOrder)
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	router.Use(otelgin.Middleware("payment-service"))

	// 4. Wrap router in net/http Server and serve in goroutine
	srv := &http.Server{
		Addr:    ":8082",
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("failed to listen: %v\n", err)
		}
	}()

	// 5. Block main until kill signal arrives
	<-ctx.Done()
	slog.Info("shutdown signal received, draining...")

	// 6. Graceful HTTP shutdown with cutoff timeout
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("server forced to shutdown", "error", err)
	}

	wg.Wait()
	slog.Info("all background workers and HTTP server stopped cleanly")
}
