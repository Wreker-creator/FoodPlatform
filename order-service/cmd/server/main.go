package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"order-service/internal/handler"
	"order-service/internal/kafka"
	"order-service/internal/store"
	"order-service/internal/telemetry"
	"os"
	"os/signal"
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

	// need to give values param
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		slog.Error("Failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	telemetry.TrackDBPoolStats(ctx, pool)

	queries := store.New(pool)
	// producer := kafka.NewProducer("kafka:9094", "order-events")
	publisher := kafka.NewPublisher(queries, "order-events", "kafka:9094", pool)

	orderHandler := handler.NewOrderHandler(queries, pool)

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

	inventoryEventsConsumer := kafka.NewConsumer("kafka:9094", "inventory-events", "order-inventory-group", queries, pool, dlqWriter)
	paymentEventsConsumer := kafka.NewConsumer("kafka:9094", "payment-events", "order-payment-group", queries, pool, dlqWriter)

	var wg sync.WaitGroup
	wg.Add(3)
	// wait for the consumers/publisher to finish
	go func() {
		defer wg.Done()
		inventoryEventsConsumer.Start(ctx)
	}()

	go func() {
		defer wg.Done()
		paymentEventsConsumer.Start(ctx)
	}()

	go func() {
		defer wg.Done()
		publisher.Start(ctx)
	}()

	shutdownTracer := telemetry.InitTracer(ctx, "order-service") // change per service
	defer shutdownTracer(context.Background())

	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(telemetry.PromMiddleware())
	router.Use(otelgin.Middleware("order-service"))

	// public api endpoints
	router.POST("/orders", orderHandler.CreateOrder)
	router.GET("/orders/:id", orderHandler.GetOrdersById)
	router.GET("/orders", orderHandler.ListOrders)
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	srv := &http.Server{
		Addr:    ":8080",
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Failed to listen : %v\n", err)
		}
	}()

	<-ctx.Done()
	slog.Info("shutdown signal received, draining...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("Server forced to shutdown", "Error:", err)
	}

	wg.Wait()
	slog.Info("all background workers and HTTP server stopped cleanly")

	// router.Run(":8080")

}
