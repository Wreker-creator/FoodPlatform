package main

import (
	"context"
	"errors"
	"inventory-service/internal/handler"
	"inventory-service/internal/kafka"
	"inventory-service/internal/store"
	"inventory-service/internal/telemetry"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
)

func main() {

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	connString := os.Getenv("DATABASE_URL")
	if connString == "" {
		log.Fatal("DATABASE_URL environment variable is not set")
	}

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
	inventoryHandler := handler.NewInventoryHandler(queries)

	consumer := kafka.NewConsumer("kafka:9094", "order-events", "inventory-service-group", queries, pool, dlqWriter)
	publisher := kafka.NewPublisher(queries, "inventory-events", "kafka:9094", pool)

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

	shutdownTracer := telemetry.InitTracer(ctx, "inventory-service") // change per service
	defer shutdownTracer(context.Background())

	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(telemetry.PromMiddleware())
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	router.Use(otelgin.Middleware("inventory-service"))

	// public api endpoints
	router.POST("/inventory", inventoryHandler.CreateInventory)
	router.GET("/inventory/:id", inventoryHandler.GetInventoryByProductId)

	srv := &http.Server{
		Addr:    ":8081",
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Failed to listen %v\n", err)
		}
	}()

	<-ctx.Done()
	slog.Info("Shutdown signal received, draining...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("Server forced to shutdown", "error:", err)
	}

	wg.Wait()
	slog.Info("all background workers and HTTP server stopped cleanly")

	// router.Run(":8081")

}
