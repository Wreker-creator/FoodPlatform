package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"inventory-service/internal/store"
	"inventory-service/internal/telemetry"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
)

type Publisher struct {
	Queries *store.Queries
	writer  *kafka.Writer
	Pool    *pgxpool.Pool
}

func NewPublisher(queries *store.Queries, topic, brokerAddr string, pool *pgxpool.Pool) *Publisher {
	return &Publisher{
		Queries: queries,
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(brokerAddr),
			Topic:                  topic,
			AllowAutoTopicCreation: true,

			// Outbox safety: WriteMessages must only return nil once the broker has
			// confirmed the message. The zero value (RequireNone) is fire-and-forget,
			// which let events be marked published=true without ever reaching Kafka.
			RequiredAcks: kafka.RequireAll,
			Async:        false, // never let errors surface only in a callback

			// A single outbox row should not wait for the default 1s batch flush.
			BatchTimeout: 10 * time.Millisecond,

			// Fail fast: if Kafka is down, return the error and let the next 5s tick retry.
			MaxAttempts: 3,

			// Same aggregate key -> same partition, so per-order ordering survives
			// if the topic ever gets more than one partition.
			Balancer: &kafka.Hash{},
		},
		Pool: pool,
	}
}

func (p *Publisher) Start(ctx context.Context) {
	slog.Info("Outbox Publisher starting")

	// Background ticker for Prometheus metrics
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Query 1: Count unpublished events
				var count float64
				err := p.Pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE published = false").Scan(&count)
				if err == nil {
					telemetry.OutboxUnpublishedCount.WithLabelValues(p.writer.Topic).Set(count)
				}

				// Query 2: Age of the oldest unpublished event
				var oldestAgeSeconds float64
				ageQuery := `
					SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0)
					FROM outbox
					WHERE published = false
				`
				err = p.Pool.QueryRow(ctx, ageQuery).Scan(&oldestAgeSeconds)
				if err == nil {
					telemetry.OutboxOldestAge.WithLabelValues(p.writer.Topic).Set(oldestAgeSeconds)
				}
			}
		}
	}()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("Publisher context cancelled, stopping publication loop")
			return

		case <-ticker.C:
			p.processBatch(ctx)
		}
	}
}

func (p *Publisher) processBatch(ctx context.Context) {
	// Begin the transaction on the pool so GetUnpublishedEvents can use
	// FOR UPDATE SKIP LOCKED across multiple replicas.
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		slog.Error("Failed to begin pool transaction, processBatch, publisher.go, inventory-service", "error", err)
		return
	}

	// Always roll back; it is a no-op after a successful commit.
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	qtx := p.Queries.WithTx(tx)

	events, err := qtx.GetUnpublishedEvents(ctx)
	if err != nil {
		slog.Error("Failed to fetch unpublished events, publisher.go, inventory-service", "error", err)
		return
	}

	// No events: commit and exit the batch.
	if len(events) == 0 {
		_ = tx.Commit(ctx)
		return
	}

	for _, e := range events {
		uniqueEventId := fmt.Sprintf("inventory-%d", e.ID)

		// Only a broker-acknowledged write (RequireAll) returns nil here.
		err := p.PublishRaw(ctx, e.AggregateKey, e.EventType, e.Payload, uniqueEventId, e.Traceparent)
		if err != nil {
			slog.Error("Kafka publish failed, halting batch to preserve order", "error", err, "event_id", uniqueEventId)
			telemetry.OutboxPublishFailures.WithLabelValues(p.writer.Topic).Inc()
			break // stop here: this row and every later row stay published=false
		}

		err = qtx.MarkOutboxEventPublished(ctx, e.ID)
		if err != nil {
			slog.Error("Failed to mark outbox event as published, halting the entire batch to preserve order", "error", err, "event_id", uniqueEventId)
			break
		}
	}

	// Commit what was marked published. If the commit fails, those events are
	// re-published on the next tick (at-least-once); consumers de-duplicate by event_id.
	if err := tx.Commit(ctx); err != nil {
		slog.Error("Failed to commit transactions to outbox", "error", err)
	}
}

func (p *Publisher) PublishRaw(ctx context.Context, key, eventType string, payload []byte, eventId, traceparent string) error {
	pubCtx := telemetry.ContextFromTraceparent(ctx, traceparent)
	pubCtx, span := otel.Tracer("outbox-publisher").Start(pubCtx, "kafka.publish "+eventType)
	defer span.End()

	envelope := EventEnvelope{
		EventType: eventType,
		Payload:   payload,
		EventID:   eventId,
	}

	envelopeBytes, err := json.Marshal(envelope)
	if err != nil {
		slog.Error("Failed to marshal the event envelope in PublishRaw", "error", err)
		return err
	}

	var headers []kafka.Header
	if tp := telemetry.ExtractTraceparent(pubCtx); tp != "" {
		headers = append(headers, kafka.Header{
			Key:   "traceparent",
			Value: []byte(tp),
		})
	}

	return p.writer.WriteMessages(pubCtx, kafka.Message{
		Key:     []byte(key),
		Value:   envelopeBytes,
		Headers: headers,
	})
}
