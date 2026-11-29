package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"payment-service/internal/store"
	"payment-service/internal/telemetry"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
)

var (
	ErrDuplicateEvent = errors.New("duplicate or stale event")
	ErrPoisonPill     = errors.New("poison pill: unrecoverable message format")
)

// Postgres SQLSTATE for unique_violation.
const pgUniqueViolation = "23505"

type Consumer struct {
	reader    *kafka.Reader
	Queries   *store.Queries
	Pool      *pgxpool.Pool
	DLQWriter *kafka.Writer
}

func NewConsumer(brokerAddr, topic, groupID string, queries *store.Queries, pool *pgxpool.Pool, dlqWriter *kafka.Writer) *Consumer {
	return &Consumer{
		Queries: queries,
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     []string{brokerAddr},
			Topic:       topic,
			GroupID:     groupID,
			StartOffset: kafka.FirstOffset,
		}),
		Pool:      pool,
		DLQWriter: dlqWriter,
	}
}

func (c *Consumer) Start(ctx context.Context) {
	topic := c.reader.Config().Topic
	groupId := c.reader.Config().GroupID
	slog.Info("payment consumer starting", "topic", topic, "group", groupId)

	// background ticker for the consumer lag metric
	go func() {

		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				stats := c.reader.Stats()
				// display the internal lag to prometheus
				telemetry.ConsumerLag.WithLabelValues(topic, groupId).Set(float64(stats.Lag))
			}
		}

	}()

	for {
		// 1. Fetch message without committing offset
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				slog.Info("payment consumer context canceled, stopping read loop", "topic", topic)
				return
			}
			slog.Error("failed to fetch message", "topic", topic, "error", err)
			continue
		}

		// start timer for processing duration
		start := time.Now()

		var eventEnvelope EventEnvelope
		_ = json.Unmarshal(msg.Value, &eventEnvelope)
		eventType := eventEnvelope.EventType
		if eventType == "" {
			eventType = "unknown"
		}

		// 2. Retry loop
		maxRetries := 3
		var processErr error

		for attempt := 1; attempt <= maxRetries; attempt++ {
			processErr = c.Read(ctx, msg)

			// Break out of the retry loop on success, duplicate or poison pill
			if processErr == nil || errors.Is(processErr, ErrDuplicateEvent) || errors.Is(processErr, ErrPoisonPill) {
				break
			}

			telemetry.EventsProcessedTotal.WithLabelValues(topic, eventType, "retry").Inc()

			slog.Warn("retrying payment message processing",
				"attempt", attempt,
				"max_retries", maxRetries,
				"topic", msg.Topic,
				"offset", msg.Offset,
				"error", processErr,
			)

			select {
			case <-time.After(time.Duration(attempt*200) * time.Millisecond):
			case <-ctx.Done():
				slog.Info("context canceled during retry backoff, exiting")
				return
			}
		}

		// record event processing duration
		duration := time.Since(start).Seconds()
		telemetry.EventProcessingDuration.WithLabelValues(topic).Observe(duration)

		// Only route to DLQ if it's a real error (NOT ErrDuplicateEvent)
		switch {
		case errors.Is(processErr, ErrPoisonPill):
			// Read() has already written the message to the DLQ (every ErrPoisonPill
			// return path routes first); just record the "dlq" status metric.
			telemetry.EventsProcessedTotal.WithLabelValues(topic, eventType, "dlq").Inc()

		case processErr != nil && !errors.Is(processErr, ErrDuplicateEvent):
			slog.Error("CRITICAL: payment message processing failed after max retries; skipping and committing offset",
				"topic", msg.Topic,
				"offset", msg.Offset,
				"key", string(msg.Key),
				"error", processErr,
			)
			c.routeToDlq(ctx, msg, fmt.Sprintf("Exhausted %d retries: %v", maxRetries, processErr))
			telemetry.EventsProcessedTotal.WithLabelValues(topic, eventType, "dlq").Inc()

		case errors.Is(processErr, ErrDuplicateEvent):
			telemetry.EventsProcessedTotal.WithLabelValues(topic, eventType, "duplicate").Inc()

		default:
			telemetry.EventsProcessedTotal.WithLabelValues(topic, eventType, "ok").Inc()
		}

		// normal flow resumes, we continue with committing offset
		commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := c.reader.CommitMessages(commitCtx, msg); err != nil {
			slog.Error("failed to commit payment offset", "topic", msg.Topic, "offset", msg.Offset, "error", err)
		}
		cancel()
	}
}

func (c *Consumer) Read(ctx context.Context, msg kafka.Message) error {

	var envelope EventEnvelope
	slog.Info("received event envelope", "offset", msg.Offset, "key", string(msg.Key))
	err := json.Unmarshal(msg.Value, &envelope)
	if err != nil {
		c.routeToDlq(ctx, msg, fmt.Sprintf("failed to unmarshal envelope:%v", err))
		return ErrPoisonPill
	}

	tx, err := c.Pool.Begin(ctx)
	if err != nil {
		slog.Error("Failed to begin transaction", "error", err)
		return err
	}

	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	qtx := c.Queries.WithTx(tx)

	// idempotency check, per EVENT
	if envelope.EventID == "" {
		slog.Warn("Event missing eventId, cannot guarantee idempotency", "offset", msg.Offset)
	} else {
		rowsAffected, err := qtx.InsertProcessedEvent(ctx, envelope.EventID)
		if err != nil {
			slog.Error("Failed to insert processed event", "error", err)
			return err
		}

		if rowsAffected == 0 {
			// ON CONFLICT DO NOTHING with ExecRows: rowsAffected == 0 means already processed
			slog.Info("idempotency check: event already processed, skipping", "event_id", envelope.EventID)
			return ErrDuplicateEvent
		}
	}

	switch envelope.EventType {

	case "InventoryReserved":
		var event InventoryReservedEvent
		if err := json.Unmarshal(envelope.Payload, &event); err != nil {
			slog.Error("failed to unmarshal event InventoryReserved", "error", err)
			// Deterministic failure: retrying cannot help. Route to the DLQ here so the
			// message is quarantined, not silently dropped.
			c.routeToDlq(ctx, msg, fmt.Sprintf("failed to unmarshal InventoryReserved payload: %v", err))
			return ErrPoisonPill
		}

		var tp string
		for _, h := range msg.Headers {
			if h.Key == "traceparent" {
				tp = string(h.Value)
				break
			}
		}
		ctx = telemetry.ContextFromTraceparent(ctx, tp)
		ctx, span := otel.Tracer("kafka-consumer").Start(ctx, "kafka.consume "+envelope.EventType)
		defer span.End()

		// idempotency check, per ORDER: a stale or replayed InventoryReserved can carry a
		// brand-new event_id, so the event-level check above is not enough to prevent a
		// second charge. One payment per order.
		existing, err := qtx.GetPaymentsByOrderID(ctx, event.OrderId)
		if err != nil {
			slog.Error("failed to check existing payments for order", "order_id", event.OrderId, "error", err)
			return err
		}
		if len(existing) > 0 {
			slog.Warn("payment already exists for order, skipping duplicate charge",
				"order_id", event.OrderId, "event_id", envelope.EventID)
			// commit so this event_id is recorded as processed, then report a duplicate
			if err := tx.Commit(ctx); err != nil {
				slog.Error("Failed to commit duplicate-payment skip", "error", err)
				return err
			}
			return ErrDuplicateEvent
		}

		var totalAmount float64

		for _, item := range event.Items {
			totalAmount += float64(item.Quantity) * item.UnitPrice
		}

		totalAmountNumeric, err := toNumeric(totalAmount)
		if err != nil {
			slog.Error("Failed to convert total amount", "error", err)
			return err
		}

		createdPayment, err := qtx.CreatePayment(ctx, store.CreatePaymentParams{
			OrderID:     event.OrderId,
			Status:      "PENDING",
			Amount:      totalAmountNumeric,
			PaymentMode: "CARD",
		})

		if err != nil {
			// Race between two concurrent events for the same order: the UNIQUE(order_id)
			// constraint is the final guard against a double charge.
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation {
				slog.Warn("payment for order already exists (unique constraint), skipping",
					"order_id", event.OrderId, "event_id", envelope.EventID)
				return ErrDuplicateEvent
			}
			slog.Error("failed to create payment", "error", err)
			return err
		}

		if totalAmount > 1000 {

			payment, err := qtx.UpdatePaymentStatus(ctx, store.UpdatePaymentStatusParams{
				ID:     createdPayment.ID,
				Status: "FAILED",
			})

			if err != nil {
				slog.Error("failed to update payment status", "error", err)
				return err
			}

			paymentRejectedEvent := PaymentFailedEvent{
				OrderId:   event.OrderId,
				PaymentId: payment.ID,
				Amount:    totalAmount,
				Reason:    "Amount too high",
			}

			payloadBytes, err := json.Marshal(paymentRejectedEvent)
			if err != nil {
				slog.Error("failed to marshal PaymentFailedEvent", "error", err)
				return err
			}

			if _, err := qtx.InsertOutboxEvent(ctx, store.InsertOutboxEventParams{
				AggregateKey: strconv.Itoa(int(paymentRejectedEvent.OrderId)),
				EventType:    "PaymentFailed",
				Payload:      payloadBytes,
				Traceparent:  telemetry.ExtractTraceparent(ctx),
			}); err != nil {
				slog.Error("Failed to insert payment failed outbox event", "error", err)
				return err
			}

			if err := tx.Commit(ctx); err != nil {
				slog.Error("Failed to commit payment failed transaction", "error", err)
				return err
			}

			telemetry.PaymentsProcessedTotal.WithLabelValues("FAILED").Inc()

			return nil
		}

		updatedPayment, err := qtx.UpdatePaymentStatus(ctx, store.UpdatePaymentStatusParams{
			ID:     createdPayment.ID,
			Status: "SUCCEEDED",
		})
		if err != nil {
			slog.Error("failed to update payment status", "error", err)
			return err
		}

		paymentSucceededEvent := PaymentSucceededEvent{
			OrderId:   event.OrderId,
			PaymentId: updatedPayment.ID,
			Amount:    totalAmount,
		}

		payloadBytes, err := json.Marshal(paymentSucceededEvent)
		if err != nil {
			slog.Error("failed to marshal PaymentSucceededEvent", "error", err)
			return err
		}

		if _, err := qtx.InsertOutboxEvent(ctx, store.InsertOutboxEventParams{
			AggregateKey: strconv.Itoa(int(paymentSucceededEvent.OrderId)),
			EventType:    "PaymentSucceeded",
			Payload:      payloadBytes,
			Traceparent:  telemetry.ExtractTraceparent(ctx),
		}); err != nil {
			slog.Error("Failed to insert payment succeeded outbox event", "error", err)
			return err
		}

		if err := tx.Commit(ctx); err != nil {
			slog.Error("Failed to commit payment succeeded transaction", "error", err)
			return err
		}

		telemetry.PaymentsProcessedTotal.WithLabelValues("SUCCEEDED").Inc()

		return nil

	default:
		slog.Warn("unknown event type", "event_type", envelope.EventType)
	}

	return nil

}

func toNumeric(value float64) (pgtype.Numeric, error) {
	var n pgtype.Numeric
	err := n.Scan(fmt.Sprintf("%.2f", value))
	return n, err
}

func (c *Consumer) routeToDlq(ctx context.Context, msg kafka.Message, reason string) {
	dlqPayload := DLQMessage{
		OriginalTopic: msg.Topic,
		OriginalKey:   string(msg.Key),
		OriginalValue: string(msg.Value),
		ErrorReason:   reason,
		FailedAt:      time.Now(),
	}

	payloadBytes, _ := json.Marshal(dlqPayload)

	err := c.DLQWriter.WriteMessages(ctx, kafka.Message{
		Key:   msg.Key,
		Value: payloadBytes,
	})

	if err != nil {
		slog.Error("CRITICAL: failed to write to DLQ", "error", err)
	} else {
		// Increment DLQMessagesTotal right where the DLQ write succeeds so both
		// corrupt JSON envelopes and exhausted retries are counted once.
		telemetry.DLQMessagesTotal.WithLabelValues(msg.Topic).Inc()
		slog.Info("routed poison pill to DLQ", "key", string(msg.Key), "reason", reason)
	}
}
