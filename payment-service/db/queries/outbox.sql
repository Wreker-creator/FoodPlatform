-- name: InsertOutboxEvent :one
INSERT INTO outbox (aggregate_key, event_type, payload, traceparent)
VALUES ($1, $2, $3, $4)
RETURNING *;

-- name: GetUnpublishedOutboxEvents :many
SELECT * FROM outbox WHERE published = FALSE ORDER BY created_at ASC, id ASC;

-- name: MarkOutboxEventPublished :exec
UPDATE outbox SET published = TRUE WHERE id = $1;

-- name: GetUnpublishedEvents :many
SELECT * FROM outbox WHERE published = FALSE ORDER BY created_at ASC LIMIT 50 FOR UPDATE SKIP LOCKED;