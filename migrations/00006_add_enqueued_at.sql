-- +goose Up
-- Used when Kafka carries the queue (QUEUE_BACKEND=kafka). Postgres stays the
-- source of truth and the scheduler: a relay publishes due pending rows to
-- Kafka and sets enqueued_at, so each one is published once. Anything that
-- puts a row back to pending (retry, release, reaper) clears it again.
-- Unused, and always NULL, with the Postgres queue.
ALTER TABLE notifications ADD COLUMN enqueued_at TIMESTAMPTZ;

-- The relay's query: due pending rows not yet published.
CREATE INDEX notifications_unenqueued_idx
    ON notifications (priority, next_attempt_at)
    WHERE status = 'pending' AND enqueued_at IS NULL;

-- +goose Down
DROP INDEX notifications_unenqueued_idx;
ALTER TABLE notifications DROP COLUMN enqueued_at;
