-- +goose Up
-- Wakes idle workers as soon as a notification becomes due, instead of
-- waiting for their next poll. The payload is the channel, so only that
-- channel's dispatcher wakes. Workers LISTEN on notifications_due (see
-- notification.Listen); polling stays as the fallback, because a NOTIFY is
-- lost if no worker is connected when it is sent.
--
-- A trigger, not application code, so every path that makes a row due is
-- covered: create, batch create, manual retry, release and the reaper.
-- NOTIFY is sent at commit, so a woken worker always sees the row.
-- Postgres folds identical notifications within one transaction, so a batch
-- of 1000 SMS sends one NOTIFY, not 1000.
--
-- Not covered: scheduled sends and retry backoff, which become due later
-- without a write. Those are picked up by polling.

-- +goose StatementBegin
CREATE FUNCTION notify_due() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('notifications_due', NEW.channel);
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

-- New rows: immediate sends have no scheduled_at. Checking that rather than
-- next_attempt_at <= now() keeps working when the API's clock is a little
-- ahead of the database's (next_attempt_at is set by the API).
CREATE TRIGGER notifications_notify_due_insert
    AFTER INSERT ON notifications
    FOR EACH ROW
    WHEN (NEW.status = 'pending' AND (NEW.scheduled_at IS NULL OR NEW.next_attempt_at <= now()))
    EXECUTE FUNCTION notify_due();

-- Rows put back in the queue and due now (retry, release, reaper). A retry
-- with backoff (next_attempt_at in the future) does not fire. Updates to
-- rows that were already pending, such as the Kafka relay setting
-- enqueued_at, do not either: "OF status" skips statements that leave
-- status alone, and the OLD.status check covers ones that set it to the
-- same value.
CREATE TRIGGER notifications_notify_due_update
    AFTER UPDATE OF status ON notifications
    FOR EACH ROW
    WHEN (OLD.status <> 'pending' AND NEW.status = 'pending' AND NEW.next_attempt_at <= now())
    EXECUTE FUNCTION notify_due();

-- +goose Down
DROP TRIGGER notifications_notify_due_update ON notifications;
DROP TRIGGER notifications_notify_due_insert ON notifications;
DROP FUNCTION notify_due();
