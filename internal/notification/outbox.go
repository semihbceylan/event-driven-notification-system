package notification

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// These queries support carrying the queue in Kafka (QUEUE_BACKEND=kafka)
// while Postgres stays the source of truth and the scheduler. The table is
// its own outbox: PublishDue hands due rows to a publisher and marks them
// enqueued; consumers then claim each one by ID.

// DueRef identifies a due notification to publish.
type DueRef struct {
	ID       uuid.UUID
	Channel  Channel
	Priority Priority
}

// PublishDue locks up to limit due, unpublished notifications (highest
// priority first), calls publish with them, and marks them enqueued only if
// publish succeeds, all in one transaction. A crash after publishing but
// before the commit publishes them again; ClaimByID makes that harmless.
// It returns how many were published.
func (s *Store) PublishDue(ctx context.Context, limit int, publish func([]DueRef) error) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("publish due: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, channel, priority FROM notifications
		WHERE status = 'pending' AND enqueued_at IS NULL AND next_attempt_at <= now()
		ORDER BY priority, next_attempt_at
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, fmt.Errorf("publish due: select: %w", err)
	}
	var refs []DueRef
	ids := make([]uuid.UUID, 0, limit)
	for rows.Next() {
		var (
			r    DueRef
			rank int16
		)
		if err := rows.Scan(&r.ID, &r.Channel, &rank); err != nil {
			rows.Close()
			return 0, fmt.Errorf("publish due: scan: %w", err)
		}
		r.Priority = priorityFromRank(rank)
		refs = append(refs, r)
		ids = append(ids, r.ID)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("publish due: rows: %w", err)
	}
	if len(refs) == 0 {
		return 0, nil
	}

	if err := publish(refs); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `UPDATE notifications SET enqueued_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, fmt.Errorf("publish due: mark enqueued: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("publish due: commit: %w", err)
	}
	return len(refs), nil
}

// ClaimByID claims one published notification, if it is still waiting to be
// sent. ok is false for a message that no longer applies: the notification
// was cancelled, already claimed (a duplicate message), or put back to wait
// for a retry (a stale message; it is published again when due).
//
// It deliberately does not require enqueued_at. The relay publishes before
// it commits, so a fast consumer can see the row with enqueued_at still
// NULL. Under READ COMMITTED an UPDATE only waits for a locked row if the
// row matches in the version it sees, so that condition made the claim
// skip the row instead of waiting, and the message was lost. Pending and
// due is the right test: the claim then waits for the relay's lock and
// claims once it commits.
func (s *Store) ClaimByID(ctx context.Context, id uuid.UUID, lockFor time.Duration) (n Notification, ok bool, err error) {
	n, err = scanNotification(s.pool.QueryRow(ctx, `
		UPDATE notifications
		SET status = 'processing',
		    attempts = attempts + 1,
		    locked_until = now() + make_interval(secs => $2),
		    updated_at = now()
		WHERE id = $1 AND status = 'pending' AND next_attempt_at <= now()
		RETURNING `+columns, id, lockFor.Seconds()))
	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, false, nil
	}
	if err != nil {
		return Notification{}, false, fmt.Errorf("claim by id: %w", err)
	}
	return n, true, nil
}
