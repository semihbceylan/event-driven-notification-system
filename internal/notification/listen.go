package notification

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// DueChannel is the Postgres NOTIFY channel the notifications_notify_due
// triggers send on (migration 00007). The payload is the notification's
// channel, e.g. "sms".
const DueChannel = "notifications_due"

// Listen calls wake whenever a notification becomes due, until ctx is
// cancelled. It holds one connection of its own: LISTEN needs a session,
// and a pooled connection is shared.
//
// A NOTIFY sent while the connection is down is lost, so after every
// (re)connect wake is called for all channels: whatever became due in the
// meantime is picked up at once instead of at the next poll.
func Listen(ctx context.Context, cfg *pgx.ConnConfig, wake func(Channel), logger *slog.Logger) {
	for ctx.Err() == nil {
		err := listenOnce(ctx, cfg, wake)
		if ctx.Err() != nil {
			return
		}
		logger.Warn("listen: connection lost, falling back to polling until it is back", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func listenOnce(ctx context.Context, cfg *pgx.ConnConfig, wake func(Channel)) error {
	conn, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "LISTEN "+DueChannel); err != nil {
		return err
	}
	for _, ch := range Channels {
		wake(ch)
	}
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		if ch := Channel(n.Payload); ch.Valid() {
			wake(ch)
		}
	}
}
