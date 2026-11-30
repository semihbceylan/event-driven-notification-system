package kafkaqueue

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
)

// Outbox is the part of notification.Store the Relay uses.
type Outbox interface {
	PublishDue(ctx context.Context, limit int, publish func([]notification.DueRef) error) (int, error)
}

// Producer publishes records; *kgo.Client implements it.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Relay publishes due notifications from Postgres to Kafka. Several relays
// (one per worker replica) can run at once: each locks different rows.
type Relay struct {
	outbox   Outbox
	producer Producer
	batch    int
	interval time.Duration
	wake     chan struct{}
	logger   *slog.Logger
}

func NewRelay(o Outbox, p Producer, batch int, interval time.Duration, logger *slog.Logger) *Relay {
	return &Relay{outbox: o, producer: p, batch: max(1, batch), interval: interval, wake: make(chan struct{}, 1), logger: logger}
}

// Run publishes until ctx is cancelled. A full batch means more may be due,
// so it goes again at once; otherwise it waits interval, or until Wake.
func (r *Relay) Run(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := r.PublishOnce(ctx)
		switch {
		case err != nil:
			if ctx.Err() == nil {
				r.logger.Error("relay: publishing due notifications failed", "error", err)
				sleep(ctx, time.Second)
			}
		case n < r.batch:
			r.idle(ctx)
		}
	}
}

// Wake ends the relay's idle wait early, when Postgres announces that a
// notification became due. Wakes that arrive while it is publishing fold
// into one.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Relay) idle(ctx context.Context) {
	t := time.NewTimer(r.interval)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	case <-r.wake:
	}
}

// PublishOnce publishes one batch of due notifications and returns how many.
func (r *Relay) PublishOnce(ctx context.Context) (int, error) {
	n, err := r.outbox.PublishDue(ctx, r.batch, func(refs []notification.DueRef) error {
		recs := make([]*kgo.Record, len(refs))
		for i, ref := range refs {
			id := []byte(ref.ID.String())
			recs[i] = &kgo.Record{Topic: Topic(ref.Channel, ref.Priority), Key: id, Value: id}
		}
		return r.producer.ProduceSync(ctx, recs...).FirstErr()
	})
	if n > 0 {
		r.logger.Debug("relay: published", "count", n)
	}
	return n, err
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
