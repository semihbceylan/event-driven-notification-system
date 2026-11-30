package worker

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
)

// handQueue hands out notifications that the test adds, one per Add, and
// counts claim attempts. Recording results comes from endlessQueue.
type handQueue struct {
	endlessQueue
	mu     sync.Mutex
	ready  int
	claims int
}

func (q *handQueue) Add() {
	q.mu.Lock()
	q.ready++
	q.mu.Unlock()
}

func (q *handQueue) Claims() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.claims
}

func (q *handQueue) Claim(_ context.Context, ch notification.Channel, _ time.Duration) (notification.Notification, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.claims++
	if q.ready == 0 {
		return notification.Notification{}, false, nil
	}
	q.ready--
	return notification.Notification{ID: uuid.New(), Channel: ch, Status: notification.StatusProcessing, Attempts: 1, MaxAttempts: 3}, true, nil
}

func (q *handQueue) ClaimPriority(ctx context.Context, ch notification.Channel, _ notification.Priority, lock time.Duration) (notification.Notification, bool, error) {
	return q.Claim(ctx, ch, lock)
}

func TestWakeEndsTheIdleWait(t *testing.T) {
	q := &handQueue{}
	cfg := Config{
		Channels:     []notification.Channel{notification.ChannelSMS, notification.ChannelEmail},
		MaxInFlight:  10,
		PollInterval: time.Hour, // without a wake, nothing would happen during the test
		LockTimeout:  time.Minute, RetryBaseDelay: time.Minute, RetryMaxDelay: time.Hour,
		ReapInterval: time.Hour,
	}
	w := New(cfg, q, &slowSender{}, fakeLimiter{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	// Both dispatchers find the queue empty and go idle.
	waitFor(t, "both channels to poll once", func() bool { return q.Claims() >= 2 })
	idle := q.Claims()

	q.Add()
	w.Wake(notification.ChannelSMS)
	waitFor(t, "the woken channel to send", func() bool { return q.sent.Load() == 1 })

	// Wakes that arrive together fold into one extra claim, not one each.
	before := q.Claims()
	for range 100 {
		w.Wake(notification.ChannelSMS)
	}
	waitFor(t, "the folded wake to claim", func() bool { return q.Claims() > before })
	time.Sleep(50 * time.Millisecond)
	// The send above claimed twice (the message, then empty); the 100 wakes
	// add at most two: one consumed at once, one buffered.
	if got := q.Claims() - idle; got > 4 {
		t.Errorf("%d claims after the first idle poll; wakes are not folding", got)
	}
}
