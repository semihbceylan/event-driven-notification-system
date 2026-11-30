package worker

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/semihbceylan/event-driven-notification-system/internal/breaker"
	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
	"github.com/semihbceylan/event-driven-notification-system/internal/provider"
)

// endlessQueue always has another notification due, and counts results.
type endlessQueue struct{ sent, retried atomic.Int64 }

func (*endlessQueue) Claim(_ context.Context, ch notification.Channel, _ time.Duration) (notification.Notification, bool, error) {
	return notification.Notification{
		ID: uuid.New(), Channel: ch, Recipient: "+905551234567", Content: "hi",
		Status: notification.StatusProcessing, Attempts: 1, MaxAttempts: 5,
	}, true, nil
}
func (q *endlessQueue) ClaimPriority(ctx context.Context, ch notification.Channel, _ notification.Priority, lock time.Duration) (notification.Notification, bool, error) {
	return q.Claim(ctx, ch, lock)
}
func (q *endlessQueue) MarkSent(context.Context, notification.Notification, string, notification.Attempt) error {
	q.sent.Add(1)
	return nil
}
func (q *endlessQueue) MarkRetry(context.Context, notification.Notification, time.Time, notification.Attempt) error {
	q.retried.Add(1)
	return nil
}
func (*endlessQueue) MarkFailed(context.Context, notification.Notification, notification.Attempt) error {
	return nil
}
func (*endlessQueue) Release(context.Context, notification.Notification) error { return nil }
func (*endlessQueue) RequeueStuck(context.Context) (int64, error)              { return 0, nil }

// slowSender answers every request after a fixed latency, like a real
// provider, and counts the requests it receives.
type slowSender struct {
	latency time.Duration
	calls   atomic.Int64
}

func (s *slowSender) Send(context.Context, provider.Request) (provider.Response, error) {
	s.calls.Add(1)
	time.Sleep(s.latency)
	return provider.Response{MessageID: "m", Status: "accepted"}, nil
}

// windowLimiter is an in-memory sliding-window limiter with the same
// guarantee as the Redis one: at most limit grants in any rolling second.
type windowLimiter struct {
	mu     sync.Mutex
	limit  int
	grants []time.Time
}

func (l *windowLimiter) Wait(ctx context.Context, _ string) error {
	for {
		l.mu.Lock()
		now := time.Now()
		for len(l.grants) > 0 && now.Sub(l.grants[0]) >= time.Second {
			l.grants = l.grants[1:]
		}
		if len(l.grants) < l.limit {
			l.grants = append(l.grants, now)
			l.mu.Unlock()
			return nil
		}
		wait := time.Second - now.Sub(l.grants[0])
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// TestThroughputReachesRateLimit checks that one worker process with the
// default settings keeps a channel at its rate limit, whatever the
// provider's latency. Throughput must come from the limiter, not from how
// long each provider call happens to take.
func TestThroughputReachesRateLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	const (
		rateLimit = 100
		duration  = 2 * time.Second
	)
	for _, tc := range []struct {
		name    string
		latency time.Duration
	}{
		{"mock provider (30ms)", 30 * time.Millisecond},
		{"real provider (300ms)", 300 * time.Millisecond},
		{"slow provider (1s)", time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := &slowSender{latency: tc.latency}
			w := New(Config{
				Channels:       []notification.Channel{notification.ChannelSMS},
				MaxInFlight:    200, // the default (MAX_IN_FLIGHT_PER_CHANNEL)
				PollInterval:   10 * time.Millisecond,
				LockTimeout:    time.Minute,
				RetryBaseDelay: time.Second,
				RetryMaxDelay:  time.Minute,
				ReapInterval:   time.Hour,
			}, &endlessQueue{}, s, &windowLimiter{limit: rateLimit}, nil,
				slog.New(slog.NewTextHandler(io.Discard, nil)))

			ctx, cancel := context.WithTimeout(context.Background(), duration)
			defer cancel()
			w.Run(ctx)

			perSecond := float64(s.calls.Load()) / duration.Seconds()
			t.Logf("latency %v: %.0f sends/s (limit %d/s)", tc.latency, perSecond, rateLimit)
			if perSecond < 0.85*rateLimit {
				t.Errorf("throughput %.0f/s is below 85%% of the %d/s rate limit", perSecond, rateLimit)
			}
		})
	}
}

// gatedSender holds every request until release is closed. While down is
// set, it fails requests at once with a 503 instead.
type gatedSender struct {
	release  chan struct{}
	down     atomic.Bool
	calls    atomic.Int64
	inFlight atomic.Int64
}

func (s *gatedSender) Send(context.Context, provider.Request) (provider.Response, error) {
	s.calls.Add(1)
	if s.down.Load() {
		return provider.Response{}, &provider.Error{StatusCode: 503, Retryable: true, Message: "down"}
	}
	s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	<-s.release
	return provider.Response{MessageID: "m", Status: "accepted"}, nil
}

// startWorker runs a worker for the SMS channel until the returned stop
// function is called; stop returns a channel closed once Run has returned.
func startWorker(t *testing.T, cfg Config, q Queue, s Sender) (w *Worker, stop func() <-chan struct{}) {
	t.Helper()
	cfg.Channels = []notification.Channel{notification.ChannelSMS}
	cfg.PollInterval = time.Millisecond
	cfg.LockTimeout = time.Minute
	cfg.RetryBaseDelay, cfg.RetryMaxDelay = time.Minute, time.Hour
	cfg.ReapInterval = time.Hour
	w = New(cfg, q, s, fakeLimiter{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Run(ctx)
		close(done)
	}()
	t.Cleanup(cancel)
	return w, func() <-chan struct{} {
		cancel()
		return done
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// The dispatcher never has more than MaxInFlight sends in progress, and on
// shutdown it stops claiming but waits for those sends to be recorded.
func TestDispatchCapsInFlightAndFinishesOnShutdown(t *testing.T) {
	q := &endlessQueue{}
	s := &gatedSender{release: make(chan struct{})}
	_, stop := startWorker(t, Config{MaxInFlight: 5}, q, s)

	waitFor(t, "5 sends in flight", func() bool { return s.inFlight.Load() == 5 })
	time.Sleep(50 * time.Millisecond) // room to overshoot, if it would
	if got := s.calls.Load(); got != 5 {
		t.Fatalf("%d sends started, want 5 (the in-flight cap)", got)
	}

	done := stop()
	select {
	case <-done:
		t.Fatal("Run returned while sends were still in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(s.release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the in-flight sends finished")
	}
	if got := q.sent.Load(); got != 5 {
		t.Errorf("%d sends recorded as sent, want all 5", got)
	}
	if got := s.calls.Load(); got != 5 {
		t.Errorf("%d sends started in total, want 5: nothing new after shutdown", got)
	}
}

// Sends run concurrently, but a half-open breaker must still let exactly
// one probe through until that probe reports back.
func TestDispatchSendsOneProbeWhileHalfOpen(t *testing.T) {
	q := &endlessQueue{}
	s := &gatedSender{release: make(chan struct{})}
	s.down.Store(true)
	w, stop := startWorker(t, Config{
		MaxInFlight: 50,
		Breaker:     breaker.Config{Threshold: 1, Cooldown: 100 * time.Millisecond, MaxCooldown: time.Second},
	}, q, s)

	waitFor(t, "the breaker to open", func() bool { return w.BreakerStates()["sms"] == "open" })
	time.Sleep(20 * time.Millisecond) // sends started before it opened finish failing
	s.down.Store(false)               // provider is back, but slow

	waitFor(t, "the probe", func() bool { return s.inFlight.Load() == 1 })
	time.Sleep(150 * time.Millisecond) // longer than the cooldown, many dispatcher loops
	if got := s.inFlight.Load(); got != 1 {
		t.Errorf("%d sends in flight while half-open, want exactly 1 probe", got)
	}
	if got := w.BreakerStates()["sms"]; got != "half-open" {
		t.Errorf("breaker = %s, want half-open while the probe is in flight", got)
	}

	close(s.release) // the probe succeeds
	waitFor(t, "the breaker to close", func() bool { return w.BreakerStates()["sms"] == "closed" })
	<-stop()
}
