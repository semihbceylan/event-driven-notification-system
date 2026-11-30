// Package worker delivers queued notifications.
//
// Each channel has one dispatcher, which loops:
//
//	check the channel's circuit breaker -> claim the next due notification
//	-> wait for a rate-limit slot -> start sending it in its own goroutine
//
// and each send then records its result (sent, retry later, or failed).
// Throughput is therefore set by the rate limiter, not by how long the
// provider takes to answer: with 100 slots per second and 300ms per call,
// about 30 sends are in progress at once. MaxInFlight caps that number, so a
// provider that hangs cannot pile up unbounded goroutines.
//
// A notification is claimed just before its rate-limit slot, never earlier,
// so a high-priority message that arrives during a burst is next in line
// instead of waiting behind rows a worker already holds.
//
// Priorities share a busy channel by weight (PriorityWeights, 70/20/10 by
// default) instead of strictly, so a steady stream of high-priority messages
// cannot starve low priority forever (see prioritySlots).
//
// Channels have separate dispatchers and breakers so a slow or failing
// provider for one channel (say email) cannot hold up the others.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/semihbceylan/event-driven-notification-system/internal/breaker"
	"github.com/semihbceylan/event-driven-notification-system/internal/events"
	"github.com/semihbceylan/event-driven-notification-system/internal/metrics"
	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
	"github.com/semihbceylan/event-driven-notification-system/internal/provider"
	"github.com/semihbceylan/event-driven-notification-system/internal/tracing"
)

// Queue is the part of notification.Store the worker uses.
type Queue interface {
	Claim(ctx context.Context, ch notification.Channel, lockFor time.Duration) (notification.Notification, bool, error)
	ClaimPriority(ctx context.Context, ch notification.Channel, p notification.Priority, lockFor time.Duration) (notification.Notification, bool, error)
	MarkSent(ctx context.Context, n notification.Notification, providerMessageID string, a notification.Attempt) error
	MarkRetry(ctx context.Context, n notification.Notification, nextAttemptAt time.Time, a notification.Attempt) error
	MarkFailed(ctx context.Context, n notification.Notification, a notification.Attempt) error
	Release(ctx context.Context, n notification.Notification) error
	RequeueStuck(ctx context.Context) (int64, error)
}

type Sender interface {
	Send(ctx context.Context, req provider.Request) (provider.Response, error)
}

type Limiter interface {
	Wait(ctx context.Context, key string) error
}

// EventPublisher broadcasts status changes to live clients (the dashboard).
// Optional; publishing is best-effort and never fails a delivery.
type EventPublisher interface {
	Publish(ctx context.Context, evs ...events.Event)
}

type Config struct {
	Channels []notification.Channel
	// MaxInFlight is the most sends one channel may have in progress at once
	// in this process. Throughput is min(rate limit, MaxInFlight / provider
	// latency), so 200 keeps 100/s up to a 2s provider latency.
	MaxInFlight int
	// PriorityWeights are the shares of high, normal and low priority when
	// all three have work waiting, e.g. {70, 20, 10}. Unused share goes to
	// the others. A priority with weight 0 has no guaranteed share; the zero
	// value means strict priority.
	PriorityWeights [3]int
	// PollInterval is how long the dispatcher sleeps when the queue is empty
	// or the channel's breaker is open, unless Wake is called sooner.
	PollInterval time.Duration
	// LockTimeout is how long a claimed notification stays reserved. It must
	// be longer than a rate-limit wait plus a provider call.
	LockTimeout    time.Duration
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
	// ReapInterval is how often stuck notifications are put back in the queue.
	ReapInterval time.Duration
	Breaker      breaker.Config
}

type Worker struct {
	cfg      Config
	queue    Queue
	sender   Sender
	limiter  Limiter
	logger   *slog.Logger
	metrics  *metrics.Worker
	breakers map[notification.Channel]*breaker.Breaker
	slots    map[notification.Channel]*prioritySlots
	wake     map[notification.Channel]chan struct{}
	events   EventPublisher

	now  func() time.Time
	rand func() float64
}

// New creates a worker. m may be nil, in which case metrics go to a private
// registry that is never exported (handy in tests).
func New(cfg Config, q Queue, s Sender, l Limiter, m *metrics.Worker, logger *slog.Logger) *Worker {
	if m == nil {
		m = metrics.NewWorker(prometheus.NewRegistry())
	}
	w := &Worker{
		cfg: cfg, queue: q, sender: s, limiter: l, metrics: m, logger: logger,
		breakers: make(map[notification.Channel]*breaker.Breaker),
		slots:    make(map[notification.Channel]*prioritySlots),
		wake:     make(map[notification.Channel]chan struct{}),
		now:      time.Now, rand: rand.Float64,
	}
	for _, ch := range cfg.Channels {
		w.slots[ch] = &prioritySlots{weights: cfg.PriorityWeights}
		w.wake[ch] = make(chan struct{}, 1)
		b := breaker.New(cfg.Breaker)
		b.OnStateChange(func(from, to breaker.State) {
			m.BreakerState(string(ch), int(to))
			if to == breaker.Open {
				logger.Warn("circuit breaker opened: pausing channel", "channel", ch, "from", from.String())
			} else {
				logger.Info("circuit breaker state changed", "channel", ch, "from", from.String(), "to", to.String())
			}
		})
		m.BreakerState(string(ch), int(breaker.Closed))
		w.breakers[ch] = b
	}
	return w
}

// Wake ends the channel's idle wait early, e.g. when Postgres announces that
// a notification became due (notification.Listen). It never blocks: wakes
// that arrive while the dispatcher is busy fold into one, so a burst of
// them costs at most one extra claim.
func (w *Worker) Wake(ch notification.Channel) {
	select {
	case w.wake[ch] <- struct{}{}:
	default:
	}
}

// SetEventPublisher enables live status events.
func (w *Worker) SetEventPublisher(p EventPublisher) { w.events = p }

// emit publishes n's new state. A failed record (e.g. lost lock) is not
// announced, since the change did not happen.
func (w *Worker) emit(ctx context.Context, n notification.Notification, status notification.Status, lastErr string, recordErr error) {
	if w.events == nil || recordErr != nil {
		return
	}
	n.Status = status
	switch {
	case lastErr != "":
		n.LastError = &lastErr
	case status == notification.StatusSent:
		// n is the row as it was claimed, which still carries the previous
		// attempt's error. MarkSent clears it in the database; the event
		// must match, or live clients keep showing an old error.
		n.LastError = nil
	}
	w.events.Publish(ctx, events.FromNotification(n, w.now()))
}

// Run starts a dispatcher per channel and the reaper, and blocks until ctx
// is cancelled and in-flight sends have finished.
func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, ch := range w.cfg.Channels {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.dispatch(ctx, ch)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.reaperLoop(ctx)
	}()
	wg.Wait()
}

// dispatch hands one channel's notifications to send goroutines, one per
// rate-limit slot, with at most MaxInFlight in progress. It returns once ctx
// is cancelled and every send it started has been recorded.
func (w *Worker) dispatch(ctx context.Context, ch notification.Channel) {
	inFlight := make(chan struct{}, max(1, w.cfg.MaxInFlight))
	var sends sync.WaitGroup
	defer sends.Wait()

	for ctx.Err() == nil {
		select {
		case inFlight <- struct{}{}:
		case <-ctx.Done():
			return
		}
		d, worked, err := w.prepare(ctx, ch)
		if d == nil {
			<-inFlight
			switch {
			case err != nil:
				w.logger.Error("processing failed", "channel", ch, "error", err)
				sleep(ctx, time.Second) // e.g. database down: do not spin
			case !worked:
				w.idle(ctx, ch)
			}
			continue
		}
		sends.Add(1)
		go func() {
			defer sends.Done()
			defer func() { <-inFlight }()
			if err := w.deliver(d); err != nil {
				w.logger.Error("recording delivery result failed", "channel", ch, "error", err)
			}
		}()
	}
}

// ProcessOne claims and delivers at most one notification, start to finish.
// worked is false if nothing was done: the queue had nothing due, or the
// channel's breaker is open.
func (w *Worker) ProcessOne(ctx context.Context, ch notification.Channel) (worked bool, err error) {
	d, worked, err := w.prepare(ctx, ch)
	if d == nil {
		return worked, err
	}
	return true, w.deliver(d)
}

// delivery is a claimed notification that holds a rate-limit slot and is
// ready to send. If the channel's breaker was half-open, it also holds the
// breaker's single probe, which deliver reports back.
type delivery struct {
	n notification.Notification
	// ctx carries the delivery's span. It is not cancelled by shutdown: a
	// half-done send is worse than a slightly slower shutdown.
	ctx  context.Context
	span trace.Span
	log  *slog.Logger
	br   *breaker.Breaker
}

// prepare checks the breaker, claims the next due notification and waits for
// a rate-limit slot. It returns a nil delivery when there is nothing to send;
// worked then says whether a notification was claimed and handed back.
func (w *Worker) prepare(ctx context.Context, ch notification.Channel) (d *delivery, worked bool, err error) {
	br := w.breakers[ch]
	// While the breaker is open we do not even claim: queued notifications
	// keep all their attempts until the provider is back.
	if br != nil && !br.Allow() {
		return nil, false, nil
	}
	sending := false
	defer func() {
		if br != nil && !sending {
			br.Release() // let another probe through if this one never sent
		}
	}()

	n, ok, err := w.claim(ctx, ch)
	if err != nil || !ok {
		return nil, false, err
	}

	// Continue the trace of the API request that created the notification,
	// so this attempt appears in the same trace (see internal/tracing).
	ctx, span := otel.Tracer("worker").Start(
		tracing.WithTraceParent(ctx, deref(n.TraceParent)),
		"deliver "+string(n.Channel),
		trace.WithAttributes(
			attribute.String("notification.id", n.ID.String()),
			attribute.String("notification.channel", string(n.Channel)),
			attribute.String("notification.priority", string(n.Priority)),
			attribute.Int("notification.attempt", n.Attempts),
			attribute.String("correlation_id", deref(n.CorrelationID)),
		),
	)

	w.emit(ctx, n, notification.StatusProcessing, "", nil)

	log := w.logger.With(
		"notification_id", n.ID,
		"channel", n.Channel,
		"attempt", n.Attempts,
		"correlation_id", deref(n.CorrelationID),
	)
	if traceID := tracing.TraceID(ctx); traceID != "" {
		log = log.With("trace_id", traceID)
	}
	jobCtx := context.WithoutCancel(ctx)

	waitStart := w.now()
	if err := w.limiter.Wait(ctx, string(ch)); err != nil {
		defer span.End()
		// Shutting down, or Redis is unreachable. We never send without a
		// rate-limit slot, so hand the notification back untouched.
		relErr := w.queue.Release(jobCtx, n)
		if relErr != nil {
			log.Warn("could not release notification", "error", relErr)
		}
		n.Attempts--
		w.emit(jobCtx, n, notification.StatusPending, "", relErr)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return nil, true, nil
		}
		return nil, true, err
	}
	w.metrics.RateLimitWait(string(ch), w.now().Sub(waitStart))

	sending = true
	return &delivery{n: n, ctx: jobCtx, span: span, log: log, br: br}, true, nil
}

// claim takes the next due notification, preferring the priority whose turn
// it is. On high's turn, or when the preferred priority has nothing due, it
// falls back to strict order (high, normal, low): unused share goes to the
// others, and nothing waits while there is capacity. Seven turns in ten
// (at 70/20/10) are therefore one query, the others at most two, and both
// queries are index scans.
func (w *Worker) claim(ctx context.Context, ch notification.Channel) (notification.Notification, bool, error) {
	if p := w.slots[ch].next(); p != notification.PriorityHigh {
		n, ok, err := w.queue.ClaimPriority(ctx, ch, p, w.cfg.LockTimeout)
		if err != nil || ok {
			return n, ok, err
		}
	}
	return w.queue.Claim(ctx, ch, w.cfg.LockTimeout)
}

// prioritySlots decides which priority each claim prefers, so that on a busy
// channel the priorities share sends by weight. It uses smooth weighted
// round-robin (as nginx does for upstreams), which spreads each priority's
// turns evenly: 70/20/10 gives H H N H H L H H N H, not seven highs in a row.
type prioritySlots struct {
	mu      sync.Mutex
	weights [3]int // high, normal, low
	current [3]int
}

var byRank = [3]notification.Priority{notification.PriorityHigh, notification.PriorityNormal, notification.PriorityLow}

// next returns the priority whose turn it is. A nil or all-zero
// prioritySlots always returns high, which makes claim strict.
func (s *prioritySlots) next() notification.Priority {
	if s == nil {
		return notification.PriorityHigh
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	total, best := 0, 0
	for i, w := range s.weights {
		s.current[i] += w
		total += w
		if s.current[i] > s.current[best] {
			best = i
		}
	}
	s.current[best] -= total
	return byRank[best]
}

// deliver sends a prepared notification and records the result.
func (w *Worker) deliver(d *delivery) error {
	defer d.span.End()
	n, ctx, span, log, br, ch := d.n, d.ctx, d.span, d.log, d.br, d.n.Channel

	start := w.now()
	resp, sendErr := w.sender.Send(ctx, provider.Request{
		To:             n.Recipient,
		Channel:        string(n.Channel),
		Content:        n.Content,
		IdempotencyKey: n.ID.String(),
		CorrelationID:  deref(n.CorrelationID),
	})
	attempt := notification.Attempt{StartedAt: start, Duration: w.now().Sub(start)}

	if sendErr == nil {
		span.SetAttributes(attribute.String("notification.outcome", "sent"))
		if br != nil {
			br.Success()
		}
		w.metrics.ProviderCall(string(ch), "success", attempt.Duration)
		w.metrics.Processed(string(ch), "sent")
		w.metrics.Delivered(string(ch), string(n.Priority), w.now().Sub(dueAt(n)))
		err := w.queue.MarkSent(ctx, n, resp.MessageID, attempt)
		if err == nil {
			log.Info("notification sent", "provider_message_id", resp.MessageID, "duration_ms", attempt.Duration.Milliseconds())
		}
		w.emit(ctx, n, notification.StatusSent, "", err)
		return w.checkRecord(log, err)
	}

	pe := provider.AsError(sendErr)
	attempt.StatusCode = pe.StatusCode
	attempt.Error = pe.Error()
	span.SetStatus(codes.Error, attempt.Error)
	span.SetAttributes(attribute.Bool("provider.retryable", pe.Retryable))

	if br != nil {
		if pe.Retryable {
			br.Failure(pe.RetryAfter)
		} else {
			// A 4xx means the provider is up and rejected this one message.
			br.Success()
		}
	}
	result := "permanent_error"
	if pe.Retryable {
		result = "retryable_error"
	}
	w.metrics.ProviderCall(string(ch), result, attempt.Duration)

	if !pe.Retryable || n.Attempts >= n.MaxAttempts {
		span.SetAttributes(attribute.String("notification.outcome", "failed"))
		w.metrics.Processed(string(ch), "failed")
		err := w.queue.MarkFailed(ctx, n, attempt)
		w.emit(ctx, n, notification.StatusFailed, attempt.Error, err)
		log.Warn("notification failed permanently", "error", attempt.Error, "status_code", pe.StatusCode,
			"retryable", pe.Retryable, "max_attempts", n.MaxAttempts)
		return w.checkRecord(log, err)
	}

	delay := Backoff(n.Attempts, w.cfg.RetryBaseDelay, w.cfg.RetryMaxDelay, w.rand)
	if pe.RetryAfter > delay {
		delay = pe.RetryAfter // the provider told us how long to back off
	}
	span.SetAttributes(attribute.String("notification.outcome", "retry"), attribute.String("retry.in", delay.String()))
	w.metrics.Processed(string(ch), "retry")
	err := w.queue.MarkRetry(ctx, n, w.now().Add(delay), attempt)
	w.emit(ctx, n, notification.StatusPending, attempt.Error, err)
	log.Info("notification will be retried", "error", attempt.Error, "status_code", pe.StatusCode, "retry_in", delay.String())
	return w.checkRecord(log, err)
}

// ResetBreakers closes every channel's breaker. Called when the provider is
// switched: the old provider's failures say nothing about the new one.
func (w *Worker) ResetBreakers() {
	for _, b := range w.breakers {
		b.Reset()
	}
}

// BreakerStates reports each channel's breaker state, for the health check.
func (w *Worker) BreakerStates() map[string]string {
	out := make(map[string]string, len(w.breakers))
	for ch, b := range w.breakers {
		out[string(ch)] = b.State().String()
	}
	return out
}

// checkRecord treats a lost lock as expected (logged, not an error): the
// notification was already handed to another worker.
func (w *Worker) checkRecord(log *slog.Logger, err error) error {
	if errors.Is(err, notification.ErrLockLost) {
		log.Warn("result not recorded: lock expired and the notification was requeued")
		return nil
	}
	return err
}

func (w *Worker) reaperLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.ReapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := w.queue.RequeueStuck(ctx)
			if err != nil {
				w.logger.Error("requeue stuck notifications", "error", err)
			} else if n > 0 {
				w.logger.Warn("requeued stuck notifications", "count", n)
			}
		}
	}
}

// dueAt is when the notification became ready to send.
func dueAt(n notification.Notification) time.Time {
	if n.ScheduledAt != nil {
		return *n.ScheduledAt
	}
	return n.CreatedAt
}

// idle waits for the poll interval, or less if the channel is woken.
func (w *Worker) idle(ctx context.Context, ch notification.Channel) {
	t := time.NewTimer(w.cfg.PollInterval)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	case <-w.wake[ch]:
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
