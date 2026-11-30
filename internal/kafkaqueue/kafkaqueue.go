// Package kafkaqueue carries the delivery queue in Kafka instead of Postgres
// (QUEUE_BACKEND=kafka), behind the same worker.Queue interface.
//
// Postgres stays the source of truth and the scheduler; Kafka is the pipe
// between them and the workers:
//
//		API --insert--> Postgres --Relay (outbox)--> topic per channel and priority
//		    --consumer--> lane --Claim (by ID, in Postgres)--> worker
//
//	  - The Relay publishes due pending rows and marks them enqueued in the same
//	    transaction (the table is its own outbox), so saving a notification and
//	    queueing it can never disagree.
//	  - Scheduled sends and retry backoff stay in Postgres: a row is published
//	    only when it is due. Kafka has no per-message delay.
//	  - A consumer claims each message by ID with a conditional update, so a
//	    message that no longer applies (cancelled, already claimed through a
//	    duplicate, or waiting for a retry) is skipped. Delivery stays
//	    at-least-once, as with the Postgres queue.
//	  - Each priority has its own topic and lane, so a backed-up low-priority
//	    lane can never block high. The worker's weighted turns pick which lane
//	    to claim from (ClaimPriority), exactly as with Postgres.
package kafkaqueue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
)

// Store is the part of notification.Store the queue uses. Recording results
// is the same as with the Postgres queue; only claiming differs.
type Store interface {
	ClaimByID(ctx context.Context, id uuid.UUID, lockFor time.Duration) (notification.Notification, bool, error)
	MarkSent(ctx context.Context, n notification.Notification, providerMessageID string, a notification.Attempt) error
	MarkRetry(ctx context.Context, n notification.Notification, nextAttemptAt time.Time, a notification.Attempt) error
	MarkFailed(ctx context.Context, n notification.Notification, a notification.Attempt) error
	Release(ctx context.Context, n notification.Notification) error
	RequeueStuck(ctx context.Context) (int64, error)
}

type Config struct {
	Brokers    []string
	Channels   []notification.Channel
	Partitions int32 // per topic, when the topic is created
	// Prefetch is how many messages each lane holds in memory, ahead of
	// claims. More smooths over fetch latency; fewer means fewer messages to
	// redeliver after a rebalance or restart.
	Prefetch int
}

var priorities = [3]notification.Priority{notification.PriorityHigh, notification.PriorityNormal, notification.PriorityLow}

// Topic is the topic for one channel and priority, e.g. notifications.sms.high.
func Topic(ch notification.Channel, p notification.Priority) string {
	return fmt.Sprintf("notifications.%s.%s", ch, p)
}

// Queue implements worker.Queue on Kafka.
type Queue struct {
	Store
	producer  *kgo.Client
	consumers []*kgo.Client
	lanes     map[notification.Channel]*[3]*lane
	logger    *slog.Logger
	stop      context.CancelFunc
	polling   sync.WaitGroup
}

// lane is one channel and priority's stream of messages: a consumer fills
// it from that topic, and claims take from it.
type lane struct {
	records chan *kgo.Record
	mark    func(*kgo.Record) // marks the record's offset for commit

	mu   sync.Mutex
	held *kgo.Record // taken but not settled because the database was unavailable
}

func (l *lane) next() *kgo.Record {
	l.mu.Lock()
	if r := l.held; r != nil {
		l.held = nil
		l.mu.Unlock()
		return r
	}
	l.mu.Unlock()
	select {
	case r := <-l.records:
		return r
	default:
		return nil
	}
}

func (l *lane) hold(r *kgo.Record) {
	l.mu.Lock()
	l.held = r
	l.mu.Unlock()
}

// New connects to Kafka, creates the topics if they are missing and starts
// one consumer per channel and priority. Close stops them.
func New(ctx context.Context, cfg Config, store Store, logger *slog.Logger) (*Queue, error) {
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	if err != nil {
		return nil, fmt.Errorf("kafka: producer: %w", err)
	}
	q := &Queue{Store: store, producer: producer, lanes: make(map[notification.Channel]*[3]*lane), logger: logger}
	if err := q.ensureTopics(ctx, cfg); err != nil {
		producer.Close()
		return nil, err
	}

	pollCtx, stop := context.WithCancel(context.Background())
	q.stop = stop
	for _, ch := range cfg.Channels {
		var lanes [3]*lane
		for i, p := range priorities {
			topic := Topic(ch, p)
			cl, err := kgo.NewClient(
				kgo.SeedBrokers(cfg.Brokers...),
				kgo.ConsumerGroup(topic+".workers"),
				kgo.ConsumeTopics(topic),
				// Offsets are committed only for messages that were claimed or
				// skipped. A message held in a lane when the worker stops is
				// delivered again, and ClaimByID sorts out whether it applies.
				kgo.AutoCommitMarks(),
				kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, _ map[string][]int32) {
					if err := cl.CommitMarkedOffsets(ctx); err != nil {
						logger.Warn("kafka: commit on revoke failed", "topic", topic, "error", err)
					}
				}),
			)
			if err != nil {
				q.Close(ctx)
				return nil, fmt.Errorf("kafka: consumer for %s: %w", topic, err)
			}
			q.consumers = append(q.consumers, cl)
			l := &lane{
				records: make(chan *kgo.Record, max(1, cfg.Prefetch)),
				mark:    func(r *kgo.Record) { cl.MarkCommitRecords(r) },
			}
			lanes[i] = l
			q.polling.Add(1)
			go q.poll(pollCtx, cl, l, topic)
		}
		q.lanes[ch] = &lanes
	}
	return q, nil
}

func (q *Queue) ensureTopics(ctx context.Context, cfg Config) error {
	var topics []string
	for _, ch := range cfg.Channels {
		for _, p := range priorities {
			topics = append(topics, Topic(ch, p))
		}
	}
	// -1: the broker's default replication factor.
	resp, err := kadm.NewClient(q.producer).CreateTopics(ctx, max(1, cfg.Partitions), -1, nil, topics...)
	if err != nil {
		return fmt.Errorf("kafka: create topics: %w", err)
	}
	for _, r := range resp {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("kafka: create topic %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}

// poll moves one topic's messages into its lane. The lane's buffer is the
// backpressure: when claims fall behind, polling waits, and the rest of the
// backlog stays in Kafka.
func (q *Queue) poll(ctx context.Context, cl *kgo.Client, l *lane, topic string) {
	defer q.polling.Done()
	for {
		fetches := cl.PollRecords(ctx, cap(l.records))
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}
		fetches.EachError(func(t string, p int32, err error) {
			q.logger.Warn("kafka: fetch failed", "topic", t, "partition", p, "error", err)
		})
		for _, r := range fetches.Records() {
			select {
			case l.records <- r:
			case <-ctx.Done():
				return
			}
		}
	}
}

// Claim takes the next message on a channel, highest priority first, and
// claims its notification. ok is false when no lane has a message that
// still applies.
func (q *Queue) Claim(ctx context.Context, ch notification.Channel, lockFor time.Duration) (notification.Notification, bool, error) {
	for _, p := range priorities {
		if n, ok, err := q.ClaimPriority(ctx, ch, p, lockFor); ok || err != nil {
			return n, ok, err
		}
	}
	return notification.Notification{}, false, nil
}

// ClaimPriority takes the next message of one priority on a channel and
// claims its notification. Messages that no longer apply are skipped (and
// committed) along the way.
func (q *Queue) ClaimPriority(ctx context.Context, ch notification.Channel, p notification.Priority, lockFor time.Duration) (notification.Notification, bool, error) {
	lanes := q.lanes[ch]
	if lanes == nil {
		return notification.Notification{}, false, nil
	}
	l := lanes[p.Rank()]
	for {
		r := l.next()
		if r == nil {
			return notification.Notification{}, false, nil
		}
		id, err := uuid.ParseBytes(r.Value)
		if err != nil {
			q.logger.Warn("kafka: skipping a message that is not a notification ID", "topic", r.Topic, "offset", r.Offset)
			l.mark(r)
			continue
		}
		n, ok, err := q.ClaimByID(ctx, id, lockFor)
		if err != nil {
			l.hold(r) // try this message again once the database is back
			return notification.Notification{}, false, err
		}
		l.mark(r)
		if ok {
			return n, true, nil
		}
	}
}

// Ping checks that Kafka is reachable, for the readiness check.
func (q *Queue) Ping(ctx context.Context) error { return q.producer.Ping(ctx) }

// Producer is the client the Relay publishes with.
func (q *Queue) Producer() *kgo.Client { return q.producer }

// Close commits the offsets of messages that were handled and disconnects.
func (q *Queue) Close(ctx context.Context) {
	if q.stop != nil {
		q.stop()
	}
	for _, cl := range q.consumers {
		if err := cl.CommitMarkedOffsets(ctx); err != nil {
			q.logger.Warn("kafka: final commit failed", "error", err)
		}
		cl.Close()
	}
	q.polling.Wait()
	q.producer.Close()
}
