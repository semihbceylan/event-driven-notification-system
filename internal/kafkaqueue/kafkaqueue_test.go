package kafkaqueue

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
)

// fakeStore claims IDs according to a script: claimable, stale (already
// handled or not due), or failing (database down).
type fakeStore struct {
	Store     // unused methods
	claimable map[uuid.UUID]bool
	failing   bool
	claims    []uuid.UUID
}

func (s *fakeStore) ClaimByID(_ context.Context, id uuid.UUID, _ time.Duration) (notification.Notification, bool, error) {
	if s.failing {
		return notification.Notification{}, false, errors.New("database down")
	}
	s.claims = append(s.claims, id)
	if !s.claimable[id] {
		return notification.Notification{}, false, nil
	}
	return notification.Notification{ID: id, Status: notification.StatusProcessing}, true, nil
}

type testQueue struct {
	*Queue
	store  *fakeStore
	lanes  [3]*lane
	marked []string // values of committed messages, in order
	offset int64
}

func newTestQueue() *testQueue {
	tq := &testQueue{store: &fakeStore{claimable: map[uuid.UUID]bool{}}}
	tq.Queue = &Queue{
		Store:  tq.store,
		lanes:  map[notification.Channel]*[3]*lane{},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for i := range tq.lanes {
		tq.lanes[i] = &lane{
			records: make(chan *kgo.Record, 10),
			mark:    func(r *kgo.Record) { tq.marked = append(tq.marked, string(r.Value)) },
		}
	}
	tq.Queue.lanes[notification.ChannelSMS] = &tq.lanes
	return tq
}

// add puts a message for a new notification in a priority's lane.
func (tq *testQueue) add(p notification.Priority, claimable bool) uuid.UUID {
	id := uuid.New()
	tq.store.claimable[id] = claimable
	tq.addRaw(p, id.String())
	return id
}

func (tq *testQueue) addRaw(p notification.Priority, value string) {
	tq.offset++
	tq.lanes[p.Rank()].records <- &kgo.Record{Value: []byte(value), Offset: tq.offset}
}

func TestClaimSkipsMessagesThatNoLongerApply(t *testing.T) {
	tq := newTestQueue()
	stale := tq.add(notification.PriorityNormal, false) // e.g. cancelled
	tq.addRaw(notification.PriorityNormal, "not-a-uuid")
	want := tq.add(notification.PriorityNormal, true)

	n, ok, err := tq.ClaimPriority(context.Background(), notification.ChannelSMS, notification.PriorityNormal, time.Minute)
	if err != nil || !ok || n.ID != want {
		t.Fatalf("claim = %v, %v, %v; want %v", n.ID, ok, err, want)
	}
	// All three are committed, so none is delivered again.
	if len(tq.marked) != 3 || tq.marked[0] != stale.String() || tq.marked[2] != want.String() {
		t.Errorf("committed %v", tq.marked)
	}
	if _, ok, _ := tq.ClaimPriority(context.Background(), notification.ChannelSMS, notification.PriorityNormal, time.Minute); ok {
		t.Error("claimed from an empty lane")
	}
}

func TestClaimKeepsTheMessageWhileTheDatabaseIsDown(t *testing.T) {
	tq := newTestQueue()
	id := tq.add(notification.PriorityHigh, true)

	tq.store.failing = true
	if _, _, err := tq.Claim(context.Background(), notification.ChannelSMS, time.Minute); err == nil {
		t.Fatal("no error while the database is down")
	}
	if len(tq.marked) != 0 {
		t.Fatalf("committed %v while the database was down", tq.marked)
	}

	tq.store.failing = false
	n, ok, err := tq.Claim(context.Background(), notification.ChannelSMS, time.Minute)
	if err != nil || !ok || n.ID != id {
		t.Fatalf("after recovery, claim = %v, %v, %v; want %v", n.ID, ok, err, id)
	}
}

func TestClaimTakesHighestPriorityFirst(t *testing.T) {
	tq := newTestQueue()
	low := tq.add(notification.PriorityLow, true)
	normal := tq.add(notification.PriorityNormal, true)
	high := tq.add(notification.PriorityHigh, true)

	for _, want := range []uuid.UUID{high, normal, low} {
		n, ok, err := tq.Claim(context.Background(), notification.ChannelSMS, time.Minute)
		if err != nil || !ok || n.ID != want {
			t.Fatalf("claim = %v, %v, %v; want %v", n.ID, ok, err, want)
		}
	}
	if _, ok, _ := tq.Claim(context.Background(), notification.ChannelPush, time.Minute); ok {
		t.Error("claimed on a channel with no lanes")
	}
}

type fakeOutbox struct {
	refs []notification.DueRef
	err  error // what publish returned
}

func (o *fakeOutbox) PublishDue(_ context.Context, _ int, publish func([]notification.DueRef) error) (int, error) {
	if err := publish(o.refs); err != nil {
		o.err = err
		return 0, err
	}
	return len(o.refs), nil
}

type fakeProducer struct {
	recs []*kgo.Record
	err  error
}

func (p *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	p.recs = append(p.recs, rs...)
	out := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		out[i] = kgo.ProduceResult{Record: r, Err: p.err}
	}
	return out
}

func TestRelayPublishesToTheChannelAndPriorityTopic(t *testing.T) {
	a, b := uuid.New(), uuid.New()
	o := &fakeOutbox{refs: []notification.DueRef{
		{ID: a, Channel: notification.ChannelSMS, Priority: notification.PriorityHigh},
		{ID: b, Channel: notification.ChannelEmail, Priority: notification.PriorityLow},
	}}
	p := &fakeProducer{}
	r := NewRelay(o, p, 100, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))

	n, err := r.PublishOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("PublishOnce = %d, %v", n, err)
	}
	if p.recs[0].Topic != "notifications.sms.high" || string(p.recs[0].Value) != a.String() || string(p.recs[0].Key) != a.String() {
		t.Errorf("first record: topic %s, value %s", p.recs[0].Topic, p.recs[0].Value)
	}
	if p.recs[1].Topic != "notifications.email.low" {
		t.Errorf("second record topic = %s", p.recs[1].Topic)
	}

	// A failed produce is returned to PublishDue, which then leaves the rows
	// unmarked to publish again.
	p.err = errors.New("broker down")
	if _, err := r.PublishOnce(context.Background()); err == nil || o.err == nil {
		t.Errorf("produce error not passed back: %v, %v", err, o.err)
	}
}
