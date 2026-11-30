package worker

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
)

func TestPrioritySlotsSpreadTurnsEvenly(t *testing.T) {
	s := &prioritySlots{weights: [3]int{70, 20, 10}}
	var got strings.Builder
	for range 20 {
		got.WriteString(strings.ToUpper(string(s.next())[:1]))
	}
	// Seven highs, two normals and one low in every ten turns, interleaved.
	if want := "HHNHHLHHNH" + "HHNHHLHHNH"; got.String() != want {
		t.Errorf("turns = %s, want %s", got.String(), want)
	}
}

func TestPrioritySlotsZeroValueIsStrict(t *testing.T) {
	for _, s := range []*prioritySlots{nil, {}} {
		for range 10 {
			if p := s.next(); p != notification.PriorityHigh {
				t.Fatalf("next() = %s, want high", p)
			}
		}
	}
}

// backlogQueue has an endless backlog for some priorities and counts what
// is claimed. Claim is strict: high, then normal, then low.
type backlogQueue struct {
	endlessQueue
	backlog map[notification.Priority]bool
	claimed map[notification.Priority]int
}

func (q *backlogQueue) take(p notification.Priority) (notification.Notification, bool, error) {
	if !q.backlog[p] {
		return notification.Notification{}, false, nil
	}
	q.claimed[p]++
	return notification.Notification{
		ID: uuid.New(), Channel: notification.ChannelSMS, Recipient: "+905551234567", Content: "hi",
		Priority: p, Status: notification.StatusProcessing, Attempts: 1, MaxAttempts: 5,
	}, true, nil
}

func (q *backlogQueue) Claim(context.Context, notification.Channel, time.Duration) (notification.Notification, bool, error) {
	for _, p := range byRank {
		if n, ok, err := q.take(p); ok || err != nil {
			return n, ok, err
		}
	}
	return notification.Notification{}, false, nil
}

func (q *backlogQueue) ClaimPriority(_ context.Context, _ notification.Channel, p notification.Priority, _ time.Duration) (notification.Notification, bool, error) {
	return q.take(p)
}

// On a busy channel, priorities share sends by weight; a priority with
// nothing waiting gives its share to the others, in priority order.
func TestWeightedShare(t *testing.T) {
	const (
		H = notification.PriorityHigh
		N = notification.PriorityNormal
		L = notification.PriorityLow
	)
	tests := []struct {
		name    string
		weights [3]int
		backlog []notification.Priority
		want    [3]int // sends out of 1000: high, normal, low
	}{
		{"all three waiting", [3]int{70, 20, 10}, []notification.Priority{H, N, L}, [3]int{700, 200, 100}},
		{"no normal: its share goes to high", [3]int{70, 20, 10}, []notification.Priority{H, L}, [3]int{900, 0, 100}},
		{"no high: its share goes to normal", [3]int{70, 20, 10}, []notification.Priority{N, L}, [3]int{0, 900, 100}},
		{"only low: it gets everything", [3]int{70, 20, 10}, []notification.Priority{L}, [3]int{0, 0, 1000}},
		{"weights 100/0/0: strict priority", [3]int{100, 0, 0}, []notification.Priority{H, N, L}, [3]int{1000, 0, 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q := &backlogQueue{backlog: map[notification.Priority]bool{}, claimed: map[notification.Priority]int{}}
			for _, p := range tc.backlog {
				q.backlog[p] = true
			}
			w := New(Config{
				Channels:        []notification.Channel{notification.ChannelSMS},
				PriorityWeights: tc.weights,
				RetryBaseDelay:  time.Second, RetryMaxDelay: time.Minute,
			}, q, &fakeSender{}, fakeLimiter{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

			for range 1000 {
				if _, err := w.ProcessOne(context.Background(), notification.ChannelSMS); err != nil {
					t.Fatal(err)
				}
			}
			got := [3]int{q.claimed[H], q.claimed[N], q.claimed[L]}
			if got != tc.want {
				t.Errorf("sends (high, normal, low) = %v, want %v", got, tc.want)
			}
		})
	}
}
