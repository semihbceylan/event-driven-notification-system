package notification

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

// TestListenWakesWhenNotificationsBecomeDue checks the triggers from
// migration 00007 together with Listen: which writes wake a channel, and
// which must not.
func TestListenWakesWhenNotificationsBecomeDue(t *testing.T) {
	store, pool := newTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	woken := make(chan Channel, 100)
	go Listen(ctx, pool.Config().ConnConfig, func(ch Channel) { woken <- ch }, slog.New(slog.NewTextHandler(io.Discard, nil)))

	// expect returns the wakes that arrive within d.
	expect := func(d time.Duration) []Channel {
		var got []Channel
		deadline := time.After(d)
		for {
			select {
			case ch := <-woken:
				got = append(got, ch)
			case <-deadline:
				return got
			}
		}
	}
	one := func(t *testing.T, want Channel) {
		t.Helper()
		if got := expect(500 * time.Millisecond); len(got) != 1 || got[0] != want {
			t.Fatalf("wakes = %v, want [%s]", got, want)
		}
	}
	none := func(t *testing.T) {
		t.Helper()
		if got := expect(300 * time.Millisecond); len(got) != 0 {
			t.Fatalf("wakes = %v, want none", got)
		}
	}

	// On connect, every channel is woken once, for anything missed while
	// the listener was down.
	if got := expect(2 * time.Second); len(got) != len(Channels) {
		t.Fatalf("wakes on connect = %v, want one per channel", got)
	}

	t.Run("an immediate send wakes its channel", func(t *testing.T) {
		if _, err := store.Create(ctx, newSMS("now", "")); err != nil {
			t.Fatal(err)
		}
		one(t, ChannelSMS)
	})

	t.Run("a scheduled send does not", func(t *testing.T) {
		later := time.Now().Add(time.Hour)
		in := CreateInput{Recipient: "a@example.com", Channel: ChannelEmail, Content: "later", Priority: PriorityNormal, ScheduledAt: &later}
		if _, err := store.Create(ctx, New(in, nil, "corr-test", 5, time.Now())); err != nil {
			t.Fatal(err)
		}
		none(t)
	})

	t.Run("a batch wakes its channel once", func(t *testing.T) {
		var ns []Notification
		for range 50 {
			in := CreateInput{Recipient: "device-token-123", Channel: ChannelPush, Content: "hi", Priority: PriorityLow}
			ns = append(ns, New(in, nil, "corr-test", 5, time.Now()))
		}
		if _, err := store.CreateBatch(ctx, ns); err != nil {
			t.Fatal(err)
		}
		one(t, ChannelPush)
	})

	t.Run("a retry with backoff does not, a manual retry does", func(t *testing.T) {
		n, ok, err := store.Claim(ctx, ChannelSMS, time.Minute)
		if err != nil || !ok {
			t.Fatalf("claim: %v, %v", ok, err)
		}
		if err := store.MarkRetry(ctx, n, time.Now().Add(time.Hour), Attempt{Error: "503"}); err != nil {
			t.Fatal(err)
		}
		none(t)

		if _, err := pool.Exec(ctx, `UPDATE notifications SET status = 'failed' WHERE id = $1`, n.ID); err != nil {
			t.Fatal(err)
		}
		none(t)
		if _, err := store.Retry(ctx, n.ID, 1); err != nil {
			t.Fatal(err)
		}
		one(t, ChannelSMS)
	})

	t.Run("the Kafka relay marking rows enqueued does not", func(t *testing.T) {
		// Otherwise every relay batch would wake the relay once more.
		n, err := store.PublishDue(ctx, 100, func([]DueRef) error { return nil })
		if err != nil || n == 0 {
			t.Fatalf("PublishDue = %d, %v", n, err)
		}
		none(t)
	})

	t.Run("claiming and sending do not", func(t *testing.T) {
		n, ok, err := store.Claim(ctx, ChannelSMS, time.Minute)
		if err != nil || !ok {
			t.Fatalf("claim: %v, %v", ok, err)
		}
		if err := store.MarkSent(ctx, n, "m-1", Attempt{}); err != nil {
			t.Fatal(err)
		}
		none(t)
	})
}
