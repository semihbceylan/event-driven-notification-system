package notification

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestOutbox(t *testing.T) {
	store, pool := newTestStore(t)
	ctx := context.Background()
	lock := time.Minute

	create := func(t *testing.T, p Priority, nextAt time.Time) Notification {
		t.Helper()
		n := New(CreateInput{Recipient: "+905551234567", Channel: ChannelSMS, Content: "x", Priority: p}, nil, "", 3, time.Now())
		n.NextAttemptAt = nextAt
		if _, err := store.Create(ctx, n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	reset := func(t *testing.T) {
		t.Helper()
		if _, err := pool.Exec(ctx, `TRUNCATE notifications CASCADE`); err != nil {
			t.Fatal(err)
		}
	}
	publishAll := func(t *testing.T) []DueRef {
		t.Helper()
		var got []DueRef
		if _, err := store.PublishDue(ctx, 100, func(refs []DueRef) error { got = refs; return nil }); err != nil {
			t.Fatal(err)
		}
		return got
	}
	past := time.Now().Add(-time.Minute)

	t.Run("publishes due rows once, highest priority first", func(t *testing.T) {
		reset(t)
		low := create(t, PriorityLow, past)
		high := create(t, PriorityHigh, past)
		create(t, PriorityHigh, time.Now().Add(time.Hour)) // scheduled for later
		c := create(t, PriorityHigh, past)
		if _, err := store.Cancel(ctx, c.ID); err != nil {
			t.Fatal(err)
		}

		got := publishAll(t)
		if len(got) != 2 || got[0].ID != high.ID || got[1].ID != low.ID {
			t.Fatalf("published %v, want [high low]", got)
		}
		if got[0].Channel != ChannelSMS || got[0].Priority != PriorityHigh || got[1].Priority != PriorityLow {
			t.Errorf("refs carry channel/priority %v", got)
		}
		if again := publishAll(t); len(again) != 0 {
			t.Errorf("published %d rows a second time", len(again))
		}
	})

	t.Run("a failed publish leaves rows to publish again", func(t *testing.T) {
		reset(t)
		create(t, PriorityNormal, past)
		_, err := store.PublishDue(ctx, 100, func([]DueRef) error { return errors.New("kafka down") })
		if err == nil {
			t.Fatal("PublishDue did not return the publish error")
		}
		if got := publishAll(t); len(got) != 1 {
			t.Errorf("after a failed publish, %d rows were published, want 1", len(got))
		}
	})

	t.Run("claims by ID only while the message still applies", func(t *testing.T) {
		reset(t)
		n := create(t, PriorityNormal, past)
		publishAll(t)
		claimed, ok, err := store.ClaimByID(ctx, n.ID, lock)
		if err != nil || !ok || claimed.Attempts != 1 || claimed.Status != StatusProcessing {
			t.Fatalf("claim = %+v, %v, %v", claimed, ok, err)
		}
		if _, ok, _ := store.ClaimByID(ctx, n.ID, lock); ok {
			t.Error("claimed the same notification twice (duplicate message)")
		}

		// A retry puts it back to wait: the old message is stale, and it is
		// published again only once due.
		if err := store.MarkRetry(ctx, claimed, time.Now().Add(time.Hour), Attempt{Error: "503"}); err != nil {
			t.Fatal(err)
		}
		if _, ok, _ := store.ClaimByID(ctx, n.ID, lock); ok {
			t.Error("a stale message claimed a notification waiting for its retry")
		}
		if got := publishAll(t); len(got) != 0 {
			t.Errorf("published a notification before its retry was due")
		}
		if _, err := pool.Exec(ctx, `UPDATE notifications SET next_attempt_at = now() - interval '1 second' WHERE id = $1`, n.ID); err != nil {
			t.Fatal(err)
		}
		if got := publishAll(t); len(got) != 1 || got[0].ID != n.ID {
			t.Errorf("retry due: published %v, want the notification again", got)
		}
	})

	// The relay publishes before it commits, so a consumer can claim while
	// the relay still holds the row. Found by the benchmark: the claim used
	// to skip the row, and the message was lost.
	t.Run("a claim during the relay's transaction waits and succeeds", func(t *testing.T) {
		reset(t)
		n := create(t, PriorityLow, past)
		type claimResult struct {
			ok  bool
			err error
		}
		done := make(chan claimResult, 1)
		_, err := store.PublishDue(ctx, 100, func([]DueRef) error {
			go func() {
				_, ok, err := store.ClaimByID(ctx, n.ID, lock)
				done <- claimResult{ok, err}
			}()
			time.Sleep(200 * time.Millisecond) // the consumer runs before the relay commits
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if r := <-done; r.err != nil || !r.ok {
			t.Fatalf("claim during the relay's transaction: ok=%v err=%v, want claimed", r.ok, r.err)
		}
	})

	t.Run("a cancelled notification is skipped", func(t *testing.T) {
		reset(t)
		n := create(t, PriorityHigh, past)
		publishAll(t)
		if _, err := store.Cancel(ctx, n.ID); err != nil {
			t.Fatal(err)
		}
		if _, ok, _ := store.ClaimByID(ctx, n.ID, lock); ok {
			t.Error("claimed a cancelled notification")
		}
		if _, ok, _ := store.ClaimByID(ctx, uuid.New(), lock); ok {
			t.Error("claimed an unknown ID")
		}
	})
}
