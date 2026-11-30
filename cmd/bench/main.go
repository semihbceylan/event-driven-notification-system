// Command bench measures the delivery pipeline end to end against a running
// stack, so the Postgres and Kafka queues can be compared on the same load.
//
//	bench -label postgres -out results/postgres.json   # run the scenarios
//	bench -compare results/postgres.json results/kafka.json
//
// Load goes through the public API (POST /v1/notifications/batch). Results
// are read from Postgres: latency is sent_at - created_at per notification,
// and database load is the transaction rate from pg_stat_database. Start
// the stack with high limits first (see scripts/bench.sh), or every
// backend just runs at the 100/s rate limit.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type result struct {
	Scenario      string  `json:"scenario"`
	Sent          int     `json:"sent"`
	Failed        int     `json:"failed"`
	DurationS     float64 `json:"duration_s"`    // first create to last send
	SendsPerS     float64 `json:"sends_per_s"`   // sent / duration
	P50Ms         float64 `json:"p50_ms"`        // created -> sent
	P95Ms         float64 `json:"p95_ms"`        //
	P99Ms         float64 `json:"p99_ms"`        //
	DBXactPerS    float64 `json:"db_xact_per_s"` // Postgres transactions per second during the scenario
	DBXactPerSend float64 `json:"db_xact_per_send"`
}

type report struct {
	Label   string   `json:"label"`
	Results []result `json:"results"`
}

func main() {
	api := flag.String("api", "http://localhost:8080", "API base URL")
	dbURL := flag.String("db", "postgres://notify:notify@localhost:5432/notify?sslmode=disable", "Postgres URL")
	label := flag.String("label", "run", "name of this run, e.g. postgres or kafka")
	out := flag.String("out", "", "write the results as JSON to this file")
	burst := flag.Int("burst", 10000, "notifications in the burst scenario")
	rates := flag.String("rates", "500,2000", "steady rates to test, per second")
	steadyFor := flag.Duration("steady-for", 20*time.Second, "how long each steady rate runs")
	compare := flag.Bool("compare", false, "print a comparison of the JSON result files given as arguments")
	flag.Parse()

	if *compare {
		if err := printComparison(flag.Args()); err != nil {
			log.Fatal(err)
		}
		return
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	b := &bench{api: *api, db: pool, http: &http.Client{Timeout: 60 * time.Second}}

	rep := report{Label: *label}
	run := func(r result, err error) {
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("%s %s: %+v", *label, r.Scenario, r)
		rep.Results = append(rep.Results, r)
	}

	// Idle first, on the fresh stack: after a burst, autovacuum and analyze
	// add their own transactions for a while.
	time.Sleep(10 * time.Second) // let consumer groups and pools settle
	run(b.idle(ctx, 15*time.Second))
	// Warm up connections, caches and plans; not measured.
	if _, err := b.burst(ctx, "warm-up", 1000); err != nil {
		log.Fatal(err)
	}
	run(b.burst(ctx, fmt.Sprintf("burst %d", *burst), *burst))
	for _, s := range strings.Split(*rates, ",") {
		var rate int
		if _, err := fmt.Sscan(strings.TrimSpace(s), &rate); err != nil || rate <= 0 {
			log.Fatalf("bad rate %q", s)
		}
		run(b.steady(ctx, rate, *steadyFor))
	}

	if *out != "" {
		data, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, data, 0o644); err != nil {
			log.Fatal(err)
		}
	}
}

type bench struct {
	api  string
	db   *pgxpool.Pool
	http *http.Client
}

// send creates n SMS notifications with mixed priorities in one batch and
// returns the batch ID.
func (b *bench) send(ctx context.Context, n int) (uuid.UUID, error) {
	prios := []string{"high", "normal", "low"}
	items := make([]map[string]string, n)
	for i := range items {
		items[i] = map[string]string{
			"recipient": fmt.Sprintf("+90555%07d", i),
			"channel":   "sms",
			"content":   "bench",
			"priority":  prios[i%3],
		}
	}
	body, _ := json.Marshal(map[string]any{"notifications": items})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, b.api+"/v1/notifications/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.http.Do(req)
	if err != nil {
		return uuid.Nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		msg, _ := io.ReadAll(resp.Body)
		return uuid.Nil, fmt.Errorf("batch: %s: %s", resp.Status, msg)
	}
	var out struct {
		BatchID uuid.UUID `json:"batch_id"`
	}
	return out.BatchID, json.NewDecoder(resp.Body).Decode(&out)
}

func (b *bench) xacts(ctx context.Context) (int64, error) {
	var n int64
	err := b.db.QueryRow(ctx, `SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()`).Scan(&n)
	return n, err
}

// wait blocks until no notification in the batches is pending or processing.
func (b *bench) wait(ctx context.Context, batches []uuid.UUID, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var open int
		if err := b.db.QueryRow(ctx, `SELECT count(*) FROM notifications
			WHERE batch_id = ANY($1) AND status IN ('pending', 'processing')`, batches).Scan(&open); err != nil {
			return err
		}
		if open == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d notifications still open after %s", open, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// measure fills in counts, duration and latency for the batches.
func (b *bench) measure(ctx context.Context, r *result, batches []uuid.UUID) error {
	return b.db.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'sent'),
		       count(*) FILTER (WHERE status = 'failed'),
		       COALESCE(extract(epoch FROM max(sent_at) - min(created_at)), 0),
		       COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM sent_at - created_at) * 1000), 0),
		       COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM sent_at - created_at) * 1000), 0),
		       COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM sent_at - created_at) * 1000), 0)
		FROM notifications WHERE batch_id = ANY($1)`, batches).
		Scan(&r.Sent, &r.Failed, &r.DurationS, &r.P50Ms, &r.P95Ms, &r.P99Ms)
}

func (b *bench) finish(ctx context.Context, r result, batches []uuid.UUID, xact0 int64, start time.Time) (result, error) {
	xact1, err := b.xacts(ctx)
	if err != nil {
		return r, err
	}
	if err := b.measure(ctx, &r, batches); err != nil {
		return r, err
	}
	if r.DurationS > 0 {
		r.SendsPerS = float64(r.Sent) / r.DurationS
	}
	elapsed := time.Since(start).Seconds()
	r.DBXactPerS = float64(xact1-xact0) / elapsed
	if r.Sent > 0 {
		r.DBXactPerSend = float64(xact1-xact0) / float64(r.Sent)
	}
	return r, nil
}

// burst creates n notifications as fast as the API accepts them, then
// waits for all of them to be delivered.
func (b *bench) burst(ctx context.Context, name string, n int) (result, error) {
	xact0, err := b.xacts(ctx)
	if err != nil {
		return result{}, err
	}
	start := time.Now()
	var batches []uuid.UUID
	for left := n; left > 0; left -= 1000 {
		id, err := b.send(ctx, min(left, 1000))
		if err != nil {
			return result{}, err
		}
		batches = append(batches, id)
	}
	if err := b.wait(ctx, batches, 10*time.Minute); err != nil {
		return result{}, err
	}
	return b.finish(ctx, result{Scenario: name}, batches, xact0, start)
}

// steady sends rate notifications per second (in batches every 100ms) for
// d, then waits for all of them to be delivered.
func (b *bench) steady(ctx context.Context, rate int, d time.Duration) (result, error) {
	xact0, err := b.xacts(ctx)
	if err != nil {
		return result{}, err
	}
	start := time.Now()
	per := max(1, rate/10)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var batches []uuid.UUID
	for time.Since(start) < d {
		id, err := b.send(ctx, per)
		if err != nil {
			return result{}, err
		}
		batches = append(batches, id)
		<-tick.C
	}
	if err := b.wait(ctx, batches, 10*time.Minute); err != nil {
		return result{}, err
	}
	return b.finish(ctx, result{Scenario: fmt.Sprintf("steady %d/s", rate)}, batches, xact0, start)
}

// idle measures the database load of an empty queue.
func (b *bench) idle(ctx context.Context, d time.Duration) (result, error) {
	xact0, err := b.xacts(ctx)
	if err != nil {
		return result{}, err
	}
	time.Sleep(d)
	xact1, err := b.xacts(ctx)
	if err != nil {
		return result{}, err
	}
	return result{Scenario: "idle", DurationS: d.Seconds(), DBXactPerS: float64(xact1-xact0) / d.Seconds()}, nil
}

func printComparison(files []string) error {
	if len(files) < 2 {
		return errors.New("compare needs at least two result files")
	}
	var reps []report
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		var r report
		if err := json.Unmarshal(data, &r); err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		reps = append(reps, r)
	}
	fmt.Println("| Scenario | Queue | Sent | Failed | Sends/s | p50 ms | p95 ms | p99 ms | DB xact/s | DB xact per send |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|")
	for i, base := range reps[0].Results {
		for _, rep := range reps {
			if i >= len(rep.Results) {
				continue
			}
			r := rep.Results[i]
			if r.Scenario == "idle" {
				fmt.Printf("| %s | %s | – | – | – | – | – | – | %.1f | – |\n", base.Scenario, rep.Label, r.DBXactPerS)
				continue
			}
			fmt.Printf("| %s | %s | %d | %d | %.0f | %.0f | %.0f | %.0f | %.0f | %.2f |\n",
				base.Scenario, rep.Label, r.Sent, r.Failed, r.SendsPerS, r.P50Ms, r.P95Ms, r.P99Ms, r.DBXactPerS, r.DBXactPerSend)
		}
	}
	return nil
}
