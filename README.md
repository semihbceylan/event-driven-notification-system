# Event-Driven Notification System

[![CI](https://github.com/semihbceylan/event-driven-notification-system/actions/workflows/ci.yml/badge.svg)](https://github.com/semihbceylan/event-driven-notification-system/actions/workflows/ci.yml)

A Go service that accepts SMS, email and push notifications over an HTTP API, queues them, and
delivers them through an external provider. It covers:

- **Throughput:** per-channel rate limiting (100/s) shared across all workers, and priority queues.
- **Reliable delivery:** idempotency, retries with backoff, and a circuit breaker that rides out
  provider outages without losing messages.
- **Visibility:** status tracking, correlation IDs from request to provider, a metrics endpoint,
  and Prometheus.

## Contents

- [Quick start](#quick-start)
- [Dashboard](#dashboard)
- [API examples](#api-examples)
- [Architecture](#architecture)
- [Design decisions](#design-decisions)
- [Configuration](#configuration)
- [Testing](#testing)
- [Project layout](#project-layout)
- [Limitations and next steps](#limitations-and-next-steps)
- [How I used AI tools](#how-i-used-ai-tools)

## Quick start

Requirements: Docker. Go 1.27+ is only needed to run the tests outside Docker.

```bash
docker compose up --build
```

To run the queue on **Kafka** instead of Postgres: `make up-kafka` (see [Kafka queue](#kafka-queue)).

The assessment's **webhook.site** provider is one command away: `make webhook-url SELECT=1` (details
[below](#webhook-site)). Until then, messages go to a built-in mock so the stack works offline.

| URL | What |
|---|---|
| http://localhost:3000 | **Dashboard**: send notifications, watch them live, simulate an outage |
| http://localhost:8080/docs | **Swagger UI**: try every endpoint in the browser |
| http://localhost:8080/openapi.yaml | OpenAPI 3.1 spec |
| http://localhost:8080/v1/metrics | Delivery metrics (JSON) |
| http://localhost:16686 | **Jaeger**: distributed traces, from API request to every delivery attempt |
| http://localhost:9090 | Prometheus |
| http://localhost:9091/breakers | Worker: circuit breaker state per channel |
| http://localhost:8090/admin/config | Mock provider: inject failures |

<a id="webhook-site"></a>
By default the worker sends to a **built-in mock provider**, so everything works offline. To add
**webhook.site**, as in the assessment, as a second provider you can switch to:

**One command:** `make webhook-url` creates a fresh URL that answers like the assessment's provider,
saves it as `WEBHOOK_SITE_URL` in `.env`, restarts the API and worker, and prints the page to watch
requests on. `make webhook-url SELECT=1` also switches delivery to it. Run it again whenever a URL runs
out, which is free.

Or by hand:

1. Create a URL that answers `202` with the JSON body below, either on webhook.site ("Edit" → status 202,
   content type `application/json`) or with their API:
   ```bash
   curl -s -X POST https://webhook.site/token -H 'Content-Type: application/json' \
     -d '{"default_status":202,"default_content_type":"application/json","default_content":"{\"messageId\":\"6f1c2a3e-0000-4000-8000-000000000000\",\"status\":\"accepted\",\"timestamp\":\"2026-11-23T12:00:00Z\"}"}' \
     | jq -r '"https://webhook.site/" + .uuid'
   ```
2. `cp .env.example .env` and set `WEBHOOK_SITE_URL=https://webhook.site/<uuid>`.
3. `docker compose up -d`, then pick **webhook.site** in the dashboard's *Delivery provider* selector
   (or `curl -X PUT localhost:8080/v1/provider -d '{"name":"webhook.site"}'`). Requests show up at
   `https://webhook.site/#!/<uuid>`.

> **A free webhook.site URL accepts only 50 requests in total, retries included, and expires after
> 7 days.** After that it answers `429 Request limit exceeded`. The system handles this correctly
> (it retries, and the circuit breaker pauses the channel), but nothing gets through. Use webhook.site
> to show the real integration with a few messages, and switch back to the mock for bursts and load tests.
> When a URL runs out, `make webhook-url` gets a new one; creating URLs is free.

## Dashboard

A Vue 3 + TypeScript app (`web/`), served by nginx at http://localhost:3000:

- **Metrics per channel** (polled every 2s): queue (due, waiting, sending), sent, failed, delivery and
  attempt success rates, p95 provider and delivery latency, and circuit breaker state.
- **Live charts** for the last 3 minutes: sends per second per channel, with the rate limit drawn in, and the
  queue backlog, with periods where a circuit breaker was open shaded. A burst shows up as a flat line at
  the limit; an outage as a backlog that holds and then drains. They are cheap by design: sends per
  second are counted from the WebSocket events the feed already receives (O(1) per event, outside Vue's
  reactivity, redrawn once a second), the backlog reuses the same 2-second metrics poll as the cards, so
  the charts add no requests to the API, and all polling pauses while the tab is hidden. Plain SVG, no
  chart library.
- **Live feed** over WebSocket (`GET /v1/ws`): rows change from pending → processing → sent as the
  worker delivers them, with cancel and retry buttons.
- **Send form** with optional scheduling, and **Burst 100/1000** buttons that send a batch on the selected
  channel with mixed priorities, to show the priority shares and rate limiting.
- **`retrying` status** for a pending notification whose last attempt failed, so a temporary error is not
  mistaken for a failure.
- **Delivery provider selector**: shows which provider is actually receiving messages and switches
  between the configured ones (mock, webhook.site).
- **Simulate outage** (when the mock is active): switches the mock provider to 503s. The breaker opens, messages wait instead of
  failing, and they drain once you bring it back.

The worker and API publish every status change to Redis pub/sub, and each API replica forwards events to
its WebSocket clients. Events are best-effort; the dashboard reloads from the API after reconnecting.

For development: `cd web && npm install && npm run dev` (http://localhost:5173, proxying to the
compose stack).

## API examples

Full reference: [Swagger UI](http://localhost:8080/docs) or [`api/openapi.yaml`](api/openapi.yaml).

**Create a notification.** Repeat it with the same `Idempotency-Key` and you get the same
notification back (`200`); nothing is sent twice.

```bash
curl -s -X POST localhost:8080/v1/notifications \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-1234-shipped' \
  -H 'X-Correlation-ID: checkout-5678' \
  -d '{"recipient":"+905551234567","channel":"sms","content":"Your order has shipped!","priority":"high"}'
```
```json
{"id":"01a20918-8c4f-7e35-8592-30705854c105","channel":"sms","recipient":"+905551234567",
 "content":"Your order has shipped!","priority":"high","status":"pending","attempts":0,"max_attempts":5,
 "correlation_id":"checkout-5678","created_at":"2026-11-23T15:48:53.45Z", "...": "..."}
```

**Schedule one for later:** add `"scheduled_at":"2026-12-01T09:00:00Z"`.

**Invalid input** returns every problem at once:

```bash
curl -s -X POST localhost:8080/v1/notifications -H 'Content-Type: application/json' \
  -d '{"recipient":"abc","channel":"email","content":""}'
```
```json
{"error":{"code":"validation_failed","message":"request validation failed","details":[
  {"field":"recipient","message":"must be a valid email address"},
  {"field":"content","message":"is required"}]}}
```

**Batch of up to 1000:** all or nothing. Each item may have its own `idempotency_key`.

```bash
curl -s -X POST localhost:8080/v1/notifications/batch -H 'Content-Type: application/json' -d '{
  "notifications": [
    {"recipient":"+905551234567","channel":"sms","content":"Flash sale!","priority":"high"},
    {"recipient":"ali@example.com","channel":"email","content":"Flash sale!","idempotency_key":"sale-ali"},
    {"recipient":"device-token-abc","channel":"push","content":"Flash sale!","priority":"low"}
  ]}'
# → {"batch_id":"01a2...","total":3,"created":3,"replayed":0,"notifications":[...]}
```

**Status by ID or batch:**

```bash
curl -s localhost:8080/v1/notifications/<id>
curl -s localhost:8080/v1/batches/<batch_id> | jq '{total, status_counts}'
# → {"total":1000,"status_counts":{"sent":985,"pending":12,"failed":3}}
```

**List with filters and cursor pagination:**

```bash
curl -s 'localhost:8080/v1/notifications?status=failed&channel=sms&from=2026-11-23T00:00:00Z&limit=50'
# → {"data":[...],"next_cursor":"MTc2Mzkx..."}   pass it as &cursor=... for the next page
```

**Templates:** store content with `{{variable}}` placeholders once, then send by name.

```bash
curl -s -X PUT localhost:8080/v1/templates/order_shipped -H 'Content-Type: application/json' \
  -d '{"channel":"sms","content":"Merhaba {{name}}, siparişiniz {{order_id}} kargoya verildi!"}'
# → 201 {"name":"order_shipped","variables":["name","order_id"],...}

curl -s -X POST localhost:8080/v1/notifications -H 'Content-Type: application/json' \
  -d '{"recipient":"+905551234567","channel":"sms","template":"order_shipped","variables":{"name":"Ayşe","order_id":"TR-1234"}}'
# → {"content":"Merhaba Ayşe, siparişiniz TR-1234 kargoya verildi!","template":"order_shipped",...}
```

A missing variable is a validation error (`"variables": "missing values for: order_id"`). Templates also
work per item in batches; each template is loaded once per request.

**Cancel** (only while `pending`) **or retry** (only once `failed`):

```bash
curl -s -X POST localhost:8080/v1/notifications/<id>/cancel
curl -s -X POST localhost:8080/v1/notifications/<id>/retry
```

**Metrics:**

```bash
curl -s 'localhost:8080/v1/metrics?window=5m' | jq .channels.sms
```
```json
{"queue":{"due":0,"waiting":1,"processing":0},
 "sent":300,"failed":0,"success_rate":1,"attempts":328,"attempt_success_rate":0.9146,"sent_per_second_avg":1,
 "provider_latency_ms":{"p50":31,"p95":33,"p99":34},
 "delivery_latency_ms":{"p50":1398.25,"p95":3209.48,"p99":3682.35}}
```

## Architecture

```mermaid
flowchart LR
    C[Client] -->|REST| API
    subgraph Service
        API[API<br/>cmd/api]
        W[Worker<br/>cmd/worker<br/>dispatcher per channel]
    end
    API -->|insert / query| PG[(PostgreSQL<br/>notifications = queue<br/>delivery_attempts = audit)]
    W -->|claim with SKIP LOCKED<br/>record result| PG
    W -->|rate-limit slot<br/>atomic Lua script| R[(Redis)]
    W -->|POST to/channel/content| P[Provider<br/>webhook.site or mock]
    D[Dashboard<br/>web/, Vue] -->|REST + WebSocket| API
    W -.->|status events<br/>pub/sub| R
    R -.->|status events| API
    J[Jaeger] -.-|OTLP traces| API
    J -.-|OTLP traces| W
    PR[Prometheus] -.->|scrape /metrics| API
    PR -.->|scrape :9091/metrics| W
```

- **API** (`cmd/api`): validates and stores notifications, and serves status, listing, metrics and docs.
  It runs the database migrations on startup.
- **Worker** (`cmd/worker`): for each channel, a dispatcher loops **circuit breaker check → claim →
  rate-limit slot**, then hands the notification to a goroutine that **sends it and records the result**
  (see [Throughput](#throughput)). It also runs a reaper for crashed workers. Both API and worker are
  stateless and can run as many replicas as needed.
- **PostgreSQL** is the source of truth *and* the queue (see below). **Redis** holds the shared rate limiter.

Lifecycle of a notification:

```
pending ──claim──▶ processing ──2xx──────────────────────────▶ sent
 ▲  │                  │
 │  └─cancel─▶ cancelled├─ temporary error, attempts left ─────▶ pending (next_attempt_at = now + backoff)
 │                     ├─ permanent error, or no attempts left ─▶ failed ──retry endpoint──▶ pending
 └── reaper ◀──────────┘  lock expired (worker crashed)
```

## Design decisions

### PostgreSQL as the queue

The `notifications` table is both the record of every notification and the work queue. Workers claim
rows with `SELECT … FOR UPDATE SKIP LOCKED`, so many workers can pull from it at once without taking
the same row. This gives several features with little code:

- **Priority:** claims filter or order by `priority`, then oldest first, served by a partial index (see
  [Priority](#priority)).
- **Scheduled sends and retry backoff:** a row is only picked up when `next_attempt_at <= now()`.
- **Cancellation:** `UPDATE … WHERE status = 'pending'` is atomic, so cancel and claim cannot both win.
- **No dual-write problem:** saving a notification and enqueueing it are the same insert, so a crash
  can never leave a message saved but not queued (or the reverse).

The required throughput is well within what this handles: 100 msg/s × 3 channels is at most ~300
claims per second. For much higher volumes the queue can also run on Kafka, behind the same `Queue`
interface (below).

### Waking workers (LISTEN/NOTIFY)

An idle worker would otherwise find new work only at its next poll (`POLL_INTERVAL`, 200ms). Instead,
triggers on `notifications` send a Postgres `NOTIFY` whenever a row becomes due: on create, batch
create, manual retry, release and reaper requeue. The payload is the channel, and each worker keeps one
connection that `LISTEN`s and wakes only that channel's dispatcher (with Kafka, it wakes the relay).

- **Triggers, not API code**, so every path that makes a row due is covered and the API does not need
  to know about workers. `NOTIFY` is delivered at commit, so a woken worker always sees the row.
- **Polling stays as the fallback.** A `NOTIFY` sent while a worker is disconnected is lost, so after
  every (re)connect the worker wakes all channels once. Scheduled sends and retry backoff become due
  without a write, so they are still found by polling.
- **Cheap when busy:** Postgres folds identical notifications within a transaction (a batch of 1000 SMS
  sends one), and wakes that arrive while a dispatcher is busy fold into one extra claim.
- **Costs:** one extra connection per worker (and `LISTEN` does not work through a transaction-mode
  pooler such as PgBouncer), and `NOTIFY` serialises commits that send one. In the benchmark the burst
  drained ~10% slower on average with it on, within run-to-run noise. `LISTEN_NOTIFY=false` turns
  the wake-up off; the triggers stay, and a `NOTIFY` nobody listens to is dropped.

Result: at a steady 500/s the median latency fell from 131ms to 23ms at the same idle database load,
matching a 10ms poll without its 17× idle cost (see the benchmark below).

### Kafka queue

`QUEUE_BACKEND=kafka` (`make up-kafka`) moves the queue to Kafka. The worker code does not change:
`internal/kafkaqueue` implements the same `Queue` interface.

```
API ──insert──▶ Postgres ──relay (outbox)──▶ topic per channel and priority ──▶ lane ──claim by ID──▶ worker
```

- **Postgres stays the source of truth and the scheduler.** Kafka has no per-message delay, so scheduled
  sends and retry backoff stay in Postgres: a **relay** in the worker publishes a row only once it is due.
- **No dual write.** The table is its own outbox: the relay locks due rows, publishes them and sets
  `enqueued_at` in one transaction. A crash after publishing publishes them again, which is harmless.
- **Claim by ID.** A consumer claims each message's notification with a conditional update. A message
  that no longer applies is skipped and committed: the notification was cancelled, already claimed
  through a duplicate, or put back to wait for a retry (it is published again when due). Delivery stays
  at-least-once, with the same reaper and fencing as before.
- **One topic per channel and priority** (`notifications.sms.high`, …), each with its own consumer and
  in-memory lane. A backed-up low-priority lane never blocks high, and the worker's weighted turns choose
  which lane to claim from, exactly as with Postgres.
- **Offsets** are committed only for messages that were claimed or skipped. A message still in a lane
  when a worker stops or loses a partition is delivered again, and the claim sorts out whether it applies.
- **Consumer groups** split each topic's partitions (`KAFKA_PARTITIONS`, default 6) across worker replicas.

What it changes: the database no longer serves every claim of every worker (a claim is a lookup by
primary key instead of a queue scan), bursts are buffered in Kafka, and workers scale by partitions. What
it costs: another system to run, a relay hop (up to `RELAY_INTERVAL`, 50ms, plus Kafka latency), and
duplicate or stale messages that must be filtered. At the assessment's 300 sends/s, Postgres alone is
enough; Kafka is the path for much higher volumes, and it matches what Insider runs (Kafka and Kinesis).

### Benchmark: Postgres vs Kafka

`make bench` runs `cmd/bench` on a fresh stack for each variant, with the limits raised (5000/s per
channel, mock provider at 5ms) so the queue is measured, not the rate limit. Load goes through the API;
latency is `sent_at − created_at` per notification, read from Postgres.

Variants: Postgres polling only (200ms), polling every 10ms, the default (200ms poll, woken by
`NOTIFY`), and Kafka (relay woken by `NOTIFY`).

| Scenario | Measure | Poll 200ms | Poll 10ms | Postgres + NOTIFY | Kafka |
|---|---|---|---|---|---|
| Idle | DB transactions/s | 21 | **343** | 20 | 21 |
| Burst of 10,000 | sends/s | 2652 | 2462 | 2179 | 2727 |
| Steady 500/s | p50 / p99 | 131 / 264 ms | 25 / 49 ms | **23 / 55 ms** | 28 / 57 ms |
| Steady 2000/s | p50 / p99 | 92 / 2041 ms | 53 / 198 ms | 60 / 664 ms | 59 / 610 ms |

One run each on a laptop (Docker, 10 CPUs, 8 GB), one channel, one worker; nothing failed or was lost.
Tails (p99) vary a lot between runs: the 200ms poll's p99 at 2000/s was 423ms in an earlier run. Over
four burst runs, polling averaged ~2560 sends/s (2241–2843) and `NOTIFY` ~2300 (2179–2555).

- **Throughput is the same** (~2200–2800/s on one channel and one worker): the dispatcher claims one
  row at a time, and that, not the queue technology, is the limit (see Limitations).
- **Latency was mostly the poll interval.** Waking on `NOTIFY` removes it: Postgres gets a 10ms poll's
  latency at the 200ms poll's idle load.
- **With `NOTIFY`, Kafka has no latency edge** at these rates; both are woken the moment work arrives.
- **Kafka does not reduce database work per send here** (~2 transactions per send in every variant),
  because Postgres stays the source of truth: every message is still claimed and recorded there.

At the assessment's 300/s, Postgres alone is the right choice. Kafka pays off for burst buffering and
scaling workers by partitions, and when a team already runs it.

The benchmark also found a bug the tests had missed: a consumer could claim a message while the relay's
transaction was still open, skip the row, and lose the message (fixed; regression test in
`internal/notification/outbox_test.go`).

### Delivery and retries

| Provider result | Retry? | Why |
|---|---|---|
| 2xx | – | Sent. A 2xx with an unexpected body still counts as sent; retrying would send it twice. |
| 408, 429, 5xx, timeout, connection error | Yes | Temporary; the provider may recover. |
| Other 4xx | No | The request itself is wrong (bad number, rejected content). It would fail again. |

- **Backoff:** exponential with jitter. The delay doubles per attempt (2s, 4s, 8s … capped at 10 min) and
  a random point in its upper half is used, so messages that failed together do not all retry at the
  same moment. A `Retry-After` header from the provider wins if it asks for longer.
- **Attempts:** `MAX_ATTEMPTS` (default 5), then `failed`. `POST /v1/notifications/{id}/retry` re-queues
  a failed notification. Every try is stored in `delivery_attempts` with its status code, error and timing.
- **Crash safety:** a claim sets `locked_until`. If a worker dies mid-send, the reaper puts the row back
  after the lock expires. `attempts` doubles as a fencing token: a worker whose lock expired cannot
  overwrite the result of the worker that took over.
- **Delivery guarantee: at-least-once.** If a worker crashes after the provider accepted a message but
  before saving the result, the message is sent again. The notification ID goes out as an
  `Idempotency-Key` header so a provider that supports it can drop the duplicate.
- **Graceful shutdown:** on SIGTERM, dispatchers stop claiming, and in-flight sends finish and are recorded.

### Circuit breaker

Retries alone handle short glitches, but not outages. With 5 attempts and backoff starting at 2s, a
message uses up its attempts in about 30 seconds, so a one-minute provider outage would mark every
queued message as failed.

Each channel therefore has a circuit breaker (`internal/breaker`):

- **Open:** after 5 consecutive temporary failures, or immediately when the provider sends
  `Retry-After`. While open, the channel **stops claiming**, so queued messages keep all their attempts.
- **Half-open:** after a cooldown, exactly one probe is sent. Success closes the breaker; failure doubles
  the cooldown (5s → 10s → 20s … up to 1 min).
- **Not counted:** permanent 4xx errors. They mean the provider is up and rejected one message.
- **Sends already in progress** when the provider goes down still fail, and each uses one attempt (then
  retries normally). That is about rate × latency messages: ~3 with the mock, up to 200
  (`MAX_IN_FLIGHT_PER_CHANNEL`) if the provider hangs until the 5s timeout.

Measured with a simulated 60-second outage and 300 queued SMS: **13 provider calls** during the outage
(the probes) instead of ~1500. Then **all 300 were sent, none failed** (287 on the first try). The cost
is that sending resumes at the next probe rather than the instant the provider recovers, bounded by
`BREAKER_MAX_COOLDOWN`.

The breaker is per worker process. With several replicas, each one learns about an outage on its own,
which costs a few extra attempts but needs no coordination.

### Rate limiting

A sliding-window log in Redis (`internal/ratelimit`), shared by all worker replicas: at most 100 sends per
channel in **any** rolling second, not just per calendar second. A per-second counter would allow 100 at
0.99s and another 100 at 1.01s. The check is one Lua script, so it is atomic across workers, and it uses
Redis's clock, so workers need not agree on time.

Measured with 1000 SMS: the batch drained at ~100/s, and `redis-cli MONITOR` showed never more than 100
slots granted in any one-second span. Measured where requests leave the worker, a few more can appear in
a rolling second during bursts, because the delay between getting a slot and sending varies by a few
milliseconds. If a provider enforces its limit strictly, configure headroom, e.g. `RATE_LIMIT_PER_SECOND=90`.

If Redis is unreachable, workers stop sending, and return claimed notifications to the queue, rather
than sending without a limit.

### Throughput

The rate limiter should be the only thing that limits throughput. The first version did not achieve
that: each channel had 10 senders, and each one waited for its own provider call before claiming the
next notification. Throughput was therefore 10 ÷ provider latency. The mock answers in 30ms, so demos
reached 100/s, but a real provider would not:

| Provider latency | 10 senders (before) | Dispatcher (now) |
|---|---|---|
| 30ms (the mock) | 100/s | 100/s |
| 300ms | 35/s | 100/s |
| 1s | 10/s | 100/s |

Measured by `TestThroughputReachesRateLimit` (`internal/worker/dispatch_test.go`), which runs the real
worker loop against a provider with a fixed latency and a 100/s limiter.

Now each channel has one **dispatcher**: it checks the breaker, claims the next notification, waits for a
rate-limit slot, and starts the send in its own goroutine. Up to `MAX_IN_FLIGHT_PER_CHANNEL` (200) sends
can be in progress at once, so throughput is min(rate limit, 200 ÷ latency): the full 100/s up to a 2s
provider latency. The cap keeps a hanging provider from piling up goroutines; the provider timeout (5s)
and the circuit breaker cut off the rest.

Why one dispatcher rather than simply more senders:

- **Priority stays exact.** A notification is claimed only once its slot is next. With 100 senders,
  up to 100 claimed rows per channel would sit waiting for slots, and a high-priority message arriving
  in a burst would queue behind them.
- **Idle cost stays flat.** An idle dispatcher polls about 5 times a second per channel. 100 idle senders
  per channel would make ~1500 empty claim queries a second per worker process.
- **No tuning per provider.** The number of concurrent sends follows from the rate and the latency
  (100/s × 300ms ≈ 30) instead of being configured.

The breaker still sends exactly one probe when half-open: the dispatcher takes the probe, and the send
goroutine reports its result (tested in `TestDispatchSendsOneProbeWhileHalfOpen`).

### Priority

Priorities share a busy channel **by weight** instead of strictly: when high, normal and low all have
messages waiting, they get 70%, 20% and 10% of the sends (`PRIORITY_WEIGHTS`, default `70,20,10`).
Strict priority would let a steady stream of high-priority messages hold back low priority forever.

- **Unused share is never wasted.** A priority with nothing waiting gives its turns to the others, in
  priority order. If only high is queued it gets all 100/s; a flash sale with a newsletter backlog runs
  at 90/s high and 10/s low.
- **Turns are interleaved.** The dispatcher picks each claim's priority by smooth weighted round-robin
  (as nginx does for upstreams): `H H N H H L H H N H`, not seven highs and then a gap.
- **Cheap claims.** On high's turn the claim is the same strict query as before. On normal's or low's turn
  it first claims from that priority only, and falls back to the strict query if that priority has nothing
  due. That is one query on 7 turns in 10 and at most two otherwise, all index scans.
- `PRIORITY_WEIGHTS=100,0,0` restores strict priority. High must keep a share above 0, or normal and low
  traffic could starve it.

Why not **aging** (moving waiting messages up a level over time)? It needs a migration and periodic
updates over the whole backlog, and under sustained overload everything ages into high, so priority
stops meaning anything exactly when it matters. Weighted shares give every priority a guaranteed rate
(low gets at least 10/s at 100/s) and need no extra writes. They are also how separate per-priority
queues are consumed in a message broker, so the design carries over if the queue moves to one.

### Idempotency

- **Single create:** the `Idempotency-Key` header. **Batch:** an `idempotency_key` per item.
- **Enforcement:** a unique partial index plus `INSERT … ON CONFLICT DO NOTHING`. When two identical
  requests race, Postgres makes the second wait for the first, so exactly one row is created. A test
  fires 20 concurrent duplicates and checks this.
- **Same key, different content:** rejected with `409`. Silently returning the old notification would
  hide a client bug.

### Validation

| Channel | Recipient | Content limit |
|---|---|---|
| SMS | E.164 phone number (`+905551234567`) | 1600 characters (10 × 160-character segments) |
| Email | A bare address (no `Name <…>`), ≤254 characters | 20,000 characters |
| Push | A device token, ≤512 characters, no spaces | 1000 characters (APNs/FCM payloads are capped at 4 KB) |

Limits count characters, not bytes, so Turkish text is not penalised. Unknown JSON fields are rejected,
so a typo like `reciptient` fails loudly. Errors list every invalid field at once.

**Body size limits** are derived from these limits, so every valid request fits however the client encodes
its text. The worst case is JSON that escapes every character, as Python's `json` module does by default:
an emoji, one character to the limits above, becomes 12 bytes.

| Endpoint | Limit | Largest valid request |
|---|---|---|
| Single create, templates | 1 MB | ~0.25 MB: a 20,000-character email, fully escaped |
| Batch | 25 MB | ~21 MB: 1000 SMS at 1600 characters, fully escaped; 1000 maximum-length plain-text emails are ~19 MB |

Batches of long emails in escaped or non-Latin text can go over 25 MB; the `413` response says to split
them. A higher limit would let one request hold hundreds of megabytes of memory while it is parsed.

### Templates

- **Rendered when the notification is created,** and the rendered text is stored. Editing or deleting a
  template never changes a notification that is already queued, and the audit trail shows exactly what
  was sent. `template_name` records where it came from.
- **Plain `{{name}}` substitution rather than Go's `text/template`.** Templates are written by API clients,
  and `text/template` has loops and function calls, which are unnecessary here and a risk. Substituted
  values are not parsed again, so a variable containing `{{...}}` is inserted as literal text.
- **Errors surface early:** malformed placeholders and over-long content are rejected when the template is
  saved, and missing variables when a notification is created. The rendered text then goes through the
  channel's normal length checks.

### Provider selection

Deliveries go to one of the providers configured on the server (`PROVIDERS`, e.g. `mock` and
`webhook.site`). The active one is stored in Redis, so every worker replica follows a switch within a
second. Switching resets the circuit breakers, because the old provider's failures say nothing about
the new one.

**The API switches by name only and never accepts or returns a URL.** If anyone could set a URL, one
request would redirect every notification (phone numbers, emails, message content) to a server of
their choosing, and a webhook.site URL is itself a secret, since anyone who has it can read what is
sent there. In production this endpoint would also be admin-only.

### Database design

- **UUIDv7 primary keys:** they start with a timestamp, so inserts append to the end of the index
  instead of landing at random places in it.
- **Partial indexes** for every hot query, so they only cover the rows that matter: the claim query
  (`WHERE status='pending'`), stuck-job recovery, the metrics windows and idempotency keys. Finished
  rows, which is most of the table over time, stay out of them.
- **Keyset pagination** on `(created_at, id)` instead of `OFFSET`: page 1000 is as fast as page 1, and
  rows are not skipped or repeated when new ones arrive between requests.
- **Versioned migrations** (`migrations/`, goose), embedded in the binary and applied on startup.
  Applied migrations are never edited; changes come as new ones (e.g. `00002` added
  `delivery_attempts.started_at`).

### Observability

- **Structured JSON logs** (`log/slog`) with a **correlation ID**. It is taken from `X-Correlation-ID` or
  generated, returned in the response, stored on the notification, logged by the worker on every attempt,
  and sent to the provider. One ID traces a message end to end:
  ```bash
  curl -s localhost:8080/v1/notifications -H 'Content-Type: application/json' -H 'X-Correlation-ID: demo-42' \
    -d '{"recipient":"+905551234567","channel":"sms","content":"Hello"}' > /dev/null
  docker compose logs api worker | grep demo-42
  # api-1     {"level":"INFO","msg":"http request","correlation_id":"demo-42","route":"POST /v1/notifications","status":201,...}
  # worker-1  {"level":"INFO","msg":"notification sent","correlation_id":"demo-42","attempt":1,"provider_message_id":"...",...}
  ```
  Requests log at info, client errors at warn and server errors at error. Successful polling (health
  checks, Prometheus, the dashboard's metrics) logs at debug, so it does not bury real traffic;
  `LOG_LEVEL=debug` shows it.
- **`GET /v1/metrics`:** queue depth (due, waiting, processing), sent and failed counts, success rates,
  and provider and delivery latency percentiles per channel. It is computed in Postgres, so it is
  correct with any number of workers.
- **Prometheus** (`:8080/metrics`, `:9091/metrics`): `http_requests_total` (labelled by route pattern,
  never raw paths, to bound cardinality), `notifications_queue_depth`, `notifications_processed_total`,
  `provider_request_duration_seconds`, `notification_delivery_latency_seconds`, `rate_limit_wait_seconds`
  and `circuit_breaker_state`.
- **Distributed tracing** (OpenTelemetry → Jaeger). The API and the worker never call each other, and a
  message may be sent minutes later or retried several times. So the API stores the request's W3C
  `traceparent` on the notification row, and the worker continues that trace for every delivery attempt.
  One trace then shows the API request and its SQL, then each attempt with its rate-limit check, provider
  call (which also receives a `traceparent` header) and database update, with retries in between.
  Measured: a batch sent while the provider failed half its requests produced one trace of 106 spans
  over 18.6s, covering 7 attempts (3 sent, 4 retries).
  - **Sampling:** only incoming API requests start traces. Idle queue polls, the reaper and Prometheus
    scrapes would otherwise flood Jaeger, so the worker only continues existing traces. Health checks,
    `/metrics` and the WebSocket are not traced.
  - **Off by default** outside docker compose: tracing turns on when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
  - **Logs:** each log line carries `trace_id` next to `correlation_id`.
- **Health:** `/healthz` (process up) and `/readyz` (Postgres and Redis reachable) on both the API and
  the worker. An open circuit breaker does not make the worker unready: it is waiting on purpose, and
  restarting it would not help.

## Configuration

All settings are environment variables; docker compose passes the main ones through.

| Variable | Default | Meaning |
|---|---|---|
| `PROVIDERS` | `mock=…` (compose: mock + webhook.site) | Selectable providers, `name=url,name=url`; empty URLs are skipped |
| `DEFAULT_PROVIDER` | `mock` | Provider used until one is selected |
| `WEBHOOK_SITE_URL` | unset | Compose only: adds your webhook.site URL to `PROVIDERS` |
| `PROVIDER_TIMEOUT` | `5s` | Per provider request |
| `RATE_LIMIT_PER_SECOND` | `100` | Per channel, across all workers |
| `MAX_IN_FLIGHT_PER_CHANNEL` | `200` | Most sends one channel may have in progress at once, per worker process |
| `PRIORITY_WEIGHTS` | `70,20,10` | Shares of high, normal and low on a busy channel; `100,0,0` is strict priority |
| `MAX_ATTEMPTS` | `5` | Delivery attempts before `failed` |
| `RETRY_BASE_DELAY` / `RETRY_MAX_DELAY` | `2s` / `10m` | Backoff range |
| `BREAKER_THRESHOLD` | `5` | Consecutive temporary failures that open the breaker |
| `BREAKER_COOLDOWN` / `BREAKER_MAX_COOLDOWN` | `5s` / `1m` | First and maximum open period |
| `LOCK_TIMEOUT` | `2m` | How long a claim is reserved before the reaper may requeue it |
| `POLL_INTERVAL` | `200ms` | Idle sender sleep when the queue is empty and no `NOTIFY` arrives |
| `LISTEN_NOTIFY` | `true` | Wake idle workers on Postgres `NOTIFY` instead of waiting for the poll |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (compose: Jaeger) | Where to send traces; tracing is off when unset |
| `QUEUE_BACKEND` | `postgres` | `postgres` or `kafka` |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated, Kafka queue only |
| `KAFKA_PARTITIONS` | `6` | Partitions per topic, when the topic is created |
| `KAFKA_PREFETCH` | `100` | Messages each lane holds ahead of claims |
| `RELAY_BATCH_SIZE` / `RELAY_INTERVAL` | `500` / `50ms` | Relay: rows per publish, wait when nothing is due |

## Testing

```bash
make test   # go test -race ./... (integration tests start Postgres and Redis with testcontainers;
            # they need Docker and are skipped locally if it is not running)
cd web && npm test   # dashboard unit tests (vitest)
make smoke           # end-to-end checks against the running stack (scripts/smoke.sh)
```

**CI** (GitHub Actions, `.github/workflows/ci.yml`) runs on every push and pull request:
gofmt, `go vet` and golangci-lint; Go tests with the race detector, including the testcontainers
integration tests; dashboard tests and type-checked build; then the whole stack, once with the Postgres
queue and once with the Kafka queue, with `docker compose up` and `scripts/smoke.sh`, which checks delivery, idempotency, validation, and that a
simulated provider outage pauses delivery without failing any message.

| Layer | What is covered |
|---|---|
| Unit | Validation rules, backoff, circuit breaker states, provider error classification, worker decisions (sent/retry/fail, breaker stops claims, shutdown releases work), dispatcher (rate limit reached at any provider latency, in-flight cap, shutdown waits for sends, one probe while half-open), weighted priority shares (70/20/10 split, unused share passed on, strict with `100,0,0`), HTTP handlers |
| Integration (real Postgres and Redis) | Idempotency under 20 concurrent duplicates; 10 workers never claim the same row; priority order; single-priority claims; fencing against stale workers; reaper; pagination and filters; metrics queries; limiter never exceeds its limit across 8 concurrent callers |
| Contract | Every route is in `openapi.yaml` and vice versa; every `$ref` resolves |
| WebSocket | Real connection through the middleware: events are delivered, filtered by batch, and clients are cleaned up on disconnect; slow clients are dropped |
| Dashboard | Merging live events: out-of-order events are ignored, errors are kept while retrying and cleared once sent |

**Try the failure handling yourself** with the stack running and the **mock** provider selected (the default):

```bash
# 1. Take the provider down: every request gets 503
curl -X PUT localhost:8090/admin/config -d '{"failure_rate":1,"failure_status":503}'

# 2. Queue a burst
jq -nc '{notifications:[range(300)|{recipient:"+90555\(1000000+.)",channel:"sms",content:"Sale \(.)"}]}' \
  | curl -s -X POST localhost:8080/v1/notifications/batch -H 'Content-Type: application/json' -d @- | jq -r .batch_id

# 3. Watch: the breaker opens and the batch waits as pending, with nothing failed
curl -s localhost:9091/breakers; curl -s localhost:8080/v1/batches/<batch_id> | jq .status_counts

# 4. Bring it back: everything is delivered
curl -X PUT localhost:8090/admin/config -d '{"failure_rate":0}'
```

`{"failure_rate":1,"failure_status":429,"retry_after":30}` simulates rate limiting by the provider.

## Project layout

```
api/                 OpenAPI spec (embedded and served at /openapi.yaml)
cmd/api              HTTP API
cmd/worker           Delivery worker
cmd/mockprovider     Offline stand-in for webhook.site with failure injection
internal/notification  Domain model, validation, Postgres store, queue and stats queries
internal/worker      Sender loop, retry decisions, backoff
internal/breaker     Circuit breaker
internal/ratelimit   Redis sliding-window limiter
internal/provider    Provider HTTP client and error classification
internal/httpapi     Handlers, middleware, routing, docs
internal/metrics     Prometheus metrics
internal/logging     slog setup, correlation ID context
internal/events      Status events: Redis pub/sub and WebSocket fan-out
internal/tracing     OpenTelemetry setup, sampling, trace context propagation through the database
internal/kafkaqueue  Kafka queue: relay (outbox), per-priority consumers, claim by ID
web/                 Vue dashboard (Vite, TypeScript, nginx)
migrations/          Versioned SQL migrations (goose)
deploy/prometheus/   Prometheus scrape config
```

## Limitations and next steps

- **At-least-once delivery:** a crash at the wrong moment can send a duplicate (see above).
- **Circuit breakers are per process**, not shared through Redis.
- **Scheduled sends and retries are found by polling** (200 ms). `NOTIFY` only covers writes that make
  a row due at once; sleeping until the next `next_attempt_at` would cover the rest.
- **One claim per query.** A dispatcher claims one row at a time (a few ms each), which is plenty for
  100/s but would cap a much higher rate limit at a few hundred per second per process. Claiming in
  batches (`LIMIT n`) would lift that.
- **No authentication or multi-tenancy**: out of scope for the assessment. In production I would add API
  keys per client and scope idempotency keys per client.
- **One provider URL for all channels.** Real systems would have a provider per channel, possibly
  with failover.
- **Old notifications are never archived.** At millions per day, partitioning `notifications` by month
  would keep the hot table small.

## How I used AI tools

I built this project with Claude Code; the Claude Chrome extension was the only other AI tool. I read
the brief, then left the design and implementation to the assistant: the stack (Go, Postgres as the
queue, Redis for rate limiting and events), the retry policy and the code itself. My part was to make
it prove its work and to use the result myself. At every major step I asked it to test what it had
built and to tell me how it could be improved, and I tested the API endpoints and the dashboard by hand.

That loop caught real problems:

- **Rate limiter.** Asked to test the 100 msg/s limit end to end, the assistant measured up to 109 sends
  in a rolling second. Its first explanation ("a measurement artifact") was wrong. Measuring at the
  source, by capturing Redis's grant log with `MONITOR`, showed a real bug: timestamps rounded to
  milliseconds. After the fix the same capture showed the limiter never grants more than 100 per second.
  The small excess that remains comes from the delay between getting a slot and sending. It is now
  documented instead of hidden.
- **Provider outages.** When I asked whether the project "does its job correctly", the review found
  that an outage longer than about 30 seconds would use up every queued message's retries and fail it.
  That led to the per-channel circuit breaker. A simulated 60-second outage went from 300 failed
  messages to 0.
- **Using it with webhook.site.** Pointing the system at webhook.site, I noticed the dashboard still said
  "mock provider", and a burst of 100 messages hit webhook.site's free limit of 50 requests and returned
  429s. I suggested a provider selector in the dashboard. That became `PROVIDERS` / `GET|PUT /v1/provider`
  (it shows names only, because a webhook.site URL lets anyone read the messages) and
  `make webhook-url` to get a fresh free URL.
- **Dashboard behaviour.** I picked SMS and still saw emails failing in the live feed: the load-test
  burst mixed channels. Bursts now use the selected channel, and messages waiting for a retry show as
  "retrying" instead of looking failed.
- **Checking the UI in a real browser.** I had the assistant use the Chrome extension to go through the
  dashboard and the Jaeger traces itself. During an outage demo it found that messages delivered after a
  retry still showed their old error in the live feed. That was fixed, with tests on both the worker and
  the dashboard.
- **Specs and tests.** A test that compares the router to `openapi.yaml` caught a YAML syntax error in the
  generated spec. Tests with a tight tolerance replaced loose ones that would have hidden the limiter bug.

What I'd do differently: the infrastructure choices were the assistant's, made from the brief. I haven't
compared them with alternatives yet, such as a dedicated message broker in place of the Postgres queue.
That is the next thing I want to check.
