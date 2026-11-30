// Command worker claims pending notifications from the queue and delivers
// them through the external provider. It also serves /healthz, /readyz and
// /metrics on WORKER_HTTP_ADDR.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"

	"github.com/semihbceylan/event-driven-notification-system/internal/breaker"
	"github.com/semihbceylan/event-driven-notification-system/internal/config"
	"github.com/semihbceylan/event-driven-notification-system/internal/database"
	"github.com/semihbceylan/event-driven-notification-system/internal/events"
	"github.com/semihbceylan/event-driven-notification-system/internal/httpapi"
	"github.com/semihbceylan/event-driven-notification-system/internal/kafkaqueue"
	"github.com/semihbceylan/event-driven-notification-system/internal/logging"
	"github.com/semihbceylan/event-driven-notification-system/internal/metrics"
	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
	"github.com/semihbceylan/event-driven-notification-system/internal/provider"
	"github.com/semihbceylan/event-driven-notification-system/internal/ratelimit"
	"github.com/semihbceylan/event-driven-notification-system/internal/tracing"
	"github.com/semihbceylan/event-driven-notification-system/internal/worker"
)

func main() {
	logger := logging.New("worker", os.Getenv("LOG_LEVEL"))
	slog.SetDefault(logger)
	if err := run(logger); err != nil {
		logger.Error("worker stopped with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	shutdownTracing, err := tracing.Setup(ctx, "worker", tracing.NoRoots, logger)
	if err != nil {
		return err
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(flushCtx) // send spans still buffered
	}()

	pool, err := database.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()
	if err := redisotel.InstrumentTracing(rdb); err != nil {
		return err
	}
	if err := rdb.Ping(ctx).Err(); err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	// Deliveries go through whichever configured provider is selected
	// (dashboard or PUT /v1/provider); checked every second.
	providers, err := provider.NewSwitch(cfg.Providers, cfg.DefaultProvider, cfg.ProviderTimeout, provider.RedisSelection{RDB: rdb}, logger)
	if err != nil {
		return err
	}

	// The queue is either the notifications table itself, or Kafka, fed from
	// that table by a relay (see internal/kafkaqueue).
	store := notification.NewStore(pool)
	var queue worker.Queue = store
	var kq *kafkaqueue.Queue
	var relay *kafkaqueue.Relay
	if cfg.QueueBackend == "kafka" {
		kq, err = kafkaqueue.New(ctx, kafkaqueue.Config{
			Brokers:    cfg.KafkaBrokers,
			Channels:   notification.Channels,
			Partitions: int32(min(cfg.KafkaPartitions, 1000)),
			Prefetch:   cfg.KafkaPrefetch,
		}, store, logger)
		if err != nil {
			return err
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kq.Close(closeCtx)
		}()
		queue = kq
		relay = kafkaqueue.NewRelay(store, kq.Producer(), cfg.RelayBatchSize, cfg.RelayInterval, logger)
		go relay.Run(ctx)
	}

	w := worker.New(
		worker.Config{
			Channels:        notification.Channels,
			MaxInFlight:     cfg.MaxInFlightPerChannel,
			PriorityWeights: cfg.PriorityWeights,
			PollInterval:    cfg.PollInterval,
			LockTimeout:     cfg.LockTimeout,
			RetryBaseDelay:  cfg.RetryBaseDelay,
			RetryMaxDelay:   cfg.RetryMaxDelay,
			ReapInterval:    cfg.ReapInterval,
			Breaker: breaker.Config{
				Threshold:   cfg.BreakerThreshold,
				Cooldown:    cfg.BreakerCooldown,
				MaxCooldown: cfg.BreakerMaxCooldown,
			},
		},
		queue,
		providers,
		ratelimit.New(rdb, cfg.RateLimitPerSecond, time.Second),
		metrics.NewWorker(reg),
		logger,
	)

	// Wake on NOTIFY instead of waiting for the next poll. With Kafka, the
	// relay is what waits on the database, so it is the one woken.
	if cfg.ListenNotify {
		wake := w.Wake
		if relay != nil {
			wake = func(notification.Channel) { relay.Wake() }
		}
		go notification.Listen(ctx, pool.Config().ConnConfig, wake, logger)
	}

	w.SetEventPublisher(events.NewPublisher(rdb, logger))
	providers.OnChange(func(_, _ string) { w.ResetBreakers() })
	go providers.Run(ctx, time.Second)

	// Health and metrics. An open circuit breaker does not make the worker
	// unhealthy: it is doing its job by waiting, and restarting it would not
	// help. Its state is shown for information.
	health := httpapi.HealthHandler{Deps: map[string]httpapi.Pinger{
		"postgres": pool,
		"redis":    httpapi.PingFunc(func(ctx context.Context) error { return rdb.Ping(ctx).Err() }),
	}}
	if kq != nil {
		health.Deps["kafka"] = kq
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	mux.HandleFunc("GET /breakers", func(rw http.ResponseWriter, _ *http.Request) {
		httpapi.WriteJSON(rw, http.StatusOK, w.BreakerStates())
	})
	mux.HandleFunc("GET /provider", func(rw http.ResponseWriter, _ *http.Request) {
		httpapi.WriteJSON(rw, http.StatusOK, map[string]string{"active": providers.ActiveName()})
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: cfg.WorkerHTTPAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("worker http server stopped", "error", err)
		}
	}()

	logger.Info("worker started",
		"max_in_flight_per_channel", cfg.MaxInFlightPerChannel,
		"priority_weights", cfg.PriorityWeights,
		"queue_backend", cfg.QueueBackend,
		"listen_notify", cfg.ListenNotify,
		"rate_limit_per_second", cfg.RateLimitPerSecond,
		"provider", providers.ActiveName(),
		"http_addr", cfg.WorkerHTTPAddr,
	)
	w.Run(ctx) // returns after SIGTERM once in-flight sends finish

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	logger.Info("worker stopped")
	return nil
}
