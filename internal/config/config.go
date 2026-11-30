// Package config loads service configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/semihbceylan/event-driven-notification-system/internal/provider"
)

type Config struct {
	HTTPAddr    string
	DatabaseURL string
	RedisAddr   string
	LogLevel    string

	// Providers are the delivery providers the operator allows, as
	// "name=url,name=url". The API can switch between them by name only.
	Providers       []provider.Target
	DefaultProvider string
	ProviderTimeout time.Duration

	// RateLimitPerSecond is the maximum number of messages sent per second
	// for each channel, shared across all worker replicas.
	RateLimitPerSecond int
	// MaxInFlightPerChannel caps how many sends one channel may have in
	// progress at once inside one worker process.
	MaxInFlightPerChannel int
	// PriorityWeights are the shares of high, normal and low priority on a
	// busy channel, e.g. 70,20,10. 100,0,0 is strict priority.
	PriorityWeights [3]int
	// MaxAttempts is how many times delivery is tried before a
	// notification is marked failed.
	MaxAttempts int

	PollInterval time.Duration
	// ListenNotify makes the worker LISTEN for notifications becoming due,
	// so it starts on them at once instead of at its next poll.
	ListenNotify   bool
	LockTimeout    time.Duration
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
	ReapInterval   time.Duration

	// Circuit breaker, per channel: after BreakerThreshold consecutive
	// temporary failures the channel pauses for BreakerCooldown, doubling
	// up to BreakerMaxCooldown while the provider stays down.
	BreakerThreshold   int
	BreakerCooldown    time.Duration
	BreakerMaxCooldown time.Duration

	// QueueBackend is "postgres" (the notifications table is the queue) or
	// "kafka" (a relay publishes due rows to Kafka; see internal/kafkaqueue).
	QueueBackend    string
	KafkaBrokers    []string
	KafkaPartitions int
	KafkaPrefetch   int
	RelayBatchSize  int
	RelayInterval   time.Duration

	// WorkerHTTPAddr is where the worker serves /healthz, /readyz and /metrics.
	WorkerHTTPAddr string

	// AllowedOrigins are extra browser origins (host patterns, e.g.
	// "localhost:5173") allowed to open the WebSocket. Comma-separated.
	AllowedOrigins []string
}

func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:        getEnv("HTTP_ADDR", ":8080"),
		DatabaseURL:     getEnv("DATABASE_URL", "postgres://notify:notify@localhost:5432/notify?sslmode=disable"),
		RedisAddr:       getEnv("REDIS_ADDR", "localhost:6379"),
		LogLevel:        getEnv("LOG_LEVEL", "info"),
		DefaultProvider: getEnv("DEFAULT_PROVIDER", "mock"),

		WorkerHTTPAddr: getEnv("WORKER_HTTP_ADDR", ":9091"),
	}
	for _, o := range strings.Split(getEnv("ALLOWED_ORIGINS", "localhost:5173,localhost:3000"), ",") {
		if o = strings.TrimSpace(o); o != "" {
			cfg.AllowedOrigins = append(cfg.AllowedOrigins, o)
		}
	}

	listen, perr := strconv.ParseBool(getEnv("LISTEN_NOTIFY", "true"))
	if perr != nil {
		return Config{}, fmt.Errorf("config: LISTEN_NOTIFY must be true or false, got %q", os.Getenv("LISTEN_NOTIFY"))
	}
	cfg.ListenNotify = listen

	cfg.QueueBackend = getEnv("QUEUE_BACKEND", "postgres")
	if cfg.QueueBackend != "postgres" && cfg.QueueBackend != "kafka" {
		return Config{}, fmt.Errorf("config: QUEUE_BACKEND must be postgres or kafka, got %q", cfg.QueueBackend)
	}
	for _, b := range strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ",") {
		if b = strings.TrimSpace(b); b != "" {
			cfg.KafkaBrokers = append(cfg.KafkaBrokers, b)
		}
	}

	var err error
	if cfg.Providers, err = provider.ParseTargets(getEnv("PROVIDERS", "mock=http://localhost:8090/send")); err != nil {
		return Config{}, fmt.Errorf("config: PROVIDERS: %w", err)
	}
	if !hasTarget(cfg.Providers, cfg.DefaultProvider) {
		return Config{}, fmt.Errorf("config: DEFAULT_PROVIDER %q is not in PROVIDERS", cfg.DefaultProvider)
	}
	if cfg.ProviderTimeout, err = getDuration("PROVIDER_TIMEOUT", 5*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitPerSecond, err = getInt("RATE_LIMIT_PER_SECOND", 100); err != nil {
		return Config{}, err
	}
	if cfg.MaxInFlightPerChannel, err = getInt("MAX_IN_FLIGHT_PER_CHANNEL", 200); err != nil {
		return Config{}, err
	}
	if cfg.PriorityWeights, err = ParsePriorityWeights(getEnv("PRIORITY_WEIGHTS", "70,20,10")); err != nil {
		return Config{}, err
	}
	if cfg.KafkaPartitions, err = getInt("KAFKA_PARTITIONS", 6); err != nil {
		return Config{}, err
	}
	if cfg.KafkaPrefetch, err = getInt("KAFKA_PREFETCH", 100); err != nil {
		return Config{}, err
	}
	if cfg.RelayBatchSize, err = getInt("RELAY_BATCH_SIZE", 500); err != nil {
		return Config{}, err
	}
	if cfg.MaxAttempts, err = getInt("MAX_ATTEMPTS", 5); err != nil {
		return Config{}, err
	}
	if cfg.BreakerThreshold, err = getInt("BREAKER_THRESHOLD", 5); err != nil {
		return Config{}, err
	}
	durations := []struct {
		key      string
		dst      *time.Duration
		fallback time.Duration
	}{
		{"POLL_INTERVAL", &cfg.PollInterval, 200 * time.Millisecond},
		{"LOCK_TIMEOUT", &cfg.LockTimeout, 2 * time.Minute},
		{"RETRY_BASE_DELAY", &cfg.RetryBaseDelay, 2 * time.Second},
		{"RETRY_MAX_DELAY", &cfg.RetryMaxDelay, 10 * time.Minute},
		{"REAP_INTERVAL", &cfg.ReapInterval, 30 * time.Second},
		{"BREAKER_COOLDOWN", &cfg.BreakerCooldown, 5 * time.Second},
		{"BREAKER_MAX_COOLDOWN", &cfg.BreakerMaxCooldown, time.Minute},
		{"RELAY_INTERVAL", &cfg.RelayInterval, 50 * time.Millisecond},
	}
	for _, d := range durations {
		if *d.dst, err = getDuration(d.key, d.fallback); err != nil {
			return Config{}, err
		}
	}
	if cfg.LockTimeout <= cfg.ProviderTimeout {
		return Config{}, fmt.Errorf("config: LOCK_TIMEOUT (%s) must be longer than PROVIDER_TIMEOUT (%s)", cfg.LockTimeout, cfg.ProviderTimeout)
	}
	return cfg, nil
}

func hasTarget(ts []provider.Target, name string) bool {
	for _, t := range ts {
		if t.Name == name {
			return true
		}
	}
	return false
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// ParsePriorityWeights parses "high,normal,low" shares such as "70,20,10".
// High must have a share, or a steady stream of normal and low messages
// could starve it; 0 for normal or low gives them no guaranteed share.
func ParsePriorityWeights(s string) ([3]int, error) {
	var w [3]int
	parts := strings.Split(s, ",")
	if len(parts) != 3 {
		return w, fmt.Errorf("config: PRIORITY_WEIGHTS must be three numbers, high,normal,low (e.g. 70,20,10), got %q", s)
	}
	for i, p := range parts {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || n < 0 {
			return w, fmt.Errorf("config: PRIORITY_WEIGHTS must be non-negative integers, got %q", s)
		}
		w[i] = n
	}
	if w[0] == 0 {
		return w, fmt.Errorf("config: PRIORITY_WEIGHTS must give high priority a share above 0, got %q", s)
	}
	return w, nil
}

func getInt(key string, fallback int) (int, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("config: %s must be a positive integer, got %q", key, v)
	}
	return n, nil
}

func getDuration(key string, fallback time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("config: %s must be a positive duration like 5s, got %q", key, v)
	}
	return d, nil
}
