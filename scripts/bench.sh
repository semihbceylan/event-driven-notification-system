#!/usr/bin/env bash
# Benchmarks the Postgres and the Kafka queue on the same load (make bench).
# Each backend starts from an empty database with high limits, so the queue
# is what is measured, not the 100/s rate limit or the mock's latency.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results

export RATE_LIMIT_PER_SECOND=${RATE_LIMIT_PER_SECOND:-5000}
export MOCK_LATENCY=${MOCK_LATENCY:-5ms}
export MOCK_FAILURE_RATE=0
export LOG_LEVEL=warn               # one log line per send would dominate at these rates
export OTEL_EXPORTER_OTLP_ENDPOINT= # tracing off

all="-f docker-compose.yml -f docker-compose.kafka.yml"
trap 'docker compose $all down -v --remove-orphans >/dev/null 2>&1 || true' EXIT
# Variants: the Postgres queue with its default 200ms idle poll, the same
# with a 10ms poll (Kafka's setting, for a like-for-like latency comparison),
# and the Kafka queue.
for variant in ${VARIANTS:-postgres postgres-10ms kafka}; do
  files="-f docker-compose.yml"
  case $variant in
    postgres)      poll=200ms ;;
    postgres-10ms) poll=10ms ;;
    kafka)         poll=10ms; files="$all" ;;
  esac
  echo "== $variant: fresh stack"
  docker compose $all down -v --remove-orphans >/dev/null 2>&1 || true
  # Only what the pipeline needs; the dashboard, Jaeger and Prometheus would add noise.
  POLL_INTERVAL=$poll docker compose $files up -d --build --wait postgres redis mockprovider api worker >/dev/null
  go run ./cmd/bench -label "$variant" -out "results/$variant.json" "$@"
done
docker compose $all down -v --remove-orphans >/dev/null 2>&1 || true

go run ./cmd/bench -compare results/postgres.json results/postgres-10ms.json results/kafka.json | tee results/comparison.md
