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
# Variants: the Postgres queue polling only (200ms, no LISTEN/NOTIFY), the
# same with a 10ms poll, the default (200ms poll, woken by NOTIFY), and the
# Kafka queue (its relay woken by NOTIFY).
variants=${VARIANTS:-postgres-poll postgres-10ms postgres kafka}
for variant in $variants; do
  files="-f docker-compose.yml"
  listen=true
  case $variant in
    postgres-poll) poll=200ms; listen=false ;;
    postgres-10ms) poll=10ms; listen=false ;;
    postgres)      poll=200ms ;;
    kafka)         poll=10ms; files="$all" ;;
  esac
  echo "== $variant: fresh stack"
  docker compose $all down -v --remove-orphans >/dev/null 2>&1 || true
  # Only what the pipeline needs; the dashboard, Jaeger and Prometheus would add noise.
  POLL_INTERVAL=$poll LISTEN_NOTIFY=$listen docker compose $files up -d --build --wait postgres redis mockprovider api worker >/dev/null
  go run ./cmd/bench -label "$variant" -out "results/$variant.json" "$@"
done
docker compose $all down -v --remove-orphans >/dev/null 2>&1 || true

go run ./cmd/bench -compare $(for v in $variants; do echo "results/$v.json"; done) | tee results/comparison.md
