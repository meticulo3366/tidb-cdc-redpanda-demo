#!/usr/bin/env bash
# Runs ON YOUR LAPTOP: benchmarks on the AWS deployment, in BYOC mode (the
# main path) or self-managed mode. The measurements run on the host
# (scripts/bench.sh) and come from the data: row timestamps and topic
# offsets. Results: docs/BENCHMARKS.md.
#
#   deploy/bench.sh snapshot              time the initial snapshot of the last make byoc-up
#   deploy/bench.sh cdc [TPS] [SECONDS] [CLIENTS]  sustained CDC at TPS (3000) for SECONDS (180)
#   deploy/bench.sh backfill              rewind apply-tidb to offset 0, time the re-apply into TiDB
#   deploy/bench.sh produce [RECORDS] [RATE]  raw Redpanda produce: RECORDS (1000000) x 1 KiB,
#                                         acks=all, at RATE records/s (default -1: unlimited)
#   deploy/bench.sh drill                 BYOC: restart every managed pipeline and TiDB under
#                                         load, then verify every row
#   deploy/bench.sh all                   snapshot, cdc, backfill, produce, then make verify
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KEY="${SSH_KEY:-$HOME/.ssh/tidb-cdc-demo}"
HOST=$(terraform -chdir="$ROOT/terraform" output -raw host_public_ip)
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "ubuntu@$HOST")
on_host() { "${SSH[@]}" "cd tidb-cdc-redpanda-demo && $*"; }
mode() { on_host "sed -n 's/^DEMO_MODE=//p' .env | tail -1"; }

backfill() {
  if [[ "$(mode)" == byoc ]]; then
    "$ROOT/deploy/byoc.sh" replay apply-tidb
  else
    on_host 'docker compose --profile pipelines stop apply-tidb >/dev/null 2>&1 && docker compose exec -T redpanda-0 rpk group seek apply-tidb --to start >/dev/null && docker compose --profile pipelines start apply-tidb >/dev/null 2>&1'
  fi
  on_host scripts/bench.sh drain apply-tidb
}

drill() {
  [[ "$(mode)" == byoc ]] || { echo "drill is for BYOC mode; self-managed: make chaos on the host" >&2; exit 1; }
  local secs=${DRILL_SECONDS:-240} start=$SECONDS
  echo "==> load at ${LOAD_TPS:-1000} TPS for $secs s; failures start after 30 s"
  on_host "LOAD_SECONDS=$secs LOAD_TPS=${LOAD_TPS:-1000} make load >/dev/null 2>&1"
  sleep 30
  "$ROOT/deploy/byoc.sh" restart apply-tidb
  "$ROOT/deploy/byoc.sh" restart cdc-aurora
  echo "==> restarting TiDB while changes are being applied"
  on_host 'docker compose restart tidb >/dev/null 2>&1'
  "$ROOT/deploy/byoc.sh" restart fanout-reporting
  "$ROOT/deploy/byoc.sh" restart msk-ingest
  local left=$(( secs + 10 - (SECONDS - start) )); (( left > 0 )) && sleep "$left"
  on_host 'make load-stop >/dev/null 2>&1; make verify'
}

case "${1:-}" in
  snapshot) on_host scripts/bench.sh snapshot ;;
  cdc) on_host scripts/bench.sh cdc "${2:-3000}" "${3:-180}" "${4:-16}" ;;
  backfill) backfill ;;
  produce) on_host scripts/bench.sh produce "${2:-1000000}" "${3:--1}" ;;
  drill) drill ;;
  all)
    on_host scripts/bench.sh snapshot
    on_host scripts/bench.sh cdc "${TPS:-3000}" "${DURATION:-180}"
    backfill
    on_host scripts/bench.sh produce "${RECORDS:-1000000}"
    on_host make verify ;;
  *) sed -n '2,15p' "$0"; exit 2 ;;
esac
