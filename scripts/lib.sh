#!/usr/bin/env bash
# Shared helpers for the demo scripts.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# Load .env without overriding variables already set in the environment,
# so `LOAD_TPS=3000 make load` beats a value in .env.
if [[ -f .env ]]; then
  while IFS='=' read -r k v; do
    [[ -n "${!k+x}" ]] && continue
    v="${v#\"}"; v="${v%\"}"; v="${v#\'}"; v="${v%\'}"
    export "$k=$v"
  done < <(grep -E '^[A-Za-z_][A-Za-z0-9_]*=' .env)
fi

if [[ -t 1 ]]; then B=$'\e[1m'; R=$'\e[31m'; G=$'\e[32m'; Y=$'\e[33m'; C=$'\e[36m'; X=$'\e[0m'; else B='' R='' G='' Y='' C='' X=''; fi
log()  { printf '%s==>%s %s\n' "$C" "$X" "$*"; }
ok()   { printf '  %sok%s %s\n' "$G" "$X" "$*"; }
warn() { printf '  %swarn%s %s\n' "$Y" "$X" "$*" >&2; }
die()  { printf '%serror:%s %s\n' "$R" "$X" "$*" >&2; exit 1; }

# DEMO_MODE (from .env) says where this stack runs and where its pipelines run:
#   local  laptop; Aurora and MSK are containers (local/up.sh writes .env)
#   aws    EC2 host; real Aurora and MSK, Redpanda and pipelines on this host
#          (deploy/push.sh writes .env)
#   byoc   EC2 host; real Aurora and MSK, Redpanda and the pipelines on a
#          Redpanda BYOC cluster (deploy/byoc.sh adds .env.byoc)
DEMO_MODE="${DEMO_MODE:-}"
# require_mode <mode...>: stop unless this checkout is in one of the modes.
require_mode() {
  local m
  for m in "$@"; do [[ "$DEMO_MODE" == "$m" ]] && return 0; done
  case "$DEMO_MODE" in
    "") die "no DEMO_MODE in .env: run local/up.sh on a laptop, or deploy/push.sh from your laptop for AWS (docs/DEPLOY.md)" ;;
    byoc) die "this runs where the pipelines run in Docker (modes: $*); on Redpanda BYOC use deploy/byoc.sh from your laptop (docs/DEMO.md)" ;;
    *) die "not available in DEMO_MODE=$DEMO_MODE (modes: $*)" ;;
  esac
}

dc()    { docker compose "$@"; }
tools() { docker compose --profile tools run --rm -T tools "$@"; }
# tidb_sql [mysql args...] < statements
tidb_sql() { docker run --rm -i --network tidbcdc_default mysql:8.4 mysql -h tidb -P 4000 -u root "$@"; }
aurora_sql() {
  if [[ "$DEMO_MODE" == local ]]; then
    docker compose exec -T aurora psql -U ledger_admin -d ledger "$@"
  else
    PGPASSWORD="$AURORA_PASSWORD" psql "host=$AURORA_HOST user=ledger_admin dbname=ledger sslmode=require" "$@"
  fi
}
reporting_sql() { docker compose exec -T reporting psql -U analytics_admin -d analytics "$@"; }

# TiCDC changefeed checkpoint, in ms since the epoch (a TSO's physical part).
CHANGEFEED_ID=ledger-to-redpanda
cdc_cli() { docker compose exec -T ticdc /cdc cli changefeed "$@" --server=http://127.0.0.1:8300 --changefeed-id="$CHANGEFEED_ID"; }
changefeed_checkpoint_ms() {
  local tso
  tso=$(cdc_cli query 2>/dev/null | grep -m1 '"checkpoint_tso"' | tr -dc '0-9')
  [[ -n "$tso" ]] && echo $(( tso >> 18 ))
}

# changefeed_catch_up <timeout-seconds>: wait until the changefeed has emitted
# every TiDB change committed before the call. TiCDC applies DDL one statement
# at a time, each behind a barrier that flushes every table first, so a burst
# of 200 CREATE TABLE statements takes several minutes while the checkpoint
# creeps forward (consumer lag reads 0 meanwhile). If the checkpoint does not
# move at all for 60 s, pause and resume the changefeed, which restarts it
# from its checkpoint (at-least-once: the fanout re-applies idempotently).
changefeed_catch_up() {
  local timeout=${1:-300} start=$SECONDS since=$SECONDS target cp last=""
  target=$(( $(date +%s) * 1000 ))
  while (( SECONDS - start < timeout )); do
    cp=$(changefeed_checkpoint_ms || true)
    [[ -n "$cp" ]] && (( cp >= target )) && return 0
    if [[ "$cp" != "$last" ]]; then
      last=$cp; since=$SECONDS
    elif (( SECONDS - since >= 60 )); then
      warn "the TiCDC changefeed checkpoint has not moved for 60 s; restarting the changefeed from its checkpoint"
      cdc_cli pause >/dev/null 2>&1 || true
      sleep 3
      cdc_cli resume >/dev/null 2>&1 || true
      since=$SECONDS
    fi
    sleep 3
  done
  return 1
}

# wait_for "<description>" <timeout-seconds> <command...>
wait_for() {
  local desc="$1" timeout="$2"; shift 2
  local start=$SECONDS
  until "$@" >/dev/null 2>&1; do
    (( SECONDS - start >= timeout )) && die "timed out after ${timeout}s: $desc"
    sleep 2
  done
  ok "$desc ($((SECONDS - start))s)"
}

license_file() { echo "${REDPANDA_LICENSE_FILE:-./license/redpanda.license}"; }

preflight() {
  command -v docker >/dev/null || die "docker is required"
  docker compose version >/dev/null 2>&1 || die "docker compose v2 is required"
  docker info >/dev/null 2>&1 || die "the Docker daemon is not running"
  [[ -n "$DEMO_MODE" ]] || die "no DEMO_MODE in .env: run local/up.sh on a laptop, or deploy/push.sh from your laptop for AWS (docs/DEPLOY.md)"
  # The license is needed where cdc-aurora (postgres_cdc, an Enterprise
  # component) runs in Docker. On Redpanda BYOC the cluster provides it.
  if [[ "$DEMO_MODE" != byoc ]]; then
    local lic; lic="$(license_file)"
    [[ -d "$lic" ]] && die "$lic is a directory (Docker creates one when compose runs without the license). Remove it and put the license file there."
    [[ -f "$lic" && -s "$lic" ]] || die "no Redpanda license at $lic. postgres_cdc is an Enterprise component: put a license that includes Redpanda Connect at license/redpanda.license (see license/README.md)."
  fi
  if [[ ! -s certs/generated/client.crt ]]; then
    [[ "$DEMO_MODE" == local ]] || die "no MSK client certificate in certs/generated: run deploy/push.sh from your laptop"
    log "generating throwaway mTLS certificates for the MSK stand-in"
    local/gen-certs.sh certs/generated >/dev/null
  fi
  if [[ "$DEMO_MODE" == local ]]; then
    local mem; mem=$(docker info --format '{{.MemTotal}}')
    (( mem >= 12 * 1024 * 1024 * 1024 )) || warn "Docker has $((mem / 1024 / 1024 / 1024)) GiB of memory; 16 GiB or more is recommended"
  fi
}
