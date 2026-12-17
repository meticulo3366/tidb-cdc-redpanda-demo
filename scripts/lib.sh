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

dc()    { docker compose "$@"; }
tools() { docker compose --profile tools run --rm -T tools "$@"; }
# tidb_sql [mysql args...] < statements
tidb_sql() { docker run --rm -i --network tidbcdc_default mysql:8.4 mysql -h tidb -P 4000 -u root "$@"; }
aurora_sql() { docker compose exec -T aurora psql -U ledger_admin -d ledger "$@"; }
reporting_sql() { docker compose exec -T reporting psql -U analytics_admin -d analytics "$@"; }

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
  local lic; lic="$(license_file)"
  [[ -d "$lic" ]] && die "$lic is a directory (Docker creates one when compose runs without the license). Remove it and put the license file there."
  [[ -f "$lic" && -s "$lic" ]] || die "no Redpanda license at $lic. postgres_cdc is an Enterprise component: put a license that includes Redpanda Connect at license/redpanda.license (see license/README.md)."
  if [[ ! -s certs/generated/client.crt ]]; then
    log "generating throwaway mTLS certificates"
    scripts/gen-certs.sh certs/generated >/dev/null
  fi
  local mem; mem=$(docker info --format '{{.MemTotal}}')
  (( mem >= 12 * 1024 * 1024 * 1024 )) || warn "Docker has $((mem / 1024 / 1024 / 1024)) GiB of memory; 16 GiB or more is recommended"
}
