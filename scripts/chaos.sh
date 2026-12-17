#!/usr/bin/env bash
# Failure injection under load, then proof that nothing was lost.
#
#   1. hard-kill the TiDB apply pipeline mid-batch (kill -9), restart it
#   2. stop one of the three Redpanda brokers for 30s
#   3. restart the TiDB server while writes are flowing
#   4. hard-kill the Aurora CDC pipeline, restart it from its replication slot
#   5. stop the load, wait for every hop to drain, verify every row
#
# Each failure is something that happens in production: a pod eviction, a
# broker upgrade, a database failover, a node crash.
source "$(dirname "$0")/lib.sh"
require_mode local aws

step() { printf '\n%s%s%s\n' "$B" "$*" "$X"; }
pause_s() { local s=$1; while (( s > 0 )); do printf '\r  %ss ' "$s"; sleep 1; s=$((s - 1)); done; printf '\r'; }

if ! dc ps --status running --services 2>/dev/null | grep -qx loadgen; then
  log "starting load (LOAD_SECONDS=${CHAOS_LOAD_SECONDS:-240})"
  LOAD_SECONDS="${CHAOS_LOAD_SECONDS:-240}" dc --profile load up -d loadgen legacy-producer >/dev/null 2>&1
  pause_s 20
fi

step "1/4  kill -9 apply-tidb in the middle of a batch"
docker kill --signal KILL tidbcdc-apply-tidb-1 >/dev/null
ok "apply-tidb killed; its uncommitted batch was never acknowledged"
pause_s 10
dc --profile pipelines start apply-tidb >/dev/null 2>&1
ok "apply-tidb restarted: resumes from the last committed offset, replays in order"

step "2/4  stop Redpanda broker redpanda-2 for 30s (replication factor 3)"
dc stop redpanda-2 >/dev/null 2>&1
ok "redpanda-2 down: producers and consumers keep going on the other two brokers"
pause_s 30
dc start redpanda-2 >/dev/null 2>&1
ok "redpanda-2 back; it catches up from its peers"

step "3/4  restart the TiDB server while changes are being applied"
dc restart tidb >/dev/null 2>&1
ok "TiDB restarted: apply-tidb retries, TiCDC reconnects; nothing is skipped"
pause_s 15

step "4/4  kill -9 the Aurora CDC pipeline"
docker kill --signal KILL tidbcdc-cdc-aurora-1 >/dev/null
ok "cdc-aurora killed; the replication slot keeps the WAL it has not confirmed"
pause_s 5
dc --profile pipelines start cdc-aurora >/dev/null 2>&1
ok "cdc-aurora restarted from the slot's confirmed position"

step "Stopping load and proving the result"
dc --profile load stop loadgen legacy-producer >/dev/null 2>&1
tools tools/verify.py
