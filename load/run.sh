#!/usr/bin/env bash
# OLTP load against Aurora with pgbench: card spend with double-entry ledger
# lines and balance updates (90%), risk rescoring (8%), reversals (2%), and
# events into the scale tables when they exist.
set -euo pipefail
args=(-h "${PGHOST:-aurora}" -U ledger_admin -d ledger -n
      -c "${LOAD_CLIENTS}" -j 4 -R "${LOAD_TPS}" -T "${LOAD_SECONDS}" -P 10
      -D accounts="${SEED_ACCOUNTS}" -D seed_txns="${SEED_TRANSACTIONS}"
      -f /load/spend.sql@90 -f /load/risk.sql@8 -f /load/reversal.sql@2)
if (( ${SCALE_TABLES:-0} > 0 )); then
  args+=(-D scale_tables="${SCALE_TABLES}" -f /load/scale-event.sql@20)
fi
echo "pgbench: target ${LOAD_TPS} tps for ${LOAD_SECONDS}s with ${LOAD_CLIENTS} clients"
exec pgbench "${args[@]}"
