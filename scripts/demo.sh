#!/usr/bin/env bash
# Guided walkthrough. Each act prints what to say, runs its commands, and
# checks its proof point. AUTO=1 (make test) runs every act unattended and
# exits non-zero if any proof fails, so a green `make test` means the exact
# path you present works on this machine.
#
# Acts:
#   1 The estate            4 Data out of TiDB          7 Re-apply a downstream
#   2 Data into TiDB        5 Break it                  8 Where it runs
#   3 MSK with mutual TLS   6 Pipelines scale with sources, not tables
#
# Start from a fresh stack (make reset) for a live session: act 6 adds 200
# tables, and running it twice just reports the tables that already exist.
source "$(dirname "$0")/lib.sh"
require_mode local aws
AUTO="${AUTO:-0}"
FAILS=()
T0=$SECONDS

act() { printf '\n%s== Act %s: %s ==%s\n' "$B" "$1" "$2" "$X"; }
say() { printf '%s  Say: %s%s\n' "$Y" "$*" "$X"; }
show() { printf '%s  $ %s%s\n' "$C" "$*" "$X"; }
run() { show "$*"; eval "$@"; }
pause() { [[ "$AUTO" == "1" ]] && return 0; printf '\n  press Enter to continue '; read -r _ </dev/tty || true; }
# prove "<proof point>" <command...>: show and run the command, record the result
prove() {
  local desc="$1"; shift
  show "$*"
  if eval "$@"; then ok "$desc"; else printf '  %sFAIL%s %s\n' "$R" "$X" "$desc"; FAILS+=("$desc"); fi
}
# check "<proof point>" <command...>: quiet assertion
check() {
  local desc="$1"; shift
  if "$@" >/dev/null 2>&1; then ok "$desc"; else printf '  %sFAIL%s %s\n' "$R" "$X" "$desc"; FAILS+=("$desc"); fi
}
# Numeric checks: an empty or failed query must fail the proof, not pass it.
positive() { [[ "$1" =~ ^[0-9]+$ ]] && (( $1 > 0 )); }
tidb_recent_changes() { positive "$(tidb_sql -N ledger -e 'SELECT COUNT(*) FROM transactions WHERE _applied_at > NOW() - INTERVAL 60 SECOND' 2>/dev/null)"; }
msk_rows_landed() { positive "$(tidb_sql -N ledger -e 'SELECT COUNT(*) FROM card_authorizations' 2>/dev/null)"; }
no_clear_pii() {
  [[ "$(reporting_sql -tAc "SELECT count(*) FILTER (WHERE column_name IN ('email_sha256','tax_id_last4')) || '/' || count(*) FILTER (WHERE column_name IN ('email','tax_id')) FROM information_schema.columns WHERE table_schema='ledger' AND table_name='customers'")" == "2/0" ]]
}
mtls_proved() {
  local out; out=$(scripts/mtls-proof.sh 2>&1); printf '%s\n' "$out"
  grep -q 'refused at the TLS handshake' <<<"$out" && grep -q 'TLS handshake accepted' <<<"$out"
}
replay_rewound() { # the rewind must leave real work to do, or the replay proves nothing
  local lag; lag=$(dc exec -T redpanda-0 rpk group describe fanout-reporting 2>/dev/null | awk '/TOTAL-LAG/{print $2}')
  positive "$lag" && (( lag > 10000 ))
}
pipelines_running() {
  local n; n=$(dc --profile pipelines ps --services --status running | grep -cE '^(cdc-aurora|apply-tidb|msk-ingest|fanout-reporting)$')
  [[ "$n" == "4" ]]
}
load_on() { LOAD_SECONDS="$1" dc --profile load up -d loadgen legacy-producer >/dev/null 2>&1; }
load_off() { dc --profile load stop loadgen legacy-producer >/dev/null 2>&1; }

pipelines_running || die "the pipelines are not running here: run make up first (laptop: make local)"

# ------------------------------------------------------------------------
act 1 "The estate"
say "Aurora PostgreSQL holds the operational ledger: customers, accounts, transactions, double-entry ledger lines and risk scores."
say "Existing applications publish card authorizations to MSK with mutual TLS. TiDB is the hub; a reporting database sits downstream."
say "Four Redpanda Connect pipelines and one TiCDC changefeed move all of it. Redpanda is the durable log in the middle."
say "The initial snapshot already landed. Before we add any load, let's prove every row matches, in every database."
prove "Act 1: snapshot verified across Aurora, TiDB and reporting" tools tools/verify.py --timeout 300
pause

# ------------------------------------------------------------------------
act 2 "Data into TiDB, continuously"
say "Now real OLTP traffic: card purchases with two ledger lines and a balance update, risk rescoring, and reversals (deletes)."
say "Every row carries its Aurora commit time and the time TiDB applied it, so latency is measured per row, not estimated."
run "LOAD_SECONDS=${DEMO_LOAD_SECONDS:-600} dc --profile load up -d loadgen legacy-producer"
[[ "$AUTO" == "1" ]] && sleep 30 || say "Open a second terminal: make scoreboard. Grafana: http://localhost:3000  Console: http://localhost:8080"
run tools tools/scoreboard.py --once
run "tidb_sql --table ledger -e \"SET time_zone='+00:00'; SELECT txn_id, amount, status, _src_lsn, FROM_UNIXTIME(_src_commit_ms/1000) AS aurora_commit, _applied_at AS tidb_applied, UNIX_TIMESTAMP(_applied_at)*1000 - _src_commit_ms AS latency_ms FROM transactions WHERE _src_commit_ms IS NOT NULL ORDER BY _applied_at DESC LIMIT 5\""
check "Act 2: changes are flowing into TiDB" tidb_recent_changes
pause

# ------------------------------------------------------------------------
act 3 "Existing MSK streams, with mutual TLS"
say "Redpanda Connect reads the MSK topics that exist today, with the client certificates MSK requires."
say "Same client, two attempts: without a certificate it is refused at the handshake; with it, it connects."
prove "Act 3: MSK refuses a client without a certificate" mtls_proved
check "Act 3: MSK events are landing in TiDB" msk_rows_landed
pause

# ------------------------------------------------------------------------
act 4 "Data out of TiDB"
say "TiCDC streams every TiDB change to Redpanda as canal-json, one topic per table, partitioned by primary key."
say "One generic pipeline transforms and lands it downstream. PII never arrives in clear text: email is hashed, tax ID reduced to the last four."
run "reporting_sql -c \"SELECT customer_id, full_name, email_sha256, tax_id_last4 FROM ledger.customers ORDER BY customer_id LIMIT 3\""
run "reporting_sql -c \"SELECT txn_id, amount, amount_band, round((extract(epoch from _reported_at)*1000 - _tidb_commit_ms)::numeric) AS tidb_to_reporting_ms, round((extract(epoch from _reported_at)*1000 - _src_commit_ms)::numeric) AS end_to_end_ms FROM ledger.transactions WHERE _src_commit_ms IS NOT NULL ORDER BY _reported_at DESC LIMIT 5\""
check "Act 4: no clear-text email or tax ID column in reporting" no_clear_pii
pause

# ------------------------------------------------------------------------
act 5 "Break it"
say "Production breaks things. We kill the TiDB apply pipeline mid-batch, take a Redpanda broker away, restart TiDB, and kill the CDC reader."
say "Then we stop the load and check every row again. Zero loss is something we prove, not something we claim."
prove "Act 5: every row verified after the failures" "CHAOS_LOAD_SECONDS=${DEMO_CHAOS_SECONDS:-200} scripts/chaos.sh"
pause

# ------------------------------------------------------------------------
act 6 "Pipelines scale with sources, not tables"
say "Pipelines here scale with sources and targets, not with tables or topics. We add 200 tables to Aurora."
say "The factory reads the catalog and regenerates the one CDC pipeline; topics and target tables are created; the pipeline count stays at four."
run scripts/scale.sh "${DEMO_SCALE_TABLES:-200}"
check "Act 6: still four pipelines" pipelines_running
run "SCALE_TABLES=${DEMO_SCALE_TABLES:-200} LOAD_SECONDS=60 dc --profile load up -d --force-recreate loadgen legacy-producer"
[[ "$AUTO" == "1" ]] && sleep 60 || sleep 30
load_off
prove "Act 6: every table verified, including the new ones" tools tools/verify.py --timeout 600
pause

# ------------------------------------------------------------------------
act 7 "Re-apply a downstream from the log"
say "Redpanda keeps the TiDB changefeed (24 hours here). Rewind the reporting pipeline to the beginning and it re-applies every change, idempotently."
run "dc --profile pipelines stop fanout-reporting >/dev/null 2>&1 && dc exec -T redpanda-0 rpk group seek fanout-reporting --to start >/dev/null"
check "Act 7: the consumer group was rewound (backlog to re-apply)" replay_rewound
run "dc --profile pipelines start fanout-reporting >/dev/null 2>&1"
prove "Act 7: reporting re-applied from the log and verified" tools tools/verify.py --timeout 900
pause

# ------------------------------------------------------------------------
act 8 "Where it runs, and who supports it"
say "These pipeline files deploy as managed Redpanda Connect pipelines after a mechanical render, on a BYOC or BYOVPC cluster in the AWS account you choose."
say "docs/FAQ.md covers the deployment options, networking, mTLS to MSK, and the support split."
show "less docs/FAQ.md"

printf '\n%sWhat you just saw%s (%ss)\n' "$B" "$X" "$((SECONDS - T0))"
if (( ${#FAILS[@]} )); then
  printf '%sFAIL%s %d proof point(s) failed:\n' "$R" "$X" "${#FAILS[@]}"; printf '  - %s\n' "${FAILS[@]}"; exit 1
fi
printf '%sPASS%s every proof point held.\n' "$G" "$X"
