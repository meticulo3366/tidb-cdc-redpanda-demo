#!/usr/bin/env bash
# Benchmarks, run ON THE HOST (from your laptop: deploy/bench.sh, make bench).
# Every figure comes from the data itself: row timestamps in TiDB and
# reporting for latency, topic offsets in Redpanda for change rates.
#
#   scripts/bench.sh snapshot          the last initial snapshot: rows, seconds, rows/s
#   scripts/bench.sh cdc TPS SECONDS [CLIENTS]  pgbench at TPS with CLIENTS (16) for SECONDS: change rate, latency
#   scripts/bench.sh drain GROUP       wait until GROUP has no lag: changes applied per second
#   scripts/bench.sh produce [N] [RATE]  raw Redpanda produce: N x 1 KiB records, acks=all,
#                                        at RATE records/s (-1: as fast as possible)
source "$(dirname "$0")/lib.sh"
require_mode byoc aws
CMD="${1:-}"; shift || true

rpk_() { # rpk against this mode's Redpanda; the password comes from the environment
  if [[ "$DEMO_MODE" == byoc ]]; then
    RPK_BROKERS="$BYOC_BROKERS" RPK_USER="$BYOC_USER" RPK_PASS="$BYOC_PASSWORD" \
      docker run --rm -e RPK_BROKERS -e RPK_USER -e RPK_PASS -e RPK_SASL_MECHANISM=SCRAM-SHA-256 -e RPK_TLS_ENABLED=true \
      --entrypoint rpk "redpandadata/redpanda:${REDPANDA_VERSION:-v26.3.2}" "$@"
  else
    dc exec -T redpanda-0 rpk "$@"
  fi
}
end_offsets() { rpk_ group describe "$1" | awk -v p="$2" 'index($1, p) == 1 { s += $5 } END { print s + 0 }'; }
group_lag() { rpk_ group describe "$1" | awk '/^TOTAL-LAG/ { print $2 }'; }
now_ms() { date +%s%3N; }
calc() { awk "BEGIN { printf \"%.${2:-0}f\", $1 }"; } # calc EXPR [DECIMALS]

tidb_latency() { # START_MS END_MS: Aurora commit -> TiDB apply, per row
  tidb_sql -N ledger <<SQL
SET time_zone = '+00:00';
SELECT COUNT(*), ROUND(MAX(CASE WHEN rn = GREATEST(1, CEIL(c * 0.50)) THEN l END)),
       ROUND(MAX(CASE WHEN rn = GREATEST(1, CEIL(c * 0.95)) THEN l END)),
       ROUND(MAX(CASE WHEN rn = GREATEST(1, CEIL(c * 0.99)) THEN l END)), ROUND(MAX(l))
FROM (SELECT l, ROW_NUMBER() OVER (ORDER BY l) rn, COUNT(*) OVER () c FROM (
  SELECT UNIX_TIMESTAMP(_applied_at) * 1000 - _src_commit_ms AS l FROM transactions WHERE _src_commit_ms BETWEEN $1 AND $2
  UNION ALL
  SELECT UNIX_TIMESTAMP(_applied_at) * 1000 - _src_commit_ms FROM ledger_entries WHERE _src_commit_ms BETWEEN $1 AND $2) x) y;
SQL
}
msk_latency() { # START_MS END_MS: MSK producer timestamp -> TiDB apply
  tidb_sql -N ledger <<SQL
SET time_zone = '+00:00';
SELECT COUNT(*), ROUND(MAX(CASE WHEN rn = GREATEST(1, CEIL(c * 0.50)) THEN l END)),
       ROUND(MAX(CASE WHEN rn = GREATEST(1, CEIL(c * 0.95)) THEN l END)),
       ROUND(MAX(CASE WHEN rn = GREATEST(1, CEIL(c * 0.99)) THEN l END)), ROUND(MAX(l))
FROM (SELECT l, ROW_NUMBER() OVER (ORDER BY l) rn, COUNT(*) OVER () c FROM (
  SELECT UNIX_TIMESTAMP(_applied_at) * 1000 - event_ms AS l FROM card_authorizations WHERE event_ms BETWEEN $1 AND $2) x) y;
SQL
}
reporting_latency() { # START_MS END_MS COLUMN: COLUMN -> reporting write, per row
  reporting_sql -tA -F $'\t' <<SQL
SELECT count(*), round(percentile_cont(0.50) WITHIN GROUP (ORDER BY l)), round(percentile_cont(0.95) WITHIN GROUP (ORDER BY l)),
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY l)), round(max(l))
FROM (SELECT extract(epoch FROM _reported_at) * 1000 - $3 AS l FROM ledger.transactions WHERE _src_commit_ms BETWEEN $1 AND $2
      UNION ALL
      SELECT extract(epoch FROM _reported_at) * 1000 - $3 FROM ledger.ledger_entries WHERE _src_commit_ms BETWEEN $1 AND $2) x;
SQL
}
row() { # LABEL "n p50 p95 p99 max"
  read -r n p50 p95 p99 mx <<<"$2"
  printf '| %-34s | %10s | %7s | %7s | %7s | %8s |\n' "$1" "$n" "$p50" "$p95" "$p99" "$mx"
}

case "$CMD" in
  snapshot)
    # Snapshot rows carry no source commit time; their apply times bound the snapshot.
    IFS=$'\t' read -r n t0 t1 secs < <(tidb_sql -N ledger <<'SQL'
SET time_zone = '+00:00';
SELECT SUM(n), MIN(t0), MAX(t1), TIMESTAMPDIFF(MICROSECOND, MIN(t0), MAX(t1)) / 1e6 FROM (
  SELECT COUNT(*) n, MIN(_applied_at) t0, MAX(_applied_at) t1 FROM customers WHERE _src_commit_ms IS NULL
  UNION ALL SELECT COUNT(*), MIN(_applied_at), MAX(_applied_at) FROM accounts WHERE _src_commit_ms IS NULL
  UNION ALL SELECT COUNT(*), MIN(_applied_at), MAX(_applied_at) FROM transactions WHERE _src_commit_ms IS NULL
  UNION ALL SELECT COUNT(*), MIN(_applied_at), MAX(_applied_at) FROM ledger_entries WHERE _src_commit_ms IS NULL
  UNION ALL SELECT COUNT(*), MIN(_applied_at), MAX(_applied_at) FROM risk_scores WHERE _src_commit_ms IS NULL) s;
SQL
)
    rsecs=$(reporting_sql -tAc "SELECT round(extract(epoch FROM max(t1) - min(t0))::numeric, 1) FROM (
      SELECT min(_reported_at) t0, max(_reported_at) t1 FROM ledger.customers UNION ALL SELECT min(_reported_at), max(_reported_at) FROM ledger.accounts
      UNION ALL SELECT min(_reported_at), max(_reported_at) FROM ledger.transactions UNION ALL SELECT min(_reported_at), max(_reported_at) FROM ledger.ledger_entries
      UNION ALL SELECT min(_reported_at), max(_reported_at) FROM ledger.risk_scores) s")
    printf 'snapshot into TiDB: %s rows in %s s (first row applied to last), %s rows/s\n' "$n" "$(calc "$secs" 1)" "$(calc "$n / $secs")"
    printf 'snapshot into reporting (through TiCDC and Redpanda): last row %s s after the first\n' "$rsecs"
    ;;
  cdc)
    tps="${1:-3000}"; secs="${2:-180}"; clients="${3:-${LOAD_CLIENTS:-16}}"
    log "pgbench at $tps TPS with $clients clients for $secs s on Aurora, events on MSK; measuring the last 60 s"
    a0=$(end_offsets apply-tidb aurora.ledger.); f0=$(end_offsets fanout-reporting tidb.ledger.); t0=$(now_ms)
    LOAD_TPS="$tps" LOAD_SECONDS="$secs" LOAD_CLIENTS="$clients" dc --profile load up -d --force-recreate loadgen legacy-producer >/dev/null 2>&1
    sleep "$secs"
    a1=$(end_offsets apply-tidb aurora.ledger.); f1=$(end_offsets fanout-reporting tidb.ledger.); t1=$(now_ms)
    dc --profile load stop legacy-producer >/dev/null 2>&1 || true
    sleep 20   # let the last changes land before reading the rows
    achieved=$(docker logs tidbcdc-loadgen-1 2>&1 | sed -n 's/^tps = \([0-9.]*\).*/\1/p' | tail -1)
    w0=$((t1 - 65000)); w1=$((t1 - 5000))
    printf '\npgbench target %s TPS with %s clients, achieved %s TPS (pgbench summary)\n' "$tps" "$clients" "${achieved:-n/a}"
    printf 'row changes captured from Aurora into Redpanda: %s per second (aurora.ledger.* offsets)\n' "$(calc "($a1 - $a0) * 1000 / ($t1 - $t0)")"
    printf 'changefeed messages from TiDB into Redpanda: %s per second (tidb.ledger.* offsets, including about 1 watermark per partition per second)\n\n' "$(calc "($f1 - $f0) * 1000 / ($t1 - $t0)")"
    printf '| %-34s | %10s | %7s | %7s | %7s | %8s |\n' "Hop (last 60 s of load), ms" rows p50 p95 p99 max
    printf '|%s|%s|%s|%s|%s|%s|\n' "------------------------------------" "------------" "---------" "---------" "---------" "----------"
    row "Aurora commit to TiDB" "$(tidb_latency "$w0" "$w1")"
    row "MSK event to TiDB" "$(msk_latency "$w0" "$w1")"
    row "TiDB commit to reporting" "$(reporting_latency "$w0" "$w1" _tidb_commit_ms)"
    row "Aurora commit to reporting" "$(reporting_latency "$w0" "$w1" _src_commit_ms)"
    ;;
  drain)
    group="${1:?usage: scripts/bench.sh drain GROUP}"
    start=$(now_ms); first=""; last=1
    while :; do
      lag=$(group_lag "$group"); [[ -z "$first" ]] && first=$lag
      [[ "$lag" == 0 ]] && break
      (( $(now_ms) - start > 1800000 )) && die "$group still has lag $lag after 30 minutes"
      sleep 2
    done
    elapsed=$(( $(now_ms) - start ))
    printf '%s: %s changes applied in %s s, %s changes/s\n' "$group" "$first" "$(calc "$elapsed / 1000" 1)" "$(calc "$first * 1000 / $elapsed")"
    ;;
  produce)
    n="${1:-1000000}"; rate="${2:--1}"; topic=bench.produce
    props=$(mktemp); chmod 600 "$props"; trap 'rm -f "$props"' EXIT
    if [[ "$DEMO_MODE" == byoc ]]; then
      brokers="$BYOC_BROKERS"; net=()
      printf 'security.protocol=SASL_SSL\nsasl.mechanism=SCRAM-SHA-256\nsasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";\n' "$BYOC_USER" "$BYOC_PASSWORD" > "$props"
    else
      brokers=redpanda-0:9092,redpanda-1:9092,redpanda-2:9092; net=(--network tidbcdc_default); : > "$props"
    fi
    rpk_ topic create "$topic" -p 12 -r 3 -c retention.ms=3600000 >/dev/null 2>&1 || true
    log "producing $n records of 1 KiB to $topic (12 partitions, replication factor 3, acks=all, rate ${rate/#-1/unlimited} records/s)"
    docker run --rm "${net[@]}" -v "$props:/tmp/client.properties:ro" "apache/kafka:${KAFKA_VERSION:-4.1.1}" \
      /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" --num-records "$n" --record-size 1024 --throughput "$rate" \
      --producer.config /tmp/client.properties \
      --producer-props bootstrap.servers="$brokers" acks=all linger.ms=5 batch.size=262144 compression.type=none 2>&1 | tail -1
    ;;
  *) sed -n '2,10p' "$0"; exit 2 ;;
esac
