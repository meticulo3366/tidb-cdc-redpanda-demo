#!/usr/bin/env bash
# Brings the whole demo up in dependency order. Safe to re-run.
source "$(dirname "$0")/lib.sh"
preflight

log "starting sources, Redpanda, TiDB and observability"
dc up -d --wait --wait-timeout 900 \
  aurora reporting msk redpanda-0 redpanda-1 redpanda-2 console pd tikv tidb ticdc prometheus grafana
ok "infrastructure healthy"

log "pipeline factory: reading the Aurora catalog"
tools tools/factory.py

log "creating topics"
dc --profile init run --rm -T redpanda-init
dc exec -T msk /opt/kafka/bin/kafka-topics.sh --bootstrap-server msk:9094 \
  --command-config /etc/kafka/client.properties --create --if-not-exists \
  --topic payments.card-authorizations --partitions 6 --replication-factor 1 >/dev/null
ok "MSK topic payments.card-authorizations ready (mTLS)"

log "applying TiDB schema"
dc --profile init run --rm -T tidb-schema
if [[ -s config/generated/reporting-scale.sql ]]; then
  reporting_sql -q -v ON_ERROR_STOP=1 -f /generated/reporting-scale.sql >/dev/null
  ok "reporting DDL for scale tables applied"
fi

log "creating the TiCDC changefeed (TiDB -> Redpanda)"
dc --profile init run --rm -T ticdc-changefeed

log "starting pipelines"
dc --profile pipelines up -d --wait --wait-timeout 180
ok "pipelines running: cdc-aurora, apply-tidb, msk-ingest, fanout-reporting"

cat <<MSG

${B}Ready.${X}
  Grafana            http://localhost:3000
  Redpanda Console   http://localhost:8080
  TiDB SQL           mysql -h 127.0.0.1 -P 4000 -u root ledger
  Aurora stand-in    psql postgresql://ledger_admin:${AURORA_PASSWORD:-demo-only-aurora}@127.0.0.1:15432/ledger

Next: make load        start OLTP traffic on Aurora and event traffic on MSK
      make scoreboard  watch throughput, latency and lag per hop
      make verify      prove nothing was lost or duplicated
MSG
