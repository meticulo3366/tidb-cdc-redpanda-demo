#!/usr/bin/env bash
# Runs ON THE AWS HOST. Brings the demo up against real Aurora PostgreSQL and
# Amazon MSK (mutual TLS). Safe to re-run. Same order as scripts/up.sh.
source "$(dirname "$0")/../../scripts/lib.sh"
: "${AURORA_HOST:?set in .env by push.sh}" "${MSK_BROKERS:?set in .env by push.sh}"
preflight

log "starting Redpanda, TiDB, reporting and observability on this host"
dc up -d --wait --wait-timeout 900 \
  reporting redpanda-0 redpanda-1 redpanda-2 console pd tikv tidb ticdc prometheus grafana
ok "infrastructure healthy"

log "initialising Aurora PostgreSQL ($AURORA_HOST)"
export PGHOST="$AURORA_HOST" PGUSER=ledger_admin PGPASSWORD="$AURORA_PASSWORD" PGDATABASE=ledger PGSSLMODE=require
if [[ "$(psql -tAc "select to_regclass('public.risk_scores') is not null")" != "t" ]]; then
  # RDS does not allow the REPLICATION role attribute; rds_replication grants it.
  sed -e 's/CREATE ROLE cdc_reader WITH LOGIN REPLICATION PASSWORD/CREATE ROLE cdc_reader WITH LOGIN PASSWORD/' \
      sql/aurora/01-schema.sql > /tmp/aurora-schema.sql
  echo "GRANT rds_replication TO cdc_reader;" >> /tmp/aurora-schema.sql
  psql -q -v ON_ERROR_STOP=1 -v cdc_password="$CDC_PASSWORD" -f /tmp/aurora-schema.sql
  psql -q -v ON_ERROR_STOP=1 -v customers="${SEED_CUSTOMERS:-20000}" -v accounts="${SEED_ACCOUNTS:-50000}" \
    -v transactions="${SEED_TRANSACTIONS:-500000}" -f sql/aurora/02-seed.sql
  ok "schema and seed applied"
else
  ok "already initialised"
fi
psql -tAc "show rds.logical_replication" | grep -qx on || die "rds.logical_replication is off on Aurora"
ok "logical replication is on"

log "pipeline factory: reading the Aurora catalog"
tools tools/factory.py

log "creating topics (Redpanda${BYOC_BROKERS:+ BYOC}) and the MSK topic (mutual TLS)"
dc --profile init run --rm -T redpanda-init
docker run --rm -v "$ROOT/certs/generated:/certs:ro" apache/kafka:4.1.1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$MSK_BROKERS" \
  --command-config /certs/msk-client.properties --create --if-not-exists \
  --topic payments.card-authorizations --partitions 6 --replication-factor 3 >/dev/null
ok "MSK topic payments.card-authorizations ready"

log "applying TiDB schema and creating the TiCDC changefeed"
dc --profile init run --rm -T tidb-schema
if [[ -s config/generated/reporting-scale.sql ]]; then
  reporting_sql -q -v ON_ERROR_STOP=1 -f /generated/reporting-scale.sql >/dev/null
fi
dc --profile init run --rm -T ticdc-changefeed

if [[ -n "${BYOC_BROKERS:-}" ]]; then
  ok "BYOC mode: the pipelines run on the Redpanda BYOC cluster (deploy/aws-ec2/byoc.sh deploys them)"
else
  log "starting pipelines"
  dc --profile pipelines up -d --wait --wait-timeout 180
  ok "pipelines running against Aurora ($AURORA_HOST) and MSK"
fi
