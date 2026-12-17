#!/usr/bin/env bash
# Runs ON THE AWS HOST (deploy/push.sh and deploy/byoc.sh call it). Brings the
# host stack up against Aurora PostgreSQL and Amazon MSK (mutual TLS):
#   DEMO_MODE=byoc  TiDB, TiCDC, reporting and observability here; topics on
#                   the Redpanda BYOC cluster, where the pipelines run
#   DEMO_MODE=aws   the same, plus three Redpanda brokers and the four
#                   pipelines in Docker on this host (self-managed)
# Safe to re-run. Same order as local/up.sh.
source "$(dirname "$0")/../scripts/lib.sh"
require_mode aws byoc
: "${AURORA_HOST:?set in .env by deploy/push.sh}" "${MSK_BROKERS:?set in .env by deploy/push.sh}"
preflight

infra=(reporting pd tikv tidb ticdc prometheus grafana)
if [[ "$DEMO_MODE" == aws ]]; then
  infra+=(redpanda-0 redpanda-1 redpanda-2 console)
  log "starting Redpanda, TiDB, reporting and observability on this host"
else
  : "${BYOC_BROKERS:?set in .env.byoc by deploy/byoc.sh}"
  log "starting TiDB, reporting and observability on this host (Redpanda: BYOC)"
fi
dc up -d --wait --wait-timeout 900 "${infra[@]}"
ok "infrastructure healthy"

log "initialising Aurora PostgreSQL ($AURORA_HOST)"
export PGHOST="$AURORA_HOST" PGUSER=ledger_admin PGPASSWORD="$AURORA_PASSWORD" PGDATABASE=ledger PGSSLMODE=require
if [[ "$(psql -tAc "select to_regclass('public.risk_scores') is not null")" != "t" ]]; then
  # RDS does not allow the REPLICATION role attribute; rds_replication grants it.
  sed -e 's/CREATE ROLE cdc_reader WITH LOGIN REPLICATION PASSWORD/CREATE ROLE cdc_reader WITH LOGIN PASSWORD/' \
      sql/aurora/01-schema.sql > /tmp/aurora-schema.sql
  echo "GRANT rds_replication TO cdc_reader;" >> /tmp/aurora-schema.sql
  # The password reaches psql in a private file, not on its command line.
  pwfile=$(mktemp); chmod 600 "$pwfile"
  printf '%s\n' "\\set cdc_password '$CDC_PASSWORD'" '\i /tmp/aurora-schema.sql' > "$pwfile"
  psql -q -v ON_ERROR_STOP=1 -f "$pwfile"; rm -f "$pwfile"
  psql -q -v ON_ERROR_STOP=1 -v customers="${SEED_CUSTOMERS:-20000}" -v accounts="${SEED_ACCOUNTS:-50000}" \
    -v transactions="${SEED_TRANSACTIONS:-500000}" -f sql/aurora/02-seed.sql >/dev/null
  ok "schema and seed applied"
else
  ok "already initialised"
fi
psql -tAc "show rds.logical_replication" | grep -qx on || die "rds.logical_replication is off on Aurora"
ok "logical replication is on"

log "pipeline factory: reading the Aurora catalog"
tools tools/factory.py

log "creating topics (Redpanda$([[ "$DEMO_MODE" == byoc ]] && echo " BYOC")) and the MSK topic (mutual TLS)"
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

if [[ "$DEMO_MODE" == byoc ]]; then
  ok "BYOC mode: the pipelines run on the Redpanda BYOC cluster (deploy/byoc.sh deploys them)"
else
  log "starting pipelines"
  dc --profile pipelines up -d --wait --wait-timeout 180
  ok "pipelines running against Aurora ($AURORA_HOST) and MSK"
fi
