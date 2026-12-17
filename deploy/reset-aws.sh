#!/usr/bin/env bash
# Runs ON THE AWS HOST: `make reset` for AWS mode. Aurora PostgreSQL and
# Amazon MSK outlive the host's containers, so a fresh start also resets them:
#   - the host stack: containers, volumes and generated files (make clean);
#   - Aurora: the replication slot, the publication, the schema and the
#     cdc_reader role, so up-aws.sh re-applies the schema and seed;
#   - MSK: the topic and the msk-ingest consumer group;
#   - BYOC mode (DEMO_MODE=byoc): the aurora.ledger.* and tidb.ledger.*
#     topics and the pipelines' consumer groups on the BYOC cluster. Stop the
#     managed pipelines first: deploy/byoc.sh up does, from your laptop.
# Then it runs up-aws.sh. Destroys all demo data; nothing else.
source "$(dirname "$0")/../scripts/lib.sh"
require_mode aws byoc
: "${AURORA_HOST:?set in .env by deploy/push.sh}" "${MSK_BROKERS:?set in .env by deploy/push.sh}"
SLOT="${CDC_SLOT:-tidbcdc_ingest}"
MSK_TOPIC=payments.card-authorizations

log "removing the host stack (containers, volumes, generated files)"
dc --profile pipelines --profile load --profile tools --profile init down -v --remove-orphans >/dev/null 2>&1
find connect/generated config/generated -type f ! -name .gitkeep -delete
ok "host stack removed"

log "resetting Aurora PostgreSQL ($AURORA_HOST)"
export PGHOST="$AURORA_HOST" PGUSER=ledger_admin PGPASSWORD="$AURORA_PASSWORD" PGDATABASE=ledger PGSSLMODE=require
# The walsender of a stopped pipeline can take a few seconds to let go.
for _ in $(seq 30); do
  [[ -z "$(psql -tAc "select 1 from pg_replication_slots where slot_name = '$SLOT' and active")" ]] && break
  sleep 2
done
psql -q -v ON_ERROR_STOP=1 -v slot="$SLOT" >/dev/null <<'SQL'
SET client_min_messages = warning;
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
 WHERE slot_name = :'slot' AND NOT active;
SELECT format('DROP PUBLICATION IF EXISTS %I', 'pglog_stream_' || :'slot') \gexec
DROP SCHEMA public CASCADE;
CREATE SCHEMA public;
GRANT USAGE ON SCHEMA public TO PUBLIC; -- as in a new database
-- RDS: the master user is not a superuser. It created cdc_reader, so it holds
-- ADMIN OPTION on it and can take its privileges to drop what it owns.
SELECT 'GRANT cdc_reader TO ' || quote_ident(current_user) WHERE EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc_reader') \gexec
SELECT 'DROP OWNED BY cdc_reader' WHERE EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc_reader') \gexec
DROP ROLE IF EXISTS cdc_reader;
SQL
[[ -z "$(psql -tAc "select 1 from pg_replication_slots where slot_name = '$SLOT'")" ]] \
  || die "replication slot $SLOT is still in use; stop whatever reads it (a managed cdc-aurora pipeline?) and rerun"
ok "Aurora reset (slot, publication, schema, role)"

log "resetting the MSK topic and consumer group (mutual TLS)"
kafka() { docker run --rm -v "$ROOT/certs/generated:/certs:ro" apache/kafka:4.1.1 "$@" \
  --bootstrap-server "$MSK_BROKERS" --command-config /certs/msk-client.properties; }
kafka /opt/kafka/bin/kafka-consumer-groups.sh --delete --group "${MSK_GROUP:-tidb-card-authorizations}" >/dev/null 2>&1 || true
kafka /opt/kafka/bin/kafka-topics.sh --delete --if-exists --topic "$MSK_TOPIC" >/dev/null
for _ in $(seq 30); do
  kafka /opt/kafka/bin/kafka-topics.sh --list 2>/dev/null | grep -qxF "$MSK_TOPIC" || break
  sleep 2
done
ok "MSK topic and group removed (up-aws.sh recreates the topic)"

if [[ "$DEMO_MODE" == byoc ]]; then
  log "resetting topics and consumer groups on the BYOC cluster"
  byoc_rpk() { RPK_BROKERS="$BYOC_BROKERS" RPK_USER="$BYOC_USER" RPK_PASS="$BYOC_PASSWORD" docker run --rm \
    -e RPK_BROKERS -e RPK_USER -e RPK_PASS -e RPK_SASL_MECHANISM=SCRAM-SHA-256 -e RPK_TLS_ENABLED=true \
    --entrypoint rpk "redpandadata/redpanda:${REDPANDA_VERSION:-v26.3.2}" "$@"; }
  byoc_rpk topic delete -r '^(aurora|tidb)\.ledger\..*|^bench\..*' >/dev/null 2>&1 || true
  byoc_rpk group delete apply-tidb fanout-reporting >/dev/null 2>&1 || true
  ok "BYOC topics and groups removed"
fi

"$ROOT/deploy/up-aws.sh"
