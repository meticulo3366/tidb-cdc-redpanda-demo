#!/usr/bin/env bash
# Laptop mode: brings the whole demo up in Docker, with containers standing in
# for Aurora PostgreSQL and Amazon MSK (local/docker-compose.local.yml).
# Safe to re-run. Run from anywhere: `make local` or local/up.sh.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# .env chooses the mode (.env.example). Set the laptop-mode keys and keep any
# other settings already in .env, such as LOAD_TPS.
if [[ -f .env ]] && grep -qE '^DEMO_MODE=(aws|byoc)$' .env; then
  echo "error: .env here is an AWS host's (DEMO_MODE=$(sed -n 's/^DEMO_MODE=//p' .env)); laptop mode is for a separate checkout" >&2
  exit 1
fi
mode_keys='^(DEMO_MODE|COMPOSE_FILE|AURORA_HOST|AURORA_SSLMODE|MSK_BROKERS)='
{
  if [[ -f .env ]]; then grep -vE "$mode_keys" .env || true; fi
  cat <<'ENV'
DEMO_MODE=local
COMPOSE_FILE=docker-compose.yml:local/docker-compose.local.yml
AURORA_HOST=aurora
AURORA_SSLMODE=disable
MSK_BROKERS=msk:9094
ENV
} > .env.new
mv .env.new .env

source scripts/lib.sh
preflight

log "starting the Aurora and MSK stand-ins, Redpanda, TiDB and observability"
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

${B}Ready (laptop mode).${X}
  Grafana            http://localhost:3000
  Redpanda Console   http://localhost:8080
  TiDB SQL           mysql -h 127.0.0.1 -P 4000 -u root ledger
  Aurora stand-in    psql postgresql://ledger_admin:${AURORA_PASSWORD:-demo-only-aurora}@127.0.0.1:15432/ledger

Next: make load        start OLTP traffic on Aurora and event traffic on MSK
      make scoreboard  watch throughput, latency and lag per hop
      make verify      prove nothing was lost or duplicated
      make test        the whole walkthrough, unattended, with assertions
MSG
