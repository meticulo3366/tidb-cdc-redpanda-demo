#!/usr/bin/env bash
# OLTP load against Aurora from the demo host, using the shared pgbench
# scripts in load/ (DESIGN.md "loadgen"). Run through SSM:
#   sudo LOAD_TPS=1000 LOAD_SECONDS=600 /opt/tidbcdc/host/run-load.sh
set -euo pipefail
set -a
# shellcheck source=/dev/null
. /etc/tidbcdc.env
set +a
: "${LOAD_TPS:=1000}" "${LOAD_CLIENTS:=16}" "${LOAD_SECONDS:=600}"
export LOAD_TPS LOAD_CLIENTS LOAD_SECONDS
REPO=/opt/tidbcdc/repo
[[ -f "$REPO/load/run.sh" ]] || { echo "missing $REPO/load/run.sh" >&2; exit 1; }

PGPASSWORD=$(aws secretsmanager get-secret-value --region "$AWS_REGION" \
  --secret-id "$AURORA_MASTER_SECRET_ARN" --query SecretString --output text | jq -r .password)
export PGPASSWORD

# load/run.sh connects to host "aurora" as ledger_admin, as in compose.
aurora_ip=$(getent hosts "$AURORA_HOST" | awk '{print $1; exit}')
[[ -n "$aurora_ip" ]] || { echo "cannot resolve $AURORA_HOST" >&2; exit 1; }

exec docker run --rm --network host --add-host "aurora:${aurora_ip}" \
  -e PGPASSWORD -e PGSSLMODE=require \
  -e LOAD_TPS -e LOAD_CLIENTS -e LOAD_SECONDS \
  -e SEED_ACCOUNTS -e SEED_TRANSACTIONS -e SCALE_TABLES \
  -v "$REPO/load:/load:ro" postgres:17 bash /load/run.sh
