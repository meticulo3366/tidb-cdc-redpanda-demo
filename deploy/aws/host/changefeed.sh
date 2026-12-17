#!/usr/bin/env bash
# Creates, or resumes, the TiCDC changefeed ledger.* -> Redpanda BYOC
# (tidb_mode = "ec2"). Run by the tidbcdc-changefeed systemd service; waits
# until Terraform has written the sink secret and the brokers are reachable
# over the VPC peering, then exits. Idempotent.
#
# The sink matches the local stack (scripts/create-changefeed.sh) plus TLS
# and SASL/SCRAM, which Redpanda Cloud requires. Topics already exist
# (Terraform creates them): TiCDC v8.5.8 cannot create topics on Redpanda.
set -euo pipefail
set -a
# shellcheck source=/dev/null
. /etc/tidbcdc.env
set +a
HOST_DIR=/opt/tidbcdc/host
export REPO_DIR=/opt/tidbcdc/repo
ID=ledger-to-redpanda
SERVER=http://127.0.0.1:8300
log() { echo "[changefeed $(date -u +%T)] $*"; }
cdc() { docker compose -f "$HOST_DIR/docker-compose.tidb.yml" exec -T ticdc /cdc "$@"; }

sink_json=""
until sink_json=$(aws secretsmanager get-secret-value --region "$AWS_REGION" \
  --secret-id "$TICDC_SINK_SECRET_ARN" --query SecretString --output text 2>/dev/null) &&
  [[ -n "$(jq -r '.seed_brokers // empty' <<<"$sink_json")" ]]; do
  log "waiting for the Redpanda seed brokers in the sink secret"
  sleep 30
done
brokers=$(jq -r .seed_brokers <<<"$sink_json")
user=$(jq -r .sasl_user <<<"$sink_json")
pass=$(jq -r .sasl_password <<<"$sink_json")
mech=$(jq -r .sasl_mechanism <<<"$sink_json")

first=${brokers%%,*}
host=${first%:*}
port=${first##*:}
until timeout 5 bash -c "</dev/tcp/${host}/${port}" 2>/dev/null; do
  log "waiting for ${first} (VPC peering and routes)"
  sleep 30
done
until curl -sf "$SERVER/api/v2/health" >/dev/null; do sleep 5; done

if cdc cli changefeed query --server="$SERVER" --changefeed-id="$ID" >/dev/null 2>&1; then
  state=$(cdc cli changefeed query --server="$SERVER" --changefeed-id="$ID" 2>/dev/null |
    grep -m1 '"state"' | tr -d ' ",' | cut -d: -f2 || true)
  log "changefeed $ID exists (state: ${state:-unknown})"
  if [[ "${state:-}" == "stopped" || "${state:-}" == "failed" ]]; then
    cdc cli changefeed resume --server="$SERVER" --changefeed-id="$ID"
    log "changefeed $ID resumed"
  fi
  exit 0
fi

# Passwords are letters and digits (Terraform random_password, special =
# false), so they need no URL encoding.
SINK="kafka://${brokers}/tidb.ledger._default?protocol=canal-json&enable-tidb-extension=true&kafka-version=3.7.0&partition-num=1&replication-factor=3&max-message-bytes=4194304&required-acks=-1&compression=lz4&enable-tls=true&sasl-mechanism=${mech}&sasl-user=${user}&sasl-password=${pass}"
cdc cli changefeed create --server="$SERVER" --changefeed-id="$ID" \
  --sink-uri="$SINK" --config=/config/changefeed.toml
log "changefeed $ID created"
