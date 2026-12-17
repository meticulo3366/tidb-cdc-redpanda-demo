#!/usr/bin/env bash
# Converges the demo host. Idempotent; run by user-data at first boot and
# safe to re-run: sudo /opt/tidbcdc/host/setup.sh
#   1. ec2 mode: start PD, TiKV, TiDB and TiCDC (single replica) with compose
#   2. load schemas, users and seed data (bootstrap-data.sh)
#   3. ec2 mode: start the changefeed service (changefeed.sh), which waits
#      for the Redpanda BYOC cluster and the VPC peering, then creates the
#      TiCDC changefeed
set -euo pipefail
set -a
# shellcheck source=/dev/null
. /etc/tidbcdc.env
set +a
HOST_DIR=/opt/tidbcdc/host
export REPO_DIR=/opt/tidbcdc/repo
log() { echo "[setup $(date -u +%T)] $*"; }

if [[ "$TIDB_MODE" == "ec2" ]]; then
  for f in pd.toml tikv.toml tidb.toml; do
    [[ -f "$REPO_DIR/config/tidb/$f" ]] || { log "missing $REPO_DIR/config/tidb/$f"; exit 1; }
  done
  log "starting TiDB ${TIDB_VERSION}"
  docker compose -f "$HOST_DIR/docker-compose.tidb.yml" up -d
  for _ in $(seq 1 120); do
    curl -sf http://127.0.0.1:10080/status >/dev/null && break
    sleep 5
  done
  curl -sf http://127.0.0.1:10080/status >/dev/null || { log "TiDB did not become ready"; exit 1; }
  log "TiDB ready"
fi

"$HOST_DIR/bootstrap-data.sh"

if [[ "$TIDB_MODE" == "ec2" ]]; then
  cat >/etc/systemd/system/tidbcdc-changefeed.service <<UNIT
[Unit]
Description=TiCDC changefeed ledger.* to Redpanda BYOC
After=docker.service network-online.target
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=$HOST_DIR/changefeed.sh
Restart=on-failure
RestartSec=60

[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload
  systemctl enable tidbcdc-changefeed.service
  # --no-block: the service waits for the cluster and the peering.
  systemctl start --no-block tidbcdc-changefeed.service
  log "changefeed service started (journalctl -u tidbcdc-changefeed -f)"
fi
log "setup complete"
