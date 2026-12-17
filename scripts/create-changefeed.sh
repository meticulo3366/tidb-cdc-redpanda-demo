#!/bin/sh
# Creates the TiCDC changefeed ledger.* -> Redpanda once. Idempotent.
set -eu
SERVER=http://ticdc:8300
ID=ledger-to-redpanda
# CHANGEFEED_SINK points it at another cluster (BYOC mode: deploy/aws-ec2/docker-compose.byoc.yml).
SINK="${CHANGEFEED_SINK:-kafka://redpanda-0:9092,redpanda-1:9092,redpanda-2:9092/tidb.ledger._default?protocol=canal-json&enable-tidb-extension=true&kafka-version=3.7.0&partition-num=1&replication-factor=3&max-message-bytes=4194304&required-acks=-1&compression=lz4}"

until curl -sf "$SERVER/api/v2/health" >/dev/null; do sleep 2; done
if /cdc cli changefeed query --server="$SERVER" --changefeed-id="$ID" >/dev/null 2>&1; then
  state=$(/cdc cli changefeed query --server="$SERVER" --changefeed-id="$ID" 2>/dev/null | grep -m1 '"state"' | tr -d ' ",' | cut -d: -f2)
  echo "changefeed $ID exists (state: ${state:-unknown})"
  if [ "${state:-}" = "stopped" ] || [ "${state:-}" = "failed" ]; then
    /cdc cli changefeed resume --server="$SERVER" --changefeed-id="$ID"
    echo "changefeed $ID resumed"
  fi
  exit 0
fi
i=0
until out=$(/cdc cli changefeed create --server="$SERVER" --changefeed-id="$ID" \
  --sink-uri="$SINK" --config=/config/changefeed.toml 2>&1); do
  i=$((i + 1))
  if [ "$i" -ge 10 ]; then echo "$out" >&2; exit 1; fi
  sleep 3   # TiCDC can be healthy before its owner is elected
done
echo "changefeed $ID created: ledger.* -> tidb.ledger.<table> (canal-json, partitioned by primary key)"
