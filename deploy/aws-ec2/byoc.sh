#!/usr/bin/env bash
# Runs ON YOUR LAPTOP. Moves the four pipelines of the AWS deployment onto a
# Redpanda BYOC cluster in the same AWS account and region, as managed
# Redpanda Connect pipelines:
#
#   cdc-aurora        Aurora PostgreSQL -> BYOC topics aurora.ledger.*
#   apply-tidb        aurora.ledger.* -> TiDB (on the host)
#   msk-ingest        Amazon MSK (mutual TLS) -> TiDB
#   fanout-reporting  tidb.ledger.* (TiCDC) -> reporting PostgreSQL (host)
#
# TiDB, TiCDC, reporting PostgreSQL and the load generators stay on the host;
# TiCDC writes its changefeed to the BYOC cluster.
#
# Before: terraform apply in deploy/aws-ec2/terraform with byoc_network_id
# set (peers the VPCs), deploy/aws-ec2/push.sh, and `rpk cloud login`.
#
#   deploy/aws-ec2/byoc.sh up <redpanda-id>       # fresh start on BYOC
#   deploy/aws-ec2/byoc.sh verify <redpanda-id>   # load for LOAD_SECONDS, then make verify
#   deploy/aws-ec2/byoc.sh status <redpanda-id>   # pipeline states
#   deploy/aws-ec2/byoc.sh delete <redpanda-id>   # delete the managed pipelines
#
# `up` destroys and recreates the demo data (deploy/aws-ec2/reset-aws.sh).
# The Redpanda Cloud token is read from rpk's config and never leaves this
# machine. The brokers are private (reached over the VPC peering); if the
# Data Plane API is private too, calls go through an SSH tunnel to the host.
# Passwords are generated once into
# certs/generated/byoc.env (git-ignored) and travel to the API in files.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TF="$ROOT/deploy/aws-ec2/terraform"
KEY="${SSH_KEY:-$HOME/.ssh/tidb-cdc-demo}"
CMD="${1:-}"; ID="${2:-}"
[[ -n "$CMD" && -n "$ID" ]] || { sed -n '2,27p' "$0"; exit 2; }
for t in jq curl ruby terraform openssl; do command -v "$t" >/dev/null || { echo "missing: $t" >&2; exit 1; }; done

out() { terraform -chdir="$TF" output -raw "$1"; }
HOST=$(out host_public_ip)
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "ubuntu@$HOST")
# Merges the host's .env.byoc into its .env (the later COMPOSE_FILE wins).
MERGE_ENV='grep -vE "^(COMPOSE_FILE|HOST_PRIVATE_IP|BYOC_[A-Z]+|REPORTING_(WRITER_)?PASSWORD)=" .env > .env.new && cat .env.byoc >> .env.new && mv .env.new .env && chmod 600 .env'
log() { printf '\033[36m==>\033[0m %s\n' "$*"; }
ok()  { printf '  \033[32mok\033[0m %s\n' "$*"; }
die() { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }

WORK=$(mktemp -d); chmod 700 "$WORK"
cleanup() { [[ -S "$WORK/ctl" ]] && ssh -S "$WORK/ctl" -O exit "ubuntu@$HOST" 2>/dev/null; rm -rf "$WORK"; }
trap cleanup EXIT

# --- Redpanda Cloud token (rpk cloud login) and the cluster -----------------
RPK_YAML="${RPK_CONFIG:-$HOME/Library/Application Support/rpk/rpk.yaml}"
[[ -f "$RPK_YAML" ]] || RPK_YAML="$HOME/.config/rpk/rpk.yaml"
ruby -ryaml -e '
  y = YAML.load_file(ARGV[0]); o = y["current_cloud_auth_org_id"]
  a = (y["cloud_auth"] || []).find { |c| c["org_id"] == o } or abort("no rpk cloud login")
  print "authorization: Bearer #{a["auth_token"]}\n"' "$RPK_YAML" > "$WORK/auth"

curl -sS --fail-with-body -H @"$WORK/auth" "https://api.redpanda.com/v1/clusters/$ID" > "$WORK/cluster.json" \
  || die "cannot read cluster $ID from the Cloud API (rpk cloud login again?)"
STATE=$(jq -r .cluster.state "$WORK/cluster.json")
[[ "$STATE" == STATE_READY ]] || die "cluster $ID is $STATE; wait for STATE_READY"
DP_URL=$(jq -r .cluster.dataplane_api.url "$WORK/cluster.json"); DP_URL=${DP_URL%/}
DP_HOST=${DP_URL#https://}; DP_HOST=${DP_HOST%%/*}
BROKERS=$(jq -r '.cluster.kafka_api.seed_brokers | join(",")' "$WORK/cluster.json")
NAME=$(jq -r .cluster.name "$WORK/cluster.json")

# --- Data Plane API: directly, or through an SSH tunnel to the host when this
# machine cannot reach it (a cluster whose API is private too) -------------
CONNECT_TO=()
if ! curl -s -o /dev/null --max-time 10 -H @"$WORK/auth" "$DP_URL/v1/redpanda-connect/pipelines"; then
  ssh -i "$KEY" -o ConnectTimeout=10 -o ExitOnForwardFailure=yes -M -S "$WORK/ctl" -f -N \
    -L "127.0.0.1:18443:$DP_HOST:443" "ubuntu@$HOST"
  CONNECT_TO=(--connect-to "$DP_HOST:443:127.0.0.1:18443")
fi
api() { # api METHOD PATH [JSON-FILE]: response body in $WORK/resp, HTTP status on stdout
  local args=(-sS -o "$WORK/resp" -w '%{http_code}' -X "$1" "$DP_URL$2" -H @"$WORK/auth"
    ${CONNECT_TO[@]+"${CONNECT_TO[@]}"} --max-time 60)
  [[ -n "${3:-}" ]] && args+=(-H 'content-type: application/json' --data @"$3")
  curl "${args[@]}"
}
code=$(api GET /v1/redpanda-connect/pipelines) || true
[[ "$code" == 200 ]] || die "Data Plane API answered HTTP $code: $(head -c 300 "$WORK/resp" 2>/dev/null) (is the VPC peering applied? terraform output byoc_peering_id)"

PIPELINES="cdc-aurora apply-tidb msk-ingest fanout-reporting"
pipeline_id() { jq -r --arg n "$1" '.pipelines[]? | select(.display_name == $n) | .id' "$WORK/list.json" | head -1; }
list_pipelines() { [[ $(api GET /v1/redpanda-connect/pipelines) == 200 ]] && cp "$WORK/resp" "$WORK/list.json"; }

delete_pipelines() {
  list_pipelines || die "cannot list pipelines"
  local n id
  for n in $PIPELINES; do
    id=$(pipeline_id "$n"); [[ -z "$id" ]] && continue
    code=$(api DELETE "/v1/redpanda-connect/pipelines/$id")
    [[ "$code" =~ ^2 ]] || die "deleting pipeline $n: HTTP $code $(head -c 300 "$WORK/resp")"
    ok "deleted pipeline $n ($id)"
  done
  # Wait until they are gone, so cdc-aurora's replication slot is released.
  for _ in $(seq 60); do
    list_pipelines; local left=0
    for n in $PIPELINES; do [[ -n "$(pipeline_id "$n")" ]] && left=1; done
    (( left )) || return 0
    sleep 5
  done
  die "pipelines still present after 5 minutes"
}

status() {
  list_pipelines || die "cannot list pipelines"
  jq -r '.pipelines[]? | "  \(.display_name)\t\(.state)\t\(.resources.cpu_shares // "")\t\(.status.error // "")"' "$WORK/list.json"
}

case "$CMD" in
  status) status; exit 0 ;;
  delete)
    log "deleting the managed pipelines on $NAME"; delete_pipelines
    "${SSH[@]}" 'cd tidb-cdc-redpanda-demo && rm -f .env.byoc'
    echo "BYOC mode stays on the host until push.sh rewrites .env; then make reset brings the local pipelines back."
    exit 0 ;;
  verify)
    log "load for ${LOAD_SECONDS:-120} s at ${LOAD_TPS:-1000} TPS, then verify every row"
    "${SSH[@]}" "cd tidb-cdc-redpanda-demo && LOAD_SECONDS=${LOAD_SECONDS:-120} LOAD_TPS=${LOAD_TPS:-1000} make load >/dev/null && sleep $(( ${LOAD_SECONDS:-120} + 10 )) && make load-stop >/dev/null 2>&1 && make verify"
    exit $? ;;
  up) ;;
  *) die "unknown command: $CMD" ;;
esac

# --- up --------------------------------------------------------------------
log "BYOC cluster $NAME ($ID): brokers $BROKERS"

# Passwords, generated once. Hex only: they go into URLs (the TiCDC sink URI).
SECRETS_ENV="$ROOT/certs/generated/byoc.env"
if [[ ! -f "$SECRETS_ENV" ]]; then
  umask 077
  { echo "BYOC_USER=tidb-cdc"
    echo "BYOC_PASSWORD=$(openssl rand -hex 20)"
    echo "TIDB_APPLY_PASSWORD=$(openssl rand -hex 20)"
    echo "REPORTING_PASSWORD=$(openssl rand -hex 20)"
    echo "REPORTING_WRITER_PASSWORD=$(openssl rand -hex 20)"; } > "$SECRETS_ENV"
fi
# shellcheck disable=SC1090
source "$SECRETS_ENV"
HOST_IP=$(out host_private_ip)
AURORA_HOST=$(out aurora_endpoint)

log "Kafka user $BYOC_USER and its ACLs"
jq -n --arg n "$BYOC_USER" --arg p "$BYOC_PASSWORD" \
  '{name: $n, password: $p, mechanism: "SASL_MECHANISM_SCRAM_SHA_256"}' > "$WORK/user.json"
code=$(api POST /v1/users "$WORK/user.json")
if [[ "$code" == 409 ]] || grep -qi 'already exists' "$WORK/resp"; then
  jq -n --arg n "$BYOC_USER" --arg p "$BYOC_PASSWORD" \
    '{user: {name: $n, password: $p, mechanism: "SASL_MECHANISM_SCRAM_SHA_256"}}' > "$WORK/user.json"
  code=$(api PUT "/v1/users/$BYOC_USER" "$WORK/user.json")
fi
[[ "$code" =~ ^2 ]] || die "creating user $BYOC_USER: HTTP $code $(head -c 300 "$WORK/resp")"
rm -f "$WORK/user.json"
acl() { # resource_type name pattern operation
  jq -n --arg t "$1" --arg n "$2" --arg p "$3" --arg o "$4" --arg u "User:$BYOC_USER" \
    '{resource_type: $t, resource_name: $n, resource_pattern_type: $p, principal: $u, host: "*",
      operation: $o, permission_type: "PERMISSION_TYPE_ALLOW"}' > "$WORK/acl.json"
  code=$(api POST /v1/acls "$WORK/acl.json")
  [[ "$code" =~ ^2 ]] || die "ACL $1 $2 $4: HTTP $code $(head -c 300 "$WORK/resp")"
}
acl RESOURCE_TYPE_TOPIC aurora.ledger. RESOURCE_PATTERN_TYPE_PREFIXED OPERATION_ALL
acl RESOURCE_TYPE_TOPIC tidb.ledger. RESOURCE_PATTERN_TYPE_PREFIXED OPERATION_ALL
acl RESOURCE_TYPE_GROUP '*' RESOURCE_PATTERN_TYPE_LITERAL OPERATION_ALL
acl RESOURCE_TYPE_TOPIC __redpanda.connect.logs RESOURCE_PATTERN_TYPE_LITERAL OPERATION_READ
acl RESOURCE_TYPE_TOPIC __redpanda.connect.logs RESOURCE_PATTERN_TYPE_LITERAL OPERATION_DESCRIBE
acl RESOURCE_TYPE_CLUSTER kafka-cluster RESOURCE_PATTERN_TYPE_LITERAL OPERATION_DESCRIBE
acl RESOURCE_TYPE_CLUSTER kafka-cluster RESOURCE_PATTERN_TYPE_LITERAL OPERATION_DESCRIBE_CONFIGS
acl RESOURCE_TYPE_CLUSTER kafka-cluster RESOURCE_PATTERN_TYPE_LITERAL OPERATION_IDEMPOTENT_WRITE
ok "user and ACLs (topics aurora.ledger.* and tidb.ledger.*, groups, cluster describe and idempotent write, read on the pipeline log topic)"

log "stopping managed pipelines from an earlier run"
delete_pipelines

log "switching the host to BYOC mode"
{ echo "COMPOSE_FILE=docker-compose.yml:deploy/aws-ec2/docker-compose.aws.yml:deploy/aws-ec2/docker-compose.byoc.yml"
  echo "HOST_PRIVATE_IP=$HOST_IP"
  echo "BYOC_BROKERS=$BROKERS"
  echo "BYOC_USER=$BYOC_USER"
  echo "BYOC_PASSWORD=$BYOC_PASSWORD"
  echo "REPORTING_PASSWORD=$REPORTING_PASSWORD"
  echo "REPORTING_WRITER_PASSWORD=$REPORTING_WRITER_PASSWORD"; } > "$WORK/byoc-host.env"
scp -q -i "$KEY" "$WORK/byoc-host.env" "ubuntu@$HOST:tidb-cdc-redpanda-demo/.env.byoc"
rm -f "$WORK/byoc-host.env"
# .env.byoc stays on the host, so push.sh keeps BYOC mode when it rewrites .env.
"${SSH[@]}" "cd tidb-cdc-redpanda-demo && chmod 600 .env.byoc && $MERGE_ENV"
"${SSH[@]}" -t 'cd tidb-cdc-redpanda-demo && deploy/aws-ec2/reset-aws.sh'

log "TiDB user connect_apply for the managed apply pipelines"
"${SSH[@]}" 'cd tidb-cdc-redpanda-demo && source scripts/lib.sh && tidb_sql' <<SQL
CREATE USER IF NOT EXISTS 'connect_apply'@'%' IDENTIFIED BY '$TIDB_APPLY_PASSWORD';
ALTER USER 'connect_apply'@'%' IDENTIFIED BY '$TIDB_APPLY_PASSWORD';
GRANT SELECT, INSERT, UPDATE, DELETE ON ledger.* TO 'connect_apply'@'%';
SQL
ok "connect_apply can read and write ledger.*"

log "rendering the pipelines for Redpanda Cloud (on the host, from its generated cdc-aurora)"
"${SSH[@]}" 'cd tidb-cdc-redpanda-demo && deploy/aws/render-pipelines.sh >/dev/null'
mkdir -p "$WORK/rendered"
for n in $PIPELINES; do
  scp -q -i "$KEY" "ubuntu@$HOST:tidb-cdc-redpanda-demo/deploy/aws/rendered/$n.yaml" "$WORK/rendered/"
done
ok "rendered: $PIPELINES"

log "pipeline secrets (scope Redpanda Connect)"
{ out client_cert_pem; echo; out client_cert_chain_pem; echo; } > "$WORK/MSK_CLIENT_CERT_PEM"
out client_key_pem > "$WORK/MSK_CLIENT_KEY_PEM"
out msk_bootstrap_brokers_tls > "$WORK/MSK_BROKERS"
printf 'postgres://cdc_reader:%s@%s:5432/ledger?sslmode=require' "$(out cdc_password)" "$AURORA_HOST" > "$WORK/AURORA_DSN"
printf 'connect_apply:%s@tcp(%s:4000)/ledger?interpolateParams=true&multiStatements=true&time_zone=%%27%%2B00%%3A00%%27&maxAllowedPacket=67108864' \
  "$TIDB_APPLY_PASSWORD" "$HOST_IP" > "$WORK/TIDB_DSN"
printf 'postgres://reporting_writer:%s@%s:15433/analytics?sslmode=disable' "$REPORTING_WRITER_PASSWORD" "$HOST_IP" > "$WORK/REPORTING_DSN"
for p in CDC_AURORA APPLY_TIDB FANOUT_REPORTING; do
  printf '%s' "$BYOC_USER" > "$WORK/RP_USER_$p"; printf '%s' "$BYOC_PASSWORD" > "$WORK/RP_PASSWORD_$p"
done
secret() { # secret NAME: value read from $WORK/NAME
  base64 < "$WORK/$1" | tr -d '\n' > "$WORK/b64"
  jq -n --arg id "$1" --rawfile d "$WORK/b64" '{id: $id, scopes: ["SCOPE_REDPANDA_CONNECT"], secret_data: $d}' > "$WORK/s.json"
  code=$(api POST /v1/secrets "$WORK/s.json")
  if [[ "$code" == 409 ]] || grep -qi 'already exists' "$WORK/resp"; then
    jq -n --rawfile d "$WORK/b64" '{scopes: ["SCOPE_REDPANDA_CONNECT"], secret_data: $d}' > "$WORK/s.json"
    code=$(api PUT "/v1/secrets/$1" "$WORK/s.json")
  fi
  rm -f "$WORK/s.json" "$WORK/b64" "$WORK/$1"
  [[ "$code" =~ ^2 ]] || die "secret $1: HTTP $code $(head -c 300 "$WORK/resp")"
}
needed=$(cat "$WORK"/rendered/*.yaml | grep -oE '\$\{secrets\.[A-Z0-9_]+\}' | sed -E 's/\$\{secrets\.(.*)\}/\1/' | sort -u)
for s in $needed; do
  [[ -f "$WORK/$s" ]] || die "no value for secret $s"
  secret "$s"
done
rm -f "$WORK"/MSK_* "$WORK"/RP_* "$WORK"/*_DSN
ok "secrets: $(echo $needed)"

log "creating the managed pipelines"
cpu() { case "$1" in cdc-aurora) echo 1 ;; msk-ingest) echo 500m ;; *) echo 2 ;; esac; }
for n in $PIPELINES; do
  jq -n --arg n "$n" --rawfile y "$WORK/rendered/$n.yaml" --arg c "$(cpu "$n")" \
    '{display_name: $n, description: "TiDB CDC demo", config_yaml: $y,
      resources: {cpu_shares: $c, memory_shares: "1Gi"}, tags: {demo: "tidb-cdc"}}' > "$WORK/p.json"
  code=$(api POST /v1/redpanda-connect/pipelines "$WORK/p.json")
  [[ "$code" =~ ^2 ]] || die "creating pipeline $n: HTTP $code $(head -c 600 "$WORK/resp")"
  ok "created $n ($(jq -r '.id // .pipeline.id' "$WORK/resp"))"
done

log "waiting for the pipelines to run"
# A new pipeline can report STATE_ERROR briefly while it is scheduled; only an
# error that lasts a minute counts. Logs: topic __redpanda.connect.logs.
errors=0
for _ in $(seq 60); do
  list_pipelines
  running=$(jq '[.pipelines[]? | select(.state == "STATE_RUNNING")] | length' "$WORK/list.json")
  errored=$(jq -r '.pipelines[]? | select(.state == "STATE_ERROR") | "\(.display_name): \(.status.error // "")"' "$WORK/list.json")
  if [[ -n "$errored" ]]; then errors=$((errors + 1)); else errors=0; fi
  (( errors >= 6 )) && die "pipeline error for a minute (see topic __redpanda.connect.logs): $errored"
  (( running >= 4 )) && break
  sleep 10
done
status
cat <<MSG

On BYOC. The four pipelines run as managed Redpanda Connect pipelines on
$NAME; TiCDC on the host writes its changefeed there. Next:
  deploy/aws-ec2/byoc.sh verify $ID     # load, then verify every row
MSG
