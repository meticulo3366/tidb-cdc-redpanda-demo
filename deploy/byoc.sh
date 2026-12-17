#!/usr/bin/env bash
# Runs ON YOUR LAPTOP. Runs the four pipelines of the AWS deployment on a
# Redpanda BYOC cluster in the same AWS account and region, as managed Redpanda
# Connect pipelines (they appear on the cluster's Connect page in Redpanda
# Cloud):
#
#   cdc-aurora        Aurora PostgreSQL (logical replication) -> aurora.ledger.*
#   apply-tidb        aurora.ledger.* -> TiDB (on the host)
#   msk-ingest        Amazon MSK (mutual TLS) -> TiDB
#   fanout-reporting  tidb.ledger.* (TiCDC) -> reporting PostgreSQL (on the host)
#
# TiDB, TiCDC, reporting PostgreSQL and the load generators stay on the EC2
# host; TiCDC writes its changefeed to the BYOC cluster.
#
# Before: terraform apply in terraform/ with byoc_cluster_id and
# byoc_network_id set (peers the VPCs), deploy/push.sh --sync, rpk cloud login.
#
#   deploy/byoc.sh info                the cluster: state, region, network ID and CIDR
#                                      (works before terraform apply: BYOC_CLUSTER_ID=<id>)
#   deploy/byoc.sh up                  fresh start on BYOC (resets the demo data)
#   deploy/byoc.sh verify              LOAD_SECONDS of load, then verify every row
#   deploy/byoc.sh status              pipeline states
#   deploy/byoc.sh restart <pipeline>  stop and start one managed pipeline
#   deploy/byoc.sh replay [pipeline]   rewind fanout-reporting (default) or apply-tidb to
#                                      offset 0: it re-applies everything Redpanda retains
#   deploy/byoc.sh logs [pipeline]     recent pipeline logs (topic __redpanda.connect.logs)
#   deploy/byoc.sh delete              delete the managed pipelines, leave BYOC mode
#
# The cluster is BYOC_CLUSTER_ID, or byoc_cluster_id from Terraform. The
# Redpanda Cloud token is read from rpk's config and never leaves this
# machine: the brokers are private and reached from the host over the VPC
# peering; if the Data Plane API is private too, calls go through an SSH
# tunnel to the host. Generated passwords live in certs/generated/byoc.env
# (git-ignored) and travel to the API and the host in files, never on a
# command line.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TF="$ROOT/terraform"
KEY="${SSH_KEY:-$HOME/.ssh/tidb-cdc-demo}"
CMD="${1:-}"; ARG="${2:-}"
[[ -n "$CMD" && "$CMD" != -h && "$CMD" != --help ]] || { sed -n '2,32p' "$0"; exit 2; }
for t in jq curl ruby terraform openssl; do command -v "$t" >/dev/null || { echo "missing: $t" >&2; exit 1; }; done

out() { terraform -chdir="$TF" output -raw "$1"; }
ID="${BYOC_CLUSTER_ID:-$(out byoc_cluster_id 2>/dev/null || true)}"
[[ -n "$ID" ]] || { echo "no BYOC cluster: set byoc_cluster_id in terraform/terraform.tfvars and terraform apply, or export BYOC_CLUSTER_ID" >&2; exit 1; }
# The EC2 host, for the commands that use it (info and status work without it).
HOST=$(out host_public_ip 2>/dev/null || true)
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "ubuntu@$HOST")
need_host() { [[ -n "$HOST" ]] || die "no EC2 host in Terraform outputs: run make aws-up first"; }
# Merges the host's .env.byoc into its .env (the BYOC values win).
MERGE_ENV='grep -vE "^(DEMO_MODE|COMPOSE_FILE|HOST_PRIVATE_IP|BYOC_[A-Z]+|REPORTING_(WRITER_)?PASSWORD)=" .env > .env.new && cat .env.byoc >> .env.new && mv .env.new .env && chmod 600 .env'
log() { printf '\033[36m==>\033[0m %s\n' "$*"; }
ok()  { printf '  \033[32mok\033[0m %s\n' "$*"; }
die() { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }

WORK=$(mktemp -d); chmod 700 "$WORK"
cleanup() { [[ -S "$WORK/ctl" ]] && ssh -S "$WORK/ctl" -O exit "ubuntu@$HOST" 2>/dev/null; rm -rf "$WORK"; }
trap cleanup EXIT

# --- Redpanda Cloud token (rpk cloud login) and the cluster -----------------
RPK_YAML="${RPK_CONFIG:-$HOME/Library/Application Support/rpk/rpk.yaml}"
[[ -f "$RPK_YAML" ]] || RPK_YAML="$HOME/.config/rpk/rpk.yaml"
[[ -f "$RPK_YAML" ]] || die "no rpk configuration: run rpk cloud login"
ruby -ryaml -e '
  y = YAML.load_file(ARGV[0]); o = y["current_cloud_auth_org_id"]
  a = (y["cloud_auth"] || []).find { |c| c["org_id"] == o } or abort("no rpk cloud login")
  print "authorization: Bearer #{a["auth_token"]}\n"' "$RPK_YAML" > "$WORK/auth"

curl -sS -o "$WORK/cluster.json" -w '%{http_code}' -H @"$WORK/auth" "https://api.redpanda.com/v1/clusters/$ID" > "$WORK/code" || true
case "$(cat "$WORK/code")" in
  200) ;;
  401) die "the Redpanda Cloud token has expired: run rpk cloud login" ;;
  *) die "cannot read cluster $ID from the Cloud API: HTTP $(cat "$WORK/code") $(head -c 200 "$WORK/cluster.json")" ;;
esac
STATE=$(jq -r .cluster.state "$WORK/cluster.json")
if [[ "$CMD" == info ]]; then
  net=$(jq -r '.cluster.network_id // ""' "$WORK/cluster.json")
  cidr=$(curl -sS -H @"$WORK/auth" "https://api.redpanda.com/v1/networks/$net" | jq -r '.network.cidr_block // "?"')
  jq -r --arg net "$net" --arg cidr "$cidr" '.cluster | "  name        \(.name)\n  cluster id  \(.id)\n  state       \(.state)\n  type        \(.type)  \(.connection_type // "")\n  cloud       \(.cloud_provider)  \(.region)  \(.zones // [] | join(","))\n  tier        \(.throughput_tier // "")\n  network id  \($net)  (byoc_network_id)\n  network     \($cidr)  (must not overlap the demo VPC, 10.60.0.0/16)"' "$WORK/cluster.json"
  exit 0
fi
[[ "$STATE" == STATE_READY ]] || die "cluster $ID is $STATE; wait for STATE_READY"
DP_URL=$(jq -r .cluster.dataplane_api.url "$WORK/cluster.json"); DP_URL=${DP_URL%/}
DP_HOST=${DP_URL#https://}; DP_HOST=${DP_HOST%%/*}
BROKERS=$(jq -r '.cluster.kafka_api.seed_brokers | join(",")' "$WORK/cluster.json")
NAME=$(jq -r .cluster.name "$WORK/cluster.json")

# --- Data Plane API: directly, or through an SSH tunnel to the host when this
# machine cannot reach it (a cluster whose API is private too) -------------
CONNECT_TO=()
if ! curl -s -o /dev/null --max-time 10 -H @"$WORK/auth" "$DP_URL/v1/redpanda-connect/pipelines"; then
  need_host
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
[[ "$code" == 200 ]] || die "Data Plane API answered HTTP $code: $(head -c 300 "$WORK/resp" 2>/dev/null)"

PIPELINES="cdc-aurora apply-tidb msk-ingest fanout-reporting"
describe() {
  case "$1" in
    cdc-aurora) echo "Aurora PostgreSQL logical replication -> topics aurora.ledger.<table>: snapshot, then streaming, one pipeline for every table" ;;
    apply-tidb) echo "aurora.ledger.* -> TiDB: per-key order, idempotent upserts and deletes, one multi-statement transaction per batch" ;;
    msk-ingest) echo "Amazon MSK payments.card-authorizations (mutual TLS) -> TiDB card_authorizations, validated, duplicates ignored" ;;
    fanout-reporting) echo "TiCDC changefeed tidb.ledger.* -> reporting PostgreSQL, PII hashed and masked, derived columns added" ;;
  esac
}
cpu() { case "$1" in cdc-aurora) echo 1 ;; msk-ingest) echo 500m ;; *) echo 2 ;; esac; }
pipeline_id() { jq -r --arg n "$1" '.pipelines[]? | select(.display_name == $n) | .id' "$WORK/list.json" | head -1; }
list_pipelines() { [[ $(api GET /v1/redpanda-connect/pipelines) == 200 ]] && cp "$WORK/resp" "$WORK/list.json"; }
pipeline_state() { [[ $(api GET "/v1/redpanda-connect/pipelines/$1") == 200 ]] && jq -r .pipeline.state "$WORK/resp"; }
wait_state() { # wait_state ID STATE TIMEOUT-SECONDS
  local s="" start=$SECONDS
  while (( SECONDS - start < $3 )); do
    s=$(pipeline_state "$1" || true)
    [[ "$s" == "$2" ]] && return 0
    sleep 3
  done
  die "pipeline $1 is ${s:-unknown}, not $2, after $3 s"
}
on_host() { need_host; "${SSH[@]}" "cd tidb-cdc-redpanda-demo && $*"; }
# rpk on the host, against the BYOC brokers, with the demo user from .env.
# The password reaches the container through the environment, not its arguments.
HOST_RPK='set -a && . ./.env && set +a && RPK_BROKERS="$BYOC_BROKERS" RPK_USER="$BYOC_USER" RPK_PASS="$BYOC_PASSWORD" docker run --rm -e RPK_BROKERS -e RPK_USER -e RPK_PASS -e RPK_SASL_MECHANISM=SCRAM-SHA-256 -e RPK_TLS_ENABLED=true --entrypoint rpk redpandadata/redpanda:${REDPANDA_VERSION:-v26.3.2}'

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
  printf '  %-18s %-16s %s\n' PIPELINE STATE CPU
  jq -r '.pipelines[]? | [.display_name, .state, (.resources.cpu_shares // "")] | @tsv' "$WORK/list.json" \
    | while IFS=$'\t' read -r n s c; do printf '  %-18s %-16s %s\n' "$n" "$s" "$c"; done
}

restart() { # restart NAME: stop, then start; at-least-once delivery means nothing is skipped
  list_pipelines || die "cannot list pipelines"
  local id; id=$(pipeline_id "$1"); [[ -n "$id" ]] || die "no pipeline named $1 (one of: $PIPELINES)"
  log "stopping $1 ($id)"
  code=$(api PUT "/v1/redpanda-connect/pipelines/$id/stop"); [[ "$code" =~ ^2 ]] || die "stop: HTTP $code $(head -c 300 "$WORK/resp")"
  wait_state "$id" STATE_STOPPED 120; ok "$1 stopped"
  log "starting $1"
  code=$(api PUT "/v1/redpanda-connect/pipelines/$id/start"); [[ "$code" =~ ^2 ]] || die "start: HTTP $code $(head -c 300 "$WORK/resp")"
  wait_state "$id" STATE_RUNNING 180; ok "$1 running; it resumes from its committed position"
}

case "$CMD" in
  status) status; exit 0 ;;
  restart) [[ -n "$ARG" ]] || die "usage: deploy/byoc.sh restart <pipeline> ($PIPELINES)"; restart "$ARG"; exit 0 ;;
  replay)
    p="${ARG:-fanout-reporting}"
    case "$p" in fanout-reporting | apply-tidb) ;; *) die "replay works for fanout-reporting or apply-tidb (their consumer groups are on BYOC)" ;; esac
    list_pipelines || die "cannot list pipelines"
    id=$(pipeline_id "$p"); [[ -n "$id" ]] || die "no $p pipeline: deploy/byoc.sh up"
    log "stopping $p"
    code=$(api PUT "/v1/redpanda-connect/pipelines/$id/stop"); [[ "$code" =~ ^2 ]] || die "stop: HTTP $code"
    wait_state "$id" STATE_STOPPED 120
    log "rewinding consumer group $p to the start of every topic it reads"
    on_host "$HOST_RPK group seek $p --to start" >/dev/null
    log "starting $p: it re-applies everything Redpanda retains, idempotently"
    code=$(api PUT "/v1/redpanda-connect/pipelines/$id/start"); [[ "$code" =~ ^2 ]] || die "start: HTTP $code"
    wait_state "$id" STATE_RUNNING 180
    ok "replaying; make verify on the host (or deploy/byoc.sh verify) proves the target matches again"
    exit 0 ;;
  logs)
    list_pipelines || die "cannot list pipelines"
    filter='.'
    if [[ -n "$ARG" ]]; then
      id=$(pipeline_id "$ARG"); [[ -n "$id" ]] || die "no pipeline named $ARG"
      filter="select(.pipeline_id == \"$id\")"
    fi
    jq -r '.pipelines[]? | "\(.id) \(.display_name)"' "$WORK/list.json" > "$WORK/names"
    on_host "$HOST_RPK topic consume __redpanda.connect.logs -o :end -f '%v\n' 2>/dev/null | tail -n ${LOG_LINES:-2000}" \
      | jq -r --rawfile names "$WORK/names" "$filter"' | ($names | split("\n") | map(select(length > 0) | split(" ")) | map({(.[0]): .[1]}) | add) as $n
             | "\(.time[0:19]) \($n[.pipeline_id] // .pipeline_id) \(.level) \(.message)"' 2>/dev/null | tail -n "${LOG_TAIL:-40}"
    exit 0 ;;
  delete)
    log "deleting the managed pipelines on $NAME"; delete_pipelines
    # An inactive replication slot keeps Aurora WAL forever: drop it with the pipeline.
    on_host 'set -a && . ./.env && set +a && PGPASSWORD="$AURORA_PASSWORD" psql "host=$AURORA_HOST user=ledger_admin dbname=ledger sslmode=require" -qtAc "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = '"'"'${CDC_SLOT:-tidbcdc_ingest}'"'"' and not active" >/dev/null && echo "  Aurora replication slot released"'
    on_host 'rm -f .env.byoc'
    echo "Left BYOC mode for the next deploy/push.sh. The host keeps its BYOC .env until then."
    exit 0 ;;
  verify)
    need_host
    log "load for ${LOAD_SECONDS:-120} s at ${LOAD_TPS:-1000} TPS, then verify every row"
    "${SSH[@]}" "cd tidb-cdc-redpanda-demo && LOAD_SECONDS=${LOAD_SECONDS:-120} LOAD_TPS=${LOAD_TPS:-1000} make load >/dev/null && sleep $(( ${LOAD_SECONDS:-120} + 10 )) && make load-stop >/dev/null 2>&1 && make verify"
    exit $? ;;
  up) ;;
  *) die "unknown command: $CMD (info, up, verify, status, restart, replay, logs, delete)" ;;
esac

# --- up --------------------------------------------------------------------
need_host
log "BYOC cluster $NAME ($ID): brokers $BROKERS"

# Passwords, generated once. Hex only: they go into URLs (the TiCDC sink URI).
SECRETS_ENV="$ROOT/certs/generated/byoc.env"
if [[ ! -f "$SECRETS_ENV" ]]; then
  mkdir -p "$(dirname "$SECRETS_ENV")"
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
acl RESOURCE_TYPE_TOPIC bench. RESOURCE_PATTERN_TYPE_PREFIXED OPERATION_ALL
acl RESOURCE_TYPE_GROUP '*' RESOURCE_PATTERN_TYPE_LITERAL OPERATION_ALL
acl RESOURCE_TYPE_TOPIC __redpanda.connect.logs RESOURCE_PATTERN_TYPE_LITERAL OPERATION_READ
acl RESOURCE_TYPE_TOPIC __redpanda.connect.logs RESOURCE_PATTERN_TYPE_LITERAL OPERATION_DESCRIBE
acl RESOURCE_TYPE_CLUSTER kafka-cluster RESOURCE_PATTERN_TYPE_LITERAL OPERATION_DESCRIBE
acl RESOURCE_TYPE_CLUSTER kafka-cluster RESOURCE_PATTERN_TYPE_LITERAL OPERATION_DESCRIBE_CONFIGS
acl RESOURCE_TYPE_CLUSTER kafka-cluster RESOURCE_PATTERN_TYPE_LITERAL OPERATION_IDEMPOTENT_WRITE
ok "user and ACLs (topics aurora.ledger.*, tidb.ledger.* and bench.*, groups, cluster describe and idempotent write, read on the pipeline log topic)"

log "stopping managed pipelines from an earlier run"
delete_pipelines

log "switching the host to BYOC mode"
{ echo "DEMO_MODE=byoc"
  echo "COMPOSE_FILE=docker-compose.yml:deploy/docker-compose.byoc.yml"
  echo "HOST_PRIVATE_IP=$HOST_IP"
  echo "BYOC_BROKERS=$BROKERS"
  echo "BYOC_USER=$BYOC_USER"
  echo "BYOC_PASSWORD=$BYOC_PASSWORD"
  echo "REPORTING_PASSWORD=$REPORTING_PASSWORD"
  echo "REPORTING_WRITER_PASSWORD=$REPORTING_WRITER_PASSWORD"; } > "$WORK/byoc-host.env"
scp -q -i "$KEY" "$WORK/byoc-host.env" "ubuntu@$HOST:tidb-cdc-redpanda-demo/.env.byoc"
rm -f "$WORK/byoc-host.env"
# .env.byoc stays on the host, so push.sh keeps BYOC mode when it rewrites .env.
on_host "chmod 600 .env.byoc && $MERGE_ENV"
"${SSH[@]}" -t 'cd tidb-cdc-redpanda-demo && deploy/reset-aws.sh'

log "TiDB user connect_apply for the managed apply pipelines"
"${SSH[@]}" 'cd tidb-cdc-redpanda-demo && source scripts/lib.sh && tidb_sql' <<SQL
CREATE USER IF NOT EXISTS 'connect_apply'@'%' IDENTIFIED BY '$TIDB_APPLY_PASSWORD';
ALTER USER 'connect_apply'@'%' IDENTIFIED BY '$TIDB_APPLY_PASSWORD';
GRANT SELECT, INSERT, UPDATE, DELETE ON ledger.* TO 'connect_apply'@'%';
SQL
ok "connect_apply can read and write ledger.*"

log "rendering the pipelines for Redpanda Cloud (on the host, from its generated cdc-aurora)"
on_host 'deploy/render-pipelines.sh >/dev/null'
mkdir -p "$WORK/rendered"
for n in $PIPELINES; do
  scp -q -i "$KEY" "ubuntu@$HOST:tidb-cdc-redpanda-demo/deploy/rendered/$n.yaml" "$WORK/rendered/"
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
for n in $PIPELINES; do
  jq -n --arg n "$n" --arg d "$(describe "$n")" --rawfile y "$WORK/rendered/$n.yaml" --arg c "$(cpu "$n")" \
    '{display_name: $n, description: $d, config_yaml: $y,
      resources: {cpu_shares: $c, memory_shares: "1Gi"}, tags: {demo: "tidb-cdc"}}' > "$WORK/p.json"
  code=$(api POST /v1/redpanda-connect/pipelines "$WORK/p.json")
  [[ "$code" =~ ^2 ]] || die "creating pipeline $n: HTTP $code $(head -c 600 "$WORK/resp")"
  ok "created $n ($(jq -r '.id // .pipeline.id' "$WORK/resp"))"
done

log "waiting for the pipelines to run"
# A new pipeline can report STATE_ERROR briefly while it is scheduled; only an
# error that lasts a minute counts. Logs: deploy/byoc.sh logs.
errors=0
for _ in $(seq 60); do
  list_pipelines
  running=$(jq '[.pipelines[]? | select(.state == "STATE_RUNNING")] | length' "$WORK/list.json")
  errored=$(jq -r '.pipelines[]? | select(.state == "STATE_ERROR") | .display_name' "$WORK/list.json" | tr '\n' ' ')
  if [[ -n "$errored" ]]; then errors=$((errors + 1)); else errors=0; fi
  (( errors >= 6 )) && die "pipeline error for a minute: $errored(deploy/byoc.sh logs)"
  (( running >= 4 )) && break
  sleep 10
done
status
cat <<MSG

On Redpanda BYOC. The four pipelines run as managed Redpanda Connect
pipelines on $NAME (Redpanda Cloud, cluster $NAME, Connect); TiCDC on the
host writes its changefeed there. Next:
  deploy/byoc.sh verify     load, then verify every row (docs/DEMO.md)
MSG
