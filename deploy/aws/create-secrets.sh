#!/usr/bin/env bash
# Creates or updates the Redpanda Cloud secrets the pipelines reference as
# ${secrets.NAME}, in the BYOC cluster's secrets store, through the Data Plane
# API (POST /v1/secrets, PUT /v1/secrets/{id}, scope SCOPE_REDPANDA_CONNECT).
#
# Why a script: the redpanda_secret Terraform resource takes secret_data as a
# write-only attribute, which needs Terraform 1.11 or later. On Terraform
# 1.11+ you can replace this script with redpanda_secret resources.
#
# Inputs:
#   terraform output -json pipeline_secrets   (values, from deploy/aws/terraform)
#   terraform output -raw redpanda_cluster_api_url
#   rendered/secrets-required.txt             (names, from render-pipelines.sh)
#   REDPANDA_CLIENT_ID / REDPANDA_CLIENT_SECRET (a Redpanda Cloud service
#   account, the same one the Terraform provider uses)
#
# Values never appear on a command line: they travel through pipes and files
# in a private temporary directory. Changed values take effect when a
# pipeline restarts (Redpanda documents this); the script lists which ones.
#
# Usage: deploy/aws/create-secrets.sh [--dry-run]
# Equivalent manual command per secret (needs an rpk cloud profile for the
# cluster): rpk security secret create --name NAME --value VALUE --scopes redpanda_connect
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
TF_DIR=${TF_DIR:-$SCRIPT_DIR/terraform}
REQUIRED=${SECRETS_REQUIRED_FILE:-$SCRIPT_DIR/rendered/secrets-required.txt}
TOKEN_URL=${REDPANDA_TOKEN_URL:-https://auth.prd.cloud.redpanda.com/oauth/token}
AUDIENCE=${REDPANDA_AUDIENCE:-cloudv2-production.redpanda.cloud}
DRY_RUN=0
[[ "${1:-}" == "--dry-run" ]] && DRY_RUN=1

for tool in terraform jq curl base64; do
  command -v "$tool" >/dev/null 2>&1 || { echo "missing tool: $tool" >&2; exit 1; }
done

WORK=$(mktemp -d)
chmod 0700 "$WORK"
trap 'rm -rf "$WORK"' EXIT

terraform -chdir="$TF_DIR" output -json pipeline_secrets >"$WORK/values.json"
API_URL=$(terraform -chdir="$TF_DIR" output -raw redpanda_cluster_api_url)
API_URL=${API_URL%/}
[[ -n "$API_URL" ]] || { echo "redpanda_cluster_api_url is empty; apply the cluster first" >&2; exit 1; }

# Every secret a rendered pipeline references must have a value.
if [[ -f "$REQUIRED" ]]; then
  missing=""
  while IFS= read -r name; do
    [[ -z "$name" ]] && continue
    jq -e --arg n "$name" 'has($n)' "$WORK/values.json" >/dev/null || missing="$missing $name"
  done <"$REQUIRED"
  if [[ -n "$missing" ]]; then
    echo "no value in output.pipeline_secrets for:$missing" >&2
    echo "(enable_msk off while msk-ingest or legacy-producer is rendered is fine: those pipelines are not deployed)" >&2
    case "$missing" in *RP_*|*AURORA_DSN*|*TIDB_DSN*|*REPORTING_DSN*) exit 1 ;; esac
  fi
else
  echo "warning: $REQUIRED not found; run render-pipelines.sh first" >&2
fi

names=$(jq -r 'keys[]' "$WORK/values.json")
if ((DRY_RUN)); then
  echo "would create or update in $API_URL:"
  printf '  %s\n' $names
  exit 0
fi

: "${REDPANDA_CLIENT_ID:?set REDPANDA_CLIENT_ID (Redpanda Cloud service account)}"
: "${REDPANDA_CLIENT_SECRET:?set REDPANDA_CLIENT_SECRET}"

# OAuth client-credentials token (valid about 24 hours). Form fields are
# URL-encoded by jq from the environment and sent from a file, so the client
# secret is not on a command line.
export AUDIENCE
jq -rn '"grant_type=client_credentials"
  + "&audience=" + (env.AUDIENCE | @uri)
  + "&client_id=" + (env.REDPANDA_CLIENT_ID | @uri)
  + "&client_secret=" + (env.REDPANDA_CLIENT_SECRET | @uri)' | tr -d '\n' >"$WORK/token-form"
curl -sS --fail-with-body -X POST "$TOKEN_URL" \
  -H 'content-type: application/x-www-form-urlencoded' \
  --data @"$WORK/token-form" -o "$WORK/token.json"
printf 'authorization: Bearer %s\n' "$(jq -r .access_token "$WORK/token.json")" >"$WORK/auth-header"
rm -f "$WORK/token.json" "$WORK/token-form"

upsert() { # name; value read from values.json
  local name=$1 code
  jq -j --arg n "$name" '.[$n]' "$WORK/values.json" | base64 | tr -d '\n' >"$WORK/b64"
  jq -n --arg id "$name" --rawfile data "$WORK/b64" \
    '{id: $id, scopes: ["SCOPE_REDPANDA_CONNECT"], secret_data: $data}' >"$WORK/create.json"
  code=$(curl -sS -o "$WORK/resp" -w '%{http_code}' -X POST "$API_URL/v1/secrets" \
    -H @"$WORK/auth-header" -H 'content-type: application/json' --data @"$WORK/create.json")
  if [[ "$code" =~ ^2 ]]; then
    echo "created  $name"
    return 0
  fi
  if [[ "$code" == "409" ]] || grep -qi 'already exists' "$WORK/resp"; then
    jq -n --rawfile data "$WORK/b64" \
      '{scopes: ["SCOPE_REDPANDA_CONNECT"], secret_data: $data}' >"$WORK/update.json"
    code=$(curl -sS -o "$WORK/resp" -w '%{http_code}' -X PUT "$API_URL/v1/secrets/$name" \
      -H @"$WORK/auth-header" -H 'content-type: application/json' --data @"$WORK/update.json")
    if [[ "$code" =~ ^2 ]]; then
      echo "updated  $name (restart pipelines that use it)"
      return 0
    fi
  fi
  echo "failed   $name: HTTP $code $(head -c 300 "$WORK/resp")" >&2
  return 1
}

failed=0
for name in $names; do
  upsert "$name" || failed=1
done
rm -f "$WORK/b64" "$WORK"/*.json
exit "$failed"
