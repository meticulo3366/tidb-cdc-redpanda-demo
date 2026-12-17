#!/usr/bin/env bash
# Plans, applies or destroys deploy/aws/terraform in the order this demo
# needs, and is safe to re-run.
#
#   phase 1  only while the Redpanda cluster is not in state: everything
#            except the BYOC peering and the pipelines. The peering looks
#            up the Redpanda VPC by the network ID, which is unknown until
#            the cluster exists.
#   phase 2  pipeline secrets into the Redpanda secrets store
#            (create-secrets.sh), so pipelines start with their secrets.
#   phase 3  the full configuration: peering, routes, pipelines.
#
# Usage: deploy/aws/apply.sh [--plan | --destroy]
# Environment:
#   TFVARS=path      tfvars file (default terraform/terraform.tfvars)
#   APPROVE=yes      pass -auto-approve (default: Terraform asks)
#   AWS_PROFILE      exported to AWS_ACCESS_KEY_ID etc. when those are unset:
#                    the Redpanda provider runs the BYOC agent with them
#   REDPANDA_CLIENT_ID, REDPANDA_CLIENT_SECRET   Redpanda Cloud service account
set -euo pipefail
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
TF_DIR=$SCRIPT_DIR/terraform
TFVARS=${TFVARS:-$TF_DIR/terraform.tfvars}
MODE=apply
case "${1:-}" in
  "") ;;
  --plan) MODE=plan ;;
  --destroy) MODE=destroy ;;
  *) echo "usage: $0 [--plan | --destroy]" >&2; exit 2 ;;
esac

tf() { terraform -chdir="$TF_DIR" "$@"; }

[[ -f "$TFVARS" ]] || {
  echo "missing $TFVARS: cp $TF_DIR/terraform.tfvars.example $TF_DIR/terraform.tfvars and edit it" >&2
  exit 1
}
TFVARS=$(cd "$(dirname "$TFVARS")" && pwd)/$(basename "$TFVARS")
: "${REDPANDA_CLIENT_ID:?set REDPANDA_CLIENT_ID and REDPANDA_CLIENT_SECRET (Redpanda Cloud service account)}"
: "${REDPANDA_CLIENT_SECRET:?set REDPANDA_CLIENT_SECRET}"

# The Redpanda provider's BYOC agent reads AWS keys from the environment.
if [[ -z "${AWS_ACCESS_KEY_ID:-}" ]] && command -v aws >/dev/null 2>&1; then
  if creds=$(aws configure export-credentials ${AWS_PROFILE:+--profile "$AWS_PROFILE"} --format env 2>/dev/null); then
    eval "$creds"
  else
    echo "note: could not export AWS credentials (aws sso login?); continuing with the default chain" >&2
  fi
fi

args=(-var-file="$TFVARS" -input=false)
approve=()
[[ "${APPROVE:-}" == "yes" ]] && approve=(-auto-approve)

has_cluster() { tf state list 2>/dev/null | grep -qx 'redpanda_cluster.this'; }

case "$MODE" in
  plan)
    if has_cluster; then
      tf plan "${args[@]}"
    else
      echo "plan of phase 1 (no cluster in state yet: peering and pipelines come in phase 3)"
      tf plan "${args[@]}" -var enable_byoc_peering=false -var deploy_pipelines=false
    fi
    ;;
  apply)
    if ! has_cluster; then
      echo "== phase 1/3: VPC, Aurora, RDS, TiDB host, MSK (if enabled), Redpanda BYOC cluster, topics, users, ACLs"
      echo "   The BYOC cluster takes a while to create; Terraform waits for it."
      tf apply "${args[@]}" ${approve[@]+"${approve[@]}"} -var enable_byoc_peering=false -var deploy_pipelines=false
    fi
    echo "== phase 2/3: pipeline secrets"
    "$SCRIPT_DIR/create-secrets.sh"
    echo "== phase 3/3: VPC peering, routes, pipelines"
    tf apply "${args[@]}" ${approve[@]+"${approve[@]}"}
    echo "== done. Outputs: make -C deploy/aws aws-output"
    ;;
  destroy)
    echo "Destroys every resource in this configuration, including the Redpanda BYOC cluster and its data."
    tf destroy "${args[@]}" ${approve[@]+"${approve[@]}"}
    ;;
esac
