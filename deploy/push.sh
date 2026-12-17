#!/usr/bin/env bash
# Runs ON YOUR LAPTOP after `terraform apply` in terraform/. Copies this
# repository and the MSK client certificate (built from Terraform outputs) to
# the EC2 host, and writes the host's .env (mode 600) with the Aurora and MSK
# endpoints and passwords.
#
#   deploy/push.sh --sync   sync only; then deploy/byoc.sh up runs the
#                           pipelines on Redpanda BYOC (the main path)
#   deploy/push.sh          sync, then run the self-managed stack on the host:
#                           Redpanda and the pipelines in Docker (DEMO_MODE=aws;
#                           needs license/redpanda.license)
#
# Safe to re-run after any change in this checkout. A host in BYOC mode stays
# in BYOC mode (its .env.byoc is re-applied).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TF="$ROOT/terraform"
KEY="${SSH_KEY:-$HOME/.ssh/tidb-cdc-demo}"
LICENSE="${REDPANDA_LICENSE_FILE:-$ROOT/license/redpanda.license}"
SYNC_ONLY=0
case "${1:-}" in
  --sync) SYNC_ONLY=1 ;;
  "") [[ -f "$LICENSE" ]] || { echo "no Redpanda license at $LICENSE: the self-managed mode runs postgres_cdc on the host (license/README.md). For Redpanda BYOC use: deploy/push.sh --sync && deploy/byoc.sh up" >&2; exit 1; } ;;
  -h | --help) sed -n '2,15p' "$0"; exit 0 ;;
  *) echo "unknown argument: $1" >&2; exit 2 ;;
esac

out() { terraform -chdir="$TF" output -raw "$1"; }
HOST=$(out host_public_ip)
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "ubuntu@$HOST")

echo "==> waiting for the host to finish bootstrapping ($HOST)"
until "${SSH[@]}" test -f /var/tmp/bootstrap-done 2>/dev/null; do sleep 10; done

echo "==> building the MSK client material from Terraform outputs"
CERTS=$(mktemp -d); trap 'rm -rf "$CERTS"' EXIT
umask 077
out client_key_pem > "$CERTS/client.key"
{ out client_cert_pem; echo; out client_cert_chain_pem; echo; } > "$CERTS/client.crt"
openssl pkcs8 -topk8 -nocrypt -in "$CERTS/client.key" -out "$CERTS/client.pk8.key"
cat "$CERTS/client.pk8.key" "$CERTS/client.crt" > "$CERTS/client.pem"
cat > "$CERTS/msk-client.properties" <<'PROPS'
# Kafka CLI against Amazon MSK with TLS client authentication. Brokers use
# public ACM certificates, so the JVM's default truststore is enough.
security.protocol=SSL
ssl.keystore.type=PEM
ssl.keystore.location=/certs/client.pem
PROPS
cat > "$CERTS/env" <<ENV
DEMO_MODE=aws
COMPOSE_FILE=docker-compose.yml
AURORA_HOST=$(out aurora_endpoint)
AURORA_SSLMODE=require
AURORA_PASSWORD=$(out aurora_admin_password)
CDC_PASSWORD=$(out cdc_password)
MSK_BROKERS=$(out msk_bootstrap_brokers_tls)
ENV

echo "==> syncing the repository to the host"
rsync -az --delete -e "ssh -i $KEY -o StrictHostKeyChecking=accept-new" \
  --exclude .git --exclude '.terraform' --exclude '*.tfstate*' --exclude 'tf.plan' \
  --exclude 'terraform.tfvars' --exclude 'certs/generated' --exclude 'license/*.license' \
  --exclude 'connect/generated/*.yaml' --exclude 'config/generated/*.*' --exclude 'deploy/rendered' \
  --exclude '.env' --exclude '.env.byoc' --exclude '__pycache__' \
  "$ROOT/" "ubuntu@$HOST:tidb-cdc-redpanda-demo/"
"${SSH[@]}" 'mkdir -p tidb-cdc-redpanda-demo/certs/generated tidb-cdc-redpanda-demo/license'
if [[ -f "$LICENSE" ]]; then
  scp -q -i "$KEY" "$LICENSE" "ubuntu@$HOST:tidb-cdc-redpanda-demo/license/redpanda.license"
fi
scp -q -i "$KEY" "$CERTS/client.key" "$CERTS/client.crt" "$CERTS/client.pk8.key" "$CERTS/client.pem" \
  "$CERTS/msk-client.properties" "ubuntu@$HOST:tidb-cdc-redpanda-demo/certs/generated/"
scp -q -i "$KEY" "$CERTS/env" "ubuntu@$HOST:tidb-cdc-redpanda-demo/.env"
# BYOC mode (deploy/byoc.sh) survives a push: re-apply its settings.
"${SSH[@]}" 'cd tidb-cdc-redpanda-demo && [ ! -f .env.byoc ] || { grep -vE "^(DEMO_MODE|COMPOSE_FILE|HOST_PRIVATE_IP|BYOC_[A-Z]+|REPORTING_(WRITER_)?PASSWORD)=" .env > .env.new && cat .env.byoc >> .env.new && mv .env.new .env; }'
# Real MSK brokers present public ACM certificates, which chain to the Amazon
# and Starfield roots. Trust only those: the whole system bundle (~170 KB) is
# too large to pass to a pipeline as one environment variable.
# The Connect containers run as a non-root user and read the license and the
# MSK client material through bind mounts, so those files stay readable (644)
# on this single-purpose host; only .env (database passwords) is 600.
"${SSH[@]}" 'cd tidb-cdc-redpanda-demo && cat /etc/ssl/certs/Amazon_Root_CA_[1-4].pem /etc/ssl/certs/Starfield_Services_Root_Certificate_Authority_-_G2.pem > certs/generated/ca.crt && chmod 600 .env && chmod 755 certs/generated && chmod 644 certs/generated/* && { [ ! -f license/redpanda.license ] || chmod 644 license/redpanda.license; }'

if (( SYNC_ONLY )); then
  echo "synced to $HOST. Next, for Redpanda BYOC: deploy/byoc.sh up"
  exit 0
fi
echo "==> bringing the self-managed stack up on the host"
"${SSH[@]}" -t 'cd tidb-cdc-redpanda-demo && deploy/up-aws.sh'
cat <<MSG

On AWS, self-managed mode. Open the UIs through an SSH tunnel:
  $(terraform -chdir="$TF" output -raw tunnel)
  Grafana http://localhost:3000   Console http://localhost:8080
Run the walkthrough on the host:
  ssh -i $KEY ubuntu@$HOST -t 'cd tidb-cdc-redpanda-demo && make test'
MSG
