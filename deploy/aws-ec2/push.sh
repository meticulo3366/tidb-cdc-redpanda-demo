#!/usr/bin/env bash
# Runs ON YOUR LAPTOP after `terraform apply` in deploy/aws-ec2/terraform.
# Copies the repository, your Redpanda license and the MSK client
# certificate to the AWS host, writes the host's .env, and runs up-aws.sh.
#
#   deploy/aws-ec2/push.sh            # sync and bring the stack up
#   deploy/aws-ec2/push.sh --sync     # sync only
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TF="$ROOT/deploy/aws-ec2/terraform"
KEY="${SSH_KEY:-$HOME/.ssh/tidb-cdc-demo}"
LICENSE="${REDPANDA_LICENSE_FILE:-$ROOT/license/redpanda.license}"
[[ -f "$LICENSE" ]] || { echo "no Redpanda license at $LICENSE" >&2; exit 1; }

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
COMPOSE_FILE=docker-compose.yml:deploy/aws-ec2/docker-compose.aws.yml
AURORA_HOST=$(out aurora_endpoint)
AURORA_PASSWORD=$(out aurora_admin_password)
CDC_PASSWORD=$(out cdc_password)
MSK_BROKERS=$(out msk_bootstrap_brokers_tls)
ENV

echo "==> syncing the repository to the host"
rsync -az --delete -e "ssh -i $KEY -o StrictHostKeyChecking=accept-new" \
  --exclude .git --exclude '.terraform' --exclude '*.tfstate*' --exclude 'tf.plan' \
  --exclude 'terraform.tfvars' --exclude 'certs/generated' --exclude 'license/*.license' \
  --exclude 'connect/generated/*.yaml' --exclude 'config/generated/*.*' --exclude 'deploy/aws/rendered' \
  --exclude '.env' --exclude '.env.byoc' --exclude '__pycache__' \
  "$ROOT/" "ubuntu@$HOST:tidb-cdc-redpanda-demo/"
"${SSH[@]}" 'mkdir -p tidb-cdc-redpanda-demo/certs/generated tidb-cdc-redpanda-demo/license'
scp -q -i "$KEY" "$LICENSE" "ubuntu@$HOST:tidb-cdc-redpanda-demo/license/redpanda.license"
scp -q -i "$KEY" "$CERTS/client.key" "$CERTS/client.crt" "$CERTS/client.pk8.key" "$CERTS/client.pem" \
  "$CERTS/msk-client.properties" "ubuntu@$HOST:tidb-cdc-redpanda-demo/certs/generated/"
scp -q -i "$KEY" "$CERTS/env" "ubuntu@$HOST:tidb-cdc-redpanda-demo/.env"
# BYOC mode (deploy/aws-ec2/byoc.sh) survives a push: re-apply its settings.
"${SSH[@]}" 'cd tidb-cdc-redpanda-demo && [ ! -f .env.byoc ] || { grep -vE "^(COMPOSE_FILE|HOST_PRIVATE_IP|BYOC_[A-Z]+|REPORTING_(WRITER_)?PASSWORD)=" .env > .env.new && cat .env.byoc >> .env.new && mv .env.new .env; }'
# Real MSK brokers present public ACM certificates, which chain to the Amazon
# and Starfield roots. Trust only those: the whole system bundle (~170 KB) is
# too large to pass to a pipeline as one environment variable.
"${SSH[@]}" 'cd tidb-cdc-redpanda-demo && cat /etc/ssl/certs/Amazon_Root_CA_[1-4].pem /etc/ssl/certs/Starfield_Services_Root_Certificate_Authority_-_G2.pem > certs/generated/ca.crt && chmod 600 .env && chmod 755 certs/generated && chmod 644 license/redpanda.license certs/generated/*'
# The Connect containers run as a non-root user and read the license and the
# MSK client material through bind mounts, so those files stay readable (644)
# on this single-purpose host; only .env (database passwords) is 600.

[[ "${1:-}" == "--sync" ]] && { echo "synced"; exit 0; }
echo "==> bringing the stack up on the host"
"${SSH[@]}" -t 'cd tidb-cdc-redpanda-demo && deploy/aws-ec2/up-aws.sh'
cat <<MSG

On AWS. Open the UIs through an SSH tunnel:
  $(terraform -chdir="$TF" output -raw tunnel)
  Grafana http://localhost:3000   Console http://localhost:8080
Run the walkthrough on the host:
  ssh -i $KEY ubuntu@$HOST -t 'cd tidb-cdc-redpanda-demo && make demo'
MSG
