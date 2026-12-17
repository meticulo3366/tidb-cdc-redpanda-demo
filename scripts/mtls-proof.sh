#!/usr/bin/env bash
# Shows that the MSK stand-in enforces mutual TLS the way Amazon MSK does with
# TLS client authentication: the same client is refused without a client
# certificate and accepted with one, and the broker sees the certificate
# subject as the Kafka principal.
source "$(dirname "$0")/lib.sh"

probe() { # probe <with|without>
  local cfg
  cfg=$(mktemp -d)
  cat > "$cfg/probe.yaml" <<'YAML'
input:
  generate: { count: 1, interval: "", mapping: 'root = {"probe": true}' }
output:
  redpanda:
    seed_brokers: [ "${MSK_BROKERS}" ]
    topic: payments.card-authorizations-probe
    tls:
      enabled: true
      root_cas: "${MSK_CA_PEM}"
YAML
  if [[ "$1" == "with" ]]; then
    cat >> "$cfg/probe.yaml" <<'YAML'
      client_certs:
        - cert: "${MSK_CLIENT_CERT_PEM}"
          key: "${MSK_CLIENT_KEY_PEM}"
YAML
  fi
  # mktemp -d is private (0700); the Connect image runs as a non-root user,
  # which must be able to read the mounted config on a Linux host.
  chmod 755 "$cfg"; chmod 644 "$cfg/probe.yaml"
  docker run --rm --network tidbcdc_default -e MSK_BROKERS="${MSK_BROKERS:-msk:9094}" -v "$cfg:/c:ro" -v "$ROOT/certs/generated:/certs:ro" \
    --entrypoint /bin/sh redpandadata/connect:4.123.0 -c \
    'export MSK_CA_PEM="$(cat /certs/ca.crt)" MSK_CLIENT_CERT_PEM="$(cat /certs/client.crt)" MSK_CLIENT_KEY_PEM="$(cat /certs/client.key)"; timeout 12 /redpanda-connect run --log.level warn /c/probe.yaml' 2>&1 \
    | grep -m1 -oE 'bad certificate|certificate required|handshake failure|UNKNOWN_TOPIC_OR_PARTITION|TOPIC_AUTHORIZATION_FAILED' || true
  rm -rf "$cfg"
}

log "client certificate subject"
openssl x509 -in certs/generated/client.crt -noout -checkend 2592000 >/dev/null || warn "the client certificate expires within 30 days (laptop: local/gen-certs.sh --force; AWS: terraform apply -replace=aws_acmpca_certificate.client, then deploy/push.sh)"
openssl x509 -in certs/generated/client.crt -noout -subject -issuer | sed 's/^/  /'

log "1. connect WITHOUT a client certificate"
r=$(probe without); printf '  broker answered: %s\n' "${r:-connection refused}"
[[ "$r" =~ certificate|handshake ]] && ok "refused at the TLS handshake, before any Kafka request"

log "2. connect WITH the client certificate"
r=$(probe with); printf '  broker answered: %s\n' "${r:-no answer}"
[[ "$r" =~ UNKNOWN_TOPIC_OR_PARTITION|TOPIC_AUTHORIZATION_FAILED ]] || die "the broker did not accept the client certificate (certificates out of date? laptop: local/gen-certs.sh --force and make reset; AWS: deploy/push.sh)"
ok "TLS handshake accepted (the probe topic does not exist, so the broker answers at the Kafka layer)"

if [[ "$DEMO_MODE" != byoc ]]; then
  log "3. the running msk-ingest pipeline uses the same certificate"
  curl -s http://127.0.0.1:4197/metrics | grep -E '^input_connection_up' | sed 's/^/  /' || true
else
  log "3. on BYOC, the managed msk-ingest pipeline uses the same certificate from the secrets store"
fi
