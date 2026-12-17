#!/usr/bin/env bash
# Generates a throwaway private CA, a broker certificate for the MSK
# stand-in, and a client certificate for the Redpanda Connect consumer.
# Mirrors MSK mutual TLS: brokers trust one CA and require a client cert
# whose subject becomes the Kafka principal.
set -euo pipefail
FORCE=0
if [[ "${1:-}" == "--force" ]]; then FORCE=1; shift; fi
OUT="${1:-certs/generated}"
mkdir -p "$OUT"
cd "$OUT"
if (( ! FORCE )) && [[ -f ca.crt && -f client.crt && -f broker.pem ]]; then
  echo "certs already exist in $OUT"; exit 0
fi
openssl req -x509 -newkey rsa:2048 -sha256 -days 365 -nodes \
  -keyout ca.key -out ca.crt -subj "/CN=demo-private-ca" >/dev/null 2>&1

issue() { # name cn san
  openssl req -newkey rsa:2048 -nodes -keyout "$1.key" -out "$1.csr" \
    -subj "/CN=$2" >/dev/null 2>&1
  printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$3" > "$1.ext"
  openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out "$1.crt" -days 365 -sha256 -extfile "$1.ext" >/dev/null 2>&1
  openssl pkcs8 -topk8 -nocrypt -in "$1.key" -out "$1.pk8.key"
  rm -f "$1.csr" "$1.ext"
}
issue broker msk "DNS:msk,DNS:localhost,IP:127.0.0.1"
issue client tidb-cdc-connect "DNS:tidb-cdc-connect"
# Kafka's PEM keystore: PKCS#8 key followed by the certificate chain.
cat broker.pk8.key broker.crt > broker.pem
chmod 644 ./*
echo "wrote CA, broker and client certificates to $OUT"
