#!/usr/bin/env bash
# Lab-only TLS and SASL material for the broker's SASL_SSL listeners (M3), written to
# lab/aio/secrets/ (gitignored). up.sh runs it; it only regenerates when the names the
# broker certificate must cover change.
#
#   bash lab/aio/certs.sh
#
# Writes:
#   ca.pem, ca-key.pem      a CA for this lab only
#   broker.pem              the broker's key and certificate (Kafka's PEM keystore format),
#                           valid for localhost, broker, 127.0.0.1 and
#                           UNDERSTUDY_ADVERTISED_HOST when set
#   sasl.password           the lab password of user "understudy" (PLAIN and SCRAM-SHA-512)
#   broker_jaas.conf        the broker's PLAIN user list, and SCRAM enabled
#   client.properties       a Kafka CLI client config for up.sh's own SASL_SSL check
#
# Every value is random per lab and never committed. Clients get the password from
# sasl.password through an env var (Understudy's sasl.passwordEnv), never from a config file.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
out=$here/secrets
host=${UNDERSTUDY_ADVERTISED_HOST:-}

sans="DNS:localhost,DNS:broker,IP:127.0.0.1"
if [ -n "$host" ] && [ "$host" != localhost ]; then
  if [[ $host =~ ^[0-9.]+$ ]]; then sans="$sans,IP:$host"; else sans="$sans,DNS:$host"; fi
fi

if [ -f "$out/sans" ] && [ "$(cat "$out/sans")" = "$sans" ] && [ -f "$out/broker.pem" ] && [ -f "$out/sasl.password" ]; then
  echo "ok: lab secrets in $out cover $sans"
  exit 0
fi

command -v openssl >/dev/null || { echo "FAIL: openssl not found" >&2; exit 1; }
mkdir -p "$out"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

echo "+ openssl: lab CA and broker certificate for $sans"
openssl req -x509 -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -days 825 \
  -subj "/CN=understudy lab CA" -keyout "$tmp/ca-key.pem" -out "$tmp/ca.pem" 2>/dev/null
openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -subj "/CN=broker" -keyout "$tmp/broker-key.pem" -out "$tmp/broker.csr" 2>/dev/null
printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth\n' "$sans" >"$tmp/ext"
openssl x509 -req -in "$tmp/broker.csr" -CA "$tmp/ca.pem" -CAkey "$tmp/ca-key.pem" -CAcreateserial \
  -days 825 -extfile "$tmp/ext" -out "$tmp/broker-cert.pem" 2>/dev/null
# Kafka's PEM keystore is one file: the PKCS#8 private key, then the certificate chain.
grep -q "BEGIN PRIVATE KEY" "$tmp/broker-key.pem" || { echo "FAIL: broker key is not PKCS#8" >&2; exit 1; }
cat "$tmp/broker-key.pem" "$tmp/broker-cert.pem" "$tmp/ca.pem" >"$tmp/broker.pem"
openssl verify -CAfile "$tmp/ca.pem" "$tmp/broker-cert.pem" >/dev/null

pw=$(openssl rand -hex 24)
printf '%s' "$pw" >"$tmp/sasl.password"
cat >"$tmp/broker_jaas.conf" <<EOF
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
    user_understudy="$pw";
  org.apache.kafka.common.security.scram.ScramLoginModule required;
};
EOF
cat >"$tmp/client.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="understudy" password="$pw";
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kafka/secrets/ca.pem
EOF
printf '%s' "$sans" >"$tmp/sans"

# The broker reads these as its own user, inside the container: readable, lab only. The CA
# key stays owner-only; nothing in the lab needs it after signing.
install -m 0644 "$tmp/ca.pem" "$tmp/broker.pem" "$tmp/broker_jaas.conf" "$tmp/client.properties" \
  "$tmp/sasl.password" "$tmp/sans" "$out/"
install -m 0600 "$tmp/ca-key.pem" "$out/"
echo "ok: lab secrets written to $out"
