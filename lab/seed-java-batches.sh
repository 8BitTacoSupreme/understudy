#!/usr/bin/env bash
# Write record batches with the *Java* producer (kafka-producer-perf-test) in every
# compression codec, so the integration tests can check that the observer decodes
# Java-produced batches on each architecture (the codec path ShadowTraffic exercises).
#
# usage: bash lab/seed-java-batches.sh [topic-prefix]     (default understudy-it-java)
# Topics: <prefix>-{none,gzip,snappy,lz4,zstd}, recreated on every run.
# The record count and size must match TestDecodeJavaProducedBatches.
set -euo pipefail

prefix="${1:-understudy-it-java}"
records=20000
size=1024
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)

# KAFKA_OPTS is cleared: the broker container's KAFKA_OPTS attaches the JMX exporter
# javaagent on :9404, and a CLI tool inheriting it would collide with the broker's.
kexec() { docker compose -f "$here/compose.yaml" exec -T -e KAFKA_OPTS= broker-1 "$@"; }

for codec in none gzip snappy lz4 zstd; do
  topic="$prefix-$codec"
  kexec kafka-topics --bootstrap-server broker-1:29092 --delete --if-exists --topic "$topic" >/dev/null
  # Topic deletion is asynchronous; retry create until the old topic is gone.
  for _ in $(seq 1 30); do
    if kexec kafka-topics --bootstrap-server broker-1:29092 --create --if-not-exists \
         --topic "$topic" --partitions 3 --replication-factor 3 >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  echo "+ perf-test $topic: $records x ${size}B, compression.type=$codec, acks=all"
  kexec kafka-producer-perf-test --topic "$topic" --num-records "$records" \
    --record-size "$size" --throughput -1 \
    --producer-props bootstrap.servers=broker-1:29092 acks=all \
      compression.type="$codec" linger.ms=5 batch.size=65536 | tail -1
  # Prove the count landed before any test relies on it.
  end=$(kexec kafka-get-offsets --bootstrap-server broker-1:29092 --topic "$topic" --time -1 |
        awk -F: '{s += $3} END {print s}')
  if [ "$end" != "$records" ]; then
    echo "FAIL: $topic has $end records, want $records" >&2
    exit 1
  fi
done
echo "ok: seeded ${prefix}-{none,gzip,snappy,lz4,zstd} with $records records each"
