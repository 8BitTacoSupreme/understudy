#!/usr/bin/env bash
# Bring up the M1 all-in-one lab: cp-all-in-one v8.4.1 (vendored, upstream/) plus the
# Understudy overlay, start the Datagen connector, and prove records are flowing. The broker
# also has SASL_SSL listeners (M3: broker:29095 and :9095), proven to log in before Datagen
# starts.
#
#   bash lab/aio/up.sh                    # laptop: cluster + generator, advertises localhost
#   bash lab/aio/up.sh down               # stop and remove (topics are lost)
#
# Split across two machines (ADR-0003: the generator runs next to the observer, so E2E is
# measured on one clock):
#
#   # on the remote host: the cluster only, advertising an address the laptop can reach
#   UNDERSTUDY_ROLE=cluster UNDERSTUDY_ADVERTISED_HOST=203.0.113.7 bash lab/aio/up.sh
#   # on the laptop: Connect + Datagen only, producing to that cluster
#   UNDERSTUDY_ROLE=load UNDERSTUDY_REMOTE_HOST=203.0.113.7 bash lab/aio/up.sh
#
# Exits non-zero unless the datagen topic's end offsets grow (roles all and load), so a
# lab that came up without traffic can't pass for a working one.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
ROLE=${UNDERSTUDY_ROLE:-all}
TOPIC=understudy.m1.datagen
# Topic layout is the cluster's, not the test's: it's recorded in every report but not in
# the test hash, so the same test can run against different layouts.
PARTITIONS=${UNDERSTUDY_PARTITIONS:-6}
# Bounded retention on the lab topics. Datagen never stops: 37 h of it filled Docker
# Desktop's 40 GB disk (15 GB in the datagen topic, up to 135 MiB/h in one partition) and
# the broker shut down on "No space left on device" (2026-12-08). 512 MiB a partition keeps
# about 3.8 h of the busiest one, well past the ~35 min a ladder rereads its window for.
# Retention deletes whole closed segments only, so segments roll at 64 MiB, not 1 GiB.
TOPIC_CONFIG=(--config cleanup.policy=delete --config retention.bytes=536870912 --config segment.bytes=67108864)
# The generator config is the workload, and its hash is part of the test. Pass the one
# the test file names.
DATAGEN_CONFIG=${UNDERSTUDY_DATAGEN_CONFIG:-$here/datagen-users.json}
CONNECTOR=understudy-m1-datagen
CONNECT_URL=${UNDERSTUDY_CONNECT_URL:-http://localhost:8083}
compose=(docker compose --project-directory "$here" -f "$here/upstream/docker-compose.yml" -f "$here/understudy.override.yml")

case "$ROLE" in
  all)
    services=(broker schema-registry connect node-exporter)
    BOOTSTRAP=broker:29092 ;;
  cluster)
    services=(broker schema-registry node-exporter)
    BOOTSTRAP=broker:29092
    : "${UNDERSTUDY_ADVERTISED_HOST:?UNDERSTUDY_ROLE=cluster needs UNDERSTUDY_ADVERTISED_HOST, the address clients reach this host on}" ;;
  load)
    services=(connect)
    : "${UNDERSTUDY_REMOTE_HOST:?UNDERSTUDY_ROLE=load needs UNDERSTUDY_REMOTE_HOST, the cluster host}"
    BOOTSTRAP=$UNDERSTUDY_REMOTE_HOST:9092
    # Read by the overlay: Connect produces to, and registers schemas with, the remote cluster.
    export UNDERSTUDY_CONNECT_BOOTSTRAP=$BOOTSTRAP UNDERSTUDY_SR_URL=http://$UNDERSTUDY_REMOTE_HOST:8081 ;;
  *) echo "FAIL: UNDERSTUDY_ROLE must be all, cluster or load (got $ROLE)" >&2; exit 1 ;;
esac

# lab/aio/shadowtraffic.sh's container sits behind a compose profile, so the `down` calls
# below don't see it, and it would keep the network in use ("Resource is still in use").
if [ -n "$(docker ps -aq --filter name='^shadowtraffic$')" ]; then
  echo "+ docker rm -f shadowtraffic"
  docker rm -f shadowtraffic >/dev/null
fi

if [ "${1:-}" = down ]; then
  echo "+ ${compose[*]} down -v"
  "${compose[@]}" down -v
  exit 0
fi

if [ "$ROLE" != load ] && [ ! -f "$here/../agents/jmx_prometheus_javaagent.jar" ]; then
  echo "FAIL: jmx_exporter jar missing. Run: bash lab/fetch-agents.sh" >&2
  exit 1
fi
# The SASL_SSL listeners' CA, certificate and password (lab/aio/secrets/, gitignored).
[ "$ROLE" != load ] && bash "$here/certs.sh"

# Always start clean. Upstream keeps the broker's log dir inside the container, so
# recreating only the broker (e.g. after an overlay change) wipes Connect's internal
# topics while Connect keeps running against them, and the connector PUT fails with 500.
# A fresh cluster per bring-up also means fresh topics, which the disk protocol wants.
echo "+ ${compose[*]} down -v --remove-orphans"
"${compose[@]}" down -v --remove-orphans
up=(up -d)
[ "$ROLE" = load ] && up+=(--no-deps) # broker and schema-registry are remote
echo "+ UNDERSTUDY_ROLE=$ROLE UNDERSTUDY_ADVERTISED_HOST=${UNDERSTUDY_ADVERTISED_HOST:-localhost} ${compose[*]} ${up[*]} ${services[*]}"
"${compose[@]}" "${up[@]}" "${services[@]}"

# Kafka CLI calls run inside a container of this role. They inherit KAFKA_OPTS, which in
# the broker would start a second jmx_exporter on 9404 and exit, so it is cleared.
cli_container=broker
[ "$ROLE" = load ] && cli_container=connect
kcli() { docker exec -e KAFKA_OPTS= "$cli_container" "$@"; }

wait_for() { # wait_for <seconds> <description> <command...>
  local secs=$1 what=$2; shift 2
  for _ in $(seq "$secs"); do
    if "$@" >/dev/null 2>&1; then echo "ok: $what"; return 0; fi
    sleep 1
  done
  echo "FAIL: $what not ready after ${secs}s" >&2
  return 1
}

wait_for 120 "broker answers metadata at $BOOTSTRAP" kcli kafka-topics --bootstrap-server "$BOOTSTRAP" --list
if [ "$ROLE" != load ]; then
  echo "+ kafka-topics --create --if-not-exists --topic $TOPIC --partitions $PARTITIONS --replication-factor 1 ${TOPIC_CONFIG[*]}"
  kcli kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor 1 "${TOPIC_CONFIG[@]}"
  # M2's replay target (lab/m2-keepup.yaml). Understudy never creates topics; the lab does.
  # Same partition count, so replayed records keep their source partition.
  echo "+ kafka-topics --create --if-not-exists --topic understudy.m2.replay --partitions $PARTITIONS --replication-factor 1 ${TOPIC_CONFIG[*]}"
  kcli kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic understudy.m2.replay --partitions "$PARTITIONS" --replication-factor 1 "${TOPIC_CONFIG[@]}"
  # M3: user "understudy" logs in with PLAIN (broker_jaas.conf) or SCRAM-SHA-512, created
  # here. Only SHA-512: a SCRAM-SHA-256 login must fail. The password isn't echoed.
  echo "+ kafka-configs --alter --add-config 'SCRAM-SHA-512=[password=…]' --entity-type users --entity-name understudy"
  kcli kafka-configs --bootstrap-server "$BOOTSTRAP" --alter \
    --add-config "SCRAM-SHA-512=[password=$(cat "$here/secrets/sasl.password")]" \
    --entity-type users --entity-name understudy >/dev/null
  # Proof the SASL_SSL listener works: TLS against the lab CA, then a SCRAM-SHA-512 login.
  wait_for 60 "SASL_SSL listener at broker:29095 (TLS + SCRAM-SHA-512)" \
    kcli kafka-topics --bootstrap-server broker:29095 --command-config /etc/kafka/secrets/client.properties --list
fi
if [ "$ROLE" = cluster ]; then
  echo "ok: cluster up, advertising $UNDERSTUDY_ADVERTISED_HOST:9092; start the generator next to the observer (UNDERSTUDY_ROLE=load)"
  exit 0
fi

wait_for 240 "connect REST at $CONNECT_URL" curl -fsS "$CONNECT_URL/connector-plugins"
if ! curl -fsS "$CONNECT_URL/connector-plugins" | grep -q DatagenConnector; then
  echo "FAIL: DatagenConnector plugin not installed on the Connect worker" >&2
  exit 1
fi

echo "+ PUT $CONNECT_URL/connectors/$CONNECTOR/config < $DATAGEN_CONFIG"
curl -fsS -X PUT -H 'Content-Type: application/json' \
  --data @"$DATAGEN_CONFIG" "$CONNECT_URL/connectors/$CONNECTOR/config" >/dev/null

tasks_running() {
  local status; status=$(curl -fsS "$CONNECT_URL/connectors/$CONNECTOR/status")
  # Connector RUNNING, at least one task, and no task in any other state.
  printf '%s' "$status" | grep -q '"connector":{"state":"RUNNING"' &&
    printf '%s' "$status" | grep -q '"tasks":\[{' &&
    ! printf '%s' "$status" | grep -oE '"state":"[A-Z]+"' | grep -vq RUNNING
}
if ! wait_for 120 "connector $CONNECTOR and all its tasks RUNNING" tasks_running; then
  curl -sS "$CONNECT_URL/connectors/$CONNECTOR/status" >&2; echo >&2
  exit 1
fi

end_offsets_sum() {
  kcli kafka-get-offsets --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --time -1 |
    awk -F: '{s += $3} END {print s + 0}'
}
a=$(end_offsets_sum); sleep 10; b=$(end_offsets_sum)
echo "end offsets: $a -> $b over 10 s ($(( (b - a) / 10 )) records/s)"
if [ "$b" -le "$a" ]; then
  echo "FAIL: no records arriving on $TOPIC" >&2
  exit 1
fi
echo "ok: lab up, datagen flowing on $TOPIC"
