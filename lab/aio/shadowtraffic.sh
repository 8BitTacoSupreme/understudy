#!/usr/bin/env bash
# Run a ShadowTraffic workload on the aio lab (bash lab/aio/up.sh first), with the Datagen
# connector stopped so the broker carries only this workload.
#
#   bash lab/aio/shadowtraffic.sh up lab/aio/shadowtraffic/payments-1k.json
#   bash lab/aio/shadowtraffic.sh down      # stop ShadowTraffic, start Datagen again
#
# The licence is six LICENSE_* variables in lab/.env (gitignored). Compose passes them to the
# ShadowTraffic container only. Don't print that file, and don't print the container's log
# unfiltered: it names the licence edition.
#
# Workloads live in lab/aio/shadowtraffic/ (mounted read-only) and write to one topic, which
# this script creates with the lab's bounded retention. They read the bootstrap from
# UNDERSTUDY_BOOTSTRAP, which compose sets to UNDERSTUDY_ST_BOOTSTRAP (default broker:29092).
#
# `up` exits non-zero unless, over 10 s, the workload's topic grows and Datagen's doesn't, so a
# run that came up without the workload, or with Datagen still producing, can't pass. Then,
# over 30 s, the topic must take at least 95% of the rate the workload sets: ShadowTraffic's
# throughput is a ceiling, and a generator that can't reach it sends less without saying so.
# The check covers the start of the run only; compare the observe report's throughput too.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
LICENCE=$here/../.env
BOOTSTRAP=broker:29092
CONNECTOR=understudy-m1-datagen
DATAGEN_TOPIC=understudy.m1.datagen
CONNECT_URL=${UNDERSTUDY_CONNECT_URL:-http://localhost:8083}
# The same layout and retention as up.sh gives the lab's topics.
PARTITIONS=${UNDERSTUDY_PARTITIONS:-6}
TOPIC_CONFIG=(--config cleanup.policy=delete --config retention.bytes=536870912 --config segment.bytes=67108864)
compose=(docker compose --project-directory "$here" -f "$here/upstream/docker-compose.yml" -f "$here/understudy.override.yml" --profile shadowtraffic)

# Kafka CLI calls run in the broker container, with KAFKA_OPTS cleared (see up.sh).
kcli() { docker exec -e KAFKA_OPTS= broker "$@"; }

wait_for() { # wait_for <seconds> <description> <command...>
  local secs=$1 what=$2; shift 2
  for _ in $(seq "$secs"); do
    if "$@" >/dev/null 2>&1; then echo "ok: $what"; return 0; fi
    sleep 1
  done
  echo "FAIL: $what not ready after ${secs}s" >&2
  return 1
}

end_offsets_sum() { # end_offsets_sum <topic>
  kcli kafka-get-offsets --bootstrap-server "$BOOTSTRAP" --topic "$1" --time -1 |
    awk -F: '{s += $3} END {print s + 0}'
}

connector_state() { curl -fsS "$CONNECT_URL/connectors/$CONNECTOR/status" | jq -r .connector.state; }
connector_is() { [ "$(connector_state)" = "$1" ]; }
tasks_running() { # connector RUNNING, at least one task, and every task RUNNING
  curl -fsS "$CONNECT_URL/connectors/$CONNECTOR/status" |
    jq -e '.connector.state == "RUNNING" and (.tasks | length > 0) and all(.tasks[]; .state == "RUNNING")' >/dev/null
}
past() { [ "$(end_offsets_sum "$1")" -gt "$2" ]; } # past <topic> <offset sum>

now_ms() { perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'; }

workload_rate() { # workload_rate <workload.json>: the records/s it sets, or fail
  # Each generator's localConfigs.throughput, else globalConfigs.throughput (local wins in
  # ShadowTraffic), summed over the generators. A rate from a function (_gen) varies, so it
  # has no fixed value to check against.
  jq -r '.globalConfigs.throughput as $global | [.generators[] | .localConfigs.throughput // $global]
    | if all(.[]; type == "number" and . >= 1 and . == floor) then add | floor else error("want fixed rates") end' "$1"
}

# The container's last lines without the licence line.
st_log() { docker logs --tail 20 shadowtraffic 2>&1 | grep -vi licen >&2 || true; }

up() {
  local workload=${1:?usage: shadowtraffic.sh up <lab/aio/shadowtraffic/workload.json>}
  [ -f "$workload" ] || { echo "FAIL: no workload file $workload" >&2; exit 1; }
  local dir; dir=$(cd "$(dirname "$workload")" && pwd -P)
  [ "$dir" = "$here/shadowtraffic" ] || { echo "FAIL: $workload isn't in $here/shadowtraffic/, the directory the container mounts" >&2; exit 1; }
  local topic
  topic=$(jq -r '[.generators[].topic] | unique | if length == 1 and (.[0] | type) == "string" then .[0] else error("want one topic name") end' "$workload") ||
    { echo "FAIL: $workload must write to exactly one topic, named as a plain string" >&2; exit 1; }
  local want
  want=$(workload_rate "$workload") ||
    { echo "FAIL: every generator in $workload needs a fixed rate, a whole number of records/s in localConfigs.throughput or globalConfigs.throughput: the rate check compares against it" >&2; exit 1; }
  echo "ok: $workload sets $want records/s on $topic"

  # Names only: the values are never read here.
  for name in LICENSE_ID LICENSE_EMAIL LICENSE_ORGANIZATION LICENSE_EDITION LICENSE_EXPIRATION LICENSE_SIGNATURE; do
    grep -q "^$name=." "$LICENCE" 2>/dev/null || { echo "FAIL: $LICENCE has no $name (the ShadowTraffic licence)" >&2; exit 1; }
  done
  echo "ok: licence variables present in lab/.env"

  wait_for 60 "broker answers metadata at $BOOTSTRAP" kcli kafka-topics --bootstrap-server "$BOOTSTRAP" --list
  echo "+ kafka-topics --create --if-not-exists --topic $topic --partitions $PARTITIONS --replication-factor 1 ${TOPIC_CONFIG[*]}"
  kcli kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions "$PARTITIONS" --replication-factor 1 "${TOPIC_CONFIG[@]}"

  # Stop, not pause: a stopped connector shuts its tasks down (KIP-875). `down` resumes it.
  echo "+ PUT $CONNECT_URL/connectors/$CONNECTOR/stop"
  curl -fsS -X PUT "$CONNECT_URL/connectors/$CONNECTOR/stop" >/dev/null
  wait_for 60 "connector $CONNECTOR STOPPED" connector_is STOPPED

  local before; before=$(end_offsets_sum "$topic")
  echo "+ UNDERSTUDY_ST_WORKLOAD=$(basename "$workload") ${compose[*]} up -d --no-deps --force-recreate shadowtraffic"
  UNDERSTUDY_ST_WORKLOAD=$(basename "$workload") "${compose[@]}" up -d --no-deps --force-recreate shadowtraffic
  if ! wait_for 120 "records arriving on $topic" past "$topic" "$before"; then
    st_log
    echo "Datagen is stopped; bash lab/aio/shadowtraffic.sh down starts it again." >&2
    exit 1
  fi

  local a b c d
  a=$(end_offsets_sum "$topic"); c=$(end_offsets_sum "$DATAGEN_TOPIC"); sleep 10
  b=$(end_offsets_sum "$topic"); d=$(end_offsets_sum "$DATAGEN_TOPIC")
  echo "end offsets over 10 s: $topic $a -> $b ($(( (b - a) / 10 )) records/s), $DATAGEN_TOPIC $c -> $d"
  if [ "$b" -le "$a" ]; then
    st_log
    echo "FAIL: $topic stopped growing; Datagen is stopped, bash lab/aio/shadowtraffic.sh down starts it again" >&2
    exit 1
  fi
  if [ "$d" -ne "$c" ]; then
    echo "FAIL: $DATAGEN_TOPIC still growing with $CONNECTOR stopped: something else produces to it" >&2
    exit 1
  fi
  echo "ok: ShadowTraffic flowing on $topic, Datagen stopped"

  # Each offsets read is a CLI run of a second or more, so the window runs from the middle of
  # one read to the middle of the next, not from the sleep alone.
  local s0 n0 e0 s1 n1 e1
  s0=$(now_ms); n0=$(end_offsets_sum "$topic"); e0=$(now_ms)
  sleep 30
  s1=$(now_ms); n1=$(end_offsets_sum "$topic"); e1=$(now_ms)
  local ms=$(( (s1 + e1) / 2 - (s0 + e0) / 2 )) got=$(( n1 - n0 ))
  echo "delivered on $topic over ${ms} ms: $got records, $(( got * 1000 / ms )) records/s, $(( got * 100000 / (want * ms) ))% of the $want records/s the workload sets"
  if (( got * 100000 < want * 95 * ms )); then
    st_log
    echo "FAIL: $topic took less than 95% of the workload's rate: ShadowTraffic or the broker can't keep up. Datagen is stopped; bash lab/aio/shadowtraffic.sh down starts it again" >&2
    exit 1
  fi
  echo "ok: $topic took at least 95% of the workload's rate"
}

down() {
  echo "+ ${compose[*]} rm -sf shadowtraffic"
  "${compose[@]}" rm -sf shadowtraffic
  if [ -n "$(docker ps -aq --filter name='^shadowtraffic$')" ]; then
    echo "FAIL: the shadowtraffic container is still there" >&2
    exit 1
  fi
  echo "ok: ShadowTraffic stopped and removed"

  echo "+ PUT $CONNECT_URL/connectors/$CONNECTOR/resume"
  curl -fsS -X PUT "$CONNECT_URL/connectors/$CONNECTOR/resume" >/dev/null
  wait_for 120 "connector $CONNECTOR and all its tasks RUNNING" tasks_running
  local a b
  a=$(end_offsets_sum "$DATAGEN_TOPIC"); sleep 10; b=$(end_offsets_sum "$DATAGEN_TOPIC")
  echo "end offsets: $DATAGEN_TOPIC $a -> $b over 10 s ($(( (b - a) / 10 )) records/s)"
  [ "$b" -gt "$a" ] || { echo "FAIL: no records arriving on $DATAGEN_TOPIC" >&2; exit 1; }
  echo "ok: Datagen flowing on $DATAGEN_TOPIC"
}

case "${1:-}" in
  up) up "${2:-}" ;;
  down) down ;;
  *) echo "usage: shadowtraffic.sh up <lab/aio/shadowtraffic/workload.json> | down" >&2; exit 1 ;;
esac
