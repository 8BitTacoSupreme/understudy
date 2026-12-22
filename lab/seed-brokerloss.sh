#!/usr/bin/env bash
# Seed lab/m4-brokerloss.yaml's topics on the 3-broker lab (docker compose -f lab/compose.yaml up -d):
# the source understudy.m4.brokerloss, with one minute of records, and the replayAs topic
# understudy.m4.brokerloss.replay. Both have 3 partitions and RF 3: with the lab's
# min.insync.replicas of 2, losing one broker stops no writes, as the broker-loss test assumes.
#
# usage: bash lab/seed-brokerloss.sh
# Idempotent: topics that exist are kept, and a source that already holds its minute isn't written
# again. It ends by printing the window to export, read from the records' own timestamps.
set -euo pipefail

src=understudy.m4.brokerloss
dst=understudy.m4.brokerloss.replay
rate=200     # records per second: the live tests' seed rate
seconds=60   # the window's length
size=1000    # bytes per record
records=$((rate * seconds))
boot=broker-1:29092
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)

# KAFKA_OPTS is cleared: the broker container's KAFKA_OPTS attaches the JMX exporter
# javaagent on :9404, and a CLI tool inheriting it would collide with the broker's.
kexec() { docker compose -f "$here/compose.yaml" exec -T -e KAFKA_OPTS= broker-1 "$@"; }
count() { kexec kafka-get-offsets --bootstrap-server "$boot" --topic "$1" --time -1 | awk -F: '{s += $3} END {print s + 0}'; }
# UTC RFC 3339 for unix seconds: BSD date (macOS) takes -r, GNU date -d @.
iso() { date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }

# Every way out says FAIL when a step failed, and deletes the timestamp read's group once the read
# has begun: its name isn't understudy-, so the live tests' leak check wouldn't see it left behind.
step="starting"  # what the script is doing, for a step that fails without saying why
group=""         # the read's consumer group, until it is deleted
reported=""      # set when fail has already said why
fail() { echo "FAIL: $*" >&2; reported=1; exit 1; }
drop_group() {
  [ -n "$group" ] || return 0
  local g=$group
  group=""
  kexec kafka-consumer-groups --bootstrap-server "$boot" --delete --group "$g" >/dev/null
}
on_exit() {
  local rc=$? g=$group
  if [ "$rc" -ne 0 ] && [ -z "$reported" ]; then
    echo "FAIL: $step (exit $rc)" >&2
  fi
  if ! drop_group; then
    echo "FAIL: couldn't delete the consumer group $g; if it exists: kafka-consumer-groups --bootstrap-server $boot --delete --group $g" >&2
    rc=1
  fi
  exit "$rc"
}
trap on_exit EXIT

for topic in "$src" "$dst"; do
  step="creating and describing $topic"
  kexec kafka-topics --bootstrap-server "$boot" --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 3 >/dev/null
  # Captured first: grep -q would exit at the match and, under pipefail, fail the pipeline.
  described=$(kexec kafka-topics --bootstrap-server "$boot" --describe --topic "$topic")
  if ! grep -Eq 'ReplicationFactor: 3([^0-9]|$)' <<<"$described"; then
    fail "$topic exists without RF 3; delete it and run this again"
  fi
done

step="counting $src's records"
have=$(count "$src")
if [ "$have" -eq 0 ]; then
  echo "+ perf-test $src: $records x ${size}B at $rate/s, acks=all (one minute)"
  step="writing $src's minute with perf-test"
  kexec kafka-producer-perf-test --topic "$src" --num-records "$records" --record-size "$size" \
    --throughput "$rate" --producer-props bootstrap.servers="$boot" acks=all | tail -1
  step="counting $src's records"
  have=$(count "$src")
fi
if [ "$have" != "$records" ]; then
  fail "$src holds $have records, want $records; delete it and run this again"
fi

# The window: from the first record's second to just past the last's. The read's group is
# named and deleted after, so the script leaves no group on the lab.
group="seed-brokerloss-$$"
step="reading $src's timestamps (group $group)"
stamps=$(kexec kafka-console-consumer --bootstrap-server "$boot" --topic "$src" --from-beginning --group "$group" \
  --max-messages "$records" --timeout-ms 30000 --property print.timestamp=true --property print.value=false \
  --consumer-property enable.auto.commit=false \
  2>/dev/null | sed -n 's/^CreateTime:\([0-9][0-9]*\).*/\1/p' | sort -n)
step="deleting the consumer group $group"
drop_group
read=$(printf '%s\n' "$stamps" | grep -c . || true)
if [ "$read" != "$records" ]; then
  fail "read $read of $src's $records timestamps"
fi
# Expansions, not head: head closes the pipe early, and under pipefail the SIGPIPE ends the script.
first=${stamps%%$'\n'*}
last=${stamps##*$'\n'}
echo "ok: $src holds $records records; $dst is ready"
echo "export UNDERSTUDY_WINDOW_FROM=$(iso $((first / 1000))) UNDERSTUDY_WINDOW_TO=$(iso $((last / 1000 + 1)))"
