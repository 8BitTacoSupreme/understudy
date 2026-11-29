#!/usr/bin/env bash
# Run Understudy's s390x test kit on a real s390x host (LinuxONE, IBM Z, or an s390x cloud VM).
#
# Build and copy (on the laptop):
#   make s390x-kit && scp -r dist/s390x-tests <host>:/tmp/understudy-kit
# Run (on the host; invoked through bash, so file modes don't matter after scp):
#   bash /tmp/understudy-kit/run.sh               # hardware only: unit tests, no cluster contact
#   UNDERSTUDY_IT_BOOTSTRAP=broker:9092 bash /tmp/understudy-kit/run.sh --integration
#       # also the codec round trip, which CREATES and DELETES temp topics understudy-it-rt-*
#       # (3 partitions, RF from UNDERSTUDY_IT_RF or 3, ~15k records of up to 4 KB each)
#
# Every binary is static, so nothing is installed on the host. Each suite must report at
# least one test run; zero counts as a failure.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
cd "$here"

arch=$(uname -m)
if [ "$arch" != "s390x" ]; then
  echo "FAIL: this kit is for s390x hosts; uname -m says $arch" >&2
  exit 1
fi

# Record which machine produced this evidence.
echo "== host: $(uname -srm)"
if [ -r /proc/sysinfo ]; then
  grep -E '^(Type|Model|LPAR Name|LPAR CPUs Total|LPAR CPUs Dedicated|LPAR CPUs Shared):' /proc/sysinfo || true
fi
./understudy version

total_fail=0
run_suite() { # run_suite <binary> [go test flags...]
  local bin=$1; shift
  local log; log=$(mktemp)
  echo "+ ./$bin -test.count=1 -test.v $*"
  set +e
  "./$bin" -test.count=1 -test.v "$@" >"$log" 2>&1
  local rc=$?
  set -e
  local ran passed failed skipped
  ran=$(grep -cE '^=== RUN' "$log" || true)
  passed=$(grep -cE '^[[:space:]]*--- PASS' "$log" || true)
  failed=$(grep -cE '^[[:space:]]*--- FAIL' "$log" || true)
  skipped=$(grep -cE '^[[:space:]]*--- SKIP' "$log" || true)
  echo "   $bin: ran=$ran passed=$passed failed=$failed skipped=$skipped exit=$rc"
  if [ "$rc" -ne 0 ] || [ "$ran" -eq 0 ]; then
    grep -E -A15 '^[[:space:]]*--- FAIL' "$log" || tail -30 "$log"
    [ "$ran" -gt 0 ] || echo "   FAIL: zero tests ran"
    total_fail=$((total_fail + 1))
  fi
  rm -f "$log"
}

run_suite understudy-cmd.test
run_suite franz-kbin.test
run_suite franz-kmsg.test

if [ "${1:-}" = "--integration" ]; then
  if [ -z "${UNDERSTUDY_IT_BOOTSTRAP:-}" ]; then
    echo "FAIL: --integration needs UNDERSTUDY_IT_BOOTSTRAP=host:port[,host:port]" >&2
    exit 1
  fi
  # Only the round trip: TestDecodeJavaProducedBatches needs topics seeded by
  # lab/seed-java-batches.sh, which is not run against a non-lab cluster.
  echo "NOTE: TestDecodeJavaProducedBatches is not run here (needs seeded topics)"
  run_suite consume-integration.test -test.run 'TestRoundTripEveryCodec'
fi

if [ "$total_fail" -ne 0 ]; then
  echo "FAIL: $total_fail suite(s) failed on $(uname -m)"
  exit 1
fi
# A real s390x Linux kernel always has /proc/sysinfo. qemu-user emulation on an x86 or
# arm64 kernel does not, so without it this run is not hardware evidence.
if [ -r /proc/sysinfo ]; then
  echo "ok: all suites passed on s390x hardware (/proc/sysinfo present)"
else
  echo "ok: all suites passed on s390x WITHOUT /proc/sysinfo: likely emulated (qemu), not hardware evidence"
fi
