#!/usr/bin/env bash
# Run `go test -v` and fail when zero tests passed.
#
# Why: a suite that collects nothing exits 0 and looks green. So does a suite whose
# every test calls t.Skip, since skipped tests still print `=== RUN`. Neither is
# evidence, so this wrapper counts PASS lines (not RUN lines) and treats zero passes as
# a failure. Skipped tests and packages with no test files are listed by name, so a
# missing or skipped suite is visible rather than silent.
#
# usage: scripts/gotest-count.sh [packages...]   (default ./...)
set -euo pipefail

pkgs=("$@")
[ "${#pkgs[@]}" -gt 0 ] || pkgs=(./...)

cmd=(go test -count=1 -v "${pkgs[@]}")
# Echo the resolved command so a gate that resolves to a no-op is visible.
echo "+ ${cmd[*]}  [$(go env GOOS)/$(go env GOARCH)]"

out=$(mktemp)
trap 'rm -f "$out"' EXIT

set +e
"${cmd[@]}" >"$out" 2>&1
rc=$?
set -e

# Package result lines (ok / FAIL / no test files) and any failure detail.
grep -E '^(ok|FAIL|\?)[[:space:]]' "$out" || true
grep -E -B2 -A20 '^[[:space:]]*--- FAIL' "$out" || true
if [ "$rc" -ne 0 ] && ! grep -qE '^[[:space:]]*--- FAIL' "$out"; then
  # Build or vet failure: no test ran, so show the raw output.
  tail -40 "$out"
fi

ran=$(grep -cE '^=== RUN' "$out" || true)
passed=$(grep -cE '^[[:space:]]*--- PASS' "$out" || true)
failed=$(grep -cE '^[[:space:]]*--- FAIL' "$out" || true)
skipped=$(grep -cE '^[[:space:]]*--- SKIP' "$out" || true)
no_tests=$(grep -E '^\?[[:space:]].*\[no test files\]' "$out" | awk '{print $2}' | tr '\n' ' ' || true)

echo "tests: ran=${ran} passed=${passed} failed=${failed} skipped=${skipped} (go test exit ${rc})"
[ -z "$no_tests" ] || echo "WARN: packages with no test files: ${no_tests}"
if [ "$skipped" -gt 0 ]; then
  echo "WARN: skipped tests:"
  grep -E '^[[:space:]]*--- SKIP' "$out" | sed 's/^/  /'
fi

if [ "$rc" -ne 0 ]; then
  exit "$rc"
fi
if [ "$passed" -eq 0 ]; then
  echo "FAIL: zero tests passed (ran=${ran}, skipped=${skipped}) — an empty or all-skipped suite is not a pass"
  exit 1
fi
