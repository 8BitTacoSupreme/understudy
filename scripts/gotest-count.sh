#!/usr/bin/env bash
# Run `go test -v` and fail when zero tests ran.
#
# Why: a suite that collects nothing exits 0 and looks green. That is not evidence, so
# this wrapper counts what actually ran and treats zero as a failure. Packages with no
# test files are listed so a missing suite is visible rather than silent.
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
no_tests=$(grep -E '^\?[[:space:]].*\[no test files\]' "$out" | awk '{print $2}' | tr '\n' ' ' || true)

echo "tests: ran=${ran} passed=${passed} failed=${failed} (go test exit ${rc})"
[ -z "$no_tests" ] || echo "WARN: packages with no test files: ${no_tests}"

if [ "$rc" -ne 0 ]; then
  exit "$rc"
fi
if [ "$ran" -eq 0 ]; then
  echo "FAIL: zero tests ran — an empty suite is not a pass"
  exit 1
fi
