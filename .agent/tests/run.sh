#!/usr/bin/env bash
# Tests for Understudy's .agent/check (the agent edit-check contract).
#
#   bash .agent/tests/run.sh
#
# Each test copies the working tree (tracked + untracked, minus ignored files) into a
# scratch dir under $TMPDIR, copies .agent/ in, writes a known-bad or known-good fixture,
# and runs that copy's check. Your checkout is never edited. Scratch dirs are removed
# only when every test passes, so a failure stays inspectable. Zero collected tests is a
# failure.
#
# Ported from z-stream-sizer's run.sh, with one fix: fixture line numbers are derived
# from the fixture file's length at test time (wc -l), never hardcoded, so the tests do
# not go stale when the file grows.
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
# The .agent/ under test. Mutation runs point this at a mutated copy.
AGENT_SRC="${AGENT_SRC:-$REPO/.agent}"
TMP_ROOT="${TMPDIR:-/tmp}/understudy-agent-check-tests/run-$(date +%Y%m%dT%H%M%S)-$$"
mkdir -p "$TMP_ROOT"
TMP_ROOT=$(cd "$TMP_ROOT" && pwd -P)

# The Go file fixtures are appended to. Any stable file in the module works.
FIXTURE=cmd/understudy/main.go
OTHER=cmd/understudy/main_test.go

PASS=0 FAIL=0 CUR_FAILED=0
fail() { CUR_FAILED=1; printf '    FAIL: %s\n' "$*"; }
assert_eq() { [ "$1" = "$2" ] || fail "$3 (expected [$1], got [$2])"; }
assert_contains() { case "$1" in *"$2"*) ;; *) fail "$3 (missing [$2] in [$1])" ;; esac; }

# scratch <name> -> path of a fresh copy of the working tree with .agent/ copied in.
scratch() {
  local d="$TMP_ROOT/$1"
  mkdir -p "$d"
  (cd "$REPO" && git ls-files --cached --others --exclude-standard -z |
    xargs -0 -I{} sh -c 'mkdir -p "$1/$(dirname "$2")" && cp "$2" "$1/$2"' _ "$d" {})
  rm -rf "$d/.agent"
  cp -R "$AGENT_SRC" "$d/.agent"
  printf '%s\n' "$d"
}

# fixture_line <scratch> -> the line number the first appended line lands on.
# Fixtures start with '\n', so the code line is (current length + 2).
fixture_line() { echo $(($(wc -l <"$1/$FIXTURE") + 2)); }

# run_check <dir> <paths...> -> sets C_OUT, C_RC
run_check() {
  local d="$1"; shift
  set +e
  C_OUT=$(cd "$d" && bash .agent/check "$@" 2>&1)
  C_RC=$?
  set -e
}

test_unowned_files_are_ignored() {
  local s; s=$(scratch unowned)
  printf 'trailing edit\n' >>"$s/Makefile"
  run_check "$s" Makefile
  assert_eq 0 "$C_RC" "exit code"
  assert_eq "" "$C_OUT" "no output"
}

test_clean_go_edit_is_silent() {
  local s; s=$(scratch clean)
  printf '\n// agent-check fixture: a harmless trailing comment.\n' >>"$s/$FIXTURE"
  run_check "$s" "$FIXTURE"
  assert_eq 0 "$C_RC" "exit code"
  assert_eq "" "$C_OUT" "no output"
}

test_vet_finding_fires_at_its_line() {
  local s n; s=$(scratch vet); n=$(fixture_line "$s")
  # A Printf verb/argument mismatch (vet's printf analyzer).
  printf '\nfunc agentCheckFixture() { fmt.Printf("%%d\\n", "not a number") }\n' >>"$s/$FIXTURE"
  run_check "$s" "$FIXTURE"
  assert_eq 1 "$C_RC" "exit code"
  assert_contains "$C_OUT" "$FIXTURE:$n govet " "vet finding in contract format at the fixture line"
}

test_type_error_is_a_finding_not_a_broken_check() {
  local s n; s=$(scratch typeerr); n=$(fixture_line "$s")
  printf '\nfunc agentCheckFixture() int { return undefinedThing }\n' >>"$s/$FIXTURE"
  run_check "$s" "$FIXTURE"
  assert_eq 1 "$C_RC" "exit code"
  assert_contains "$C_OUT" "$FIXTURE:$n govet " "type error reported at its line"
  assert_contains "$C_OUT" "undefinedThing" "message names the identifier"
}

test_finding_in_another_file_of_the_module_is_reported() {
  # The whole module is vetted, so breaking one file surfaces even when another was the edit.
  local s n; s=$(scratch other-file); n=$(fixture_line "$s")
  printf '\nfunc agentCheckFixture() int { return undefinedThing }\n' >>"$s/$FIXTURE"
  run_check "$s" "$OTHER"
  assert_eq 1 "$C_RC" "exit code"
  assert_contains "$C_OUT" "$FIXTURE:$n govet " "finding in the other file"
}

test_type_error_in_integration_tagged_file_is_reported() {
  # Regression (found by /falsify on P0): vet without -tags integration never compiled
  # these files, so a type error in one passed the check silently.
  local s f n; s=$(scratch tagged); f=internal/consume/roundtrip_integration_test.go
  n=$(($(wc -l <"$s/$f") + 2))
  printf '\nfunc agentCheckTaggedFixture() int { return undefinedThing }\n' >>"$s/$f"
  run_check "$s" "$f"
  assert_eq 1 "$C_RC" "exit code"
  assert_contains "$C_OUT" "$f:$n govet " "type error in the tagged file reported at its line"
}

test_gofmt_finding_points_at_the_first_unformatted_line() {
  local s n; s=$(scratch gofmt); n=$(fixture_line "$s")
  # Valid Go; the line after the func header is wrongly formatted (no spaces around :=).
  printf '\nfunc agentCheckFixture() int {\n\tx:=1\n\treturn x\n}\n' >>"$s/$FIXTURE"
  run_check "$s" "$FIXTURE"
  assert_eq 1 "$C_RC" "exit code"
  assert_contains "$C_OUT" "$FIXTURE:$((n + 1)) gofmt " "gofmt finding at the exact unformatted line"
  assert_contains "$C_OUT" " gofmt not gofmt-formatted" "gofmt rule id"
}

test_syntax_error_is_a_finding_not_a_broken_check() {
  local s; s=$(scratch syntax)
  printf '\nfunc agentCheckFixture( {\n' >>"$s/$FIXTURE"
  run_check "$s" "$FIXTURE"
  assert_eq 1 "$C_RC" "exit code (gofmt fails too, but go vet already reported the file)"
  assert_contains "$C_OUT" "$FIXTURE:" "syntax error located in the file"
}

test_go_that_cannot_run_is_a_broken_check() {
  local s; s=$(scratch broken)
  printf '\n// agent-check fixture\n' >>"$s/$FIXTURE"
  set +e
  C_OUT=$(cd "$s" && GOFLAGS=-agentcheck-bogus-flag bash .agent/check "$FIXTURE" 2>&1)
  C_RC=$?
  set -e
  assert_eq 2 "$C_RC" "exit code"
  assert_contains "$C_OUT" "go vet exited" "names the failing tool"
}

test_missing_go_is_a_broken_check() {
  local s; s=$(scratch nogo)
  printf '\n// agent-check fixture\n' >>"$s/$FIXTURE"
  set +e
  # /usr/bin:/bin has sed/awk/head but no go, so the shell exits 127 for it.
  C_OUT=$(cd "$s" && PATH=/usr/bin:/bin bash .agent/check "$FIXTURE" 2>&1)
  C_RC=$?
  set -e
  assert_eq 2 "$C_RC" "exit code"
  assert_contains "$C_OUT" "go vet exited 127" "names the exit status"
}

for t in $(declare -F | awk '{print $3}' | grep '^test_' | sort); do
  CUR_FAILED=0
  printf '  %s\n' "$t"
  "$t"
  if [ "$CUR_FAILED" -eq 0 ]; then PASS=$((PASS + 1)); else FAIL=$((FAIL + 1)); fi
done
total=$((PASS + FAIL))
printf '\n%d tests collected, %d passed, %d failed (fixtures: %s)\n' "$total" "$PASS" "$FAIL" "$TMP_ROOT"
if [ "$total" -eq 0 ]; then echo "ERROR: zero tests collected"; exit 1; fi
if [ "$FAIL" -eq 0 ]; then rm -rf "$TMP_ROOT"; fi
[ "$FAIL" -eq 0 ]
