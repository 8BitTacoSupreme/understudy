#!/usr/bin/env bash
# Mutation check: prove each test fails when the behaviour it covers is broken.
#
#   bash scripts/mutate.sh testdata/mutations/config.tsv
#
# Each non-comment line of the TSV is:
#   file<TAB>old<TAB>new<TAB>package[<TAB>build tags[<TAB>extra go test args]]
# In old and new, \n, \t and \\ stand for a newline, a tab and a backslash. `new` must not be empty (bash read
# collapses adjacent tabs): delete code by replacing it with a comment. For every line, the working tree
# (tracked + untracked, minus ignored) is copied to a scratch dir, `old` is replaced by
# `new` in the copy (it must occur exactly once), and `go test` runs on the package there.
# A failing test means the mutant was KILLED (good). A passing test means it SURVIVED: the
# test doesn't cover that behaviour, which is a defect. A mutant that doesn't build (a
# compile or vet error, such as an unused variable left behind) is BROKEN: no test ran, so
# nothing was caught. Rewrite its row so it builds.
#
# Before any mutant of a given (package, tags, args), the same command runs on an
# unmutated copy. If that baseline fails, its mutants are BROKEN, never KILLED, because a
# test that already fails proves nothing about the mutant. A failed baseline prints the
# failing tests with their messages, and keeps its full output in the log dir.
#
# Every row's full go test output is kept, KILLED or not, in a log directory the script
# never deletes: a fresh `mktemp -d`, or $MUTATE_LOG_DIR if set. One file per row, named
# <tsv base name>-r<row number>.log (readerskew-r07.log). Each KILLED line ends with
# `=> see <log path>`, preceded by `panic: ...` or `timeout: ...` when the test binary
# crashed. It never names an assertion line: go test prints t.Logf and t.Errorf alike, so
# a guessed line can be a Logf. The assertion is in the log.
#
# Your checkout is never edited. Exit 0 only if every mutant was killed and at least one
# ran, so an empty or unreadable list can't pass. Works with macOS bash 3.2.
set -euo pipefail

list=${1:?usage: mutate.sh <mutations.tsv>}
REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
ROOT="${TMPDIR:-/tmp}/understudy-mutate/run-$(date +%Y%m%dT%H%M%S)-$$"
mkdir -p "$ROOT/baseline"
# The logs outlive the scratch dir: only $ROOT is ever removed.
if [ -n "${MUTATE_LOG_DIR:-}" ]; then
  LOG_DIR=$MUTATE_LOG_DIR
  mkdir -p "$LOG_DIR"
else
  LOG_DIR=$(mktemp -d "${TMPDIR:-/tmp}/understudy-mutate-logs.XXXXXX")
fi
base=$(basename "$list"); base=${base%.tsv}
echo "logs: $LOG_DIR (one file per row, ${base}-rNN.log; never deleted)"

copy_tree() {
  mkdir -p "$1"
  (cd "$REPO" && git ls-files --cached --others --exclude-standard -z |
    xargs -0 -I{} sh -c 'mkdir -p "$1/$(dirname "$2")" && cp "$2" "$1/$2"' _ "$1" {})
}

# go_test <dir> <pkg> <tags> <args> -> sets T_OUT, T_RC
go_test() {
  local cmd=(go test -count=1)
  [ -n "$3" ] && cmd+=(-tags "$3")
  # shellcheck disable=SC2206 # extra args are deliberately word-split
  [ -n "$4" ] && cmd+=($4)
  cmd+=("$2")
  set +e
  T_OUT=$(cd "$1" && "${cmd[@]}" 2>&1)
  T_RC=$?
  set -e
}

# failure_lines: from go test output (stdin), the lines that say what failed: each
# "--- FAIL: TestName" with the indented lines under it (the test's own messages), a panic
# down to its first blank line (a timeout lists the tests still running there), and
# compile errors. Prints nothing when there are none.
failure_lines() {
  awk '
    /^[[:space:]]*--- FAIL/ || /^panic: / { block = 1; print; next }
    block && /^[[:space:]]+[^[:space:]]/ { print; next }
    { block = 0 }
    /\.go:[0-9]+:[0-9]+: / { print }
  '
}

# evidence <log>: the unambiguous reason a KILLED row died, if any: a timeout or a panic.
# Prints nothing for an ordinary assertion failure. Order matters: a timeout is also a
# panic, and a panic aborts the whole test binary.
# grep reads the file, not a pipe, so no SIGPIPE under pipefail.
evidence() {
  local l
  l=$(grep -m1 -E '^panic: test timed out' "$1" || true)
  if [ -n "$l" ]; then echo "timeout: ${l#panic: }"; return; fi
  l=$(grep -m1 -E '^panic: ' "$1" || true)
  if [ -n "$l" ]; then echo "$l"; return; fi
  # No guessed assertion line: go test prints t.Logf and t.Errorf the same way, so the
  # first file_test.go:N: line can be a Logf. The caller points at the log instead.
}

# baseline_ok <pkg> <tags> <args>: run once per combination, cached as a file.
baseline_ok() {
  local key; key=$(printf '%s|%s|%s' "$1" "$2" "$3" | shasum | cut -c1-16)
  if [ ! -f "$ROOT/baseline/$key" ]; then
    [ -d "$ROOT/clean" ] || copy_tree "$ROOT/clean"
    go_test "$ROOT/clean" "$1" "$2" "$3"
    echo "$T_RC" >"$ROOT/baseline/$key"
    if [ "$T_RC" -ne 0 ]; then
      local why log="$LOG_DIR/${base}-baseline-$key.log"
      printf '%s\n' "$T_OUT" >"$log"
      echo "BASELINE FAILED for go test ${2:+-tags $2 }${3:+$3 }$1 (full output: $log):"
      why=$(printf '%s\n' "$T_OUT" | failure_lines)
      # Nothing named (go itself failed, say): the last lines are the best clue.
      [ -n "$why" ] || why=$(printf '%s\n' "$T_OUT" | tail -5)
      printf '%s\n' "$why" | sed 's/^/    /'
    else
      echo "baseline ok: go test ${2:+-tags $2 }${3:+$3 }$1"
    fi
  fi
  [ "$(cat "$ROOT/baseline/$key")" = 0 ]
}

killed=0 survived=0 broken=0 n=0
while IFS=$'\t' read -r file old new pkg tags args || [ -n "${file:-}" ]; do
  case "$file" in ''|'#'*) continue ;; esac
  n=$((n + 1))
  tags=${tags:-} args=${args:-}
  rowlog="$LOG_DIR/${base}-r$(printf '%02d' "$n").log"
  if ! baseline_ok "$pkg" "$tags" "$args"; then
    echo "baseline failed, no mutant test ran for this row (see ${base}-baseline-*.log)" >"$rowlog"
    echo "BROKEN   #$n $file: baseline fails, so this mutant proves nothing"
    broken=$((broken + 1)); continue
  fi
  d="$ROOT/m$n"
  copy_tree "$d"
  # Literal replacement, exactly one occurrence, done in Python so no regex or shell
  # quoting can change what is replaced.
  if ! python3 -I -c '
import sys
p, old, new = sys.argv[1:4]
# A row is one line, so multi-line targets are written with \n and \t escapes.
def unesc(x):
    out, i = [], 0
    while i < len(x):
        if x[i] == "\\" and i + 1 < len(x) and x[i + 1] in "nt\\":
            out.append({"n": "\n", "t": "\t", "\\": "\\"}[x[i + 1]])
            i += 2
        else:
            out.append(x[i])
            i += 1
    return "".join(out)
old, new = unesc(old), unesc(new)
s = open(p).read()
c = s.count(old)
if c != 1:
    sys.exit(f"mutation target occurs {c} times in {p}, need exactly 1")
open(p, "w").write(s.replace(old, new))' "$d/$file" "$old" "$new"; then
    echo "mutation not applied, no go test ran for this row" >"$rowlog"
    echo "BROKEN   #$n $file: could not apply"
    broken=$((broken + 1)); continue
  fi
  go_test "$d" "$pkg" "$tags" "$args"
  printf '%s\n' "$T_OUT" >"$rowlog"
  if [ "$T_RC" -eq 0 ]; then
    echo "SURVIVED #$n $file: [$old] -> [$new]"
    survived=$((survived + 1))
  elif printf '%s' "$T_OUT" | grep -E '\[(build|setup) failed\]' >/dev/null; then
    # go test prints "FAIL <pkg> [build failed]" for compile and vet errors: that FAIL line
    # once counted as a kill although no test ran. Not grep -q: exiting at the first match
    # can kill printf with SIGPIPE, and under pipefail the miss would fall through to KILLED.
    why=$(printf '%s\n' "$T_OUT" | grep -m1 -E '\.go:[0-9]+:[0-9]+: ' || printf '%s\n' "$T_OUT" | grep -m1 -E 'failed\]')
    echo "BROKEN   #$n $file: [$old] -> [$new] doesn't build, so no test ran: $why"
    broken=$((broken + 1))
  elif printf '%s' "$T_OUT" | grep -E '^(--- FAIL|FAIL)' >/dev/null; then
    # Not grep -q, for the same reason as above: a killed mutant would read as BROKEN.
    first=$(printf '%s\n' "$T_OUT" | grep -m1 -E '^\s*--- FAIL' || true)
    why=$(evidence "$rowlog")
    echo "KILLED   #$n $file: [$old] -> [$new]  ${first# }  => ${why:+$why; }see $rowlog"
    killed=$((killed + 1))
  else
    # Didn't compile or go itself failed: that is not a test catching the mutant.
    echo "BROKEN   #$n $file: go test exited $T_RC without a test failure: $(printf '%s' "$T_OUT" | head -2 | tr '\n' ' ')"
    broken=$((broken + 1))
  fi
done <"$list"

echo
echo "mutants: $n run, $killed killed, $survived survived, $broken broken (scratch: $ROOT)"
echo "logs: $LOG_DIR"
if [ "$n" -eq 0 ]; then echo "ERROR: no mutants in $list"; exit 1; fi
[ "$survived" -eq 0 ] && [ "$broken" -eq 0 ] && rm -rf "$ROOT"
[ "$survived" -eq 0 ] && [ "$broken" -eq 0 ]
