# `run broker-loss no-loss` without the ladder: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** in mirror mode, `understudy run broker-loss no-loss` runs without the keep-up ladder, and no-loss says how much traffic it checked around the broker loss.

**Architecture:** no new path. `mirror` already runs broker-loss without a ladder. Task 1 makes that path right for a no-loss that follows (sweeps, coverage, exit code, report). Task 2 opens it (the rule and the texts). Task 3 proves it with a real restart and changes the docs.

**Tech Stack:** Go 1.26, franz-go as in `go.mod`, Docker labs for the live tests.

**Spec:** `docs/superpowers/specs/2026-12-28-broker-loss-no-loss-design.md`. Read it whole: D1 to D9 are decided, and its exact texts aren't repeated here.

## Global Constraints

- Go 1.26, `CGO_ENABLED=0`. `go.mod` and `go.sum` don't change; `kfake` stays out.
- Tracked files are changed with the Edit and Write tools only, never `sed`, `awk` or shell redirection.
- **A run with a ladder doesn't change:** its tests, test hash, verdict text, exit code and report bytes. The one exception is the `tests` row's wording (D5). No file under `internal/report/testdata/schema-11` or `schema-12` changes.
- **Not touched:** `keepUp`, `analyzeStep`, `judge` and `internal/replay`. The regression ruling in the spec depends on it.
- No name or comment says "alone" or "only test" where it means "without a ladder".
- **Test first:** a new test fails on its assertion before the code exists. A failure to compile, or zero tests collected, doesn't count.
- **Every new or changed test has a mutation row that kills it,** in `testdata/mutations/run-tests.tsv` (format: the header of `scripts/mutate.sh`; six columns, TAB-separated; `old` occurs exactly once in its file). Run your rows from a scratch copy with `bash scripts/mutate.sh <tsv>` and read each log: the named test failed on its assertion. A row whose target you change is repointed, never dropped.
- `make check` exits 0 at the end of every task. So does `go vet -tags integration ./...`.
- One commit per task on branch `broker-loss-no-loss`, named paths only, never `.planning/`, `.serena/` or `.DS_Store`. Implementers never push. Commits end with exactly:

  ```
  Co-Authored-By: Claude <model> <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01Lec53JXVnaJS53T1aGa8vS
  ```

- Line numbers are from `e26fdbb`. A prototype of an earlier draft is in `/Volumes/Sidecar/understudy-sdd/post64/proto.diff`. It shows the places. Its clause and exit rule are outdated: the spec wins.

## Review Focus

1. **The broker leaves and the load dies with it:** the last ack is from before the leave. No-loss must not be green (Task 1, `TestNoLossWithoutALadder`).
2. **A record sent before the restart and read two minutes later:** a slow replica, not a loss. No-loss passes (Task 1, `TestBaselineSweepKeepsNoLossCount`).
3. **Sends that fail during the restart:** the no-loss line names them (Task 1, `TestNoLossWithoutALadder`).
4. **The same pair by file and by name:** same test hash, same tests (Task 2, `TestWithTests`).
5. **One broker, and the user typed two test names:** the refusal says what to type (Task 2, `TestBrokerLossCheck`).

---

### Task 1: No-loss after a broker-loss without a ladder

**Files:**
- Modify: `internal/run/noloss.go`, `internal/run/replaymode.go` (`mirror`, and the note, D6), `internal/run/brokerloss.go:575`, `internal/run/session.go:195`, `internal/report/markdown.go:684`, `cmd/understudy/main.go` (`launch`, and `run`'s comment)
- Test: `internal/run/noloss_test.go`, `internal/run/brokerloss_alone_test.go`, `internal/run/noloss_integration_test.go` (its two calls), `internal/report/report_test.go`, `internal/report/rebuild_test.go`, `cmd/understudy/main_test.go`
- Modify: `testdata/mutations/run-tests.tsv`

**Interfaces:**
- Consumes: `BrokerLoss.Status`, `.LeftBroker *int32`, `.Sends.Acked int64`; `Result.KeepUp`, nil without a ladder.
- Produces, all in package `run`:
  - `type noLossCover struct { clause string; noEvent bool }`: `clause` follows the count, `noEvent` adds the reason `no broker loss was checked`. The zero value is a run with a ladder.
  - `func noLossCovers(r *Result) noLossCover`: D3's table.
  - `func (e *engine) noLoss(ctx context.Context, s *session, c noLossCover) *NoLoss`
  - `newNoLoss(l replay.Ledger, failed, pastEnd int64, bound time.Duration, drained, flushed bool, c noLossCover) *NoLoss`: adds `; N failed sends aren't counted` to a non-empty clause when `failed > 0`.
  - `var countNoLoss = (*engine).noLoss`: the seam `mirror` calls through, beside `openSession`'s, so that a unit test runs `mirror` without a producer.
  - `noLadderNote`, the new name of `brokerLossAloneNote`.

- [ ] **Step 1: `TestNoLossWithoutALadder`,** a table through `noLossCovers` and `newNoLoss`. `clean` is a ledger of 1200 matched records. Each want is the whole verdict and the status.

| Broker-loss | Ledger, failed sends | Status | Verdict |
|---|---|---|---|
| ran, broker 12, 240 acked | clean, 0 | pass | `✅ No records lost, duplicated or out of order within a partition (1200 checked at 1× traffic only, 240 of them after broker 12 left).` |
| the same | clean, 50 | pass | `… (1200 checked at 1× traffic only, 240 of them after broker 12 left; 50 failed sends aren't counted).` |
| the same | clean + 3 lost, 0 | fail | `❌ No-loss failed: 3 lost, 0 duplicate or foreign, 0 out of order (1203 checked at 1× traffic only, 240 of them after broker 12 left).` |
| ran, broker 12, 0 acked | clean, 0 | inconclusive | `⚠️ No-loss: no broker loss was checked. No record was found lost or out of order (1200 acked at 1× traffic only, none of them after broker 12 left).` |
| the same | clean + 3 lost, 0 | fail | `❌ … (1203 checked at 1× traffic only, none of them after broker 12 left).` |
| `not run` | clean, 0 | inconclusive | `⚠️ No-loss: no broker loss was checked. No record was found lost or out of order (1200 acked at 1× traffic only; broker-loss didn't run).` |
| `not run`, with a broker out | clean, 0 | inconclusive | the same |
| `not run` | 1200 matched + 5 unread, 0 | inconclusive | `⚠️ No-loss: no broker loss was checked; 5 of 1205 acked records were not read back within 30s of the end. No record was found lost or out of order (1205 acked at 1× traffic only; broker-loss didn't run).` |
| `not run` | empty, 0 | inconclusive | `⚠️ No-loss: nothing was acked, so nothing was checked.` |
| any, with `r.KeepUp` set | clean, 0 and 50 | pass | today's text, unchanged |

- [ ] **Step 2: `TestBaselineSweepKeepsNoLossCount`,** beside `TestBrokerLossAloneSweepsTheMatcher` (`brokerloss_alone_test.go:769`), same method, no-loss on. One record acked before the baseline ends and read 61 s after its ack, and one read first and acked 61 s later, both end as matched: `Lost`, `Foreign` and `Unread` are 0. With no-loss off the existing test keeps its result.
- [ ] **Step 3: `TestSessionCloseSweepsOnlyWithoutALadder`** gets two rows without a ladder: `r.NoLoss` set, no sweep; `r.NoLoss` nil, a sweep.
- [ ] **Step 4: `TestMirrorRunsNoLossAfterBrokerLoss`,** through `mirror` with the fakes of `brokerloss_engine_test.go` and `countNoLoss` replaced. Broker-loss that ran: one call, after broker-loss ended, with the clause of a measured loss. `not run`: one call with `noEvent`. A signal during broker-loss: no call, status `aborted`. Replace the seam back with `t.Cleanup`.
- [ ] **Step 5: `TestRunExitCodes`** gets, without a ladder: `not run` with no-loss inconclusive 1; pass with no-loss inconclusive 1; pass with no-loss fail 1; pass with no-loss pass 0; fail with no-loss pass 0. With a ladder: no-loss inconclusive 0. Observe mode, with neither, stays 0.
- [ ] **Step 6: the report.** `TestMarkdownBrokerLossNoLossClause` names keep-up too and keeps its text. A new row without `keep_up` lacks `and no-loss runs through that`. `goldenFixtures` (`rebuild_test.go:31`) gets a fixture `mirror, broker-loss and no-loss`: it rebuilds byte for byte, shows the clause, has no Keep-up section, and "Reproduce" says `understudy run broker-loss no-loss`. Exclude it by name from the schema-12 folder count (`:391`, `:400`), as the other new fixtures are. The note's test pins D6's sentence.
- [ ] **Step 7:** run the new tests. Expected: each fails on its assertion.
- [ ] **Step 8:** implement. The exit rule in `launch` is one case that needs `r.KeepUp == nil && r.BrokerLoss != nil`, and then either `r.BrokerLoss.Status == "not run"`, or `r.NoLoss != nil && r.NoLoss.Status != "pass"`. The clause is in the verdict before `noLoss` logs it. Correct any comment that says no-loss's drain replays traffic: it sends nothing.
- [ ] **Step 9:** the tests pass, the mutation rows are KILLED (the mutants are in the spec's table), `go vet -tags integration ./...` and `make check` exit 0.
- [ ] **Step 10:** commit: `run: no-loss says what it covered when there was no ladder`

### Task 2: The rule, by name and by file

**Files:**
- Modify: `internal/config/config.go` (`WithTests`, `Unsupported`), `internal/run/engine.go` (`:276`, `lackDetail`, `testsDetail`), `internal/run/brokerloss.go` (`brokerLossPre`, `brokerLossCheck`), `internal/run/replaymode.go` (`preflightBaseline`, and comments), `cmd/understudy/main.go` (`validate`, `runCmd`'s usage)
- Test: `internal/config/config_test.go`, `internal/run/brokerloss_alone_test.go`, `internal/run/confirm_test.go`, `internal/rerun/rerun_test.go`, `cmd/understudy/main_test.go`
- Modify: `testdata/mutations/run-tests.tsv`, `testdata/mutations/config.tsv:109`

**Interfaces:**
- Consumes: Task 1's behaviour. No symbol of it.
- Produces: `brokerLossPre.NoLadder` (was `Alone`) and `brokerLossPre.NoLoss bool`. `testsDetail(on, named []string) string` keeps its signature.

- [ ] **Step 1: change the tests that pin the old rule,** with the spec's exact texts (D1, D5, D7):
  - `TestWithTests`: mirror `broker-loss no-loss` gives those two; mirror `no-loss`, `catch-up`, and `catch-up broker-loss no-loss` get keep-up; a **shadow file**: `broker-loss no-loss` gets keep-up. The hash of the pair by name equals the hash of a file with the same four flags, and of that file without a `noLoss` block.
  - `TestUnsupportedSelections` and `TestUnsupported`: mirror flags (keep-up, catch-up, broker-loss, no-loss) off, off, on, on give nothing. In shadow the same flags give the shadow text. Off, off, off, on and off, on, on, on give D7's text.
  - `TestValidateSaysWhenBrokerLossRunsAlone`, under a name without "alone": the pair by file prints `broker-loss and no-loss at 1×, after 3 min warmup`, exit 0; broker-loss by itself `broker-loss at 1×, after 3 min warmup`, exit 0; shadow `keep-up off`, exit 1.
  - `TestRunHelpSaysWhatNamingATestDoes`: D7's sentence.
  - `TestRunTakesTestNames`: `run broker-loss no-loss` reaches `execute` with those two on, with and without `--confirm broker-loss`.
  - `TestTestsDetail`, with the source mode set: `tests on: broker-loss, no-loss`; `tests on: keep-up, no-loss; keep-up wasn't named, but no-loss needs its ladder`; and for `catch-up no-loss`, `catch-up broker-loss no-loss` and `catch-up` the reason `catch-up needs its ladder`.
  - `TestBrokerLossCheck`: one broker without a ladder is a fail with D5's text, with the ending about no-loss only when no-loss is on; with a ladder still a warn.
  - `TestLackDetail`, `TestPreflightBaseline`: D5's texts.
- [ ] **Step 2: `TestRerunRepeatsBrokerLossAndNoLoss`** in `internal/rerun/rerun_test.go`, beside the one at `:537`: a folder of the pair, with `conditions.jitterMs` in its file and no seed, reruns those two with the same hash. A folder of the same names with keep-up on reruns with keep-up.
- [ ] **Step 3:** run them. Expected: each changed case fails on its assertion.
- [ ] **Step 4:** implement. Then search for what is left: `git grep -niE "alone|only test" -- '*.go'`, and judge each hit: it stays only where broker-loss by itself is meant.
- [ ] **Step 5:** `run-tests.tsv:38` and `:242` are inverted (put `!NoLoss` back). Check and repoint 27, 28, 39, 40, 61, 62, 101, 102, 147, 153, 154, 202, 221, 241 and `config.tsv:109`. New rows for the mode condition in both functions. All KILLED.
- [ ] **Step 6:** `validate` on every file in `lab/` prints the same `test` hash as a build of `e26fdbb` (put that clone under your scratch folder). Paste both lists.
- [ ] **Step 7:** `make check` exits 0. Commit: `run: broker-loss and no-loss need no ladder in mirror mode`

### Task 3: The live proof and the docs

**Files:**
- Modify: `internal/run/brokerloss_alone_integration_test.go`, `testdata/mutations/run-tests.tsv`
- Modify: `README.md`, `STATUS.md`, `examples/understudy.yaml:1`, `lab/README.md:78`, `docs/superpowers/specs/2026-12-27-run-tests-design.md` and `docs/superpowers/specs/2026-12-28-init-design.md` (one "Amended" line each)

**Interfaces:**
- Consumes: `Options.BrokerLossOperator`, `labCompose`, `lab3Whole`, `rebuildCheck` as `TestLab3BrokerLossAlone` (`:38`) uses them.

**The lab:** the 3-broker lab is up and yours alone. Your tests may stop and start `broker-2` through `labCompose`, as the existing tests do. Leave every broker running, and the leak gate `bash /Volumes/Sidecar/understudy-sdd/s62/lab3/leak3.sh` at 0.

- [ ] **Step 1: `TestLab3BrokerLossAndNoLoss`,** after `TestLab3BrokerLossAlone`, tests `broker-loss` and `no-loss` by name, one real stop and start of `broker-2`. Assert: `KeepUp` and `CatchUp` nil; `LeftBroker` 12, returned, `IsrFullAt` set; `NoLoss.Status` `pass`, `Acked == Read`, `FailedSends` 0, `BrokerLoss.Sends.Acked` above 0 and below `Acked`; the verdict ends with the clause built from those two numbers; the preflight row `tests on: broker-loss, no-loss`; `rebuildCheck`.
- [ ] **Step 2: `TestLab3BrokerLossAndNoLossSeesAForeignRecord`,** the control: the same run, and while `broker-2` is down the operator hook has a plain client write one record to the first `replayAs` topic, `acks=all`. Assert `NoLoss.Status` `fail`, `Lost` 0, `Foreign` 1.
- [ ] **Step 3:** `TestLab3BrokerLossAlonePreflight` gets the row `{[]string{"broker-loss", "no-loss"}, "fail", true}`.
- [ ] **Step 4:** run each new test three times with `go test -v -run`, and paste the PASS lines with their times. Live mutation rows, tags `integration`, killed on the lab: `countNoLoss` skipped without a ladder; the clause dropped in `mirror`'s call; the old rule in `WithTests`.
- [ ] **Step 5: the docs,** D9 of the spec, with its exact lines. `understudy validate -c examples/understudy.yaml` on a fresh build names the settings that line 1 speaks of: paste it. Then `git grep -nE "alone|only test|on its own|bring keep-up" -- README.md STATUS.md lab examples docs/adr`, and judge each hit.
- [ ] **Step 6:** `make check` exits 0. Commit: `docs, tests: broker-loss and no-loss without a ladder, on a real restart`
