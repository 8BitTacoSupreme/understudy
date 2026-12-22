# Reader skew (M4 slice 4.6) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** In mirror mode with Understudy's own group on, every keep-up step reports the group's E2E distribution (n, p50, p90, p95, p99, p99.9, max) beside the observer's, from the same sends on the same clock, with how many acked records the group hadn't fetched by the step's end. Reported, never judged.

**Architecture:**
- The `Joiner` gains a second join for the group (approach A), in a new file `internal/replay/groupjoin.go`, with its own lock and maps. It is timed only while a keep-up step runs, capped at 1,000,000 held pairs, and emptied at every step's end. The observer's maps, lines and rules stay as they are.
- Every group member gets a fetch hook, `readHook` in `group.go`. It takes `time.Now()` first, as the observer's hook does, and hands topic, partition, offset and that time to `Joiner.GroupRead`. The hook is added in `join`, so `Rejoin`'s members get it too.
- The session keeps a second `consume.Observer` as the group's E2E store. `keepUp` starts timing before each step and stops it after the wait for the window's last acks and reads. `stepGroupE2E` summarizes the window's whole seconds, as the observer's code does.
- Outputs: `steps[].group_e2e` (run.json schema 9), eight `steps.csv` columns appended, a report.md column and note, and the progress line.

**Tech Stack:** Go 1.26, franz-go v1.22.3 (`kgo`), kadm v1.20.0, HdrHistogram via `internal/hdr`.

**Spec:** `docs/superpowers/specs/2026-12-22-reader-skew-design.md` (committed `97bfa97`). Read it first: it is the authority. "Settled after the builder check" (S1-S9) supersedes earlier text where they differ: S6's 3-broker members 1 vs 3 ladders replace the members-6 ladder. The rulings (R1-R6) and the designer's calls are binding. This plan only adds names, exact texts the spec leaves open, and test cases.

## Global Constraints

- Base: branch `reader-skew` off `main` `f4894de` (PR #12 merged). The spec is `97bfa97` on it.
- Test first:
  - Write the failing test.
  - For a new function, first add a stub that compiles (no-op body, zero result). The new test must then fail on its assertion, not on `undefined`, an import error, a typo or zero tests collected.
  - Then write the code.
  - Then run, and paste the real output.
- Mutation-check every new or changed test.
  - This slice's rows go in a new `testdata/mutations/readerskew.tsv`. Start it with this header:

    ```
    # Mutations for reader skew (M4 4.6): the joiner's group side, the members' read hook, keep-up's group timing and its outputs.
    # Columns (TAB-separated): file, old, new, package[, tags[, go test args]].
    # Rows tagged integration need the all-in-one lab and UNDERSTUDY_IT_BOOTSTRAP=localhost:9092. Run them 3 times.
    ```

  - The format is in the `scripts/mutate.sh` header. A unit row that needs go test args puts `unit` in the tags column, as `brokerloss.tsv` does: bash `read` collapses an empty column.
  - Run only your task's rows, from a scratch TSV under `$TMPDIR`: `bash scripts/mutate.sh <tsv>`. Every row must be KILLED, none BROKEN. Run timing-sensitive rows (every `integration` row, and the hook-clock unit row) 3 times.
  - `make check` runs `scripts/mutation-targets.py`. It fails when any row's `old` text doesn't occur exactly once in its file.
- Existing rows this slice must not break:
  - `joiner.go` has 30 rows (`noloss.tsv`, `replay.tsv`). The group's code lives in `groupjoin.go`, never in `joiner.go`, so it can't repeat their texts. `joiner.go` changes in two places only: the `g groupSide` field (with its init in `NewJoiner`), and one call line in `Acked`, `j.groupAcked(k, sentAt)`, between `k := recordKey{topic, partition, offset}` and `j.mu.Lock()`.
    - Nothing goes between `ReadTo` and `Acked`. `Acked`'s doc comment keeps starting `// Acked is called`: `noloss.tsv` row 13 spans that gap.
  - `group.go`: `kgo.WithHooks(throttleHook{g.st}),` stays its own line (`lag.tsv` row 83). The read hook is a separate option.
  - `report.go`: keep `"lag_growth_per_min", "lag_last", "consumer_throttled_ms")` and `num(lagGrowth), num(lagLast), num(consumerThrottled),` verbatim (`run-report.tsv` rows 69-70). Append the new header names and cells in separate statements.
  - `markdown.go`: the new cell's texts must not repeat `return "n/a (" + x.Why + ")"`, `case c.Members == 0:` or `case c.Members == 1:`.
  - `result.go`: `brokerloss.tsv` row 83 and `catchup.tsv` row 115 target `const ResultSchemaVersion = 8` with `-run TestResultSchemaVersionIs8`. In Task 3, change both rows' `old` to `const ResultSchemaVersion = 9` and their test to `TestResultSchemaVersionIs9`. Keep their `new` text.
  - Any other row `make check` reports: change your code so the row's target stays exactly once. Don't edit the row.
- No `sed`, `awk`, shell redirection or scripted edits to tracked files: use the editor. The Edit tool drops trailing whitespace, so TSV rows end in a package, tag or args column, never a tab.
- Scripts start with `set -euo pipefail`. Under pipefail, never `cmd | head` or `cmd | grep -q`: the early exit SIGPIPEs `cmd`. Capture the output first, then grep it.
- Gates:
  - **`make check`** runs vet, gofmt, mutation-targets and the unit tests, and prints the test count: read it. It must pass after every task. Darwin runs one more test than CI (`TestLoad1MatchesSysctl`).
  - **`make it-aio`** runs the live tests on the all-in-one lab: `UNDERSTUDY_IT_BOOTSTRAP=localhost:9092 UNDERSTUDY_IT_SASL_BOOTSTRAP=localhost:9095 UNDERSTUDY_IT_SASL_CA=$PWD/lab/aio/secrets/ca.pem UNDERSTUDY_IT_SASL_PASSWORD="$(/bin/cat lab/aio/secrets/sasl.password)"`. Never print that password.
  - Run the leak and quota checks clean before and after every live suite and every live mutation run:
    - **all-in-one lab:** `docker exec -e KAFKA_OPTS= -e EXTRA_ARGS= -e JMX_PORT= -e KAFKA_JMX_OPTS= broker kafka-configs --bootstrap-server localhost:9092 --describe --entity-type clients` prints nothing;
    - **3-broker lab:** `docker compose -f lab/compose.yaml exec -e KAFKA_OPTS= broker-1 kafka-configs --bootstrap-server broker-1:29092 --describe --entity-type clients` prints nothing;
    - **both labs:** no `understudy-it-*` topics and no `understudy-` groups are left.
    - An interrupted quota test leaves `consumer_byte_rate` on `understudy-consumer`: check for it and remove it.
- Labs:
  - Tasks 1-4 need no lab. Task 5 needs the all-in-one lab, which the controller has up.
  - The two labs use the same ports. Only the controller switches them (Task 6):
    - all-in-one: `docker compose -p understudy-aio stop` / `start`;
    - 3-broker: `docker compose -f lab/compose.yaml stop` / `start`.
- Rulings that bound every task:
  - **R3:** the group's code never reads or writes `sent`, `read`, `readTo`, the observer's `ackedTo`, `ledger` or `impossible`. The only exception is `StartGroupTiming`, which copies the observer's `ackedTo` under `j.mu`.
  - **Locks:** the group's lock (`j.g.mu`) and `j.mu` are never held together. `Acked` takes the group's lock, releases it, then takes `j.mu`.
  - **R2:** `judge`, `verdictLine`, `stepVerdict`, catch-up, broker-loss and the exit code never read `GroupE2E`.
  - **R1, S4:** the group is timed only inside `keepUp`'s steps. Catch-up, broker-loss and no-loss's drain are never timed.
- Outputs:
  - `run.json` schema goes to 9.
  - `steps.csv`: the 46 existing columns keep their names and positions, and the 8 new ones are appended.
  - `summary.csv`, `timeseries.csv` and the keep-up verdict line are unchanged.
- Symbols, used everywhere below:

  | Symbol | Value |
  |---|---|
  | cap | `maxGroupHeld = 1_000_000` pairs, `held` and `early` together (S5) |
  | tolerance | 0.5 ms on p50, p90, p95 and p99; group n within 1% of the observer's; 0 missed (R6). It gates only the live test and the lab checkers, never a run (S8). |
  | off `why` | `Understudy's consumer group is off (target.consumers.members: 0)` |
  | none-read `why` | `the group read none of the window's records` |
  | report cells | `n/a (group off)`, `n/a (read none of the window)`, then `; <N> missed` when N > 0, then ` (cap reached)` |

- Commit per task on branch `reader-skew`, with the repo's noreply identity.
  - Never push: the controller pushes.
  - Never commit `.serena/`, `.planning/` or `.DS_Store`.
  - Don't commit this plan file unless the controller says to.

## Review Focus

1. **A rebalance hands a partition to a member that re-reads from the last commit.** This also covers a group whose reset failed and is still reading an earlier step.
   - Expected: every read of an offset below the group's `ackedTo` is dropped. It never gives a second E2E and is never held.
   - Test: Task 1, `TestJoinerGroupDropsReadsBelowAckedTo`.
2. **Another writer's record on a `replayAs` topic is read by the group while timed.**
   - Expected: it waits in `early`, never matches and never counts as missed, and it is gone after the stop.
   - Test: Task 1, `TestJoinerGroupForeignReadIsNotMissed`.
3. **Several members, the observer and the acks run at once.**
   - Expected: each record is timed once per reader, each reader's sample count equals the acks, and `-race` is clean.
   - Test: Task 1, `TestJoinerGroupConcurrentReaders`, run under `go test -race`.
4. **The cap is reached by reads alone.** The group fetched ahead of a slow ack path.
   - Expected: `cap_reached` is true while `missed` may be 0. The report shows ` (cap reached)` with no missed count.
   - Tests: Task 1, `TestJoinerGroupCap`; Task 4, `TestMarkdownGroupE2ECell`.
5. **The group is on but fetched nothing in the window**, because it stalled or was rebalancing through it.
   - Expected: n is `0` (not empty), the percentiles are empty and `why` says so. `missed` is counted. The report reads `n/a (read none of the window); <N> missed`.
   - Tests: Task 3, `TestStepGroupE2E`; Task 4, `TestStepsCSVGroupE2ECells`.

---

### Task 1: The joiner's group side

**Files:**
- Create: `internal/replay/groupjoin.go`, `internal/replay/groupjoin_test.go`.
- Modify: `internal/replay/joiner.go`, only as Global Constraints allows.
- Rows go in `readerskew.tsv`.

**Interfaces:**
- Produces, in `groupjoin.go`:

  ```go
  const maxGroupHeld = 1_000_000

  // groupSide is the group's join (approach A): its own lock and maps, never the observer's.
  type groupSide struct {
  	timed      atomic.Bool // the lock-free fast path; under mu, nil maps also mean "not timed"
  	mu         sync.Mutex
  	limit      int                                        // maxGroupHeld; a test lowers it
  	record     func(readAt time.Time, e2e time.Duration) // the group's E2E store
  	held       map[recordKey]time.Time                   // acked while timed, not yet read by the group
  	early      map[recordKey]time.Time                   // read by the group while timed, not yet acked
  	ackedTo    map[partitionKey]int64                    // one past the highest offset acked; starts as the observer's
  	refusedAcks, refusedReads, impossible int
  }

  // GroupTiming is what one timed span of the group's reads left.
  type GroupTiming struct {
  	Missed     int64 // acked while timed and not matched by the stop: held sends left + acks refused at the cap
  	CapReached bool  // the cap refused an ack or a read
  	Impossible int64 // group reads timed before their send: a bug, never a latency
  }

  func (j *Joiner) SetGroupRecorder(record func(readAt time.Time, e2e time.Duration))
  func (j *Joiner) StartGroupTiming()
  func (j *Joiner) StopGroupTiming() GroupTiming
  func (j *Joiner) GroupRead(topic string, partition int32, offset int64, readAt time.Time)
  func (j *Joiner) groupAcked(k recordKey, sentAt time.Time) // called first in Acked
  ```

- `Joiner` gains `g groupSide`, and `NewJoiner` sets `g.limit = maxGroupHeld`. `go vet` (copylocks) must stay clean.
- Rules (the spec's "The matcher" section):
  - **`groupAcked`:** when not timed, return after the atomic load. Under `g.mu`, with the maps nil (a stop raced), return. Advance the group's `ackedTo`. If `early` has `k`, delete it and match. Otherwise, if `len(held)+len(early) < limit`, hold the send; else `refusedAcks++`.
  - **`GroupRead`:** when not timed, return after the atomic load, before any lock. Under `g.mu`, with the maps nil, return. A send in `held` matches: delete it and match. Otherwise an offset below the group's `ackedTo[p]` is dropped. Otherwise, under the cap, hold the read in `early`; else `refusedReads++`.
  - **Match:** `readAt.Before(sentAt)` counts `impossible`. Otherwise call `g.record(readAt, readAt.Sub(sentAt))`. Don't write `if d < 0 {` or `j.ledger.Matched++`: those are `joiner.go` rows' texts, and the group's match must not count for no-loss.
  - **`StartGroupTiming`:** take `ack := maps.Clone(j.ackedTo)` under `j.mu`, then release it. Under `g.mu`: fresh `held` and `early` maps, `ackedTo = ack`, then `timed.Store(true)`.
  - **`StopGroupTiming`:** under `g.mu`:
    - `timed.Store(false)`;
    - the result is `Missed = len(held) + refusedAcks`, `CapReached = refusedAcks+refusedReads > 0`, and `Impossible`;
    - then set `held`, `early` and `ackedTo` to nil (nil, not `clear`: a capped map keeps its 134 MB of buckets after `clear`), and zero the counts.
    - Stopping when not timed returns a zero `GroupTiming`.

- [ ] **Step 1: Failing tests** in `groupjoin_test.go`. Add a helper `newGroupJoiner(limit int) (j *Joiner, obs, grp *[]sample)`. It wraps `newTestJoiner`, calls `SetGroupRecorder` to capture the group's samples, and sets `j.g.limit = limit`; 0 keeps `maxGroupHeld`. Use `j0` and `Source{}` as `joiner_test.go` does.
  - `TestJoinerGroupMatchesInEitherOrder`, after `StartGroupTiming`:
    - Ack `t/0/10` at j0, observer read at +3 ms, group read at +4 ms.
    - Group read `t/1/10` at +9 ms, then ack it at +2 ms, then observer read at +5 ms.
    - Group samples: `{+4ms, 4ms}`, `{+9ms, 7ms}`. Observer samples: `{+3ms, 3ms}`, `{+5ms, 3ms}`.
    - `Ledger().Matched == 2`, and `Pending()` is `0, 0`. Stop gives `GroupTiming{}`.
  - `TestJoinerGroupLeavesTheObserverAlone` (R3). Run one script on twins: A is timed and gets group reads, B has no group.
    - The script acks offsets 0-5 of `t/0`. The observer reads 0, 1, 2 and 4, so 3 is lost (read past) and 5 is unread. The group reads all six.
    - Equal on A and B: the observer's samples, `Ledger()`, `ReadTo()`, `AckedTo()`, `Pending()` and `Impossible()`.
    - Then `Sweep(j0.Add(time.Hour), 0)` on both: equal ledgers, with Lost 1 and Unread 1.
  - `TestJoinerGroupUntimedHoldsNothing` (R4):
    - With no start, acks and group reads leave `j.g.held` and `j.g.early` nil, and the group recorder gets nothing.
    - The observer's pair is deleted on its read (`Pending()` `0, 0`).
    - After a start and a stop, the same holds: between steps nothing is held.
  - `TestJoinerGroupCap` (R4, S5, Review Focus 4), limit 3:
    - Ack offsets 0-4: held 3, and Stop would count refused 2.
    - Group reads 3 and 4 are dropped (below `ackedTo` 5), and `early` stays empty.
    - Group read 0 matches, leaving held 2. Ack 5 is held. Group read 5 matches.
    - Stop gives `Missed 4` (held 1 and 2, plus 2 refused) and `CapReached true`. After it, `held` and `early` are nil.
    - Second case, a fresh `newGroupJoiner(3)`, started, with acks in offset order:
      - group reads 10, 11 and 12 fill `early`;
      - ack 9 is refused;
      - group read 13 (at or above `ackedTo` 10) is refused;
      - acks 10-12 each match from `early`.
      - Stop: `Missed 1`, `CapReached true`.
    - Third case, a fresh joiner (Review Focus 4): group reads 10-12 fill `early`; group read 13 is refused and never acked (another writer's); acks 10-12 match. Stop: `Missed 0`, `CapReached true`.
  - `TestJoinerGroupDropsReadsBelowAckedTo` (Review Focus 1):
    - Before the start: acks 0-4 on `t/0`, all read by the observer. Start.
    - Group read 3 is dropped. Group read 5 (= `ackedTo`) is held in `early` and matched by ack 5.
    - Ack 6, group read 6 (matched), then group read 6 again: dropped, with exactly one sample for 6.
    - A partition never acked: group read `t/2/0` is held in `early`.
  - `TestJoinerGroupForeignReadIsNotMissed` (Review Focus 2):
    - Start. Group read `t/0/7` with no ack ever. Acks 8 and 9, group reads 8 and 9.
    - Stop: `Missed 0`; `early` is nil after it.
  - `TestJoinerGroupStopThenStart`, limit 2:
    - Step 1: ack 0 (held), group read 9 (`early`), then acks 1 and 2, both refused by the cap. Stop: `Missed 3` (held 0, plus 2 refused), `CapReached true`.
    - Step 2: start, then group read 0 is dropped (`ackedTo` copied as 3). Ack 9 is held, since `early` was emptied. Stop: `Missed 1`, `CapReached false`.
  - `TestJoinerGroupNegativeIsImpossible`: group read at j0, ack sent at j0+1 ms. No group sample; Stop gives `Impossible 1`.
  - `TestJoinerGroupConcurrentReaders` (Review Focus 3):
    - Start. One goroutine acks 20,000 offsets over 2 partitions, in order per partition, with `sentAt = j0`.
    - Four goroutines each group-read a quarter of the offsets, with `readAt = j0+1ms`. One goroutine has the observer read them all.
    - Wait, then Stop: `Missed 0`, and 20,000 samples on each reader.
    - Run it under `-race`.
- [ ] **Step 2: Run** `go test -count=1 -run 'TestJoinerGroup' ./internal/replay/`.
  - Expected: FAIL on assertions: the stubs hold and match nothing.
  - Tests that pin an absence pass against the stubs: `…UntimedHoldsNothing`, `…LeavesTheObserverAlone` and `…ForeignReadIsNotMissed`. Step 5's always-on and wrong-map rows prove them instead.
- [ ] **Step 3: Implement** per Interfaces.
- [ ] **Step 4: Run:**
  - `go test -count=1 -run 'TestJoinerGroup' ./internal/replay/`;
  - `go test -race -count=1 -run 'TestJoinerGroup|TestJoiner' ./internal/replay/`;
  - `go test -count=1 ./internal/replay/`;
  - `make check`, with the count.
  - Expected: PASS.
- [ ] **Step 5: Mutation rows** in `readerskew.tsv`, all KILLED:
  - `groupAcked`'s timed fast path made always true, and always false;
  - `GroupRead`'s timed fast path made always true, and always false;
  - `GroupRead` matching against `j.sent` instead of `j.g.held` (the observer's map);
  - the group's match calling `j.record` (the wrong reader);
  - the cap's `<` changed to `<=`, and the cap check removed;
  - the `ackedTo` drop removed, and its `<` changed to `<=`;
  - `StartGroupTiming` starting `ackedTo` empty instead of the clone;
  - `groupAcked`'s `ackedTo` advance removed;
  - `Missed` without `refusedAcks`;
  - `CapReached` without `refusedReads`;
  - `StopGroupTiming`'s nil-ing removed;
  - the impossible branch removed.

  Then re-run every unit row on `joiner.go` in `noloss.tsv` and `replay.tsv`, from a scratch TSV: all KILLED. The one `integration` row waits for Task 6.
- [ ] **Step 6: Commit** `Reader skew: the joiner holds each send for the group until its read, capped and emptied per step`.

### Task 2: The members' read hook

**Files:**
- Modify:
  - `internal/replay/group.go`, `internal/replay/group_test.go`;
  - `internal/replay/live_integration_test.go`: the three `StartGroup` calls pass `nil`;
  - `internal/run/session.go`.
- Rows go in `readerskew.tsv`.

**Interfaces:**
- Consumes: `Joiner.GroupRead` (Task 1).
- Produces:

  ```go
  // readHook gives the joiner each record a member's fetch buffered, timed as the observer times its reads.
  type readHook struct {
  	read func(topic string, partition int32, offset int64, at time.Time)
  }

  func (h readHook) OnFetchRecordBuffered(r *kgo.Record) {
  	at := time.Now() // first, as the observer's hook does
  	h.read(r.Topic, r.Partition, r.Offset, at)
  }

  var _ kgo.HookFetchRecordBuffered = readHook{}
  ```

  - The body is fixed: a mutation row targets `at := time.Now() // first`.
- `StartGroup` gains a last parameter, `read func(topic string, partition int32, offset int64, at time.Time)`, kept as `Group.onRead`.
  - Its doc comment says: when `read` isn't nil, every member gives it each record its fetch buffered, with the time it was buffered.
- In `join`, the option list moves to a local `opts` without other change. Then `if g.onRead != nil { opts = append(opts, kgo.WithHooks(readHook{g.onRead})) }`.
- `openSession` makes `s.obs` and `s.j` before the group starts. The observer's closure reads `s.j` when called, so the order between them is unchanged. Then it passes `s.j.GroupRead` to `StartGroup`.
  - The spec's "made first" option: a hook never sees a nil joiner.
  - Nothing else in `openSession` moves.

- [ ] **Step 1: Failing test** `TestReadHookTimesTheBufferedRecord` in `group_test.go`:
  - Capture the calls of `readHook{read: …}`.
  - Take `before := time.Now()`, call `OnFetchRecordBuffered(&kgo.Record{Topic: "t", Partition: 2, Offset: 41})`, then take `after := time.Now()`.
  - Expect one call with `t`, 2 and 41, and `!at.Before(before) && !at.After(after)`.
- [ ] **Step 2: Run** `go test -count=1 -run TestReadHookTimesTheBufferedRecord ./internal/replay/`. Expected: FAIL (the stub doesn't call `read`).
- [ ] **Step 3: Implement** per Interfaces.
- [ ] **Step 4: Run** `go test -count=1 ./internal/replay/ ./internal/run/`, then `make check`. Its vet runs with `-tags integration`, so it covers the changed live callers. Expected: PASS, with the count.
- [ ] **Step 5: Mutation rows** in `readerskew.tsv`, all KILLED:
  - `at := time.Now() // first` → `at := time.Now().Add(time.Millisecond) // first`, `./internal/replay/	unit	-run ^TestReadHookTimesTheBufferedRecord$`. This row is timing-sensitive: run it 3 times.
  - The live rows on the hook's wiring are Task 5's.
- [ ] **Step 6: Commit** `Reader skew: every group member times its buffered fetches into the joiner`.

### Task 3: Timing keep-up steps, and run.json

**Files:**
- Create: `internal/run/readerskew.go`, `internal/run/readerskew_test.go`.
- Modify:
  - `internal/run/keepup.go` (`Step`), `internal/run/keepup_test.go`;
  - `internal/run/replaymode.go` (`keepUp`);
  - `internal/run/session.go`;
  - `internal/run/result.go`, `internal/run/result_test.go`;
  - `testdata/mutations/brokerloss.tsv` and `catchup.tsv`: the schema rows, as Global Constraints says;
  - `testdata/mutations/readerskew.tsv`.

**Interfaces:**
- Consumes: `StartGroupTiming`, `StopGroupTiming`, `SetGroupRecorder` and `GroupTiming` (Task 1).
- Produces:

  ```go
  // GroupE2E is Understudy's own group's E2E in a keep-up step's window, beside the observer's
  // (Step.E2E), with the records acked during the step that it hadn't fetched by the step's end.
  // Reported, never judged.
  type GroupE2E struct {
  	Members    int         `json:"members"`
  	E2E        hdr.Latency `json:"e2e"`
  	Missed     int64       `json:"missed"`
  	CapReached bool        `json:"cap_reached"`
  	Impossible int64       `json:"impossible"`
  	Why        string      `json:"why"`
  }

  func stepGroupE2E(members int, secs []consume.Second, from, to time.Time, gt replay.GroupTiming) GroupE2E
  func groupProgress(g GroupE2E) string
  // groupSeconds is the group's E2E store's seconds (s.groupE2E.Seconds()), nil when the group is off.
  func (s *session) groupSeconds() []consume.Second
  ```

  - `cap_reached` is S3's flag, so the report can say "(cap reached)". The spec's JSON example predates S3.
  - `impossible` (controller's ruling, 2026-12-22): the group's reads timed before their send, copied from `gt.Impossible`, in run.json only (not steps.csv or the report). It should always be 0; if it isn't, there's a bug, and the count shows it.
- `Step` gains `GroupE2E GroupE2E \`json:"group_e2e"\``, after `ObservedGroups`, with no `omitempty`.
- `stepGroupE2E`:
  - `members == 0` gives `{Members: 0, Why: <off why>}`, whatever `secs` holds.
  - Otherwise `a, z := fullSeconds(from, to)` and `E2E = consume.Summarize(secs, a, z).E2E`, the observer's code, with `Missed`, `CapReached` and `Impossible` from `gt`. When `!E2E.OK`, `Why` is the none-read text; else `""`.
- `groupProgress` gives, exactly:
  - `, group E2E p99 7.50 ms` (built with `p99String`);
  - with Missed 3: `, group E2E p99 7.50 ms (3 missed)`;
  - off: `, group E2E p99 n/a`;
  - on, none read, Missed 12: `, group E2E p99 n/a (12 missed)`.
- `session` gains `groupE2E *consume.Observer`: the group's E2E store, nil when the group is off. In `openSession`, right after a successful `StartGroup`, set `s.groupE2E = consume.NewObserver()` and call `s.j.SetGroupRecorder(s.groupE2E.RecordE2E)`.
- `keepUp`:
  - After `st.WindowEnd = …` and the step's log line, and before `connects := s.rp.ReaderConnects()`: `if s.group != nil { s.j.StartGroupTiming() }`.
  - Right after the wait's `select`, before `if ctx.Err() != nil`: `gt := s.j.StopGroupTiming()`. A signal stops timing too.
  - After `e.analyzeStep(…)`: `st.GroupE2E = stepGroupE2E(*cfg.Target.Consumers.Members, gsecs, st.WindowStart, st.WindowEnd, gt)`, where `gsecs` is `s.groupSeconds()`.
  - The progress line's format gains one `%s` after the observer's `E2E p99 %s`, filled with `groupProgress(st.GroupE2E)`, before `reasonsString`.
  - `analyzeStep`'s signature is unchanged.
- `ResultSchemaVersion = 9`. The comment gains, exactly: `9: steps[].group_e2e (mirror mode: Understudy's own group's E2E in each keep-up step's window, beside the observer's, with missed: records acked during the step and not fetched by the group by the step's end; reported, never judged).`

- [ ] **Step 1: Failing tests.**
  - `TestStepGroupE2E` (`readerskew_test.go`). Build the seconds with a real `consume.NewObserver()`: `RecordE2E`, then `Seconds()`. The window is 12:00:00.5Z to 12:00:20.5Z, so its whole seconds are [12:00:01, 12:00:20).
    - Reads: at 12:00:00.7 with 100 ms, 12:00:01.2 with 5 ms, 12:00:10 with 6 ms, 12:00:19.9 with 7 ms, and 12:00:20.1 with 100 ms.
    - On, members 1: N 3 and `Max < 8` ms (the 100 ms reads are outside), `Why ""`. With `gt{Missed: 3, CapReached: true}` both are copied.
    - Off (members 0, same seconds): Members 0, `!E2E.OK`, and `Why` is the off text.
    - On, with only the two outside reads: N 0, `!OK`, the none-read `Why`, and `Missed 12` copied (Review Focus 5).
  - `TestGroupProgress`: the four exact strings above.
  - `TestGroupSecondsAreTheGroupsStore` (controller's ruling: kills the "observer's seconds fed to the group" mutant at unit level, without S2):
    - A `session` whose `obs` has recorded one 5 ms E2E and whose `groupE2E` has recorded one 9 ms E2E, in the same second: `consume.Summarize(s.groupSeconds(), …)` gives max 9 ms, not 5 ms.
    - A `session` with `groupE2E` nil: `groupSeconds()` is nil.
  - `TestGroupE2EJSONNames`:
    - Marshal a `Step` with `GroupE2E{Members: 1, E2E: hdr.Latency{OK: true, N: 2}, Missed: 3, CapReached: true, Impossible: 1, Why: "x"}`.
    - `group_e2e` has exactly `members`, `e2e`, `missed`, `cap_reached`, `impossible` and `why`. `e2e` has `ok`, `n`, `min_ms`, `p50_ms`, `p90_ms`, `p95_ms`, `p99_ms`, `p999_ms` and `max_ms`.
    - A zero `GroupE2E` still writes `group_e2e`.
  - `TestGroupIsTimedOnlyInKeepUpSteps` (R1, S4):
    - Parse the package's non-test `.go` files with `go/parser`.
    - Find every call whose selector is `StartGroupTiming` or `StopGroupTiming`, with its enclosing `FuncDecl`.
    - Each must occur exactly once, in `keepUp`.
    - Now: 0 calls, so it fails on the count.
    - My call: a catch-up or broker-loss read is never in a keep-up window, so no output shows a mistimed group. This test is what kills those rows.
  - `TestJudgeIgnoresGroupE2E` (R2, `keepup_test.go`):
    - Take `healthy(1)`, and `healthy(2)` with `E2E.E2E.P99` set to 900. Judge both with `p99Ms` 100: one passes, one fails.
    - For each, set `GroupE2E{Members: 3, E2E: {OK, N 1, every percentile 9000}, Missed: 1_000_000, CapReached: true}` and compare with a zero `GroupE2E`.
    - `judge(…)` must be `reflect.DeepEqual`, and so must `verdictLine` over both slices.
  - `TestResultSchemaVersionIs9`: rename from `…Is8`, wanting 9 (group_e2e).
- [ ] **Step 2: Run** `go test -count=1 -run 'TestStepGroupE2E|TestGroupProgress|TestGroupE2EJSONNames|TestGroupIsTimedOnlyInKeepUpSteps|TestJudgeIgnoresGroupE2E|TestResultSchemaVersionIs9' ./internal/run/`.
  - Expected: FAIL on assertions.
  - Two tests can pass against the stubs, and Step 5's rows prove them instead: `TestJudgeIgnoresGroupE2E` (R2 already holds), and `TestGroupE2EJSONNames` if the stub type already carries its tags.
- [ ] **Step 3: Implement** per Interfaces, and update the two schema rows.
- [ ] **Step 4: Run** `go test -count=1 ./internal/run/`, then `make check`. Expected: PASS, with the count.
- [ ] **Step 5: Mutation rows** in `readerskew.tsv`, all KILLED:
  - `stepGroupE2E`'s off condition;
  - its window: summarize from `a-1` to `z+1`;
  - the none-read `Why` condition;
  - the `Missed` copy, the `CapReached` copy and the `Impossible` copy;
  - `groupSeconds`'s `s.groupE2E.Seconds()` → `s.obs.Seconds()` (killed by `TestGroupSecondsAreTheGroupsStore`), and its nil guard removed;
  - `groupProgress`'s `> 0` changed to `>= 0`;
  - `const ResultSchemaVersion = 9` → `= 8`;
  - the `group_e2e` and `cap_reached` JSON names;
  - a read of `s.GroupE2E` inserted into `judge`, adding an unknown reason when `Missed > 0`, at a unique anchor line;
  - a read inserted into `verdictLine`;
  - `keepUp`'s `StartGroupTiming` call → a comment, and its `StopGroupTiming` call → `gt := replay.GroupTiming{}`;
  - `s.j.StartGroupTiming()` inserted at the start of `catchUp`, and again at the start of `brokerLoss` (both killed by `TestGroupIsTimedOnlyInKeepUpSteps`).

  The live rows on `keepUp`'s use of the result are Task 5's.
- [ ] **Step 6: Commit** `Reader skew: keep-up times the group in each step; run.json schema 9 adds steps[].group_e2e`.

### Task 4: steps.csv and report.md

**Files:** `internal/report/report.go`, `internal/report/markdown.go`, `internal/report/report_test.go`; rows go in `readerskew.tsv`.

**Interfaces:**
- Consumes: `run.GroupE2E` and `Step.GroupE2E` (Task 3).
- `steps.csv` appends, after `consumer_throttled_ms`, `group_e2e_n`, then `distributionHead("group_e2e")`, then `group_missed`.
  - Cells come from `func groupE2ECells(g run.GroupE2E) []string`.
  - With `Members == 0`, all eight cells are empty.
  - Otherwise: N as an integer (`0` when nothing was read), `distributionRow(g.E2E)` (empty when not OK), and Missed as an integer.
- report.md adds the column `Group E2E p50 / p90 / p99 / max` right after `E2E p50 / p90 / p99 / max`, in the header, the separator and every row.
  - Cells come from `func groupE2ECell(g run.GroupE2E) string`:
    - `n/a (group off)` when `Members == 0`;
    - else `n/a (read none of the window)` when `!E2E.OK`;
    - else `dist(g.E2E, 2)`;
    - then `; <Missed> missed` (`%d`) when Missed > 0;
    - then ` (cap reached)` when `CapReached`.
- After the keep-up table, when any step has `GroupE2E.Members > 0`, a blank line and then this note, exactly:

  `Group E2E is Understudy's own consumer group's end-to-end latency, timed as the observer's is: each member takes a record's read time when its fetch is buffered, against the same send times, on the same clock, over the same window. With one member the group fetches as the observer does, so the two should agree; with more, each member has its own fetch per broker. Missed counts records acked during the step that the group had not fetched by the step's end. Cap reached: 1,000,000 records were already waiting for the group, so later ones weren't timed and count as missed. Reported, never judged.`

- The consumer-group header line (`markdown.go:63-73`) is unchanged.

- [ ] **Step 1: Failing tests** (`report_test.go`).
  - `TestStepsCSVKeepsItsColumns`:
    - `rows[0][:46]` equals a literal list of the 46 names in main's order, `step` … `consumer_throttled_ms`. Copy it from `git show main:internal/report/report.go`; don't build it with `distributionHead`, so a reorder in the code is caught.
    - `rows[0][46:]` is exactly `group_e2e_n, group_e2e_p50_ms, group_e2e_p90_ms, group_e2e_p95_ms, group_e2e_p99_ms, group_e2e_p999_ms, group_e2e_max_ms, group_missed`.
  - `TestStepsCSVLagColumns` (changed): pin the three lag columns by index from the start, `head[43:46]`, and the cells at `[43:46]`.
  - `TestStepsCSVGroupE2ECells`. Each row must be as wide as the header.
    - On, with `{OK, N 3990, P50 5.1, P90 6.2, P95 6.9, P99 7.6, P999 10.2, Max 12.4}` and Missed 3: `3990,5.1,6.2,6.9,7.6,10.2,12.4,3`.
    - On, nothing read, Missed 12: `0,,,,,,,12`.
    - Off: seven commas, every cell empty.
  - `TestMarkdownGroupE2ECell`, through `Markdown`:
    - the header contains `| E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) |`;
    - cells `5.10 / 6.20 / 7.60 / 12.40 ms; 3 missed`, `5.10 / 6.20 / 7.60 / 12.40 ms`, `5.10 / 6.20 / 7.60 / 12.40 ms (cap reached)`, `n/a (read none of the window); 12 missed (cap reached)` and `n/a (group off)`;
    - the note is present when a step is on, and absent when every step is off.
  - `TestKeepUpOutputs` (changed): its header string gains the column. Both row strings gain `n/a (group off) | ` after the E2E cell: `keepUpSample`'s steps have the group off.
- [ ] **Step 2: Run** `go test -count=1 -run 'TestStepsCSV|TestMarkdownGroupE2ECell|TestKeepUpOutputs' ./internal/report/`. Expected: FAIL on the missing columns.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `go test -count=1 ./internal/report/`, then `make check`. Expected: PASS, with the count.
- [ ] **Step 5: Mutation rows** in `readerskew.tsv`, all KILLED:
  - `groupE2ECells`' off condition;
  - the N cell → `""`;
  - the distribution → `distributionRow(consume.Latency{})`;
  - the missed cell;
  - each new header name;
  - `groupE2ECell`'s off branch, none-read branch, missed condition and cap suffix;
  - the note's guard.

  Then re-run, from a scratch TSV, the existing rows on `report.go` and `markdown.go` in `keepup.tsv` and `run-report.tsv`: all KILLED. `run-report.tsv` rows 69-70 must now be killed by the changed `TestStepsCSVLagColumns`.
- [ ] **Step 6: Commit** `Reader skew: steps.csv group_e2e_* and group_missed; report.md Group E2E column and note`.

### Task 5: The live known answer

**Files:**
- Create: `internal/run/readerskew_integration_test.go` (`//go:build integration`).
- Modify: `internal/run/lag_integration_test.go`, the logging in `TestLiveConsumerQuotaFailsKeepUpOnLag` only.
- Rows go in `readerskew.tsv`.

**Interfaces:**
- Consumes: `lagMirrorWith`, `mirrorSetup`, `seedWindow`, `noNTPQuery`, `deleteGroupAfter` and `groupState` (existing test helpers), plus `Step.GroupE2E` (Task 3).
- `const groupE2ETolerance = 0.5 // ms (R6). A same-code failure widens it only with that run's numbers written here.`

- [ ] **Step 1: The test** `TestLiveGroupE2EAgreesWithTheObserverAtOneMember`.
  - Setup: `lagMirrorWith(t, mirrorSetup{name: "it-reader-skew", members: 1, seed: seedWindow, multiples: "[1, 2]"})`. That is refine 0, catch-up off and no-loss off: the live tests' seed of 200 records/s of 1,000 B, 3 partitions, compression none.
  - Run: a 5 min context, and `Execute` with `Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}`. Then `deleteGroupAfter`.
  - Assert:
    - status `complete`, with two steps, 1x and 2x;
    - per step, written so a NaN fails (`!(math.Abs(d) <= tol)`):
      - `GroupE2E.Members == 1` and `GroupE2E.E2E.OK`;
      - p50, p90, p95 and p99 each within `groupE2ETolerance` of the observer's;
      - `|group N − observer N| <= 0.01 × observer N`;
      - `Missed == 0` and `!CapReached`;
    - the output contains `, group E2E p99 ` twice;
    - the group is `Dead` afterwards.
  - Log per step: both distributions (n, p50, p90, p95, p99, max), the four differences in ms to 3 decimals, and missed. A near miss must show.
  - In `TestLiveConsumerQuotaFailsKeepUpOnLag`, the per-step `t.Logf` adds:
    - the group's n, p50, p99, max, missed and cap;
    - the observer's p50, p99 and max;
    - the differences.

    Add no assertion: that is S2's, in Task 6.
- [ ] **Step 2: Prove the test can fail.** Leak and quota checks first. Then run Step 5's first row (the +1 ms hook clock) alone, from a scratch TSV.
  - Expected: KILLED, failing on the tolerance with each step's p50-p99 about 0.95 ms off. The design measured 0.888-1.008 ms. Paste the failure lines.
- [ ] **Step 3: Run it 3 times on the real code:** `UNDERSTUDY_IT_BOOTSTRAP=localhost:9092 go test -tags integration -count=3 -run '^TestLiveGroupE2EAgreesWithTheObserverAtOneMember$' -v ./internal/run/`.
  - Expected: PASS 3 of 3. Paste every step's differences.
  - A same-code miss widens the tolerance only with that run's numbers written beside the constant. Stop and report it: don't widen silently.
- [ ] **Step 4: Run** `make it-aio`, with the leak and quota checks before and after. Expected: PASS, one more test than before (the count), and `TestLiveKeepUpBracketsABrokerQuota` among them.
- [ ] **Step 5: Mutation rows** in `readerskew.tsv`, each `integration` with `-run ^TestLiveGroupE2EAgreesWithTheObserverAtOneMember$`, each run 3 times, all KILLED:
  - `at := time.Now() // first` → `at := time.Now().Add(time.Millisecond) // first`, the spec's known-bad;
  - `join`'s `opts = append(opts, kgo.WithHooks(readHook{g.onRead}))` → `// no read hook`;
  - `openSession` passing `nil` instead of `s.j.GroupRead`;
  - `SetGroupRecorder`'s call → a comment;
  - `keepUp`'s `st.GroupE2E = stepGroupE2E(` line → a comment;
  - the members argument → `0`.

  Leak and quota checks after.
- [ ] **Step 6: Commit** `Reader skew: live known answer, a one-member group agrees with the observer within 0.5 ms`.

### Task 6 (controller): Gates, the lab known answers, the A/B, docs

Evidence goes in `/Volumes/Sidecar/understudy-sdd/s46/` (`gates/`, `aio/`, `lab3/`). Before every measurement:
- check the top CPU (stray CRC ssh tunnels);
- run `docker events --since 10m`, or `docker ps -a` if it hangs: no other project's containers;
- wait on a PID, never on `pgrep -f`.

- [ ] **Step 1: `make check`** on the committed tree. Paste the count.
- [ ] **Step 2: All-in-one lab gates.** Leak and quota checks before, then:
  1. `make it-aio`, with its count. `TestLiveKeepUpBracketsABrokerQuota` must still bracket.
  2. The new live test with `-count=3`. Paste each step's differences.
  3. **S2, measure then assert.** Run `TestLiveConsumerQuotaFailsKeepUpOnLag` with `-count=3` as Task 5 left it (logging only).
     - Tabulate the 1x step's group − observer p50, p99 and max, and missed, for each run.
     - Assert only what cleared its bound in all 3. The latency check is the first that cleared of: p50 more than 0.5 ms above the observer's, else p99, else max. Assert `GroupE2E.Missed > 0` only if it was above 0 in all 3. If nothing cleared, add no assertion and say so in the report.
     - With an assertion added: `make check`, one run of the test, and these rows in `readerskew.tsv` with `-run ^TestLiveConsumerQuotaFailsKeepUpOnLag$`, each run 3 times:
       - for a latency assertion, the group's hook clock `+1 ms` row again, with this test's `-run` (a second kill path for skew);
       - for a missed assertion, `groupAcked`'s hold → a comment.
     - The "observer's seconds fed to the group" mutant is Task 3's unit row (`groupSeconds`), so nothing here depends on S2's outcome.
     - Commit `Reader skew: a quota-held group's E2E disagrees with the observer's (S2, measured 3 of 3)`.
  4. Leak and quota checks after.
- [ ] **Step 3: Mutation rows on the all-in-one lab.**
  - `readerskew.tsv`, whole, once.
  - Its timing-sensitive rows (every `integration` row, and the hook-clock unit row) twice more, for 3 runs in all.
  - Every row this branch added or changed outside `readerskew.tsv`, plus every row whose target file this branch changed. Generate the list with a script like `s45/aio/changed_rows.py`, excluding lab3 rows. That covers the 30 `joiner.go` rows, and the rows on `group.go`, `session.go`, `replaymode.go`, `keepup.go`, `result.go`, `report.go` and `markdown.go`.
  - All KILLED, none BROKEN. Leak and quota checks after.
  - A long mutation run leans the next ladder slow, so let the laptop sit 5 minutes before Step 4.
- [ ] **Step 4: Keep-up regression A/B, and S1's lab known answer.**
  1. **Run the ladders back to back.** On `lab/m2-keepup.yaml`, run A (main, from a clean worktree) and then at once B (this branch), as `s45/aio/ab.sh` did. Before each: the leak check, and abort if catch-up isn't off or `brokerLoss` is named in either tree's yaml.
  2. **Compare** with `python3 -I ladder_cmp.py B A`, a copy of `s45/ladder_cmp.py`.
     - It must exit 0: statuses and reader connections equal.
     - Slower cells must be in the same-code band, 10-16 of 32.
     - Above 16: one A/B rerun. Still above: a written diagnosis, and the slice stops for Jeremy.
  3. **Write the S1 checker,** `s46/group_check.py STEPS_DIR`, `python3 -I`, scratch and not tracked.
     - It reads `steps.csv` with `csv.DictReader`, by column name.
     - Exit 2 when the file, a needed column (`multiple`, `e2e_n`, `e2e_p{50,90,95,99}_ms`, `group_e2e_n`, `group_e2e_p{50,90,95,99}_ms`, `group_missed`) or every row is missing.
     - Per step, it prints every difference, and FAIL lines that name the step and the cell when:
       - a group or observer p50, p90, p95 or p99 cell is empty, or the two are more than 0.5 ms apart;
       - `e2e_n` is 0, or `|group_e2e_n − e2e_n| > 0.01 × e2e_n`;
       - `group_missed` is not `0`.
     - Exit 1 on any FAIL, else 0.
  4. **Prove the checker** before reading B. Build doctored copies of B's folder with Python, never sed:
     - **identical**: every `group_*` cell set to the observer's, `group_missed` 0: exit 0;
     - identical with one `group_e2e_p90_ms` +0.6: exit 1, naming it;
     - identical with that cell +0.49: exit 0;
     - identical with one `group_missed` of 1: exit 1;
     - identical with one `group_e2e_n` at 1.02 × `e2e_n`: exit 1;
     - A's folder (main has no group columns): exit 2.
  5. **Run the checker on B.** It must pass: this is S1's gate. A miss gets one rerun; still missing after it, a written diagnosis, and the slice stops for Jeremy.
- [ ] **Step 5: The 3-broker lab: members 1 vs 3 (S6).**
  1. **Switch labs:** `docker compose -p understudy-aio stop`, then `docker compose -f lab/compose.yaml start`. Run `docker events`, then the lab3 leak and quota checks.
  2. **Rows on lab3.**
     - The lab3 rows on changed files: `brokerloss.tsv`'s three `TestLab3…` rows on `replaymode.go`, 3 times each, with `UNDERSTUDY_IT_LAB3=1 UNDERSTUDY_IT_BOOTSTRAP=localhost:9092,localhost:9093,localhost:9094`. All KILLED.
     - Then `make it-lab3`. This is the planner's addition: every lab3 test runs a keep-up step with a one-member group, which is now timed. Drop it if not wanted.
  3. **Build and seed.** `make build`, then `bash lab/seed-brokerloss.sh` (RF 3, 3 partitions), and export its `UNDERSTUDY_WINDOW_FROM/TO` line.
  4. **Write two scratch configs** in `s46/lab3/`, copies of `lab/m4-brokerloss.yaml` that differ only in `target.consumers.members`, 1 and 3, and in `name`. Both have:
     - `catchUp.enabled: false`, and no `brokerLoss` block;
     - `keepUp: {multiples: [1, 2, 3, 5], warmupMinutes: 1, stepMinutes: 5, refineSteps: 0}` (the planner's choice, so both have the same steps; about 25 min each, matching S6's hour);
     - no-loss on.

     `./bin/understudy validate -c` each.
  5. **Run** members 1, then at once members 3, natively (PF29, not `observe.sh`): `nohup caffeinate -is ./bin/understudy run -c <cfg> > <log> 2>&1 &`. Wait on the PID.
  6. **Gate and record.**
     - S1's checker on the members-1 folder must pass: it is the second lab known answer, with the same miss rule.
     - Tabulate both ladders per step: the observer's and the group's p50, p90, p99 and max, the differences, n and missed. Never gated.
  7. **Clean up.** Delete the seed topics, run the lab3 leak and quota checks, then `docker compose -f lab/compose.yaml stop` and `docker compose -p understudy-aio start`. That leaves the labs as found.
- [ ] **Step 6: Docs.** `make check` after these, then commit `Docs: reader skew (group E2E beside the observer's)`.
  - **README:**
    - The `steps.csv` row of the outputs table (line 119) names `group_e2e_n`, `group_e2e_p50_ms` … `group_e2e_max_ms` and `group_missed`.
    - The own-group bullet (line 173) gains: each keep-up step reports the group's E2E beside the observer's (`run.json` `steps[].group_e2e`, those `steps.csv` columns, the report's Group E2E column). It is timed the same way, at the fetch, and never judged. `missed` counts records acked during the step and not fetched by its end.
    - Add the lab's members-1 result (B's ladder: the largest difference per percentile) and the 3-broker members 1 vs 3 result, both from Steps 4-5.
  - **`examples/understudy.yaml`:** the `members:` comment adds `; each keep-up step also reports the group's E2E beside the observer's`.
  - **`docs/comparison.md`:** the consumer-lag row (line 15) gains one sentence: each keep-up step also reports that group's end-to-end latency beside the observer's, never judged.
- [ ] **Step 7: Close out.**
  - Add S9 (the observer's own unswept maps with no-loss on) to the roadmap ledger, `.superpowers/sdd/roadmap/progress.md`, as a follow-up.
  - Update HANDOFF.md. The PR body carries:
    - the A/B and checker results;
    - both lab3 ladders;
    - S2's table and what was asserted;
    - the gate counts.
