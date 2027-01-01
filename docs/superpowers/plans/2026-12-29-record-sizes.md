# Record sizes that differ: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** keep-up judges a step's bytes by the same 99% as its records, a record that Understudy can't send is counted apart and never blamed on the cluster, the report shows the sizes, and `init` says that its peak is the peak by number of records.

**Architecture:** `internal/replay` keeps, beside today's counts for each second, the bytes of the same records by how far they got, and how far behind its schedule each partition's sender is. `judge` in `internal/run` gets three rules after those on what was sent and acknowledged. `run.json` goes to schema 14. The report reads the new fields and formats them once, for both files.

**Tech Stack:** Go 1.26, franz-go 1.22.3. Nothing new in `go.mod`.

**Spec:** `docs/superpowers/specs/2026-12-29-record-sizes-design.md`. Read it whole: D1 to D9 are decided. D7's texts, D9's docs and the ADR aren't repeated here: "D7" means "word for word as there".

| Slice | Branch, a pull request each | Tasks | Merged when |
|---|---|---|---|
| A. Too large to send | `sizes-too-large` | 1 to 3 | the HTML report is in main |
| B. Judge the bytes | `sizes-judge-bytes` | 4 to 9 | A is in main, **the maintainer has accepted the numbers, and task 9's live runs passed** |
| C. Show it on the page | `sizes-page` | 10 | B is in main |
| D. `init`'s words and warning | `sizes-init`, or in A's | 11, 12 | at any time |

## Global Constraints

- **Promised to the maintainer:** a run with one record size keeps its verdict and its reasons. Two exceptions: when every record is too large to send, the false "fail" becomes "inconclusive"; and when all records are of a size 1 to 3 bytes over what fits (or, with a `batchBytes` over 33,554,432, up to 78 bytes over that), they were judged and are inconclusive now: see the spec's Known limits. If a rule could fail a healthy cluster, the numbers are shown before the merge.
- Go 1.26, `CGO_ENABLED=0`. `go.mod` and `go.sum` don't change. No new setting, no change to the test hash, no new column in a CSV.
- Today's rules in `judge` keep their limits, their order and their words, but for one ending (Task 6, step 6).
- **Older folders keep their bytes:** nothing under `internal/report/testdata/schema-11` or `schema-12` changes.
- Tracked files are changed with the Edit and Write tools only, never `sed`, `awk` or shell redirection. **Golden files are the one exception:** with `UNDERSTUDY_GOLDEN_OUT=<folder outside the repo>` a golden test writes its files there. Copy them in by name and read the diff.
- **Test first:** a new test fails on its assertion before the code exists. A failure to compile, or zero tests collected, doesn't count: write the signature with a zero return first.
- **Every new or changed test has a mutation row that kills it,** in the new `testdata/mutations/sizes.tsv` (D: `init.tsv`). Format: the header of `scripts/mutate.sh`; six columns, TAB-separated: file, old, new, package, `unit` or `integration`, `-run ^TestX$`; `old` occurs exactly once in its file. Expected: `mutants: N run, N killed, 0 survived, 0 broken`. Read each log: the named test failed on its assertion. A row whose target you change is repointed and run again, never dropped.
- `make check` exits 0 at the end of every task, with `failed=0` in its `tests:` line. Where the page changes, `make html-smoke` too.
- **New live tests of the replay** run on the 3-broker lab, are named `TestLab3*`, and skip without `UNDERSTUDY_IT_LAB3`, like the others there. `internal/run`'s all-in-one suite uses most of its time limit. Their topics start with `understudy-it-`, have RF 3 (the lab's `min.insync.replicas` is 2), and are deleted in a cleanup. At most 1 MB/s when records are large, always at 1x. The controller runs them; the builder makes sure that they compile (`make vet`).
- Fixtures and docs hold no name of a real host, cluster or user.
- One commit per task, named paths only, never `.planning/`, `.serena/` or `.DS_Store`. Implementers never push. Commits end with exactly:

  ```
  Co-Authored-By: Claude <model> <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01Lec53JXVnaJS53T1aGa8vS
  ```

- Line numbers are from `c01eea4`. The controller hands tasks 1, 2 and 4 to 6 a prototype, `rules-corrected.patch`, that applies there, and task 9 the live prototype's two files. It is `rules-with-gate.patch` with the corrections of the last check in it: `room`, `Count.LeftOut` and `hdr.LargestMissing`. They show the places, and most of the tests can be taken from them. **The spec and this plan win:** the prototype has fields and texts that the spec dropped.

## Review Focus

1. **The user sets `batchBytes` to exactly the number that the reason names:** the record is sent, and isn't named again with a higher number (Task 1, `TestSendLeavesOutARecordThatIsTooLarge`).
2. **Ctrl-C in the second step, with records too large in the first:** the count, the note and the page's line are there all the same (Task 2, `TestTooLargeOfAStoppedRun`).
3. **A window of tombstones and empty values:** 0 bytes in all. No division by zero, no `NaN`, today's verdict, and the table reads `0.00%` (Task 4, `TestVolumeMissing`; Task 7, `TestSizesTable`).
4. **`thresholds.p99Ms` longer than the step:** no second is settled when the step is judged. The rules are silent, and the table reads `n/a` and not `0.00%` (Task 4, `TestVolumeLeavesUnsettledSecondsOut`; Task 7, `TestSizesTable`).
5. **A step in which a huge record arrived and hundreds of smaller ones didn't:** it fails, and the table shows their share (Task 4, `TestVolumeLeavesOutTheLargestMissingRecord`; Task 6, `TestJudgeByBytes`).
6. **A source that is late all along, at a high rate:** `Produce` never waits, so rule 3 is silent, however many calls add up (Task 5, `TestBehindLeavesTheCallsOfALateSourceOut`).
7. **`init`, with a partition that has one record in the window, or a topic that has none:** `init` reads that one record today, and it counts in the window's mean. Of a topic without one nothing is read, and nothing is missing (Task 12, `TestTheWindowsMeanSize`).

## Where this plan differs from the spec

Each is the smallest change found. The builder follows this list.

| | The spec | This plan |
|---|---|---|
| P1 | D7 has the text over 33,554,432 for one record only | For more: `3 records were too large to send, so this isn't your whole traffic: the largest needs a batch of 40000078 bytes, and Understudy sends at most 33554432` |
| P2 | D7: counts in reasons have separators; the bracket of no-loss isn't named | No separators there, like the counts beside it |
| P3 | D3: the new rules come after today's | They stand after the rules on what was sent and acknowledged, and before the check of the consumer's lag. Lag that grew beside another failure is a fail today, and that holds for a failure by bytes too. The model behind the numbers judged in this order |
| P4 | D7's rule 1, inconclusive: "900 of 100,000 records … 890 of them" | The first count and the share are of all that rule 1 looks at, `sent` less `in_time`, as when it fails. The second count is of those acknowledged and never read. The first form named only these, and hid the late ones that take a step over the limit |
| P5 | D4: the table shows the bytes less one record; D7's reasons say "with 82.0% of the bytes" | A reason names a number of records and what those hold, so nothing is left out of its share. It can be a little higher than the table's |
| P6 | D4: a step in which nothing was sent reads `n/a` | "Behind at the end" keeps its value: a sender that is stuck is why nothing was sent |
| P7 | Tests: `seedtest` "writes windows" | It returns the records and the test produces them, so that unit tests can use it too |
| P8 | Live: "a source slowed" | A `consumer_byte_rate` quota on the reader's client ID, with the small and the large topic led by different brokers |
| P9 | Live: six runs | Seven: "never acknowledged" runs at 0.5% and at 1.5% large records |
| P10 | D6: one DescribeLogDirs request to each broker | After a search `init` asks for the sizes of all chosen topics at once, instead of only those with `retention.bytes`. A broker that doesn't answer now costs any search up to 30 s. A typed start asks as today |
| P11 | D6: the window's mean comes from the first records of each partition | From the whole batches that held them. A partition with one record in the window is read today too, and it counts |

---

## Slice A: too large to send

### Task 1: Count a record that is too large

**Files:**
- Modify: `internal/replay/producer.go` (`Producer`, `NewProducer`, `Send` at `:138`, `SendSecond`, `SendWindow`, `Window`)
- Create: `internal/replay/volume.go`; `testdata/mutations/sizes.tsv`
- Test: create `internal/replay/volume_test.go`, `internal/replay/batchsize_lab3_integration_test.go`; modify `shadow_test.go:270` (its `Producer` needs `batchBytes: 1 << 20`)

**Interfaces:**
- Consumes: nothing.
- Produces, in package `replay`:

```go
// MaxBufferedBytes is the producer's whole buffer, and so the most that one batch can have.
const MaxBufferedBytes = maxBufferedBytes // exported as MaxBufferedRecords is

// TooLarge is the records that don't fit: how many, and the batchBytes that the largest needs.
type TooLarge struct {
	Records int64 `json:"records"`
	Needs   int64 `json:"needs_batch_bytes"`
}

func (s *Stats) TooLarge() TooLarge // the whole run's

// AddTooLarge takes a record due at due out of that second's Scheduled and into its TooLarge.
// Exported, so that the tests of internal/run can fill a Stats.
func (s *Stats) AddTooLarge(due time.Time, needs int64)

// SendWindow gets TooLarge TooLarge: the records due in the window.

func batchSize(rec *kgo.Record) int64 // of a batch that holds rec alone, uncompressed
```

  `Producer` gets `batchBytes int64`: the smaller of `target.producer.batchBytes` and `MaxBufferedBytes`.

- [ ] **Step 1: `TestSendLeavesOutARecordThatIsTooLarge`.** Its size: a value of 3,000 bytes without key and headers needs 3,074; one of 140,000 needs 140,076. With `batchBytes` 3,073 the first isn't handed to the producer; with 3,074 it is. After `scheduled(due)` and `Send` at 3,073: `Scheduled`, `Sent` and `Bytes` are 0 and `TooLarge` is `{1, 3074}`, in the second of `due` and in no other. Two records of different size: the larger `Needs`. A value of 10 bytes with a header of 4,000: too large as well. Three copies through `sendCopiesAt`, after `addScheduled(due, 3)`: `Scheduled` 0, `TooLarge.Records` 3. `Stats.TooLarge()` adds up seconds that no window holds.
- [ ] **Step 2:** run it: `go test -count=1 -run '^TestSendLeavesOutARecordThatIsTooLarge$' ./internal/replay/`. Expected: FAIL on the size and the counts.
- [ ] **Step 3: implement.** The size is 61 + 4, then the record's own length as a varint, then: 3 bytes for attributes and the two deltas, key and value each with a varint of its length, a varint for the number of headers, and each header's key and value with theirs (`kbin.VarintLen`). `Send` checks before anything else.
- [ ] **Step 4: `TestLab3BatchSizeIsFranzGosLimit`:** `batchSize` against franz-go's own `MESSAGE_TOO_LARGE`, with `producerOpts` and a `BatchBytes` of 4,096. Every value size from 3,700 to 4,200, with a key, without and with two headers (one with a key of 70 and a value of 130 bytes), after others on one client; every seventh size as a client's first record. None that franz-go refuses has a `batchSize` of 4,096 or less, and none that it takes has one over 4,099. The test fails when it saw no refusal, or nothing taken.
- [ ] **Step 5: mutation rows,** each KILLED: `b.Scheduled--` dropped; `needs` instead of the larger one; the check at twice the limit; 4 bytes less for the batch; the headers left out.
- [ ] **Step 6:** `make check` exits 0. Commit: `replay: count a record that doesn't fit batchBytes, and don't send it`

### Task 2: The verdict, the run's count, schema 14

**Files:**
- Modify: `internal/run/keepup.go` (`SendSummary`, `judge`), `replaymode.go` (`sendSummary`; the note at `:413`), `session.go` (`close`), `noloss.go` (`noLoss`, `newNoLoss`), `result.go` (`ReplayInfo`, the version and its comment); `internal/report/page.go` (`rely`, `:445`), `rebuild.go` (`Schemas`); `internal/rerun/rerun.go` (its reader's `Schemas`)
- Test: create `internal/run/sizes_test.go`; modify `noloss_test.go`, `brokerloss_alone_test.go:925`, `page_test.go` (`TestPageStates`), and what pins schema 13: `result_test.go:47`, `rebuild_test.go`, `rerun_test.go:431`, `cmd/understudy/main_test.go`, and in `internal/run` `conditions_integration_test.go:55`, `rebuild_integration_test.go:31`, `shadow_integration_test.go:394`
- Modify: the rows that pin 13 in `brokerloss`, `catchup`, `conditions`, `readerskew`, `report-rebuild`, `rerun` and `shadow.tsv`

**Interfaces:**
- Consumes: task 1's `TooLarge`, `Stats.TooLarge()`, `Stats.AddTooLarge`, `SendWindow.TooLarge`, `MaxBufferedBytes`.
- Produces, in package `run`:
  - `SendSummary.TooLarge *replay.TooLarge`, JSON `too_large,omitempty`, and the same field in `ReplayInfo`. Both `nil` when there was none.
  - `const ResultSchemaVersion = 14`. Its comment names D5's fields of slices A and B, because one number covers both.
  - `func newNoLoss(l replay.Ledger, failed, pastEnd, tooLarge int64, bound time.Duration, drained, flushed bool, c noLossCover) *NoLoss`.
  - `func tooLargeReason(t replay.TooLarge) string`, `func tooLargeNote(t replay.TooLarge) string`.

- [ ] **Step 1: `TestJudgeTooLarge`,** through `judge`, from `healthy(1)`: 1 and 34 records that need 866,904; 1 and 3 that need 40,000,078 (P1). Each is inconclusive with exactly the one reason of D7. 33,554,432 has the first text, 33,554,433 the second. With one produce error as well: fail, the error first and this reason second. Without `TooLarge`: pass. **Every record too large** (`Scheduled` 0, no end-to-end latency): that one reason alone; without `TooLarge` the same step keeps today's two, "no E2E was measured" and "nothing was scheduled in the window".
- [ ] **Step 2: `TestTooLargeOfTheRun`,** through `session.close` with a `Stats` that `AddTooLarge` filled: 34 records and 1 record, due outside every step's window, as in a warmup, catch-up or the event: `replay.too_large` and D7's note, and `analyzeStep` gives the step neither the field nor a reason. None: no field, no note. `TestTooLargeOfAStoppedRun`: a run that a signal ended in its second step has both. `TestBaselineWithARecordTooLarge`, beside the tests of `baselineHealth` in `brokerloss_alone_test.go`: one due in the baseline minute, and broker-loss alone is `not run` with D7's reason.
- [ ] **Step 3: no-loss,** in `noloss_test.go`. With a ladder: `(18000 checked; 1 record was too large to send and isn't counted)`; with 34, D7's other text. Without a ladder and with 4 failed sends, the clause is last, after `; 4 failed sends aren't counted`. The status is the same with and without. A run in which nothing was acknowledged keeps its text.
- [ ] **Step 4: the page,** in `TestPageStates`: D7's line in `rely` for 34 and for 1, and none without. The line has the count with separators.
- [ ] **Step 5: the schema.** `TestResultSchemaVersionIs14`. `report` takes 12, 13 and 14, `rerun` 13 and 14, and both refuse 15 and name the versions they take. `TestRebuildsSchema12FoldersByteForByte` passes unchanged. In the integration tests move the numbers.
- [ ] **Step 6:** run them. Expected: each fails on its assertion. Then implement. In `judge` the new reason is added before all others, as one that makes a step inconclusive: fails come first anyway, and among the rest it's the one that the user can fix. The sentence of D7 is added to the end of the note at `replaymode.go:413`.
- [ ] **Step 7: mutation rows,** each KILLED: the reason as a fail; today's two reasons kept beside it, each, and left out without a `TooLarge`; the bound for the second text; one and many swapped, in the reason, the note, the clause and the page's line; the clause before the failed sends; the note only without an abort; schema 14 dropped from each reader. Then all rows you repointed.
- [ ] **Step 8:** `make check` exits 0. `git status --short internal/report/testdata` prints nothing. Commit: `run: a record too large to send makes a step inconclusive (schema 14)`

### Task 3: The words of slice A

**Files:**
- Modify: `internal/wizard/file.go:116`, `examples/understudy.yaml:54`, `schema/understudy.schema.json:334`, `README.md` (new section after "Traffic conditions"; `:98`), `STATUS.md` (new item after `:17`; `:42`, `:43`)
- Create: `docs/superpowers/specs/2026-12-29-record-sizes-design.md`, `docs/superpowers/plans/2026-12-29-record-sizes.md` (from the controller)
- Test: `internal/wizard/file_test.go`, `internal/config/schema_test.go`

**Interfaces:**
- Consumes: the built binary. No symbol.

- [ ] **Step 1: tests.** In `file_test.go`: the line of `batchBytes` in the written file ends with D7's comment. In `schema_test.go`: the description of `batchBytes` is D7's. Both fail first.
- [ ] **Step 2:** write the three texts of D7, and D9's rows marked A. In `STATUS.md:42` both places change: `schema 12 to 14`, and `other than 12, 13 or 14`.
- [ ] **Step 3: look for what is left:** `git grep -nE "schema 1[23]|12 or 13|can't be replayed|max\.message\.bytes" -- README.md STATUS.md docs/comparison.md lab examples schema cmd internal`. Judge each hit and list it. `understudy validate -c examples/understudy.yaml`, before and after: the test hash is the same. Paste both.
- [ ] **Step 4:** mutation rows for step 1, each KILLED. `make check` exits 0. Commit: `docs: records too large to send`

**Before slice A's pull request, by the controller:** `make it-lab3` (task 1's live test), `make test-s390x`, and one run on the lab: a window with one record of 140,000 bytes among small ones. Paste the verdict, the reason, the note and no-loss's line; then the same with the `batchBytes` that the reason names: the step passes.

---

## Slice B: judge the bytes

### Task 4: The counts, and `seedtest`

**Files:**
- Modify: `internal/replay/volume.go`, `producer.go` (`Send`, `sent`, `acked`, `wrote`), `joiner.go` (`Source`, `sent`, `Acked`, `Read`, `match`, `Sweep`), `internal/hdr/hdr.go`, `internal/run/session.go:110`
- Create: `internal/seedtest/seedtest.go` (about 75 lines, imported by tests only)
- Test: `internal/replay/volume_test.go`, `internal/hdr/hdr_test.go`; create `internal/seedtest/seedtest_test.go`; modify `producer_test.go` (callers of `sent` and `acked`)
- Modify: the rows that this moves: in `noloss.tsv` `case now.Sub(at) > maxAge:` and `Copy: copy, Offset: src.Offset}`; in `replay.tsv` the two deletes in the joiner, `j.sent[k] = sentAt`, and the two on `p.stats.acked(ackedAt, …)`

**Interfaces:**
- Consumes: task 1's `volume.go`.
- Produces, in package `replay`:

```go
const LateAfter = time.Second

type Count struct {
	Records, Bytes int64 // JSON records, bytes: key and value
	// LeftOut is, of Late, InTime and WithinP99, the size of the largest record that the count makes
	// missing: of Late one of its own, of the others one that was sent and isn't in it.
	LeftOut int64 // JSON left_out,omitempty
}

// Volume is D2's six counts, all of the records sent in the window.
type Volume struct {
	Sent, Late, Acked, Read, InTime, WithinP99 Count // JSON sent, late, acked, read, in_time, within_p99
	BusiestSecond int64                              // JSON busiest_second_bytes
	Sizes         Sizes                              // JSON sizes
}
type Sizes struct{ P50, Largest int64 } // JSON p50, largest

// Missing is what made lacks of v.Sent, as shares of the records and of the bytes. The bytes are
// without made.LeftOut, and never below 0. Both are 0 when nothing was sent.
func (v *Volume) Missing(made Count) (records, bytes float64)

func (s *Stats) Reads(j *Joiner, p99 time.Duration)                // before anything is sent
func (s *Stats) Volume(from, to int64, now time.Time) *Volume // whole seconds [from, to); never nil
```

  In package `hdr`: `func Median(hs []*Hist) int64`, 0 without a value, and `func LargestMissing(all, some *Hist) int64`: the largest value that `all` has more often than `some`, whose values are all in `all`; the top of its bucket, 0 without one. In package `seedtest`:

```go
// Same is n records of size bytes for topic, spread evenly over [from, from+span).
func Same(topic string, from time.Time, span time.Duration, n, size int) []*kgo.Record
// Mixed is n records, spread the same way. A share of them, spread evenly too, has largeSize bytes and
// goes to large, the others have smallSize and go to small. The two topics can be one.
func Mixed(small, large string, from time.Time, span time.Duration, n, smallSize, largeSize int, share float64) []*kgo.Record
// Bytes is the total of the records' keys and values.
func Bytes(records []*kgo.Record) int64
```

- [ ] **Step 1: `TestVolumeFollowsTheSameRecords`.** One record for each fate, all sent in one second: on time and read; sent exactly 1 s late, and 1 ms more (only this one is `Late`); acknowledged and never read; never acknowledged; read before its acknowledgement; read at the limit of `InTime` and 1 ms over it, for a `p99Ms` of 100 (limit 1 s) and of 2,000 (limit 2 s); read at `p99Ms` and 1 ms over it. A record sent in the window's last second and acknowledged and read after it is in all of that second's counts. One sent before the window and read in it is in none. `BusiestSecond` and `Sizes.Largest` are exact; `P50` is within 0.1% and never above `Largest`, also when all have one size.
- [ ] **Step 2: `TestVolumeLeavesUnsettledSecondsOut`:** at `now`, a second that ended less than the limit ago is in none of the six, but in `BusiestSecond` and `Sizes`. With a `p99Ms` of 60,000 and a window of 20 s, all six are 0 (Review Focus 4).
- [ ] **Step 3: `TestVolumeMissing`:** spec, step 1 of D4's example: `InTime` gives 0.12% and 20.83%, `WithinP99` 0.17% and 29.16%. One record of 10 MB missing among 10,000: 0.01% and 0. Nothing sent, and 1,000 records of 0 bytes: no `NaN` (Review Focus 3).
- [ ] **Step 4: `TestVolumeLeavesOutTheLargestMissingRecord`:** 1,000 records of 100 B in time, and in the seconds of the missing ones three that arrived, of 25 MB, 120 kB and 50 kB. Missing none: `LeftOut` 0. One of 50 kB: 50,000. Three in three seconds, 50 kB, 120 kB and 700 B: 120,000, and never less; up to 0.1% more is allowed. The same three sent 2 s late, and read: `Late.LeftOut` is 120,000 and that of `InTime` 0. Each case also after the seconds were packed, and then no histogram of theirs holds over 10 KB.
- [ ] **Step 5: `seedtest_test.go`:** `Mixed` with 28,000 records, 100 B, 120,000 B and 0.005 has 140 large ones, and `Bytes` is 19,586,000; at 0.015 it is 420 large ones. The records have no key. Times are in order and inside the window. Two values are never equal.
- [ ] **Step 6:** run them, each fails on its assertion. Implement. Each second gets three histograms of sizes: of all sent, of those in time and of those within `p99Ms`; `LeftOut` compares them second by second, only where records are missing and the second's largest is larger than what was found so far, and is never over that second's largest. `joiner.sent` holds the send time and the bytes (`Source.Bytes`), and `match` tells `Stats` through a function that `Reads` sets. An acknowledgement counts in the second of its record's **send**: `acked` is given the time of the send, as `sent` and `readBack` are. `session.go` calls `Reads` with `thresholds.p99Ms` after `NewStats`. `wrote` packs the three with the two others.
- [ ] **Step 7: mutation rows,** each KILLED: `<=` to `<` for `InTime` and for `WithinP99`; `>` to `>=` for `Late`; the limit without the 1 s; the second of the read, and of the acknowledgement, in place of that of the send; unsettled seconds kept; the median without its cap; nothing left out of `Missing`; the second's largest record in place of the largest missing one; each of the two new histograms not filled, and not packed; `Late.LeftOut` not set; the bottom of the bucket in place of its top. Then the rows you repointed.
- [ ] **Step 8:** `make check` exits 0. `go test -race -count=1 ./internal/replay/` passes. Commit: `replay: count the bytes of the records sent, by how far they got`

### Task 5: How far behind each sender is

**Files:**
- Modify: `internal/replay/volume.go`, `producer.go` (`Producer`, `Stats`, `NewStats`, `sent`, `Send`)
- Test: `internal/replay/volume_test.go`; modify `producer_test.go` (`sent` now takes the source partition: six calls); create `internal/replay/room_test.go`

**Interfaces:**
- Consumes: task 4.
- Produces:

```go
// Behind is the sender that waiting for acknowledgements had put furthest behind its schedule.
type Behind struct {
	Topic   string        // the source topic
	By      time.Duration
	OneSize bool          // every record that the senders took since the run began had one size
}
func (s *Stats) Behind(end int64) Behind // at end, unix seconds; the zero Behind up to LateAfter

// room tells whether the producer's buffer was full while Produce held a record. Producer has one.
type room struct {
	records, bytes atomic.Int64
	full           atomic.Int64 // how many records found it full
}
func (r *room) enter(size int64) (full int64) // counts a record in; full as it was before
func (r *room) leave(size int64)
```

**How it is built:** `Stats` keeps for each source partition when its sender took its last record, how far behind waiting had put it then, and how long `Produce` has held that record: 0 while it still does, so `Send` stores the time after `Produce` returns, without the lock. When the next record is taken, the sender is behind by what it was plus what `Produce` held, less the time from then until it took the next one, but never by more than that record's own delay. That time is taken off because it had nothing to take in it: the cap alone never comes down when the source is late, and waits that the sender has made up for would add up. One method, `lane.stood`, says so for all three: the next record, each whole second, and the end. That time also holds the sender's own work for each record, so above about half of Understudy's own speed the result can be too low after a stall that ended just before the window did, and never too high (D3 has a measured example).

**A hold counts only when the buffer was full meanwhile;** otherwise `Send` stores 1 ns. The cap by the delay isn't enough: a sender that is late because of its source has a large delay, and the microseconds of its calls would add up to a wait that never was. `Send` calls `enter` just before `Produce` and `leave` first thing in the promise. The size is franz-go's: key, value, and each header's key and value. `enter` reads `full`, then adds the record, and raises `full` when that makes more than `maxBufferedRecords` records or `maxBufferedBytes` bytes. If `full` has changed when `Produce` returns, the hold counts. That misses no wait but the microseconds between a promise and franz-go's own count: whichever of the records in the buffer was counted in last found it full, and it was counted in no earlier than this one. Don't ask the client instead (`BufferedProduceBytes`): between the question and `Produce` another sender can take the room. Don't use a shortest time either: with two CPUs, calls of over 1 ms alone added up to 31 ms in 8 s, which is 4.6 s in 20 minutes.

A sender that is behind takes its next record at once, so one that took none for 1 s after `Produce` let go had none due, and isn't behind. Less than that can be a pause of Understudy, so a wait that ended less than 1 s before the window's end can count although nothing was due since, also with a source on time (D3: 30 of 4,000 windows). At each whole second that a sender passes while over 1 s behind, its state is kept, because a step is judged seconds after its window ends. `s.smallest` and `s.largest` are of all records since the start, the one that `Produce` still holds included.

- [ ] **Step 1: `TestBehindIsWhatWaitingForTheBufferCost`,** with a record due every 0.1 s and a sender that takes the next one as soon as `Produce` lets go. All of its delay is waiting then, so it is behind by the end less the time at which the record that is held was due. One wait of 300 s, still on at the end: 300.0 s. Waits of 11 s each for 120 s: 119.0 s. Waits of 0.9 s each for 120 s: 106.7 s. A wait that began after the end: not counted, also when it is asked for later. Two partitions: the furthest one's topic. Exactly 1 s: the zero `Behind`. Waits that were made up for, with a source 20 s or 30 s late: the zero `Behind`, also when it is asked for after the next record. A wait that ended 1 s before the end, with nothing due behind it: the same.
- [ ] **Step 2, in `room_test.go`,** with a real `Producer` that has the real buffer and a closed port for a broker, so that what it is given stays in the buffer:
  - `TestBehindLeavesTheCallsOfALateSourceOut`: 40,000 records on one partition, each 30 s late. They fit, so each hold counts as 1 ns, and the sender is at most 1 ms behind. Without the check of the buffer the holds are about 10 ms.
  - `TestSendSeesAFullBuffer`: 32 records of 1 MiB fit, also with half of it in a header, and so do 50,000 empty ones: no wait. One more, 30 s late, with a context that ends after 50 ms, and once after 200 ms: at least that counts, and no more than the call took. After `AbortBufferedRecords` the next one counts as no wait again.
  - `TestSendSeesAFullBufferWithManySenders`: room for 6 records and 12 senders at once, 200 times over: 6 of them wait, and all 6 waits count.
  - `TestSendSeesThatProduceWaits`: `Behind` grows while `Produce` holds a record.
- [ ] **Step 3: `TestBehindKnowsTheSizesSinceTheRunBegan`:** one large record, stuck since the warmup, and only small ones in the window: `OneSize` is false. All of one size: true.
- [ ] **Step 4:** run them, each fails on its assertion. Implement.
- [ ] **Step 5: mutation rows,** each KILLED: the state at a whole second not kept; the cap by the record's own delay dropped; the whole delay in place of the wait; the record that is still held left out; a sender with nothing due counted; the time with nothing to take not taken off, in each of the three places; the longest single wait in place of the sum; the sizes taken from the window's seconds; `Send` not storing the time; the time since the record was due, and a fixed 50 ms, in its place; every hold counted; none counted; each limit of `room` doubled; the headers' values left out of the size; `leave` not called; `full` read after the record was added; only what the record itself found (for the test with many senders).
- [ ] **Step 6: the cost.** `BenchmarkRecordAccounting` (one record through `scheduled`, `sent`, `acked` and the joiner), `-count=6`, on this commit and on slice A's last one, one after the other on a quiet machine. Paste both medians. Expected: about 57 ns more. `Send` isn't in it: add `BenchmarkRoom`, one `enter` and one `leave`, about 4 ns. Over 100 ns in all: stop and say so.
- [ ] **Step 7:** `make check` exits 0, and `go test -race -count=1 ./internal/replay/` passes. Commit: `replay: how far behind waiting for acknowledgements puts a sender`

### Task 6: The three rules

**Files:**
- Modify: `internal/run/keepup.go` (`Step`, `SendSummary`, `judge`), `replaymode.go` (`analyzeStep`; the notes at `:411`), `limits.go`
- Test: `internal/run/sizes_test.go`, `limits_test.go`

**Interfaces:**
- Consumes: `Stats.Volume`, `Volume.Missing`, `Stats.Behind`, `replay.LateAfter`; `seedtest.Mixed`.
- Produces:
  - `Step.Volume *replay.Volume`, JSON `volume,omitempty`: `nil` only in an older folder.
  - `SendSummary.BehindMs float64`, `BehindTopic string`, `OneSize bool`, JSON `behind_ms`, `behind_topic`, `one_size`, each `omitempty`.
  - `Limits` gets `MaxLateBytes float64` (0.01) and `MaxLateMs float64` (1000).
  - `func behindLimit(window time.Duration) time.Duration`: 1 s plus 1% of the window.
  - `func bytesNote(p99Ms float64, judgedAfter time.Duration) string`: D7's second note, with 1 s or what `p99Ms` is above it, and with what the rules leave out where `p99Ms` is longer than a step waits to be judged.

- [ ] **Step 1: `TestJudgeByBytes`.** From `healthy(1)` with 100,000 records, 900 of 50,000 B and the others of 100 B, in all 82.0%:

| Case | Status | Reason of D7 |
|---|---|---|
| all in time | pass | none |
| the 900 not acknowledged | fail | rule 1, with the cluster's part |
| the 900 acknowledged and read, too late | fail | rule 1, without it |
| the 900 acknowledged and never read | inconclusive | rule 1's other text, 900 and 900 |
| the same, and 10 small ones too late | inconclusive | 910, and 900 of them never read (P4) |
| 11 of the 900 too late, and 1 never read | inconclusive | 12, and 1 of them never read |
| the 900 too late, and the p99 send delay 1,500 ms; the same in shadow, with a throttled tail | fail | rule 1, then today's reason without its ending; then the tail's |
| the 900 never read, and the p99 send delay 1,500 ms | inconclusive | today's reason with its ending, then rule 1's other text |
| the 900 sent late | inconclusive | rule 2, with the burst and the host's load |
| the same, throttled for 5% of the window; ack p99 over the limit; a produce error | fail | rule 2, with today's text on throttling in the first case only |
| 11 of the 900 too late, and 12 | pass, fail | 10 × 50,000 B is under 1% of the bytes, 11 is over |
| one record of 10 MB, never acknowledged; the same, sent late | pass | none |
| 400 of 50 kB never acknowledged, beside 99,000 of 100 B and one of 25 MB in time | fail | rule 1: `400 of 99,401 records, with 36.4% of the bytes` |
| two topics, one never acknowledged and one 30 s late, each under 1% of the records | fail | rule 1 |
| `p99Ms` 2,000 | | "within 2 s" |
| no end-to-end latency | inconclusive, as today | no byte rule 1 |

  Sizes of 200 to 210 B, 1% of the records late: rules 1 and 2 are silent.
- [ ] **Step 2: `TestJudgeASenderBehindAtTheEnd`:** windows of 20 min, 2 min and 1 min: 13,000 ms, 2,200 and 1,600 pass, and 1 ms more fails with D7's reason. With `one_size`: pass. When anything failed the step before the byte rules, a slow p99 or an under-replicated partition: no reason of rule 3. With a p99 send delay of 1,500 ms: a fail, by rule 3's reason and then today's without its ending. Behind and late at once: rule 3 comes first, and rule 2 is a fail beside it.
- [ ] **Step 3: `TestAllThreeRulesChangeNothingForOneSize`:** 200,000 random cases through `judge`, up to 40 s behind at the end, each with and without `Volume` and the three fields: `reflect.DeepEqual` on the verdict. It counts the cases that would have changed without the exception and fails when there is none, or when no case passes.
- [ ] **Step 4: `TestMixedSizesInTheRules`:** the records of `seedtest.Mixed` at 0.5% and at 1.5%, with the large ones never acknowledged, counted into a `Step`: at 0.5% a judge without `Volume` passes it and this one fails it; at 1.5% both fail it.
- [ ] **Step 5: `TestAnalyzeStepHasVolume`:** a step that `analyzeStep` finished has `volume`, also from a `Stats` that counted nothing. After `Reads`, as in a run, the window's last second is in it. `TestFixedLimits`: the two new values, and through `judge` 1% of the bytes passes and one record more fails. Its comment stays true: a change needs a new schema version. `TestBytesNote`: D7's text for a `p99Ms` of 100 and of 2,000, and in `mirror`'s notes it follows "A step passes when …"; without a ladder there is none.
- [ ] **Step 6:** run them, each fails on its assertion. Implement, in the order 1, 3, 2 and at the place of P3. Rule 3 asks whether anything had failed the step **before rule 1**. The tail of today's rule for a late sender becomes a helper that takes the excuse, because rule 2 has another. When rule 1 or 3 failed the step, today's reason loses its excuse and keeps its place among the reasons; when rule 1 is inconclusive, it keeps both. Rule 2's reason starts with `fell behind schedule`: `tailReason` (`shadow.go:293`) looks for that. Both `judge` and the table use `Volume.Missing`; a reason's own share is the plain one (P5). For rule 2 the count is `Sent` less `Late`, with `Late`'s `LeftOut`. Rule 1's second look, with what was never read taken as in time, keeps `InTime`'s.
- [ ] **Step 7: mutation rows,** each KILLED: nothing left out, in rule 1 and in rule 2; `Sizes.Largest` left out; the share of the records ignored; `>` to `>=` at 1%; what was never read not taken as in time; rule 1's other text as a fail, and each of its two counts; rule 3 without its 1 s, with 2% of the window, without the exception for one size, with the check of what failed before dropped, with late records taken for a failure, and with only the checks of records looked at; rule 2 before rule 3; today's excuse in rule 2; that excuse kept beside a failure by rule 1, and by rule 3, and dropped beside an inconclusive rule 1; the window's end in place of now.
- [ ] **Step 8:** `make check` exits 0. Commit: `run: keep-up judges bytes as well as records`

### Task 7: The table, in both files

**Files:**
- Modify: `internal/report/markdown.go` (`keepUpMarkdown`, after the group's sentence), `page.go` (`keepUpView`, `keepUpPart`, `limitsView`), `page.tmpl` (under the limits; after the reasons), `rebuild_test.go` and `chart_test.go` (fixtures)
- Golden files: `testdata/report-md/mirror-with-nodes.md`, `testdata/report-md/mirror-every-test-with-a-time-series.md`, `testdata/page/mirror-every-test-with-a-time-series.html`, and no other
- Test: `markdown_test.go`, `page_test.go`

**Interfaces:**
- Consumes: `Step.Volume`, `Volume.Missing`, `SendSummary.BehindMs`, `BehindTopic`, `OneSize`, `BytesPerSec`; `table`, `gridOf`, `openTable`, `fileSize`, `stepCells`.
- Produces: `func sizesTable(r *run.Result) table` and `func sizesProse(r *run.Result) string` in `markdown.go`, plain text as all shared functions; `func megabytes(perSecond float64) string`.

- [ ] **Step 1: `TestSizesTable`.** A run whose steps are D4's example: the two rows are D4's, cell by cell, under D4's head. Then:
  - `p99Ms` 1,000 and 2,000: one column, `Later than 1 s or never, records / bytes` and `Later than 2 s or never, …`.
  - One size: `1.0 kB / 1.0 kB`. A refinement: its multiple is that of `stepCells`.
  - Nothing sent, and `behind_ms` 40,000: `n/a` in every measured cell, and `40.0 s on payments-docs` (P6). Records of 0 bytes: `0 B / 0 B`, `0`, and `0.00% / 0.00%`.
  - One late record of 10 MB among 10,000: `0.01% / 0.00%`. 400 of 50 kB missing beside one of 25 MB that arrived, as in task 6: `0.40% / 36.34%`.
  - A step without `volume` has no row; without rows there is no table and no prose, in either file. So also for a folder of schema 14 that slice A wrote.
  - `sizesProse` is D7's text, with its last sentence only when a step has `one_size`.
  - `megabytes`: 0 is `0`, 400 `under 0.001`, 12,000 `0.012`, 600,000 `0.60`, 996,000 `1.0`, 1,300,000 `1.3`, 9,960,000 `10`, 12,400,000 `12`.
- [ ] **Step 2: both files.** In `report.md`: `**Record sizes**`, the table, the prose, after the sentence on the group's latency and before the conditions. Its last cell goes through the escape, because it has a topic's name. On the page: an open table with the heading `Record sizes`, after the reasons and before the conditions. `TestPageNoDrift` gets `sizesTable` and `sizesProse` in the section `keep-up`, and `sizesTable Step` among the exceptions by rate. `TestPageLimits`: D7's sentence stands under the limits when that step has `volume`, and not when it hasn't. `TestPageHostileText` covers `behind_topic`.
- [ ] **Step 3: the fixtures.** Only the two that have no folder in `testdata/schema-12` get `volume`: in the time series all four steps, with mixed sizes and one step behind; in `mirror with nodes` one step with `one_size`, one with nothing sent, one without `volume`. Run the tests: each fails on its assertion. Then implement, and write the three golden files. `git diff --stat internal/report/testdata` names these three and nothing else. Read the page's diff.
- [ ] **Step 4: mutation rows,** each KILLED: the plain share in place of `Missing`; `WithinP99` and `InTime` swapped; two columns at 1,000; `n/a` as `0.00%`; the escape of the last column dropped; the sentence on one size always; the page's sentence always.
- [ ] **Step 5:** `make check` and `make html-smoke` exit 0. Commit: `report: the sizes of the records, and the bytes that came late`

### Task 8: The rerun's warning, the ADR, the docs

**Files:**
- Modify: `internal/run/engine.go:73` (`Rerun`), `internal/run/rerun.go` (`rerunNotes`), `internal/rerun/rerun.go:142` (`Options`), `README.md`, `STATUS.md`, `docs/comparison.md:12`
- Create: `docs/adr/0005-judge-bytes.md`
- Test: `internal/run/rerun_test.go`, `internal/rerun/rerun_test.go`

**Interfaces:**
- Consumes: `Step.Volume`.
- Produces: `Rerun.RecordsOnly bool`: the original was judged by counts of records only.

- [ ] **Step 1: tests.** In `internal/rerun`: `RecordsOnly` is true for schema 13, with and without a ladder, and for schema 14 with a step without `volume`; false for schema 14 whose steps all have it, and for schema 14 without a ladder. In `internal/run`: `rerunNotes` ends with D7's warning when it is set, and doesn't have it otherwise. They fail first.
- [ ] **Step 2: implement. Mutation rows,** each KILLED: the condition inverted; the schema not looked at; the steps not looked at.
- [ ] **Step 3: the docs.** The ADR is the spec's text. D9's rows marked B: README's second paragraph; in STATUS the new last sentence of the item on record sizes, the known limits under it, and the words in "Reported, not refused"; the sentence in `docs/comparison.md`.
- [ ] **Step 4: look for what is now false:** `git grep -niE "99% of (its|the) records|judges? .*records|counts? of records only" -- README.md STATUS.md docs/comparison.md docs/adr examples schema`. Judge each hit and list it.
- [ ] **Step 5:** `make check` exits 0. Commit: `docs: ADR-0005, keep-up judges bytes`

### Task 9: Live runs

**Files:**
- Create: `internal/run/refuse_integration_test.go`, `internal/run/sizes_lab3_integration_test.go`

**Interfaces:**
- Consumes: `seedtest.Same`, `seedtest.Mixed`; from `internal/run`'s tests `lab3(t)`, `setClientQuota`, `noNTP`, and the seam `newProducer`; `replay.ReaderClientID`.
- Produces, in the tests:

```go
// refuser answers NOT_ENOUGH_REPLICAS for one topic's batches in the producer's own connection.
type refuser struct { … }
func (r *refuser) dial(ctx context.Context, network, host string) (net.Conn, error)

type sizesSetup struct {
	share  float64       // of the records that are large; 0: all have one size
	large  int           // bytes of a large one; the small ones have 100
	refuse time.Duration // from the producer's first request on; 0: never, below 0: always
	quota  float64       // consumer_byte_rate of the replay's reader; 0: none
	warmup time.Duration // 0: 5 s
}
func sizesRun(t *testing.T, s sizesSetup) Step
```

**The setup:** a window of 20 s with 1,400 records a second, 28,000 in all, replayed at 1x with a step of 20 s, `p99Ms` 2,000, no compression, no consumer group. The small and the large records have a topic each, with one partition and RF 3: the small one is led by broker 11 and the large one by broker 12, through `kmsg.CreateTopicsRequest` with a `ReplicaAssignment`. With 0.5% of 120,000 B that is 0.98 MB/s.

- [ ] **Step 1: the seven runs.** Each test checks the status and the whole list of reasons, not only the first one, and logs `volume` and `send` as JSON.

| Test | Setup | Must be |
|---|---|---|
| `TestLab3LargeRecordsNeverAcknowledged` | 0.5% of 120,000 B, refused always | fail, rule 1 alone |
| the same, second case | 1.5% of 40,000 B, refused always | fail: today's rule on acknowledged records, and rule 1 |
| `TestLab3LargeRecordsLate` | 0.5%, refused for 15 s | fail, rule 1 alone |
| `TestLab3LargeRecordsFillTheBuffer` | 0.5%, a warmup of 50 s, refused for 75 s | **fail, rule 3 alone,** with the large records' source topic. The 32 MiB are full after about 40 s |
| `TestLab3LargeRecordsLateAtTheSource` | 0.5%, a quota of 400,000 on the reader (200,000 would hold the small records back too) | inconclusive, rule 2 alone |
| `TestLab3LargeRecordsLand` | 0.5% | pass, no reason |
| `TestLab3OneSize` | 1,000 B, all the same | pass, no reason |

  The expected times are worked out, not measured. If a run shows another rule, find out why before you change a number, and write the reason beside it.
- [ ] **Step 2: a control.** The first five also judge the same step without its `Volume` and without the three fields of rule 3: that is what today's rules say. It must be pass, but for the second row, where it is fail. And the refuser counts the batches that it refused: a test that asked for a refusal fails at 0. So a run in which nothing was held back can't pass as proof.
- [ ] **Step 3:** `make vet` exits 0. Commit: `run: live tests for the rules on bytes`
- [ ] **Step 4, by the controller:** the lab is up and yours alone. `make it-lab3`, whole. Paste the seven verdicts with their reasons, and the count of tests. Then: no topic `understudy-it-*` is left, and no quota on `understudy-replay-reader`. An interrupted run leaves both. Last, one mutant by hand, in a scratch copy: without the call to `Reads` in `session.go`, `TestLab3LargeRecordsLand` fails. No unit test reaches that line.

**Before slice B's pull request, by the controller:**
- `make test-s390x`, `make test-darwin-amd64` and `make it-aio`.
- One `mirror` run with all four tests on ordinary lab traffic, on slice A's build and on this one: the same verdicts. Both folders through `understudy report` of this build: slice A's `report.md` stays `same`.

**Before slice B is merged:** the maintainer sees the spec's section "What it costs a healthy cluster" (its table, the four named cases, the two that fail where they were inconclusive, and what a higher `p99Ms` helps and what it doesn't), and what the seven runs gave. **Without an explicit yes it isn't merged.** The pull request's text has both.

---

## Slice C: show it on the page

### Task 10: The panel and the limit

**Files:**
- Modify: `internal/report/chart.go` (`runChart`, `:69`), `page.go` (`limits`, `:693`; `gridOf`, `:522`), `page.css`, `chart_test.go` (`timedSample` gets `send_bytes`), `STATUS.md`
- Golden file: `testdata/page/mirror-every-test-with-a-time-series.html`
- Test: `chart_test.go`, `page_test.go`

**Interfaces:**
- Consumes: the series `replay` `send_bytes` and `observer` `wire_bytes`; `Volume.Missing`; `FixedLimits().MaxLateBytes` and `MaxLateMs`.
- Produces: no symbol.

- [ ] **Step 1: the panel.** `TestChartBytes`: the second panel of the run over time is `Bytes sent per second` in mirror and shadow mode, and `Bytes read per second, compressed` in observe mode, with one blue line. It leaves out the same seconds as the panel above it, and has its zeros in the same places: compare the two lines' times on `timedSample()`. In `TestChartEmptyPanel`: a run without `send_bytes` says `Bytes sent per second: Nothing was measured here.`, and `observe odd values` names its three panels. A folder of schema 12 with a time series gets the panel, and its `report.md` stays `same`. The chart's folded numbers have the column.
- [ ] **Step 2: the row.** `TestPageLimits`, after "Records acknowledged, of those due": `Bytes later than 1 s or never|0.42%|at most 1%` with a bar of 42.00%. With 1.10% of the bytes and 1.23% of the records: `at most 1%, or the records' share (1.23%)` and no bar. `p99Ms` 2,000: `Bytes later than 2 s or never`. A step without `volume`: no row. The number is the one in the table of sizes: the test compares the two.
- [ ] **Step 3: the table of sizes at 1280 px** (from slice B's review). At that width the column that is judged, "Later than 1 s or never", breaks inside its cells, and "Behind at the end" is out of sight until the table is scrolled. Look at slice B's page first, so that the fault is seen. Then `page.css` changes, or the table's head and cells do. **Check at 1280 px, in `make html-smoke`:** with D4's two rows no cell of the judged column takes two lines, and the last column's right edge is inside the table's box. The check fails on slice B's page. On a phone the table may still scroll in its box, and the page doesn't go sideways. If the head changes, it changes in `sizesTable`, so in `report.md` too, and D4 with it.
- [ ] **Step 4: the MB/s column stays at the right** (the same review). One cell with `under 0.001` isn't a number for `isNumber`, so `gridOf` puts the whole column at the left. `TestSizesTableOnThePage`: a run with a step of 400 bytes a second and one of 1,300,000 has both cells and the head at the right. A column of words stays at the left, and no other table of the golden page changes. **Check at 1280 px** too, in the pictures: the digits of the column stand under each other.
- [ ] **Step 5:** run them, each fails on its assertion. Implement. The panel's line goes through the same functions as the rates (`edgesOf`, `wholeSeconds`, `withZeros`). Write the golden page and read its diff. STATUS gets D9's sentence.
- [ ] **Step 6: mutation rows,** each KILLED: `acked` in place of `send_bytes`; the line without its zeros; observe's title in mirror mode; the bar kept above 1%; the share of the bytes with nothing left out; `under 0.001` taken for a word again; the change of step 3 taken back (in Chrome).
- [ ] **Step 7:** `make check` exits 0. `HTML_SMOKE_PICTURES=<absolute folder> make html-smoke` exits 0: look at every picture, light and dark, wide and on a phone. Commit: `report: bytes per second, and how many came late`

**Before the pull request, by the controller:** `make test-s390x` and `make test-darwin-amd64` (the golden page on two more architectures).

---

## Slice D: `init`

### Task 11: The words and the pointer

**Files:**
- Modify: `internal/wizard/peak.go:482` (`lines`), `finish.go` (`findPeak`), `README.md:179`
- Test: `peak_test.go`, `finish_test.go`, and in `init_integration_test.go` and `acl_integration_test.go` the lines that have the old words

**Interfaces:**
- Consumes: nothing.
- Produces: `const bytesPointer`: D7's last text. `w.page.WindowNotes` ends with it after a search, unless the window is all that was searched.

- [ ] **Step 1: tests.** The texts of `TestPeakLines` in `peak_test.go` and the whole output in `finish_test.go:425` have D7's words, for a busiest window and for a flat rate; what follows the range stays, and so does the text on a window without a tenth of the busiest one's records. After every search with more than one window in its range, with and without warnings, the pointer is the last of the window's notes, on the screen and as a comment in the file: `afterReadable` checks that and returns the notes before it. When the window is all that was searched, no note has `bytes-in`. A start that the user typed: no note has `by number of records` or `bytes-in`.
- [ ] **Step 2:** run them, each fails on its assertion. Implement. D9's row for the README. Repoint the rows in `init.tsv` that have the old text.
- [ ] **Step 3: mutation rows,** each KILLED: the old words; the pointer after a typed start; the pointer before the warnings.
- [ ] **Step 4:** `make check` exits 0. Commit: `init: the peak is the peak by number of records`

### Task 12: The warning from the logs' mean size

**Files:**
- Modify: `internal/wizard/cluster.go` (`cluster`, `readFirst`), `finish.go` (`findPeak`, `warnings`), `STATUS.md:33`
- Test: `cluster_test.go`, `finish_test.go`, `cluster_integration_test.go:130`

**Interfaces:**
- Consumes: `cluster.sizes`, `cluster.starts`, `cluster.ends`, `callTimeout`; the config keys that `retentionOf` reads for tiered storage.
- Produces, in package `wizard`:

```go
// readAt is one of the ranges that readFirst was asked for: two that start at the same offset can hold
// different records.
type readAt struct {
	part
	replay.Range
}
// stored is records and their bytes as a broker holds them, the batches' headers included.
type stored struct{ bytes, records int64 }

// cluster gets heads map[readAt]stored: the whole batches that firstRecords read of each range.
func readFirst(ctx context.Context, opts []kgo.Opt, rs replay.Ranges, heads map[readAt]stored) (map[part][]time.Time, error)

func windowMean(rs replay.Ranges, heads map[readAt]stored) (bytes float64, ok bool)
func sizeWarning(logs stored, window float64) string // D7's text, or ""
```

**How it is built:** a `kgo.HookFetchBatchRead` on `readFirst`'s own client adds, for each batch with records, `CompressedBytes` + 61 and `NumRecords`. Fetches from several brokers call it at once, so it has a lock, and `heads` is filled after the client is closed. The key has the whole range: `findPeak` looks up the window that it picked, and what was read of other windows, or after the end, can't be taken for it. Without an entry there is no warning.

- [ ] **Step 1: `TestReadFirstMeasuresWhatIsStored`,** with `fakeBroker` and `batchOf`: two batches of 50 records, plain and with large values, on two partitions: `bytes` is the length of the batches as the broker sent them, `records` 50 and 100. A control batch in the range changes neither the times nor the test's other numbers. With `heads` nil nothing is kept and nothing fails.
- [ ] **Step 2: `TestTheWindowsMeanSize`:** 100 records of 100 B in one partition and 300 of 200 B in another: 175, not 150. A partition with one record in the window counts by that one, and a partition with none is left out (Review Focus 7). A partition with records there and without an entry: not ok. No record at all: not ok.
- [ ] **Step 3: `TestSizeWarning`,** a table with the shapes of D6. The window's mean is that of its first 100 records:

| Shape | Logs, bytes a record | Window | Warns |
|---|---|---|---|
| one size | 115.4 | 115.4 | no |
| nightly job | 197.2 | 115.4 | yes: D7's text with 197 and 115 |
| compress worse at night | 47.9 | 29.1 | yes |
| small records and documents | 221.1 | 150.3 | yes |
| bursts | 186.7 | 115.4 | yes |
| bursts on the hour | 186.3 | 2494.3 | no |
| 36 large records | 135.9 | 115.4 | no |
| heavy tail | 283.4 | 214.7 | no |
| exactly 1.40, and 1.39 | 140, 139 | 100 | yes, no |

- [ ] **Step 4: through `findPeak`,** in `finish_test.go`: the warning stands after today's warnings and before the pointer, on the screen and in the file. Each of these has no warning, no other new note and no error: no READ on one of two topics; a partition without a size (no DESCRIBE on the cluster, or no answer within 30 s); `remote.storage.enable` and `confluent.tier.enable` on one topic; a topic whose configs can't be read; a typed start. The calls to `firstRecords`, with their ranges, are the same as before this task: the test compares the list with one written down.
  `TestTheSizesAreAskedOnlyWhereTheyCount`: a typed start asks as its table says today. After a search there is one question, for all chosen topics, in every row (P10). Retention's texts don't change.
- [ ] **Step 5:** run them, each fails on its assertion. Implement. The logs' records are the end offsets less the start offsets, which `warnings` and `findPeak` have already. Compare without rounding: `10 × logs ≥ 14 × window`.
- [ ] **Step 6: a live check,** in `cluster_integration_test.go`, after `firstRecords` has read a whole log: for partition 0, whose three batches are all there is, `heads` has the size that `sizes` gave, to the byte. It runs with `make it-aio`.
- [ ] **Step 7: mutation rows** in `init.tsv`, each KILLED: the 61 bytes left out; the plain mean over partitions; 1.4 as 1.39 and as 1.41; the entry of another range taken; each of step 4's conditions dropped; the sizes asked for one topic only.
- [ ] **Step 8:** STATUS gets D9's text for `init`. `make check` exits 0. Commit: `init: warn when records are larger at other times`

**Before the pull request, by the controller:** `make it-aio` (`internal/wizard`'s live tests with the new words, and step 6), and one `init` on the lab against a topic with a planted nightly job of large records: paste the window's lines. This is the first time that the warning runs through `init`.
