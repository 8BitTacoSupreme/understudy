# Traffic conditions (M5 slice 5.1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** In mirror mode, `source.conditions` (bursts, pauses, seeded jitter and `loop: false`) shape every keep-up step, timed from the start of each step's measured window. The seed and each event as it ran go into `run.json` (schema 10). A run without conditions doesn't change.

**Architecture:**
- `internal/replay/conditions.go` holds the pure parts: the Timeline (the spec's `T`, and `In`, its inverse), a counter-based jitter draw, and `shaper.sendTime`, the send-time line. With no conditions, `sendTime` is today's `step.go:123` expression verbatim (S6's fast path). With conditions, it is `clock.Next(T(At + draw))`. `Schedule` gains the Timeline and the jitter allowance, so `Passes` and `Check` follow them.
- `Replayer.StepWith(…, Conditions) (Ran, error)` is the only shaped call. It returns the call's start, its passes and its realized events. `Step` and `StepUntil` (catch-up, broker-loss and no-loss's drain) pass no conditions (R1).
- `config` gains the fit checks (`CheckFit`, covering R13, R14, S1, S2 and S7) and the per-event readings (S8). Load runs the checks against the file, and preflight runs them again against the run's timing (S5).
- `run` builds a `shape` at preflight: the seed, the S3 warnings, and the session's always-looped window. `keepUpStep` makes one replayer call for a looped step, or two for `loop: false` (R10, S2).
- Outputs: `keep_up.seed` and `steps[].events` in `run.json`, a verdict suffix, S3's flush reason, a terminal line, and report.md's sentence, table and note. No CSV columns change (R17).

**Tech Stack:** Go 1.26, standard library only for the new code (`hash/fnv`, `math/rand/v2`). franz-go v1.22.3 (`kgo`).

**Spec:** `docs/superpowers/specs/2026-12-22-conditions-design.md` (`124c8db`). Read it first. Its last section, "Settled after the builder check" (S1–S8), wins over earlier text. In particular, S1 replaces R2: `at` counts from each step's **measured window** start, so no event can fall in the warmup, and R13's warmup rows are gone. This plan adds names, exact texts and test cases. Where it had to fill a gap, it says **Planner ruling**.

## Global Constraints

- **Base:** branch `conditions`, HEAD `124c8db` (the spec), off `main` `68b13d5`.
- **Test first.**
  - Write the failing test. For a new function, first add a stub that compiles (no-op body, zero result). The new test must then fail on its assertion, not on `undefined`, an import error, a typo or zero tests collected.
  - Then write the code. Then run it, and paste the real output.
  - One exception: `TestPlainSendTimeIsTodays` (Task 2) pins today's behaviour, so it passes on the refactor by design. Its mutation rows are its proof.
- **Mutation-check every new or changed test.**
  - This slice's rows go in a new `testdata/mutations/conditions.tsv`. Start it with:

    ```
    # Mutations for traffic conditions (M5 5.1): the Timeline, jitter, the send-time line, the fit checks, keep-up's calls and the outputs.
    # Columns (TAB-separated): file, old, new, package[, tags[, go test args]].
    # Rows tagged integration need the all-in-one lab and UNDERSTUDY_IT_BOOTSTRAP=localhost:9092. Run them 3 times.
    ```

  - The row format is in the `scripts/mutate.sh` header. A unit row that needs go test args puts `unit` in the tags column: bash `read` collapses an empty column.
  - Run only your task's rows, from a scratch TSV under `$TMPDIR`: `bash scripts/mutate.sh <tsv>`. Every row must be KILLED, none BROKEN, and each KILLED log must show the test failing on its assertion. Run every `integration` row 3 times.
  - `make check` runs `scripts/mutation-targets.py`. It fails when any row's `old` text doesn't occur exactly once in its file.
- **Existing rows this slice must keep or rewrite:**
  - `replay.tsv` 15–18 and 22–24 target `At`, `Period`, `CheckSameTraffic` and `PartitionClock`, whose lines don't change: keep those lines verbatim.
  - `replay.tsv` 19–21 (`Passes`, `Check`) are rewritten in Task 1, and 87 (the send-time line) in Task 2.
  - `replay.tsv` 90 (`if err := s.Check(step); err != nil {`, the line in `step.go`) stays verbatim. The spec counts it as an edited line, but Task 2 sets the shaped fields on the lines between `s.Multiple = multiple` and it, so the line doesn't change.
  - Two lines in this slice repeat word for word: `g += e.Compress - e.Into` in `T` and in `In`. A row on either uses a multi-line `old` that includes the line before it, joined with `\n\t\t`, as `noloss.tsv` 7 does. The `old` must stay unique.
  - These rows target `StepUntil`'s body and `sendAt`: `replay.tsv` 83, 88–93, 124 and 125; `catchup.tsv` 5; `noloss.tsv` 21, 23 and 24. Task 2 moves that body into `stepUntil` with each of those lines verbatim.
  - `config.tsv` 35, 74 and 75 target the two `Unsupported()` entries that Task 5 deletes. Delete those three rows with them: a deleted line can't be mutated, and U12's insertion rows replace them. Rows 32–34, 36 and 37 stay.
  - `readerskew.tsv` 31, `catchup.tsv` 115 and `brokerloss.tsv` 85 target `const ResultSchemaVersion = 9`. Task 5 changes each `old` to `= 10` and its test to `TestResultSchemaVersionIs10`, keeping `new`.
  - `replaymode.go`: these lines must stay verbatim (add new lines beside them; don't edit them):
    - `r.KeepUp = &KeepUp{…}\n\tc := e.cfg` (`noloss.tsv` 84);
    - `st.ReaderConnections = s.rp.ReaderConnects() - connects` (`keepup.tsv` 49–50);
    - `s.j.StartGroupTiming()` and the `gt := s.j.StopGroupTiming() …` block (`readerskew.tsv` 36, 37, 62 and 63);
    - the `st.GroupE2E = …` line (`readerskew.tsv` 60, 61 and 68);
    - the `st.Verdict = stepVerdict(…)` line (`keepup.tsv` 101–102).
  - `catchup.go`'s `s.rp.StepUntil(ctx, until, 1,` (`catchup.tsv` 103) stays.
  - Any other row `make check` reports: change your code so the row's target stays exactly once. Don't edit the row.
- **Editing.** No `sed`, `awk`, shell redirection or scripted edits to tracked files: use the editor. The Edit tool drops trailing whitespace, so a TSV row ends in a package, tag or args column, never a tab.
- **Scripts** start with `set -euo pipefail`. Under pipefail, never `cmd | head` or `cmd | grep -q`: capture the output first.
- **Gates:**
  - **`make check`** runs vet (with `-tags integration`), gofmt, mutation-targets and the unit tests, and prints the test count: read it. It must pass after every task.
  - **`make it-aio`** runs the live tests on the all-in-one lab. Never print the SASL password.
  - **Leak and quota checks** run clean before and after every live suite and live mutation run:
    - `docker exec -e KAFKA_OPTS= -e EXTRA_ARGS= -e JMX_PORT= -e KAFKA_JMX_OPTS= broker kafka-configs --bootstrap-server localhost:9092 --describe --entity-type clients` prints nothing;
    - no `understudy-it-*` topics and no `understudy-` groups are left.
- **Labs:** Tasks 1–6 need no lab. Tasks 7–8 need the all-in-one lab, which the controller has up. This slice doesn't use the 3-broker lab.
- **Rulings that bound every task:**
  - **R1:** only keep-up's steps get conditions. The session's `Replayer.Window` always loops (`sessionWindow`), and only `keepUpStep` calls `StepWith`.
  - **S1, R3:** an event's times are step time, measured from the start of each step's measured window. The multiple never scales them.
  - **R7:** `due = start + clock.Next(T(At(ts, pass) + draw))`: jitter before events, and the clock last.
  - **R19, S6:** with no events, no jitter and a looped window, the due time is today's, byte for byte, with no per-record work added.
  - **R11, R12:** the judge and no-loss don't change. The only change to a verdict is S3's flush reason, appended last.
- **Outputs:**
  - `run.json` goes to schema 10.
  - `steps.csv`, `summary.csv` and `timeseries.csv` keep their columns (R17). `summary.csv`'s `keep_up_verdict` carries the suffix.
- **No new module:** `go.mod` and `go.sum` don't change. Pure Go, `CGO_ENABLED=0`. U8's golden values must also pass under `make test-s390x`.
- **Commits:** one per task (two in Task 2), on branch `conditions`, with the repo's noreply identity.
  - Never push: the controller pushes.
  - Never commit `.serena/`, `.planning/` or `.DS_Store`.
  - This plan is committed: don't edit it.
- **Names**, used everywhere below. Task 1 defines `Event`, `Timeline`, `NewTimeline`, `T`, `In`, `Jitter`, `draw`, `topicHash`, `splitmix64`, `Schedule.Timeline`, `Schedule.JitterMax` and `PassLength`. Task 2 defines `Conditions`, `Ran`, `Realized`, `StepWith`, `Replayer.PassLength`, `shaper`, `newShaper`, `sendTime`, `shapedAt`, `tally` and `realized`. Task 3 defines `config.Span`, `Fit`, `CheckFit` and `Readings`. Task 4 defines `Options.Seed`, `shape`, `sessionWindow`, `preflightConditions`, `flushWarnings`, `ConditionParts`, `ConditionsSet` and `replay.MaxBufferedRecords`. Task 5 defines `stepper`, `keepUpStep`, `Step.Events` and `KeepUp.Seed`. Task 6 defines `flushReason`, `conditionsSentence`, `keepUpVerdict` and `conditionsLine`.

## Review Focus

1. **An event at the window's very start (`at: 0s`), and two events that touch.**
   - Expected: a pause at 0 holds from the first record. A burst at 0 starts compressing at once. Touching events map with no gap and no overlap.
   - Test: Task 1, `TestTimelineBoundaries`.
2. **`loop: false` with `warmupMinutes: 0`.**
   - Expected: no warmup call, and the pass's draws start at pass 0. The window is the pass, from its own start.
   - Test: Task 5, `TestKeepUpStepCalls`, case "once, no warmup".
3. **Ctrl-C during a `loop: false` step's warmup call.**
   - Expected: no second call. The window keeps its default (Started + warmup, + step) and the step has no events. The run then aborts as today.
   - Test: Task 5, `TestKeepUpStepCalls`, case "once, stopped in the warmup".
4. **A duration that matches the schema pattern but overflows `time.Duration`** (`at: 9999999999h`).
   - Expected: Load refuses it and names the field. No panic, and no wrapped negative duration.
   - Test: Task 3, `TestConditionsFit`.
5. **A config with `conditions: {}` or only `loop: true`** (`lab/m2-keepup.yaml`).
   - Expected: no conditions output anywhere. Preflight records no `conditions` check and logs nothing. Keep-up gets the zero shape (plain calls). The verdict and report.md are byte-identical to today's.
   - Tests: Task 4, `TestPreflightConditions` ("no conditions" and "loop only" rows); Task 6, `TestKeepUpVerdictSuffix` and `TestKeepUpWithoutConditionsIsUnchanged`.

---

### Task 1: The Timeline, jitter, and the schedule

**Files:**
- Create: `internal/replay/conditions.go`, `internal/replay/conditions_test.go`.
- Modify: `internal/replay/schedule.go`, `internal/replay/schedule_test.go`.
- Rows: rewrite `testdata/mutations/replay.tsv` 19–21. Create `testdata/mutations/conditions.tsv`.

**Interfaces:**
- Produces, in `conditions.go`:

  ```go
  // Event is one burst or pause in a replayer call's step time (Rulings R3, R6): At counts
  // from the call's start. A pause has Pause > 0; a burst has Compress > Into > 0. Events are
  // sorted by At and don't overlap: config checks it.
  type Event struct{ At, Pause, Compress, Into time.Duration }

  // Timeline is the spec's T. The zero Timeline is the identity.
  type Timeline struct{ ev []Event }

  func NewTimeline(events []Event) Timeline // copies events
  // T is when a record at schedule time y is sent, in step time, and the index of the event
  // whose schedule span holds y (-1: none).
  func (tl Timeline) T(y time.Duration) (time.Duration, int)
  // In is the schedule time a call has used by step time t: T's inverse on its rising parts.
  func (tl Timeline) In(t time.Duration) time.Duration

  // Jitter is each record's delay (Rulings R7, R9): uniform over [0, Max] at 1 µs.
  type Jitter struct {
  	Seed uint64
  	Max  time.Duration // jitterMs; 0 is no jitter
  }
  func topicHash(topic string) uint64 // FNV-1a 64 (hash/fnv)
  func splitmix64(x uint64) uint64
  func (j Jitter) draw(topic uint64, partition int32, offset int64, pass int) time.Duration
  ```

- `T` and `In` (G is accumulated as the walk goes; float64, because `(y−s) × Into` in nanoseconds overflows int64):

  ```go
  // T
  var g time.Duration
  for i, e := range tl.ev {
  	s := e.At + g // the event's schedule span starts here
  	if y < s {
  		return y - g, -1
  	}
  	if e.Pause > 0 {
  		if y < s+e.Pause {
  			return e.At + e.Pause, i
  		}
  		continue
  	}
  	if y < s+e.Compress {
  		return e.At + time.Duration(float64(y-s)*float64(e.Into)/float64(e.Compress)), i
  	}
  	g += e.Compress - e.Into
  }
  return y - g, -1
  ```

  `In` walks the same way:
  - `t < e.At` returns `t + g`.
  - In a pause's step span (`t < e.At+e.Pause`), it returns `e.At + g`.
  - In a burst's step span (`t < e.At+e.Into`), it returns `e.At + g + Duration(float64(t-e.At)*float64(e.Compress)/float64(e.Into))`.
  - After a burst, `g += e.Compress - e.Into`.
  - Past every event, it returns `t + g`.
- `draw` (the mix is ours, so the bits are the same on every GOARCH and Go release):

  ```go
  if j.Max <= 0 {
  	return 0
  }
  h := topic
  for _, v := range [...]uint64{j.Seed, uint64(partition), uint64(offset), uint64(pass)} {
  	h = splitmix64(h ^ v)
  }
  return time.Duration(h%(uint64(j.Max/time.Microsecond)+1)) * time.Microsecond
  ```

  `splitmix64` is the standard finalizer: `x += 0x9e3779b97f4a7c15; x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9; x = (x ^ (x >> 27)) * 0x94d049bb133111eb; return x ^ (x >> 31)`.
- `Schedule` gains `Timeline Timeline` and `JitterMax time.Duration` (the call's jitterMs, which `Check` allows past one pass), and `func (s Schedule) PassLength() time.Duration`, which is `T(Period)` (R10).
  - `Passes`: `if !s.Loop { return 1 }`, then `p, in := s.Period(), s.Timeline.In(step)`, then the ceiling with `if in%p != 0 {`.
  - `Check`: `pass := s.PassLength()`, then `if s.Loop || step <= pass+s.JitterMax {`. The message is unchanged except that "lasts %v" prints `pass+s.JitterMax`.
  - `At`, `Period`, `CheckSameTraffic` and `PartitionClock` don't change.

- [ ] **Step 1: Failing tests** in `conditions_test.go`. `ex` is the spec's example: burst `{At: 60s, Compress: 60s, Into: 10s}`, then pause `{At: 120s, Pause: 30s}`.
  - `TestTimelineT` (U1). `T(y)` on `ex` gives (y → t, event):
    - 0 → 0, −1; 59 → 59, −1;
    - 60 → 60, 0; 66 → 61, 0; 90 → 65, 0; 114 → 69, 0;
    - 120 → 70, −1; 150 → 100, −1; 169 → 119, −1;
    - 170 → 150, 1; 185 → 150, 1; 199 → 150, 1;
    - 200 → 150, −1; 230 → 180, −1.
  - `TestTimelineIsStepTime` (U2). A 10-minute window with `Timeline: NewTimeline(ex)`, through `T(s.At(ts, pass))`:
    - a record 180 s in, at 2× pass 0, is at 65 s;
    - the same record at 1× is at 150 s (held);
    - a record 60 s in, at 2× pass 1, is at 280 s.
  - `TestTimelineIn` (U3): on `ex`, 30 → 30, 65 → 90, 70 → 120, 100 → 150, 130 → 170, 150 → 200, 200 → 250 (seconds).
  - `TestPassesFollowTheTimeline` (U3), on a 10-minute window at 5×:
    - looped, `Passes(4m)` is 2 with no events, and 3 with only `ex[0]` (In 4m50s);
    - `Passes(23m)` is 12 both with and without `ex[0]`;
    - not looped, `Passes(2m0.02s)` is 1, where ignoring `Loop` gives 2.
  - `TestOncePassLengthAndCheck` (U4): a 10-minute window at 5×, `Loop: false`, one burst `{At: 30s, Compress: 30s, Into: 10s}` and `JitterMax: 20ms`.
    - `PassLength()` is 1m40s.
    - `Check(1m40.02s)` is nil.
    - `Check(1m40.021s)`'s error contains `at 5x the 10m0s window lasts 1m40.02s, but the step needs 1m40.021s`.
    - The same with `Loop: true`: `Check(time.Hour)` is nil.
  - `TestTimelineBoundaries` (Review Focus 1):
    - A pause `{At: 0, Pause: 2s}`: T(0) → (2s, 0); T(1999ms) → (2s, 0); T(2s) → (2s, −1); T(3s) → (3s, −1). In(1s) is 0 and In(2s) is 2s.
    - A burst `{At: 0, Compress: 6s, Into: 2s}`: T(0) → (0, 0); T(3s) → (1s, 0); T(6s) → (2s, −1); T(7s) → (3s, −1).
    - Touching: pause `{At: 5s, Pause: 2s}`, then burst `{At: 7s, Compress: 4s, Into: 1s}`. T(6.9s) → (7s, 0); T(7s) → (7s, 1); T(9s) → (7.5s, 1); T(11s) → (8s, −1); T(12s) → (9s, −1).
    - The zero Timeline: T(y) is (y, −1) and In(t) is t, for 0, 1 ns and 1 h.
  - `TestJitterDrawIsFrozen` (U8, golden; it must also pass under `make test-s390x`):
    - `topicHash("t")` is `0xaf63e94c860202a3`.
    - `Jitter{Seed: 1, Max: 20ms}.draw(topicHash("t"), 0, off, 0)` for offsets 0–4 is 5460, 18944, 17111, 3513 and 5171 µs.
    - Offset 0 in pass 1 is 3255 µs.
  - `TestJitterDraw` (U8), with `Max` 20 ms:
    - 100,000 draws (seed 42, offset i, partition i%6, pass i%3) are all whole µs in [0, 20 ms], and both 0 and 20 ms occur (the range is inclusive);
    - `Max: 0` gives 0;
    - the same inputs give the same draw;
    - seed 7 gives 17.536 ms and seed 8 gives 11.426 ms for `t`/0/0, pass 0.
- [ ] **Step 2: Run** `go test -count=1 -run 'TestTimeline|TestPassesFollow|TestOncePass|TestJitter' ./internal/replay/`. Expected: FAIL on assertions against the stubs. The zero-Timeline rows pass against an identity stub; Step 5's rows prove them instead.
- [ ] **Step 3: Implement** per Interfaces.
- [ ] **Step 4: Run** `go test -count=1 ./internal/replay/`, then `make check`. Expected: PASS, with the count. `TestSchedule*` and `TestEveryStepCoversTheWholeWindow` pass unchanged.
- [ ] **Step 5: Mutation rows.**
  - Rewrite `replay.tsv` 19–21 for the new lines, with the same intent:
    - `if in%p != 0 {` → `if false {`;
    - `step <= pass+s.JitterMax` → `step < pass+s.JitterMax`;
    - `if s.Loop || step <=` → `if step <=`.
  - In `conditions.tsv`, all KILLED:
    - the burst's slope inverted (`float64(e.Into)/float64(e.Compress)` with the two operands swapped);
    - `g += e.Compress - e.Into` → a comment, in `T` and again in `In`, each anchored on its line before (Global Constraints);
    - the pause returning its start (`return e.At + e.Pause, i` → `return e.At, i`);
    - the span not shifted (`s := e.At + g` → `s := e.At`);
    - `In`'s pause branch and its burst branch, each removed;
    - `Passes` from the step (`s.Timeline.In(step)` → `step`);
    - `Passes` ignoring `Loop` (`if !s.Loop {` → `if false {`);
    - the jitter allowance dropped (`pass+s.JitterMax {` → `pass {`);
    - `PassLength` returning `Period()`;
    - one splitmix constant changed;
    - the pass left out of the fold;
    - the `+1` dropped from the modulus (the range becomes exclusive);
    - `j.Max <= 0` → `j.Max < 0`.
- [ ] **Step 6: Commit** `Conditions: the Timeline maps schedule time to step time, jitter is a frozen counter mix, Passes and Check follow them`.

### Task 2: The send-time line and StepWith

**Files:**
- Modify: `internal/replay/conditions.go`, `internal/replay/conditions_test.go`, `internal/replay/step.go`.
- Rows: rewrite `replay.tsv` 87. Add rows to `conditions.tsv`.

**Interfaces:**
- Consumes Task 1's `Timeline`, `Jitter`, `draw`, `topicHash`, `Schedule.Timeline`, `Schedule.JitterMax` and `PassLength`.
- Produces:

  ```go
  // Conditions are what keep-up hands one replayer call (Ruling R1). The zero value is a plain
  // looped replay: today's due times exactly (S6).
  type Conditions struct {
  	Once     bool    // loop: false's pass: the window once, from its first record (R10)
  	Events   []Event // in this call's step time
  	Jitter   Jitter
  	PassBase int // this step's passes before this call: the draws continue the count (S2)
  }

  // Realized is one event as it ran in a call (R15): run.json's steps[].events.
  type Realized struct {
  	Kind    string    `json:"kind"`    // pause or burst
  	Start   time.Time `json:"start"`   // the call's start + At, UTC
  	End     time.Time `json:"end"`     // the flush (Start + Pause) or the burst's end (Start + Into)
  	Records int64     `json:"records"` // held by the pause, or sent within the burst
  }

  // Ran is what one StepWith call did.
  type Ran struct {
  	Started time.Time  // its start: with loop: false, the pass's start is the window's (S2)
  	Passes  int        // the passes it planned: the next call's PassBase
  	Events  []Realized // nil without events, or when the call never started
  }

  func (r *Replayer) StepWith(ctx context.Context, multiple float64, step time.Duration, c Conditions) (Ran, error)
  // PassLength is one pass's step time at multiple under c: r.Window, with c's Timeline, at multiple.
  func (r *Replayer) PassLength(multiple float64, c Conditions) time.Duration

  // shaper is one sender's send-time line (Rulings R7, R19).
  type shaper struct {
  	s        Schedule // the call's: multiple, Timeline, JitterMax, Loop
  	plain    bool     // no events, no jitter, not Once (S6)
  	jit      Jitter
  	topic    uint64 // topicHash of the source topic
  	part     int32
  	pass     int // the call's pass, for At
  	drawPass int // c.PassBase + pass, for the draw
  }
  func newShaper(s Schedule, c Conditions, topic string, partition int32, pass int) shaper
  func (k shaper) sendTime(start time.Time, clock *PartitionClock, ts time.Time, offset int64) (time.Time, int)
  func shapedAt(clock *PartitionClock, tl Timeline, x, draw time.Duration) (time.Duration, int)

  // tally sums the senders' event counts: each sender adds its own once, when it is done (R19).
  type tally struct {
  	mu sync.Mutex
  	n  []int64
  }
  func (t *tally) add(counts []int64)
  func realized(start time.Time, events []Event, counts []int64) []Realized // nil when start is zero or no events
  ```

- `sendTime` and `shapedAt`. The plain line is today's expression; rows target both lines:

  ```go
  func (k shaper) sendTime(start time.Time, clock *PartitionClock, ts time.Time, offset int64) (time.Time, int) {
  	if k.plain {
  		return start.Add(clock.Next(k.s.At(ts, k.pass))), -1
  	}
  	at, ev := shapedAt(clock, k.s.Timeline, k.s.At(ts, k.pass), k.jit.draw(k.topic, k.part, offset, k.drawPass))
  	return start.Add(at), ev
  }

  func shapedAt(clock *PartitionClock, tl Timeline, x, draw time.Duration) (time.Duration, int) {
  	t, ev := tl.T(x + draw)
  	return clock.Next(t), ev
  }
  ```

- **`step.go`:**
  - `StepUntil`'s body moves verbatim into `func (r *Replayer) stepUntil(ctx, until context.Context, multiple float64, step time.Duration, c Conditions, ran *Ran, counts *tally) error`.
  - `StepUntil` returns `r.stepUntil(ctx, until, multiple, step, Conditions{}, nil, nil)`.
  - `StepWith` runs `stepUntil` with `context.Background()`, a local `Ran` and a `tally` sized `len(c.Events)`. It then sets `ran.Events = realized(ran.Started, c.Events, t.n)`, after `stepUntil` has returned (its deferred `wg.Wait()` has run by then).
  - In `stepUntil`, right after `s.Multiple = multiple`: `s.Timeline, s.JitterMax = NewTimeline(c.Events), c.Jitter.Max`, then `if c.Once { s.Loop = false }`. When `ran` isn't nil, set `ran.Started = start` and `ran.Passes = s.Passes(step)`.
  - Each sender, after `<-after`:
    - make `k := newShaper(s, c, rt.Source, p, pass)`, and a local `held := make([]int64, len(c.Events))` when there are events;
    - its loop is `due, ev := k.sendTime(start, clock, rec.Timestamp, rec.Offset)`, then `if ev >= 0 && due.Before(end) { held[ev]++ }`, then today's `sendAt` call;
    - after the loop, `counts.add(held)` when both aren't nil.
  - No atomic or lock is added per record.

- [ ] **Step 1: Characterization first.**
  - Add `shaper` with only `s` and `pass`, and `sendTime` with only the plain line. The sender calls it. No `Conditions` yet.
  - Write `TestPlainSendTimeIsTodays` (S6, U9). Use `Schedule{From: 2026-10-31T21:00:00Z, Length: 10m, Multiple: 3, Loop: true}` and start `2026-12-22T12:00:00.123456789Z`, with one `PartitionClock` throughout. Rows 1–6 use a pass-0 shaper and rows 7–9 a pass-1 shaper.
  - Each row's `int64(due.Sub(start))` must equal `want`, with event −1. The list was taken from `124c8db`'s `start.Add(clock.Next(s.At(rec.Timestamp, pass)))`:

    | ts − From (ns) | pass | want (ns) |
    |---|---|---|
    | −1000000000 | 0 | 0 |
    | 1 | 0 | 0 |
    | 7000001 | 0 | 2333333 |
    | 299999999999 | 0 | 99999999999 |
    | 200000000000 | 0 | 99999999999 |
    | 599999999999 | 0 | 199999999999 |
    | 0 | 1 | 200000000000 |
    | 1 | 1 | 200000000000 |
    | 333333333333 | 1 | 311111111111 |

- [ ] **Step 2: Run** `go test -count=1 -run TestPlainSendTimeIsTodays ./internal/replay/`, then `make check`. Expected: PASS. This is the pin.
- [ ] **Step 3: Rows, then commit.**
  - Rewrite `replay.tsv` 87 as a unit row: `return start.Add(clock.Next(k.s.At(ts, k.pass))), -1` → `return start, -1`, `./internal/replay/	unit	-run ^TestPlainSendTimeIsTodays$`.
  - Add to `conditions.tsv`, on the same `old`, S6's known-bad, an always-on 1 µs: `return start.Add(clock.Next(k.s.At(ts, k.pass)) + time.Microsecond), -1`.
  - Both KILLED.
  - Commit `Conditions: the send-time line moves into sendTime, pinned to today's due times`.
- [ ] **Step 4: Failing tests** in `conditions_test.go`. `ex` is as in Task 1.
  - `TestShaperIsPlainOnlyWithoutConditions` (S6): `newShaper(…, Conditions{}, …).plain` is true. It is false for `Conditions{Once: true}`, for one event, and for `Jitter{Max: 1µs}`.
  - `TestPauseKeepsLogOrder` (U5): one clock, `shapedAt` with draws of 0 over `ex` at y = 168, 172, 175 and 201 s gives 118, 150, 150 and 151 s, in that order.
  - `TestJitterClumpsAndNeverReorders` (U6), the zero Timeline and one clock:
    - x = 0, 2, 4, 6, 8 ms with draws 7, 1, 9, 0, 3 ms give 7, 7, 13, 13, 13 ms;
    - on a fresh clock, x = 0, 30, 60 ms with draws 7, 1, 9 give 7, 31, 69 ms.
  - `TestJitterComesBeforeEvents` (U7): a pause `{At: 100ms, Pause: 50ms}`. x 95 ms with a draw of 8 ms gives 150 ms (held, event 0). x 90 ms with a draw of 8 ms gives 98 ms (event −1).
  - `TestShapedSendTimeContinuesThePassCount` (S2): `newShaper(s, Conditions{Jitter: Jitter{Seed: 1, Max: 20ms}, PassBase: 2}, "t", 0, 1)` at 1×. For offset 0 at ts = From, the result is `start + (Length + draw(topicHash("t"), 0, 0, 3))`.
  - `TestRealizedEvents` (U13):
    - events pause `{At: 8s, Pause: 3s}` and burst `{At: 14s, Compress: 4s, Into: 1s}`;
    - over y = 7.9, 8, 9, 10.9, 11, 14, 15 and 18 s, `T`'s event index counts 3 for the pause and 2 for the burst;
    - `realized(T0, events, []int64{3, 2})` is `{pause, T0+8s, T0+11s, 3}` then `{burst, T0+14s, T0+15s, 2}`, all UTC;
    - `realized(time.Time{}, events, …)` and `realized(T0, nil, nil)` are nil.
  - `TestTallyAddsEachSendersCounts`: `add([]int64{1, 2})` and `add([]int64{3, 0})` give `[4 2]`.
- [ ] **Step 5: Run** `go test -count=1 -run 'TestShaper|TestPauseKeeps|TestJitterClumps|TestJitterComes|TestShapedSendTime|TestRealized|TestTally' ./internal/replay/`. Expected: FAIL on assertions.
- [ ] **Step 6: Implement** per Interfaces.
- [ ] **Step 7: Run** `go test -count=1 -race ./internal/replay/`, then `make check`. Expected: PASS, with the count. `TestPlainSendTimeIsTodays` still passes.
- [ ] **Step 8: Mutation rows** in `conditions.tsv`, all KILLED:
  - `plain` ignoring `Once`;
  - the clock removed (`return clock.Next(t), ev` → `return t, ev`);
  - jitter after `T`: `t, ev := tl.T(x + draw)\n\treturn clock.Next(t), ev` → `t, ev := tl.T(x)\n\treturn clock.Next(t + draw), ev`;
  - `drawPass` without `PassBase`;
  - `realized`'s `Start` from the zero time instead of `start`;
  - `End` for a pause as `Start + Into`;
  - `tally.add` dropping the second sender.

  Then re-run the unit rows of `replay.tsv` on `schedule.go` and `step.go`, from a scratch TSV: all KILLED. The live rows on `step.go` run in Task 9.
- [ ] **Step 9: Commit** `Conditions: StepWith shapes a call, the senders count each event's records, Step and StepUntil stay plain`.

### Task 3: The fit checks, the readings, the schema text and validate

**Files:**
- Modify:
  - `internal/config/config.go`, `internal/config/config_test.go`;
  - `schema/understudy.schema.json`, the descriptions only;
  - `examples/understudy.yaml`: the pause moves from `at: 25m` to `at: 15m`, with its comment unchanged;
  - `cmd/understudy/main.go`, `cmd/understudy/main_test.go`.
- Rows go in `conditions.tsv`.

**Interfaces:**
- Produces:

  ```go
  // Span is an event read as durations: At from each keep-up step's window start, in step time
  // (S1, R3); a pause's Pause, or a burst's Compress and Into.
  type Span struct{ At, Pause, Compress, Into time.Duration }
  func (e Event) Span() (Span, error) // time.ParseDuration on at, and on pause or burst
  func (s Span) End() time.Duration   // At + Pause, or At + Into

  // Fit is what source.conditions must fit: the file's own timing at Load, and the run's at
  // preflight, whose answer wins (Rulings R13, S5).
  type Fit struct {
  	Step      time.Duration // the measured window (stepMinutes, or the run's Timing.Step)
  	Window    time.Duration // source.window's length, in recorded time
  	Multiples []float64
  	Scrape    time.Duration // ScrapeInterval: a window needs two scrapes
  }
  // CheckFit gives "field: message" (fieldErrors' form) for each refusal, in event order. A nil cd gives nil.
  func (cd *Conditions) CheckFit(f Fit) []string
  // Readings is one line per event (S8): in recorded time when recsPerSec is 0 (validate), in records otherwise (preflight).
  func (cd *Conditions) Readings(multiples []float64, recsPerSec float64) []string
  ```

- `CheckFit`, in this order:
  1. An event whose `Span()` fails gives `source.conditions.events[i].<at|pause|burst>: <ParseDuration's error>`, and `CheckFit` returns at once.
  2. For each event, the shape checks (`into` > 0, `into` < `compress`, `pause` > 0).
  3. Order and overlap (S7).
  4. With `loop: false`:
     - the shortest pass is `P = Window/max(Multiples) − Σ bursts' (compress − into)`;
     - `P < 2×Scrape` refuses with the `loop` message;
     - an event ending after `P×9/10` refuses with the once tail message (S2 with R14).
  5. With `loop: true`: an event ending after `Step×9/10` refuses with the looped tail message (R14).
- **Planner ruling:** Load and preflight both check `loop: false` at the highest multiple. S2 says validate checks against 1×. But the window and the multiples are the same at Load and preflight, so checking the highest at both gives the same answer. Cost if wrong: validate refuses a file earlier than S2 meant, though preflight would refuse it anyway.
- **Load:** at the end, before `errs.err(path)`: `if c.Source.Mode == "mirror" && len(errs) == 0`, append `c.Source.Conditions.CheckFit(Fit{Step: time.Duration(*k.StepMinutes) * time.Minute, Window: to.Sub(from), Multiples: k.Multiples, Scrape: ScrapeInterval})`. Here `k` is `c.Tests.KeepUp`, after defaults, and `from` and `to` are the parsed window. `CheckFit` treats an empty `Multiples` as `[1]`.
- **Schema descriptions** (R18; no new keywords):
  - `at`: `Start time from the start of each keep-up step's measured window (after its warmup), in step time: wall-clock time at the step's multiple.`
  - `jitterMs`: `Random delay of 0 to jitterMs added to each record's send time before events; each partition still sends in log order. The seed is drawn per run and stored in run.json.`
  - `loop`: `Mirror only. true: repeat the window until the test step ends, so every keep-up step replays the same traffic; make the window just the peak. false: each keep-up step's window replays the window once and ends with it. Shadow mode must set false.`
  - `events`: `Keep-up steps only. Listed in order of at, not overlapping; each must end by nine tenths of the step's window (with loop: false, of one pass at the highest multiple).`
  - `pause`: `Hold the records due in this span, then send them all at its end.`
  - `burst`: ``Send `compress` of the step's traffic within `into`; everything after comes `compress − into` earlier.``
- **`validate`:** after the cluster line, when `cfg.Source.Conditions` isn't nil, print `event    <line>` for each `Readings(ku.Multiples, 0)` line, before the Unsupported check.
- **Planner ruling:** validate is offline (it reads no records), so S8's line there is in recorded time. S8's record counts and S3's warnings come at preflight (Task 4). Cost if wrong: `validate` shows seconds of the window, not records.

- [ ] **Step 1: Failing tests.**
  - `TestConditionsFit` (U10, S7, Review Focus 4), in `config_test.go`, calling `CheckFit` on hand-built `Conditions`. The base is `Fit{Step: 20m, Window: 10m, Multiples: [1, 5], Scrape: 5s}`, looped. Each row gives exactly the listed messages; "none" means nil. Every message starts `source.conditions.`, which the table leaves out.

    | Events (and changes to the base) | Want |
    |---|---|
    | burst at 1m, 60s into 60s | `events[0].burst: into (1m0s) must be shorter than compress (1m0s)` |
    | burst at 1m, 60s into 0s | `events[0].burst.into: must be longer than 0` |
    | pause at 1m for 0s | `events[0].pause: must be longer than 0` |
    | pause at 5m for 2m, burst at 6m (60s into 5s) | `events[1]: starts at 6m0s, before events[0] ends at 7m0s: events are listed in order of at and may not overlap` |
    | pause at 5m for 2m, burst at 7m (60s into 5s) | none (touching) |
    | pause at 10m for 1m, pause at 5m for 1m | `events[1]: starts at 5m0s, before events[0] ends at 11m0s: events are listed in order of at and may not overlap` |
    | pause at 0s for 10s | none (S1: the window's start) |
    | pause at 17m for 90s | `events[0]: ends at 18m30s, in the last tenth of the 20m0s window (after 18m0s): its flush or burst would land as the window closes` |
    | pause at 17m for 60s | none (ends at the boundary) |
    | burst at 17m59s, 60s into 2s | `events[0]: ends at 18m1s, in the last tenth of the 20m0s window (after 18m0s): its flush or burst would land as the window closes` |
    | loop false; pause at 1m45s for 10s | `events[0]: ends at 1m55s, in the last tenth of the shortest window (one pass at 5x: 2m0s): its flush or burst would land as the window closes` |
    | loop false; pause at 1m38s for 10s | none (ends at 1m48s) |
    | loop false; burst at 30s (30s into 10s), pause at 1m25s for 10s | `events[1]: ends at 1m35s, in the last tenth of the shortest window (one pass at 5x: 1m40s): its flush or burst would land as the window closes` |
    | loop false; Window 30s; no events | `loop: at 5x one pass of the 30s window lasts 6s, under the two scrape intervals (10s) a window needs` |
    | at `9999999999h`, pause 1s | `events[0].at: time: invalid duration "9999999999h"` |
    | a nil `*Conditions` | none |

  - `TestLoadChecksConditionsFit`:
    - `validMirror` with `conditions: {events: [{at: 25m, pause: 3m}]}` (default `stepMinutes` 20): Load's error contains `source.conditions.events[0]: ends at 28m0s, in the last tenth of the 20m0s window (after 18m0s)`.
    - The same at `at: 15m` loads.
  - `TestConditionsReadings` (S8). The events are a pause at 30s for 10s, and a burst at 1m, 60s into 5s. Multiples are [1, 5].
    - At rate 0:
      - `events[0]: pause at 30s for 10s of step time: holds 10s of the recorded window at 1x, 50s at 5x`
      - `events[1]: burst at 1m0s, 1m0s of step time's traffic into 5s: 1m0s of the recorded window at 1x, 5m0s at 5x`
    - At rate 100:
      - `events[0]: pause at 30s for 10s of step time: holds about 1000 records at 1x, 5000 at 5x`
      - `events[1]: burst at 1m0s, 1m0s of step time's traffic into 5s: about 6000 records at 1x, 30000 at 5x`
    - With multiples [1.5], the pause holds `15s of the recorded window at 1.5x`.
  - `TestRepoConfigsLoad` fails as it stands: the example's pause at 25m ends at 28m. That is the red for the fixture change.
  - `TestValidatePrintsEachEventInStepTime` (`main_test.go`):
    - Read `../../lab/m2-keepup.yaml` and replace `    loop: true\n` with `    loop: true\n    events:\n      - at: 30s\n        pause: 10s\n`. Write it to `t.TempDir()`.
    - `t.Setenv` `UNDERSTUDY_WINDOW_FROM` to `2026-12-05T10:00:00Z` and `…_TO` to `2026-12-05T10:03:00Z`.
    - Run `validate -c`. Stdout contains `event    events[0]: pause at 30s for 10s of step time: holds 10s of the recorded window at 1x, 20s at 2x, 30s at 3x, 50s at 5x`.
    - Don't assert the exit code: it is 1 until Task 5 deletes the Unsupported entry.
- [ ] **Step 2: Run** `go test -count=1 ./internal/config/ ./cmd/understudy/`. Expected: FAIL on the new assertions and on `TestRepoConfigsLoad`.
- [ ] **Step 3: Implement** per Interfaces. Then move the example's pause to `at: 15m`, and change the schema's descriptions.
- [ ] **Step 4: Run** `go test -count=1 ./internal/config/ ./cmd/understudy/`, then `make check`. Expected: PASS. `TestSchemaDefaultsAreTheLoadDefaults` (a pause at 1m) and `TestUnsupported` (a pause at 1m) still load.
- [ ] **Step 5: Mutation rows** in `conditions.tsv`, all KILLED:
  - the `into > 0` check removed;
  - `into < compress` made to accept equal;
  - the pause > 0 check removed;
  - the overlap's `<` → `<=` (touching refused) and the overlap check removed;
  - the looped tail's `>` → `>=` (the boundary refused), and that check removed;
  - the once pass at the lowest multiple instead of the highest;
  - the once pass without the bursts subtracted;
  - the scrape check's `2*` → `1*`;
  - the parse error's early return removed (the overflow row then gives a second message);
  - Load's `CheckFit` call → a comment;
  - `Readings`' records branch, and its recorded-time multiplier;
  - `validate`'s event loop → a comment.
- [ ] **Step 6: Commit** `Conditions: Load refuses events that don't fit the step, validate prints each event in step time`.

### Task 4: Preflight approves the conditions

**Files:**
- Create: `internal/run/conditions.go`, `internal/run/conditions_test.go`.
- Modify:
  - `internal/run/replaymode.go`: `preflightReplay`'s lines 148–150 and 158–166, `replayPlan`, and the `e.replay = &replayPlan{…}` line;
  - `internal/run/engine.go` (`Options`);
  - `internal/replay/producer.go`: one exported const.
- Rows go in `conditions.tsv`.

**Interfaces:**
- Consumes `config.Span`, `Fit`, `CheckFit` and `Readings` (Task 3), and `replay.Event`, `Jitter` and `Conditions` (Tasks 1–2).
- Produces:

  ```go
  // Options (engine.go), after Timing:
  	// Seed replaces the jitter seed preflight draws (Ruling R8): tests now, rerun (6.2) later. 0 draws one.
  	Seed uint64

  // replay/producer.go: S3's warning compares a pause's held records with the producer's buffer.
  const MaxBufferedRecords = maxBufferedRecords

  // shape is source.conditions as preflight approved them for keep-up's steps (R1). The zero
  // shape is none: every call is plain.
  type shape struct {
  	once   bool          // loop: false (R10)
  	jitter replay.Jitter // Seed and Max (jitterMs)
  	events []config.Span // config order; At from the window's start (S1)
  }
  func newShape(cd *config.Conditions, seed uint64) shape
  func (sh shape) looped(warmup time.Duration) replay.Conditions // a looped step's one call: events at warmup + At
  func (sh shape) warmup() replay.Conditions                     // a loop: false step's first call: jitter only
  func (sh shape) pass(passBase int) replay.Conditions           // its second: Once, events at At, PassBase
  func (sh shape) runSeed() *uint64                              // keep_up.seed: nil without jitter

  // replayPlan gains `shape shape`.
  func sessionWindow(from, to time.Time) replay.Schedule // Loop: true, always (R1)
  func (e *engine) preflightConditions(windowRecords int64, windowLength time.Duration) (shape, error)
  func flushWarnings(cd *config.Conditions, multiples []float64, recsPerSec float64) []string
  // ConditionParts names each condition once, for the preflight check, the terminal line and report.md.
  func ConditionParts(cd *config.Conditions, seed *uint64) []string
  func ConditionsSet(cd *config.Conditions) bool // jitterMs > 0, any event, or loop: false
  ```

- A `replay.Event` comes from a `Span` as `{At: off + sp.At, Pause: sp.Pause, Compress: sp.Compress, Into: sp.Into}`. `looped` uses `off` = the warmup, and `pass` uses 0. With no events, the `Events` slice is nil, so `newShape(nil, 0).looped(w)` is exactly `replay.Conditions{}`.
- `ConditionParts`, in order (durations from `Span`, so `15m` prints `15m0s`):
  - `jitter up to 20 ms`, plus ` (seed 99)` when `seed` isn't nil;
  - each event, in config order: `pause at 8s (3s)` or `burst at 14s (4s into 1s)`;
  - with `loop: false`: `each step's window replays the window once`.
- `preflightConditions`:
  1. When `!ConditionsSet(cd)`, it returns `shape{}` and nil, records no check and logs nothing.
  2. It runs `cd.CheckFit(config.Fit{Step: e.timing().Step, Window: windowLength, Multiples: ku.Multiples, Scrape: e.interval()})`. On any refusal, it records `e.check("conditions", "fail", "%s", strings.Join(errs, "; "))` and returns `fmt.Errorf("source.conditions: %s", …)`.
  3. Seed: `e.o.Seed`, or, when it is 0 and `jitterMs > 0`, `rand.Uint64() & (1<<53 - 1)` (`math/rand/v2`).
  4. It records `e.check("conditions", "pass", "%s; keep-up steps only", strings.Join(ConditionParts(cd, sh.runSeed()), ", "))`.
  5. It logs each `cd.Readings(ku.Multiples, rate)` line as `e.logf("  %-4s %-22s %s", "", "", line)`, where `rate` is `windowRecords / windowLength.Seconds()`.
  6. It records `e.check("conditions", "warn", "%s", w)` for each `flushWarnings` line.
- `flushWarnings`: per pause, the records held at the highest multiple are `rate × max × pause.Seconds()`. Above `replay.MaxBufferedRecords`, it gives:
  `events[0]: the pause holds about 60000 records at 2x, more than Understudy's producer buffers (50000 records, or 32 MB): its flush will queue in Understudy's own producer and show up as send delay`
  - **Planner ruling:** S3 also asks for held bytes against 32 MB and 256 MB. Preflight reads no records, so it has no record size: the bytes estimate isn't built, and the warning names the 32 MB limit. Cost if wrong: a pause of fewer than 50,000 large records that overflows 32 MB gets no warning before the run. Its step reason still names the flush (S3's in-step half, Task 6).
- `preflightReplay`:
  - Lines 148–150 become `sched := sessionWindow(from, to)`, with the comment `// Catch-up, broker-loss and no-loss's drain replay this plain looped window; keep-up's steps add source.conditions per call (Ruling R1).`
  - Lines 158–166 (the highest multiple's `Check(tm.Warmup + tm.Step)`) become `sh, err := e.preflightConditions(ranges.Offsets(), to.Sub(from))`, which returns on error.
  - `replayPlan{…}` gains `shape: sh`.
  - `CheckSameTraffic` doesn't change.

- [ ] **Step 1: Failing tests** in `internal/run/conditions_test.go`. Add a helper `conditionsConfig(t, conditions, multiples string) *config.Config`: a mirror YAML (as `engine_test.go` writes one) with that `conditions:` body, loaded with `config.Load` from `t.TempDir()`.
  - `TestShapeCalls`: `newShape(cd, 7)` with jitter 20, a pause at 8s for 3s, and a burst at 14s (4s into 1s):
    - `looped(5s)` has events at 13s and 19s, `Jitter{7, 20ms}`, `!Once` and `PassBase` 0;
    - `warmup()` has no events, `Jitter{7, 20ms}` and `!Once`;
    - `pass(3)` has `Once`, events at 8s and 14s, and `PassBase` 3;
    - `newShape(nil, 0).looped(5s)` is `replay.Conditions{}`;
    - `runSeed()` is nil without jitter, and points to 7 with it.
  - `TestSessionWindowAlwaysLoops` (U14):
    - `sessionWindow(from, from+10m)` has `Loop` true, `Length` 10m, the zero Timeline and `JitterMax` 0.
    - A config with `loop: false` changes nothing: the function never sees it.
  - `TestConditionParts`:
    - the shape above, with seed 99: `[jitter up to 20 ms (seed 99) pause at 8s (3s) burst at 14s (4s into 1s)]`;
    - `loop: false` alone: `[each step's window replays the window once]`;
    - nil seed: `jitter up to 20 ms`.
  - `TestFlushWarnings`. The rate is 10,000/s, with multiples [1, 2]:
    - a pause of 3s gives the exact line above;
    - at 8,333/s, 49,998 records give none;
    - a burst gives none.
  - `TestPreflightConditions` (U11, S3, S8, Review Focus 5). Use `e := &engine{o: Options{Timing: Timing{Warmup: 5s, Step: 20s}, Out: &out}, r: &Result{}, cfg: cfg}` and call `preflightConditions(1000, 10s)`, with multiples [1, 2]. Load accepts every config below (`stepMinutes` 20).
    - **pause at 8s for 3s:** nil error. The checks are `[{conditions pass "pause at 8s (3s); keep-up steps only"}]`. `out` contains `events[0]: pause at 8s for 3s of step time: holds about 300 records at 1x, 600 at 2x`.
    - **pause at 15s for 3s:** passes (it ends at 18s, the boundary).
    - **pause at 17s for 2s:** an error, and one `fail` check whose detail is `source.conditions.events[0]: ends at 19s, in the last tenth of the 20s window (after 18s): its flush or burst would land as the window closes`. Load accepted it: preflight's timing wins.
    - **jitter 20, `Options.Seed` 99:** the pass detail is `jitter up to 20 ms (seed 99); keep-up steps only`, and the shape's seed is 99.
    - **jitter 20, `Options.Seed` 0:** the seed is drawn, below 2⁵³ and not 0 (a 2⁻⁵³ chance; the test says so).
    - **records 100000 and pause at 8s for 3s:** one more check, `{conditions warn "events[0]: the pause holds about 60000 records at 2x, …"}`.
    - **no `conditions` block, `conditions: {}`, and `loop: true` only:** `shape{}`, no checks, and `out` is empty.
- [ ] **Step 2: Run** `go test -count=1 -run 'TestShapeCalls|TestSessionWindow|TestConditionParts|TestFlushWarnings|TestPreflightConditions' ./internal/run/`. Expected: FAIL on assertions.
- [ ] **Step 3: Implement** per Interfaces.
- [ ] **Step 4: Run** `go test -count=1 ./internal/run/ ./internal/replay/`, then `make check`. Expected: PASS, with the count.
- [ ] **Step 5: Mutation rows** in `conditions.tsv`, all KILLED:
  - `sessionWindow`'s `Loop: true` → `Loop: false`;
  - `looped`'s offset dropped (`off + sp.At` → `sp.At` in the looped case);
  - `pass` without `Once`, and without `PassBase`;
  - `runSeed` always non-nil;
  - `preflightConditions`'s `ConditionsSet` guard inverted;
  - its `CheckFit` call → nil;
  - the `Seed` override ignored;
  - the 53-bit mask dropped (the drawn seed's bound fails in about half of all draws, so run this row 3 times and report each result);
  - `flushWarnings`' `>` → `>=`, max → min of the multiples, and bursts counted;
  - each `ConditionParts` format.

  The live row for the `preflightConditions` call in `preflightReplay` is Task 8's.
- [ ] **Step 6: Commit** `Conditions: preflight re-checks the events against the run's timing, draws the seed, warns of a flush past the producer's buffer`.

### Task 5: Keep-up steps run under conditions; run.json schema 10

**Files:**
- Modify:
  - `internal/run/conditions.go`, `internal/run/conditions_test.go`;
  - `internal/run/replaymode.go`: `KeepUp`, and `keepUp`'s lines 300–301 and 309, plus one seed line;
  - `internal/run/keepup.go` (`Step`);
  - `internal/run/result.go`, `internal/run/result_test.go`;
  - `internal/config/config.go`: delete `Unsupported()`'s lines 809–814;
  - `internal/config/config_test.go` (`TestUnsupported`);
  - `readerskew.tsv` 31, `catchup.tsv` 115 and `brokerloss.tsv` 85; delete `config.tsv` 35, 74 and 75; add rows to `conditions.tsv`.

**Interfaces:**
- Consumes `shape` and its methods (Task 4), and `replay.Ran`, `StepWith`, `PassLength` and `Realized` (Task 2).
- Produces:

  ```go
  // stepper is the replayer as keepUpStep uses it; *replay.Replayer satisfies it.
  type stepper interface {
  	StepWith(ctx context.Context, multiple float64, step time.Duration, c replay.Conditions) (replay.Ran, error)
  	PassLength(multiple float64, c replay.Conditions) time.Duration
  }
  // keepUpStep replays one keep-up step at m under sh, and sets st's window and events (Rulings
  // R1, R10, S1, S2). It is the only caller of StepWith.
  func keepUpStep(ctx context.Context, rp stepper, sh shape, st *Step, m float64, tm Timing) error

  // Step (keepup.go), after GroupE2E:
  	Events []replay.Realized `json:"events,omitempty"`
  // KeepUp (replaymode.go), after Verdict:
  	Seed *uint64 `json:"seed,omitempty"` // the jitter seed: present only when jitterMs > 0 (R8, R15)
  ```

- `keepUpStep`:
  1. First, the default window: `st.WindowStart = st.Started.Add(tm.Warmup)` and `st.WindowEnd = st.WindowStart.Add(tm.Step)`.
  2. **Looped** (`!sh.once`): one call, `rp.StepWith(ctx, m, tm.Warmup+tm.Step, sh.looped(tm.Warmup))`, then `st.Events = ran.Events`, and it returns the error.
  3. **Once:**
     - `base := 0`.
     - When `tm.Warmup > 0`: `w, err := rp.StepWith(ctx, m, tm.Warmup, sh.warmup())`. On an error or `ctx.Err() != nil`, it returns that error. Otherwise `base = w.Passes`.
     - Then `c := sh.pass(base)`, `n := rp.PassLength(m, c)` and `ran, err := rp.StepWith(ctx, m, n+sh.jitter.Max, c)`.
     - When `ran.Started` isn't zero: `st.WindowStart = ran.Started.UTC()` and `st.WindowEnd = st.WindowStart.Add(n)`.
     - Then `st.Events = ran.Events`, and it returns `err`.
- `keepUp`:
  - Right after its opening `e.logf("keep-up: …")`: `r.KeepUp.Seed = p.shape.runSeed()`.
  - In the loop, delete lines 300–301. Replace line 309 with `serr := keepUpStep(ctx, s.rp, p.shape, &st, m, tm)`. Nothing else moves.
- `ResultSchemaVersion = 10`. Its comment gains, exactly: `10: keep_up.seed (the jitter seed, when source.conditions.jitterMs > 0) and steps[].events (each source.conditions event as it ran in that keep-up step: kind, start, end, and the records it held or sent).`
- `Unsupported()` (R18): delete both conditions entries. Shadow's own entry stays.

- [ ] **Step 1: Failing tests.**
  - `TestKeepUpStepCalls` (`conditions_test.go`). A fake `stepper` records each call `(m, step, c)` and returns scripted `Ran`s; its `PassLength` returns 100s. It can cancel the test's ctx during its first call. `Started` is `T0` (UTC); `tm` is `{Warmup: 5s, Step: 20s}`; the shape has jitter `{7, 20ms}` and a pause at 8s for 3s.
    - **Looped:**
      - one call: step 25s, `c.Events[0].At` 13s, `c.Jitter` `{7, 20ms}`, `!c.Once`;
      - the window is `[T0+5s, T0+25s]`;
      - `st.Events` is the fake's.
    - **Once, warmup 5s.** The fake's first `Ran` has `Passes: 3`; its second has `Started: T0+5.2s` and one `Realized`.
      - Call 1: step 5s, no events, jitter, `!Once`.
      - Call 2: `Once`, events at 8s, `PassBase` 3, step 100.02s.
      - The window is `[T0+5.2s, T0+105.2s]`, and `st.Events` is call 2's.
    - **Once, no warmup** (Review Focus 2): one call, with `PassBase` 0. The window starts at that call's `Started`.
    - **Once, stopped in the warmup** (Review Focus 3): the fake cancels ctx during call 1. One call only. The window stays `[T0+5s, T0+25s]`, and `st.Events` is nil.
    - **No conditions** (`shape{}`): one call, step 25s, with `c` equal to `replay.Conditions{}` (S6: the plain call).
  - `TestConditionsReachOnlyKeepUpSteps` (U14), in the style of `TestGroupIsTimedOnlyInKeepUpSteps`. It parses the package's non-test `.go` files and requires:
    - every call whose selector is `StepWith` is inside the `FuncDecl` `keepUpStep`, and there is at least one;
    - `keepUpStep` is called only from `keepUp`, exactly once.
  - `TestResultSchemaVersionIs10`: rename from `…Is9`, wanting 10.
  - `TestConditionsJSON` (U15):
    - `KeepUp{}` marshals with no `seed` key. With `Seed` pointing to 0, it writes `"seed":0`.
    - A `Step` with `Events: [{pause, 12:00:08Z, 12:00:11Z, 600}]` writes `"events":[{"kind":"pause","start":"2026-12-22T12:00:08Z","end":"2026-12-22T12:00:11Z","records":600}]`.
    - A nil `Events` writes no `events` key.
  - `TestUnsupported` (U12), its mirror cases at `config_test.go:602-620`:
    - `stretch` (`loop: false`) and `events` (a pause at 1m) each give `len(u) == 0`;
    - a mirror config with `jitterMs: 20`, an event and `loop: false` gives `len(u) == 0`;
    - the "only loop is built" and "loop: false is not built" expectations are deleted;
    - `examples/understudy.yaml`'s `Unsupported()` has no entry starting `source.conditions`.
- [ ] **Step 2: Run** `go test -count=1 -run 'TestKeepUpStepCalls|TestConditionsReach|TestResultSchemaVersionIs10|TestConditionsJSON' ./internal/run/` and `go test -count=1 -run TestUnsupported ./internal/config/`. Expected: FAIL on assertions.
- [ ] **Step 3: Implement** per Interfaces, and update the three schema rows.
- [ ] **Step 4: Run** `go test -count=1 ./internal/run/ ./internal/config/ ./cmd/understudy/`, then `make check`. Expected: PASS, with the count. `TestGroupIsTimedOnlyInKeepUpSteps` still passes.
- [ ] **Step 5: Mutation rows.** Delete `config.tsv` 35, 74 and 75. Add to `conditions.tsv`, all KILLED:
  - `keepUpStep`:
    - `sh.looped(tm.Warmup)` → `sh.looped(0)`;
    - `sh.pass(base)` → `sh.pass(0)`;
    - `n+sh.jitter.Max` → `n`;
    - `st.WindowStart = ran.Started.UTC()` → a comment;
    - `st.WindowStart.Add(n)` → `st.WindowStart.Add(tm.Step)`;
    - `if tm.Warmup > 0 {` → `if true {`;
    - the ctx check after call 1 removed;
    - the looped `st.Events = ran.Events` → a comment;
  - `const ResultSchemaVersion = 10` → `= 9`;
  - the `events` JSON name, and `seed`'s `omitempty` dropped;
  - `_, _ = s.rp.StepWith(ctx, 1, 0, replay.Conditions{})` inserted after `catchup.go`'s `s.rp.StepUntil(ctx, until, 1,` line, and again after `brokerloss.go`'s `StepUntil` call line, each anchored on that whole line (both killed by `TestConditionsReachOnlyKeepUpSteps`);
  - each deleted `Unsupported` entry restored, anchored on `add("flink: not built yet")\n\t}` (killed by `TestUnsupported`).

  The live rows (`r.KeepUp.Seed = p.shape.runSeed()` → a comment; `keepUpStep`'s call in `keepUp`) are Task 8's.
- [ ] **Step 6: Commit** `Conditions: keep-up steps run under source.conditions, loop: false replays the window once per step; run.json schema 10`.

### Task 6: The verdict suffix, the flush reason, the terminal line and report.md

**Files:**
- Modify:
  - `internal/run/conditions.go`, `internal/run/conditions_test.go`;
  - `internal/run/replaymode.go`: `keepUp` gains three lines and changes one;
  - `internal/report/markdown.go`, `internal/report/report_test.go`.
- Rows go in `conditions.tsv`.

**Interfaces:**
- Consumes `ConditionParts`, `ConditionsSet` (Task 4), `Step.Events` and `KeepUp.Seed` (Task 5).
- Produces:

  ```go
  // flushReason appends to a step that didn't pass one reason per pause that held records (S3):
  // attribution, never a status change.
  func flushReason(v StepVerdict, events []replay.Realized, delay hdr.Latency) StepVerdict
  func conditionsSentence(cd *config.Conditions) string        // R16's verdict suffix; "" without conditions
  func keepUpVerdict(steps []Step, cd *config.Conditions) string // verdictLine(steps), plus the suffix when a step ran
  func conditionsLine(cd *config.Conditions, seed *uint64) string // R16's terminal line; "" without conditions
  ```

- **`flushReason`:** for each `pause` with `Records > 0`, when `v.Status != "pass"`, append `the pause's flush of 60000 records queued in Understudy's producer: send delay p99 1840 ms`. The delay is `%.0f ms`, or `n/a` when `!delay.OK`.
- **`conditionsSentence`:**
  - The parts, in order:
    - `jitter up to 20 ms`;
    - `a burst` or `2 bursts`;
    - `a pause` or `3 pauses`;
    - `the window replayed once per step`.
  - Join them as "a, b and c", then return `" Steps ran under source.conditions: " + join + "."`.
- **`conditionsLine`:** `keep-up: conditions on every step, timed from each window's start: ` + `strings.Join(ConditionParts(cd, seed), ", ")` + `; catch-up and broker-loss replay without them`.
- **`keepUp`:**
  - After the opening log line and the seed line: `if line := conditionsLine(cfg.Source.Conditions, r.KeepUp.Seed); line != "" { e.logf("%s", line) }`.
  - On a new line after `st.Verdict = stepVerdict(…)`: `st.Verdict = flushReason(st.Verdict, st.Events, st.Send.Delay)`.
  - `r.KeepUp.Verdict = verdictLine(steps)` → `r.KeepUp.Verdict = keepUpVerdict(steps, cfg.Source.Conditions)`.
- **report.md, `keepUpMarkdown`.**
  - When `run.ConditionsSet(r.Config.Source.Conditions)`, a line goes right after the "Replayed …" line: `Each keep-up step ran under source.conditions, timed from its window's start: <ConditionParts joined ", "; seed r.KeepUp.Seed>. Catch-up and broker-loss replay without them.` With `loop: false`, it adds ` Windows differ in length by multiple (steps.csv's window_seconds).`
  - After the group E2E note:
    - when any step has `Events`, a bold line `**Conditions per step**`, a blank line, then the table:

      ```
      | Step | Multiple | Event | From | To | Records |
      |---|---|---|---|---|---|
      | 0 | 1x | pause 3s, then flush | 12:00:13.000Z | 12:00:16.000Z | 600 |
      | 0 | 1x | burst 4s into 1s | 12:00:19.000Z | 12:00:20.000Z | 200 |
      ```

      - The Event text comes from config event i (the events are in config order).
      - Times use `Format("15:04:05.000Z")` on UTC.
      - The table ends with a blank line.
    - When `ConditionsSet`, this note, then a blank line:

      `Conditions shape keep-up's steps only, timed from the start of each step's window: catch-up, broker-loss and no-loss's drain replay without them. A pause holds the records due during it and sends them at its end, in each partition's order; a burst sends compress of the step's traffic within into and brings the rest forward. Jitter delays each record by up to jitterMs before either, and since a partition never sends a record before the one ahead of it, jitter wider than a partition's gap between records clumps them. Send delay is measured against the shaped schedule. Time to ack and E2E start when a record is handed to Understudy's producer, so a pause's hold is in neither; a flush that fills the producer's buffer (50,000 records or 32 MB) shows as send delay and in the kept schedule, and what waits in the buffer is in time to ack and E2E too. Steps are judged as usual.`

- **Planner ruling:** the note doesn't write S3's "ack latency is almost blind to it". `Producer.Send` takes `sentAt` before `Produce`, and that includes any block, so time to ack and E2E include buffer queueing. R11 says so too. Task 8's flush test logs both p99s. Cost if wrong: one sentence of the note.

- [ ] **Step 1: Failing tests.**
  - `TestFlushReason` (`conditions_test.go`):
    - a `fail` with a pause of 60000 and a send-delay p99 of 1840 ms gets the exact reason appended last, and the earlier reasons are kept;
    - `inconclusive` gets it too;
    - `pass` is unchanged;
    - a pause of 0 records, or only a burst, adds nothing;
    - `!delay.OK` reads `send delay p99 n/a`;
    - the status never changes.
  - `TestKeepUpVerdictSuffix` (U15, Review Focus 5):
    - with steps from `TestCapacityAndVerdict`'s cases, `keepUpVerdict(steps, nil)`, `(steps, &{Loop: &true})` and `(steps, &{})` with `Loop` defaulted all equal `verdictLine(steps)` byte for byte;
    - jitter 20, a burst and a pause end in ` Steps ran under source.conditions: jitter up to 20 ms, a burst and a pause.`;
    - `loop: false` alone ends in `…: the window replayed once per step.`;
    - two pauses end in `…: 2 pauses.`;
    - no steps give `⚠️ No keep-up step ran.` with no suffix.
  - `TestConditionsLine`: the full line for seed 99 with the pause and the burst. Without conditions, it is `""`.
  - `TestKeepUpConditionsSentence` (`report_test.go`): `keepUpSample()` with conditions (jitter 20, a pause at 8s for 3s, a burst at 14s, 4s into 1s) and `KeepUp.Seed` 99. Markdown contains `Each keep-up step ran under source.conditions, timed from its window's start: jitter up to 20 ms (seed 99), pause at 8s (3s), burst at 14s (4s into 1s). Catch-up and broker-loss replay without them.` With `loop: false`, it also contains ` Windows differ in length by multiple (steps.csv's window_seconds).`
  - `TestKeepUpConditionsTable`: with two steps (1x and 2x) carrying `Events`, Markdown contains the header, both of step 0's rows above, and step 1's rows with `2x`. The note is present.
  - `TestKeepUpWithoutConditionsIsUnchanged` (Review Focus 5): `keepUpSample()` with no conditions, and with `loop: true` only. Markdown contains none of `source.conditions`, `Conditions per step` or `Conditions shape`.
- [ ] **Step 2: Run** `go test -count=1 -run 'TestFlushReason|TestKeepUpVerdictSuffix|TestConditionsLine' ./internal/run/` and `go test -count=1 -run 'TestKeepUpConditions|TestKeepUpWithoutConditions' ./internal/report/`. Expected: FAIL on assertions.
- [ ] **Step 3: Implement** per Interfaces.
- [ ] **Step 4: Run** `go test -count=1 ./internal/run/ ./internal/report/`, then `make check`. Expected: PASS, with the count. `TestKeepUpOutputs`, `TestStepsCSVKeepsItsColumns` and every `verdictLine` test pass unchanged: that is R17's and R16's "unchanged without conditions".
- [ ] **Step 5: Mutation rows** in `conditions.tsv`, all KILLED:
  - `flushReason`'s status guard → always;
  - its kind check → any kind;
  - its `Records > 0` → `>= 0`;
  - `keepUpVerdict` adding the suffix with no steps, and adding it always;
  - each `conditionsSentence` part, and the "and" join;
  - `conditionsLine`'s guard;
  - the report sentence's guard, the table's guard, the note's guard, the table's UTC, and the `loop: false` addition.

  Then re-run, from a scratch TSV, the existing rows on `markdown.go` in `keepup.tsv`, `run-report.tsv` and `readerskew.tsv`: all KILLED.
- [ ] **Step 6: Commit** `Conditions: the verdict, the terminal and report.md say when steps ran under conditions; a failed step names its pause's flush`.

### Task 7: Live known answers at the replay level (L1–L4)

**Files:**
- Modify `internal/replay/live_integration_test.go`.
- Rows go in `conditions.tsv`.

**Interfaces:**
- Consumes `StepWith`, `PassLength`, `Conditions`, `Ran` and `Realized` (Task 2), and the existing `liveBootstrap`, `liveTopics`, `seedWindow` and `liveConfig`.
- Add a helper `liveShaped(t, ctx) *shapedRig`. It does the setup of `TestLiveShortStepSendsOnlyWhatFits`, with `Window: Schedule{From, Length, Loop: true}`, and records the target's end offsets before any send. The rig's fields are `rp`, `prod`, `stats`, `cl`, `dst` and `ends map[int32]int64`.
- Add a helper `wholeSeconds(from, to time.Time) []int64`: the unix seconds u with `u ≥ ceil(from)` and `u+1 ≤ to`. A second missing from `stats.Seconds()` counts as 0.
- Every timing assertion logs its numbers, so a near miss shows.

- [ ] **Step 1: The tests.** Each runs `rp.StepWith`, then `prod.Close(10 * time.Second)`.
  - `TestLivePauseHoldsThenFlushes` (L1): 1×, a 12s call, `Conditions{Events: []Event{{At: 4s, Pause: 4s}}}`.
    - At least 3 whole seconds lie in `[Started+4s, Started+8s)`, and each has `Sent` 0 and `Scheduled` 0.
    - The second before the pause has `Sent > 0`: a non-empty series.
    - The realized pause holds 397–403 records.
    - The second holding `Started+8s`, plus the next, sent at least that many.
    - `stats.Window(0, 1<<62).Delay.Max < 1000` ms: the hold isn't send delay.
    - Scheduled 1197–1203.
    - ±3 because the 400 and 1,200 are exact by the schedule; the slack only absorbs a record at a pass edge read after the call's end.
  - `TestLiveBurstCompresses` (L2): 1×, 12s, a burst `{At: 3s, Compress: 6s, Into: 2s}`.
    - The realized burst holds 597–603.
    - Every whole second in `[Started+3s, Started+5s)` sent 270–330.
    - Every whole second in `[Started+5s, Started+12s)` sent 90–110.
    - Scheduled 1597–1603.
  - `TestLiveOnceReplaysTheWindowOnce` (L3): 3×, `c := Conditions{Once: true, Jitter: Jitter{Seed: 1, Max: 50ms}}`, and a call of `rp.PassLength(3, c) + 50ms` (1.05s).
    - Scheduled, sent and acked are each exactly 300.
    - `prod.PastStepEnd()` is 0.
  - **Planner ruling:** L3 adds jitter and the 50 ms. Without them the call is exactly one pass, and `Passes` is 1 whether or not it honours `loop: false`. Then the spec's known-bad couldn't fail. Cost if wrong: none; it only strengthens L3.
  - `TestLiveJitterKeepsPartitionOrder` (L4): 1×, `c := Conditions{Once: true, Jitter: Jitter{Seed: 1, Max: 200ms}}`, and a call of `PassLength(1, c) + 200ms`. Each partition's records are 30 ms apart.
    - Read `dst` back from `ends` (as `TestLiveReplayRoundTrip` does). All 300 records arrive.
    - Per partition, the `seq` headers strictly increase with the target offset.
    - The step's send-delay max is under 100 ms.
  - **Planner ruling:** the spec's L4 known-bad (the clock removed) can't invert sends. One goroutine per partition sends in loop order, whatever the due times say. Without the clock, a record behind a long draw is sent after it and measured late: about 170 ms of send delay with 200 ms of jitter against 30 ms gaps. So L4 bounds the delay, and the order check stays as the end-to-end property. Cost if wrong: if the lab's scheduler noise passes 100 ms, L4 flakes. Widen it only with that run's numbers written beside the bound.
- [ ] **Step 2: Prove each test can fail.** Leak and quota checks first. Then run each of Step 4's rows once, from a scratch TSV. Expected: KILLED on the named assertion. Paste the failure lines.
- [ ] **Step 3: Run them 3 times on the real code:** `UNDERSTUDY_IT_BOOTSTRAP=localhost:9092 go test -tags integration -count=3 -run '^(TestLivePauseHoldsThenFlushes|TestLiveBurstCompresses|TestLiveOnceReplaysTheWindowOnce|TestLiveJitterKeepsPartitionOrder)$' -v ./internal/replay/`. Expected: PASS 3 of 3. Paste the logged numbers.
- [ ] **Step 4: Mutation rows** in `conditions.tsv`, each `integration` with its test's `-run ^…$`, each run 3 times, all KILLED. Leak and quota checks after.
  - L1:
    - the pause mapped to identity (`if y < s+e.Pause {` → `if false {`): about 100 sends in each inside second;
    - the flush spread (`return e.At + e.Pause, i` → `return y - g + e.Pause, i`): no second holds 400.
  - L2: the slope inverted; `T`'s `g += e.Compress - e.Into` → a comment, with Task 1's anchored `old` (the total stays near 1,200).
  - L3: `if !s.Loop {` → `if false {` (the second pass's records count past the end).
  - L4: the clock removed in `shapedAt`.
  - The sender's count: `held[ev]++` → a comment (L1's realized count is 0).
- [ ] **Step 5: Commit** `Conditions: live known answers, a pause holds then flushes, a burst compresses, loop: false replays once, jitter keeps order`.

### Task 8: Live known answers at the engine level (L5, S4)

**Files:**
- Create `internal/run/conditions_integration_test.go` (`//go:build integration`).
- Modify `internal/run/lag_integration_test.go`: `mirrorSetup` gains `conditions string` (the YAML under `conditions:`; empty keeps `    loop: true\n`) and `p99Ms float64` (0 keeps 200). The body template uses them; nothing else changes.
- Rows go in `conditions.tsv`.

**Interfaces:**
- Consumes `lagMirrorWith`, `deleteGroupAfter`, `Options.Seed`, `Step.Events`, `KeepUp.Seed` and `r.Series`.

- [ ] **Step 1: The tests.**
  - `TestLiveConditionsShapeEveryStep` (L5):
    - **Setup:** `lagMirrorWith(t, mirrorSetup{name: "it-conditions", members: 1, seed: seedWindow, multiples: "[1, 2]", noLoss: true, conditions: "    jitterMs: 20\n    events:\n      - at: 8s\n        pause: 3s\n      - at: 14s\n        burst: {compress: 4s, into: 1s}\n"})`.
    - **Run:** `Execute` with `Timing{Warmup: 5s, Step: 20s}` and `Seed: 424242`, in a 5-minute ctx. Then `deleteGroupAfter`.
    - **Assert:**
      - the status is `complete`, `SchemaVersion` 10, and `*r.KeepUp.Seed` is 424242;
      - there are two steps, 1x and 2x;
      - each step has 2 events, `pause` then `burst`, each with `Records > 0`, and each `Start` within 100 ms of `WindowStart + at`;
      - the 2x step's pause records are 1.8–2.2 times the 1x step's;
      - in each step, the series' `replay`/`sent` points are 0 or absent for every whole second in `[WindowStart+8s, WindowStart+11s)`, and there are at least 2 such seconds;
      - in each step, some whole second of its window has `sent > 0`;
      - `r.NoLoss.Status == "pass"` and `Lost == 0`;
      - `r.KeepUp.Verdict` ends with ` Steps ran under source.conditions: jitter up to 20 ms, a burst and a pause.`
    - **Log** each step's event starts against `WindowStart + at`, their records, and the inside seconds' values.
  - **Planner ruling:** under S1, L5 compares the events with `window_start + at`, not `started + at`, and needs no `warmupMinutes`/`stepMinutes` override. The default 20-minute step fits the events at Load.
  - `TestLiveFlushPastTheBufferIsNamed` (S4):
    - **Setup:** `lagMirrorWith(t, mirrorSetup{name: "it-flush", members: 0, seed: 30 * time.Second, multiples: "[30]", p99Ms: 1, conditions: "    events:\n      - at: 4s\n        pause: 10s\n"})`. That holds about 200 × 30 × 10 = 60,000 records.
    - **Run:** `Timing{Warmup: 5s, Step: 20s}`.
    - **Assert:**
      - `r.Preflight.Checks` has a `conditions` `warn` containing `more than Understudy's producer buffers`;
      - the step's pause `Records > 50000`;
      - its status isn't `pass`;
      - one reason starts with `the pause's flush of `.
    - **Log:** the step's send-delay p99, time-to-ack p99 and E2E p99, for Task 6's ruling.
  - **Planner ruling:** `p99Ms: 1` makes the step fail whatever the lab does (the 5 ms linger alone exceeds it), so the reason assertion can't flake on a fast flush. The size (30×, a 10s pause on a 30s window, members 0) keeps the load near 6 MB/s on the laptop.
- [ ] **Step 2: Prove each test can fail.** Run Step 4's first row of each test once, after the leak check. Expected: KILLED on its assertion.
- [ ] **Step 3: Run both 3 times:** `UNDERSTUDY_IT_BOOTSTRAP=localhost:9092 go test -tags integration -count=3 -run '^(TestLiveConditionsShapeEveryStep|TestLiveFlushPastTheBufferIsNamed)$' -v -timeout 20m ./internal/run/`. Expected: PASS 3 of 3. Paste the logs.
- [ ] **Step 4: Mutation rows** in `conditions.tsv`, each `integration`, each 3 times, all KILLED. Leak and quota checks after.
  - L5:
    - `keepUpStep`'s `sh.looped(tm.Warmup)` → `sh.looped(0)` (the events land in the warmup);
    - `r.KeepUp.Seed = p.shape.runSeed()` → a comment;
    - `keepUp`'s `serr := keepUpStep(…)` → `serr := keepUpStep(ctx, s.rp, shape{}, &st, m, tm)` (conditions never applied);
    - `st.Verdict = flushReason(…)` → a comment (killed by S4).
  - S4:
    - `preflightReplay`'s `e.preflightConditions(…)` call → `sh, err := shape{}, error(nil)`;
    - `flushWarnings`' warning call in `preflightConditions` → a comment.
- [ ] **Step 5: Commit** `Conditions: live known answers, every step has the same shape, a flush past the producer's buffer is named`.

### Task 9 (controller): Gates, the A/B, docs and the PR

Evidence goes in `/Volumes/Sidecar/understudy-sdd/s51/` (`gates/`, `aio/`, `ab/`). Before every measurement:
- check the top CPU (stray CRC ssh tunnels);
- run `docker events --since 10m`, or `docker ps -a` if it hangs: no other project's containers;
- wait on a PID, never on `pgrep -f`.

- [ ] **Step 1: `make check`** on the committed tree. Paste the count. `git diff main -- go.mod go.sum` prints nothing.
- [ ] **Step 2: All-in-one lab gates.** Leak and quota checks before, then:
  1. `make it-aio`, with its count: six more tests than `main`. `TestLiveKeepUpBracketsABrokerQuota` must still bracket.
  2. The six new live tests with `-count=3` (Tasks 7–8's commands). Paste their numbers.
  3. Leak and quota checks after.
- [ ] **Step 3: Mutation rows on the all-in-one lab.**
  - `conditions.tsv`, whole, once. Then its `integration` rows twice more (3 runs in all).
  - Every row this branch added or changed outside `conditions.tsv`, plus every row whose target file this branch changed. Generate the list with a copy of `s46/gates/changed_rows.py`. That covers:
    - `schedule.go`, `step.go` (with their `integration` rows, 3 times), `producer.go`;
    - `config.go`;
    - `replaymode.go`, `keepup.go`, `result.go`, `catchup.go` and `brokerloss.go`'s schema rows;
    - `markdown.go`;
    - `cmd/understudy/main.go`.
  - All KILLED, none BROKEN. Leak and quota checks after. Let the laptop sit 5 minutes before Step 4.
- [ ] **Step 4: Keep-up regression A/B (R19).**
  - On `lab/m2-keepup.yaml` (no conditions), run A (`main`, from a clean worktree) and then at once B (this branch), as `s46/ab/ab.sh` did. Before each: the leak check. Abort if catch-up isn't off or `brokerLoss` is named in either tree's yaml.
  - Compare with `python3 -I ladder_cmp.py B A`, a copy of `s45/ladder_cmp.py`:
    - it exits 0: statuses and reader connections are equal;
    - slower cells are in the same-code band, 10–16 of 32.
  - Above 16: one A/B rerun. Still above: a written diagnosis, and the slice stops for Jeremy.
  - S6's golden unit test is the exact proof that send times didn't move. This gate is the timing proof.
- [ ] **Step 5: `make test-s390x`**, with its count. `TestJitterDrawIsFrozen` and `TestPlainSendTimeIsTodays` must pass on big-endian.
- [ ] **Step 6: Docs.** `make check` after these, then commit `Docs: traffic conditions (5.1)`.
  - **README:**
    - Line 11 drops "traffic conditions other than looping the window (bursts, pauses, jitter);".
    - The Traffic conditions section's example moves its pause to `at: 15m`, as `examples/understudy.yaml` (Task 3) now does. Below it, say:
      - `at` counts from the start of each keep-up step's measured window, after its warmup, in step time at the step's multiple;
      - each event must end by nine tenths of the window;
      - only keep-up's steps are shaped;
      - jitter's seed is drawn per run and stored in `run.json` (`keep_up.seed`), with `steps[].events` holding each event as it ran;
      - `loop: false` makes each step's window replay the window once, so windows differ in length;
      - `validate` prints each event's reading.
  - **STATUS.md:**
    - Line 42 drops ", and traffic conditions other than `loop`".
    - Add a built bullet: keep-up steps under `source.conditions` (bursts, pause-then-flush, seeded jitter, `loop: false`), the fit checks at validate and preflight, the flush warning, `run.json` schema 10, and the report's conditions table.
  - **`docs/comparison.md`:** the replay row (line 11) adds: "Bursts, pause-then-flush and seeded jitter can be layered on the recorded timing (`source.conditions`)." `rerun` stays planned.
  - **`examples/understudy.yaml`:** check that the events' comments read right with `at` from the window's start.
  - **Confirm the Unsupported deletion (Task 5):** `grep -n 'only loop is built\|loop: false is not built' internal/config/config.go` prints nothing. Say so in the PR.
- [ ] **Step 7: Close out.**
  - Update HANDOFF.md, and the roadmap ledger `.superpowers/sdd/roadmap/progress.md` (5.1 done). Add as follow-ups:
    - the S3 bytes estimate (Task 4's ruling);
    - the spec's "Noticed, not in scope" items;
    - S4's measured ack-vs-send-delay split.
  - Push, and open the PR. The body carries:
    - the gate counts;
    - the live numbers ×3;
    - the mutation totals;
    - the A/B result;
    - the s390x count;
    - S4's logged p99s;
    - every Planner ruling in this plan.
