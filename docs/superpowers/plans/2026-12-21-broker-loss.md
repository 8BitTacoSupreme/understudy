# Broker-loss (M4 slice 4.5) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** In mirror mode, after keep-up and catch-up, broker-loss replays at 1×, asks the operator to restart one broker (typed `broker-loss` or `run --confirm broker-loss`), watches uncached cluster metadata every 1 s for the broker leaving and returning, and times the leave to full ISR on the `replayAs` topics. It judges per-second E2E p99 and failed sends over the event, giving pass, degraded, fail, inconclusive or not run. Understudy restarts nothing.

**Architecture:**
- `internal/run/brokerloss.go` holds the pure parts:
  - the poll (`brokerPoll`, `pollOf`) and the watcher that folds polls into the event times (`watch`);
  - the gates, the event latency, the behind-schedule split, and the verdict;
  - `engine.brokerLoss`, which runs one long 1× `StepUntil` on keep-up's session through baseline, prompt, wait, event and tail, then cancels it.
- `internal/run/confirm.go` gains the broker-loss prompt. `cmd/understudy` gains `--confirm`, and preflight gains a `broker-loss` check.
- `Result.BrokerLoss` (run.json schema 8), the report section, `summary.csv` columns, and the time-series phase labels.
- Live proof runs on the 3-broker lab through a new `make it-lab3`.

**Tech Stack:** Go 1.26, franz-go v1.22.3 (`kgo`, `kmsg`), kadm v1.20.0.

**Spec:** `docs/superpowers/specs/2026-12-21-broker-loss-design.md` (approved, `d670e33`). Read it first: it is the authority. Rulings R1-R9 and the designer's calls are binding. This plan only adds names, exact texts the spec leaves open, and test cases.

## Global Constraints

- Base: branch `broker-loss` off `main` `7eecba3` (PR #11 merged). The spec is `d670e33` on it.
- Test first:
  - Write the failing test.
  - See it fail for the right reason: the assertion names the missing behaviour, not an import error, a typo or zero tests collected.
  - Then write the code.
  - Then run, and paste the real output.
- Mutation-check every new or changed test.
  - Broker-loss rows go in a new `testdata/mutations/brokerloss.tsv`, with a header comment like `catchup.tsv`'s. It names the lab3 env for its `integration` rows: `UNDERSTUDY_IT_LAB3=1 UNDERSTUDY_IT_BOOTSTRAP=localhost:9092,localhost:9093,localhost:9094`.
  - Config rows go in `config.tsv`, CLI rows in `cli.tsv`, report rows in `run-report.tsv`, and replay rows in `replay.tsv`.
  - The format is in the `scripts/mutate.sh` header. Run only your new rows, from a scratch TSV under `$TMPDIR`: `bash scripts/mutate.sh <tsv>`.
  - Every row must be KILLED, none BROKEN. Run timing-dependent rows (every lab3 live row) 3 or more times.
  - `make check` also runs `scripts/mutation-targets.py`, which fails if any row's `old` text doesn't occur exactly once in its file. Pick targets that are unique.
- No `sed`, `awk`, shell redirection or scripted edits to tracked files: use the editor. The Edit tool drops trailing whitespace, so TSV rows end in a package or tag column, never a tab.
- Scripts start with `set -euo pipefail`.
- Gates:
  - **`make check`** prints the test count: read it. Darwin runs one more test than CI (`TestLoad1MatchesSysctl`).
  - **`make it-aio`** runs the live tests on the all-in-one lab.
  - **`make it-lab3`** (new, Task 5) runs the live tests on the 3-broker lab and prints its count. A skipped live test must be visible as a `WARN` line, never a silent pass.
  - Run the leak and quota checks clean before and after every live suite:
    - **all-in-one lab:** `docker exec -e KAFKA_OPTS= -e EXTRA_ARGS= -e JMX_PORT= -e KAFKA_JMX_OPTS= broker kafka-configs --bootstrap-server localhost:9092 --describe --entity-type clients` prints nothing;
    - **3-broker lab:** `docker compose -f lab/compose.yaml exec -e KAFKA_OPTS= broker-1 kafka-configs --bootstrap-server broker-1:29092 --describe --entity-type clients` prints nothing;
    - **both labs:** no `understudy-it-*` topics and no `understudy-` groups are left.
- Labs:
  - The all-in-one lab and the 3-broker lab use the same ports. Only the controller switches them (`down -v` is allowed).
  - Tasks 1-4 and 6 need no lab. Task 5 needs `lab/compose.yaml` up, and the controller brings it up before dispatching Task 5.
- Live tests (`//go:build integration`):
  - `TestLive*` tests need the all-in-one lab and this env: `UNDERSTUDY_IT_BOOTSTRAP=localhost:9092 UNDERSTUDY_IT_SASL_BOOTSTRAP=localhost:9095 UNDERSTUDY_IT_SASL_CA=$PWD/lab/aio/secrets/ca.pem UNDERSTUDY_IT_SASL_PASSWORD="$(/bin/cat lab/aio/secrets/sasl.password)"`. Never print that password.
  - Broker-loss's live tests are named `TestLab3…`, never `TestLive…`, so `make it-aio` (`-run TestLive`) never selects them.
  - Under `make it` (`-skip TestLive`), `TestLab3…` tests skip unless `UNDERSTUDY_IT_LAB3` is set. That is the one sanctioned skip, and `gotest-count.sh` prints it as a WARN line.
  - A test that creates topics or groups removes them in `t.Cleanup` with its own context.
- Understudy never restarts, stops or signals a broker: no `docker`, SSH or Kubernetes calls in non-test code. Only the lab3 test's injected operator runs `docker compose … restart`.
- Schema and Go types stay in step (`internal/config/schema_test.go`).
- Delete `Config.Unsupported()`'s broker-loss entry (`internal/config/config.go:824-826`) and update `TestUnsupported`. That happens in Task 5, not before, so no commit in between runs a mirror config with broker-loss on and silently does nothing.
- Outputs:
  - `run.json` schema goes to 8.
  - `summary.csv` columns are appended, never reordered.
  - Broker-loss writes nothing to `KeepUp.Steps`, `CatchUp`, `steps.csv` or catch-up's CSV cells: keep-up's and catch-up's results must not change (the regression gate).
- Nothing printed or written contains a credential.
- A broker-loss fail or degraded exits 0. Only no-loss exits 1.
- Symbols, used everywhere below:

  | Symbol | Meaning | Value / source |
  |---|---|---|
  | K | the recovery threshold | `*cfg.Thresholds.RecoverySeconds` s (default 120) |
  | limit | how long the event is watched | 2 × K |
  | P | the latency threshold | `*cfg.Thresholds.P99Ms` (default 100) |
  | poll | metadata poll interval and per-poll timeout | `brokerLossPoll = time.Second` |
  | gap | the longest allowed gap between successful polls in the event | `maxPollGap = 5 * time.Second` (over it: inconclusive) |
  | lookback | how far an ISR drop may precede the list absence | `isrDropLookback = 30 * time.Second` |
  | answer wait | the typed prompt's timeout | `brokerLossAnswerWait = 5 * time.Minute` |
  | leave wait | from confirmation to a broker leaving | `Timing.LeaveWait`, 0 meaning 5 min (`e.leaveWait()`) |
  | tail | after the event | `e.interval()` (`config.ScrapeInterval`, 5 s) |

- Commit per task on branch `broker-loss`, with the repo's noreply identity.
  - Never push: the controller pushes.
  - Never commit `.serena/`, `.planning/` or `.DS_Store`.
  - Don't commit this plan file unless the controller says to.

## Review Focus

1. **The operator restarts the broker before confirming, or the broker is already gone at the first poll.**
   - Expected: polling starts when the prompt is shown, or right after the baseline on the flag path. The baseline broker list is preflight's.
   - So a broker absent at the first poll is detected at that poll, and its clock start is never later than the first sign Understudy saw.
   - Test: Task 2, `TestWatchBrokerAbsentAtTheFirstPoll`.
2. **A poll in which a `replayAs` topic is missing or carries a topic error** (a leader election mid-flight, `UNKNOWN_TOPIC_OR_PARTITION`).
   - Expected: it counts as a failed poll. It is never "full ISR" and never "absent".
   - Test: Task 2, `TestPollOf`.
3. **The watched broker replicates no `replayAs` partition** (RF below the broker count).
   - Expected: "out of every ISR it replicates" is false when it replicates nothing, so no backdating happens.
   - Recovery still waits for its return to the broker list.
   - Test: Task 2, `TestWatchBrokerWithNoReplicas`.
4. **The broker flaps:** it returns, leaves again, then returns, before full ISR.
   - Expected: the last return counts, and the event isn't over until the broker is listed and the ISR is full in the same poll.
   - Test: Task 2, `TestWatchFlappingBroker`.
5. **Bootstrap host forms for the managed check:** `PKC-AB12.us-east-1.aws.confluent.cloud:9092` (upper case, with a port) is managed, and `kafka.confluent.cloud.example.com:9092` is not.
   - Test: Task 3, `TestManagedHost`.

---

### Task 1: Config and schema text

**Files:** `internal/config/config.go` (`Unsupported`, the `BrokerLoss` doc comment), `internal/config/config_test.go`, `schema/understudy.schema.json`; rows in `config.tsv`.

**Interfaces:**
- No new fields. `tests.brokerLoss.enabled` stays default false (`config.go:380`).
- `Unsupported` adds this text in observe mode with broker-loss on, exactly: `tests.brokerLoss: observe mode sends no load of Understudy's to measure during the event (set enabled: false)`. It goes right after catch-up's observe entry.
- The `tests.brokerLoss: not built yet` entry stays until Task 5.
- The `BrokerLoss` Go doc comment becomes `BrokerLoss: the operator restarts one broker; Understudy watches it and measures.`
- Schema descriptions:
  - `tests.brokerLoss.broker` becomes exactly `Broker ID the operator will restart; Understudy watches it. Unset: the first broker to leave.`
  - `thresholds.recoverySeconds` names broker-loss: `Broker-loss: seconds from a broker leaving until every replayAs partition has its full ISR again. It is watched for up to twice this.`
  - `thresholds.p99Ms` gains a sentence: `Broker-loss judges each second of its event against it too.`
  - Defaults and minimums are unchanged.

- [ ] **Step 1: Failing test.** In `TestUnsupported`, take `validObserve` with `brokerLoss:\n    enabled: true` and assert the list contains the observe text. The mirror example keeps listing `not built yet` for now.
- [ ] **Step 2: Run** `go test ./internal/config/ -run TestUnsupported`. Expected: FAIL (the text is missing).
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `go test ./internal/config/`. It includes the three schema drift tests and `TestRepoConfigsLoad`. Expected: PASS, with the count.
- [ ] **Step 5: Mutation rows** in `config.tsv`, one each, all KILLED:
  - the observe-mode condition;
  - the enabled condition;
  - the `add` (replace it with a comment).
- [ ] **Step 6: Commit** `Config: observe mode refuses broker-loss; schema text names the watcher`.

### Task 2: Detection (the poll and the watcher)

**Files:** Create `internal/run/brokerloss.go` and `internal/run/brokerloss_test.go`. Rows go in `brokerloss.tsv`.

**Interfaces:**
- The poll:

  ```go
  type partitionISR struct {
  	Topic     string
  	Partition int32
  	Replicas  []int32
  	ISR       []int32
  }
  type brokerPoll struct {
  	At         time.Time
  	Err        error          // a failed poll: never read as absent, present, short or full
  	Brokers    []int32        // the Metadata broker list
  	Partitions []partitionISR // every partition of the replayAs topics
  }
  ```

- `func pollOf(at time.Time, resp *kmsg.MetadataResponse, err error, topics []string) brokerPoll`. A request error, a topic missing from the response, a topic `ErrorCode != 0`, or a topic with no partitions sets `Err`. The message names the topic.
- Methods on `brokerPoll`:
  - `listed(id int32) bool`;
  - `full() bool`: no `Err`, and ISR == replicas as sets on every partition;
  - `short() int`: partitions whose ISR != replicas;
  - `outOfEveryISR(id int32) bool`: true when `id` is a replica of at least one partition and in none of those partitions' ISRs.
- The watcher:

  ```go
  type watch struct {
  	// set by newWatch
  	want    *int32        // tests.brokerLoss.broker; nil: the first broker to leave
  	initial []int32       // preflight's broker list
  	limit   time.Duration // 2 × K, counted from LeftAt
  	// results
  	Watched                                                  int32
  	Left, WrongBroker                                        bool
  	OtherLeft                                                []int32 // other initial brokers absent after the leave
  	IsrDroppedAt, DetectedAt, LeftAt, ReturnedAt, IsrFullAt  time.Time
  	PollErrors, Short                                        int // Short: at the last good poll
  	LongestGap                                               time.Duration // between good polls from DetectedAt
  }
  func newWatch(want *int32, initial []int32, limit time.Duration) *watch
  func (w *watch) add(p brokerPoll)
  func (w *watch) recovered() bool               // Left, listed again and full, in one poll
  func (w *watch) overLimit(now time.Time) bool  // Left && now.Sub(LeftAt) >= limit
  func (w *watch) finish(end time.Time)          // folds the gap from the last good poll to end into LongestGap
  ```

- The rules for `add`, in order (the spec's Detection section):
  1. A poll with `Err`: `PollErrors++` and nothing else.
  2. Before the leave, keep `dropAt map[int32]time.Time`: the first poll where each initial broker is `outOfEveryISR` while still listed. A `full()` poll clears the map.
  3. **The leave:** the first poll with an initial broker absent.
     - With `want` set and `*want` among the absent: watch `*want`.
     - With `want` set and `*want` not absent: watch the lowest absent id, and set `WrongBroker`.
     - With `want` nil: watch the lowest absent id.
     - Every other absent id goes in `OtherLeft`.
     - `DetectedAt` is this poll. When `dropAt[watched]` exists and `DetectedAt − dropAt ≤ lookback`, set `IsrDroppedAt = LeftAt = dropAt`. Otherwise `LeftAt = DetectedAt`.
  4. **After the leave:** any other initial broker absent is added to `OtherLeft` once.
     - The watched broker listed sets `ReturnedAt` when it is zero.
     - The watched broker absent again clears `ReturnedAt` and `IsrFullAt`.
     - The first poll that is listed and `full()` sets `IsrFullAt`.
     - `Short` is `short()` at each good poll.
     - `LongestGap` is the longest time between consecutive good polls at or after `DetectedAt`.

- [ ] **Step 1: Failing tests.** Build polls with a helper `poll(at, brokers, parts…)`. For `TestPollOf`, build `kmsg.MetadataResponse` values.
  - `TestPollOf`:
    - two topics, ISR in another order than the replicas: `full()`;
    - one partition short: `short() == 1`;
    - a topic missing from the response: `Err` names it;
    - topic `ErrorCode` 3: `Err` (Review Focus 2);
    - a request error: `Err`.
  - `TestOutOfEveryISR`:
    - 12 in no ISR of the 3 partitions it replicates: true;
    - in one ISR: false;
    - replicating nothing: false (Review Focus 3).
  - `TestWatchLeaveReturnFull`: polls every 1 s on `initial [11 12 13]`, want 12.
    - 12 absent at t=3, listed at t=13, short until t=16, full at t=17.
    - `DetectedAt` 3, `LeftAt` 3, `ReturnedAt` 13, `IsrFullAt` 17, and `recovered()`.
  - `TestWatchFailedPollIsNeverAbsent`:
    - an `Err` poll between good polls with 12 listed: no leave, `PollErrors` 1;
    - an `Err` poll while 12 is out: `ReturnedAt` stays zero.
  - `TestWatchClockStartsAtTheISRDrop`:
    - full at t=0, 12 out of every ISR but listed at t=1 and t=2, absent at t=3: `IsrDroppedAt` 1, `LeftAt` 1, `DetectedAt` 3;
    - absence alone gives `LeftAt == DetectedAt`, with `IsrDroppedAt` zero;
    - an ISR drop with 12 always listed is no leave: `Left` stays false;
    - a drop 31 s before the absence isn't used, and one exactly 30 s before is;
    - drop, then a full poll, then absence: the drop isn't used.
  - `TestWatchBrokerAbsentAtTheFirstPoll`: 12 absent in the first poll: `DetectedAt == LeftAt ==` that poll (Review Focus 1).
  - `TestWatchBrokerWithNoReplicas`: 12 replicates nothing, absent at t=3, listed at t=10. `IsrDroppedAt` is zero and `IsrFullAt` is 10, not earlier (Review Focus 3).
  - `TestWatchWhichBroker` (R2):
    - want 12, 12 leaves: watched 12, no flags;
    - want 12, 13 leaves first: watched 13, `WrongBroker`;
    - 12 leaves, then 11 is absent at t=8: `OtherLeft [11]`;
    - want nil, 13 leaves: watched 13;
    - want 12, 12 and 13 absent in the same poll: watched 12, `OtherLeft [13]`.
  - `TestWatchFlappingBroker`: listed at 13, absent at 14, listed at 20, full at 22. `ReturnedAt` 20, `IsrFullAt` 22 (Review Focus 4).
  - `TestWatchLimit`, with limit 240 s: `overLimit(LeftAt+240s)` is true, and `LeftAt+240s−1ms` is false.
  - `TestWatchLongestGap`: good polls at 3 and 9 with errors between: `LongestGap` 6 s. With `finish(end)` 7 s after the last good poll: 7 s.
- [ ] **Step 2: Run** `go test ./internal/run/ -run 'TestPollOf|TestOutOfEveryISR|TestWatch'`. Expected: FAIL (undefined).
- [ ] **Step 3: Implement** per Interfaces.
- [ ] **Step 4: Run** the tests above, then `go test ./internal/run/`. Expected: PASS.
- [ ] **Step 5: Mutation rows**, all KILLED:
  - in `pollOf`: the missing-topic and `ErrorCode` checks;
  - the `Err` early return in `add`;
  - the set comparison in `full`;
  - `outOfEveryISR`'s "replicates at least one" guard;
  - the `dropAt` clear on a full poll;
  - the lookback `<=` (to `<`) and its use (`LeftAt = DetectedAt` always);
  - R2's `*want` match, the `WrongBroker` set, and the `OtherLeft` append after the leave;
  - the `ReturnedAt` clear on re-absence;
  - `IsrFullAt` requiring "listed";
  - the `overLimit` `>=`;
  - the `LongestGap` update.
- [ ] **Step 6: Commit** `Broker-loss: metadata polls and the leave, return and full-ISR watcher`.

### Task 3: Gates, event latency and the verdict

**Files:**
- Modify: `internal/run/brokerloss.go`, `internal/run/brokerloss_test.go`, `internal/replay/producer.go`, `internal/replay/producer_test.go`.
- Rows go in `brokerloss.tsv` and `replay.tsv`.

**Interfaces:**
- `func managedHost(bootstrap []string) string`: the first host whose name, with the port stripped and lower-cased, ends in `.confluent.cloud`. `""` if none.
- `func brokerLossGate(bootstrap []string, brokers int, capacityLow float64) string`: `""` means run. Otherwise it returns the not-run reason, checked in this order, exactly:
  1. managed: `the target is Confluent Cloud (<host>), whose brokers you can't restart`;
  2. `brokers < 2`: `the cluster has one broker`;
  3. `capacityLow < 1`: `no keep-up step at 1× or above passed`.
- `func baselineP99(secs []consume.Second, from, to time.Time) window.Value`:
  - the highest per-second `Latency().P99` among the seconds in [from, to) whose `Latency().OK`;
  - with none, unknown with Why `the observer read nothing in the baseline minute`.
- `func eventLatency(secs []consume.Second, sends []replay.SendSecond, from, to time.Time, p99Ms float64) (peak window.Value, over, stall int)`. For each second in [from, to):
  - a readable p99 above `p99Ms` (strictly) counts in `over`;
  - a second with `Sent > 0` and no readable latency is a stall second, and counts in `over`;
  - a second with nothing sent and nothing read counts in neither;
  - `stall` is the longest run of consecutive stall seconds;
  - `peak` is the highest readable p99, unknown with Why `no reads in the event` when there is none.
- `func understudyBehind(w replay.SendWindow, event time.Duration, p99Ms float64) bool`. It is keep-up's split (`keepup.go:170-189`) with the same constants (`keptSchedule`, `maxSendDelayMs`, `minThrottledShare`). It returns true only for `!sentOK && !ackSlow && !heldBack`, where `heldBack` is `Throttle >= minThrottledShare × event`. The cluster holding sends is false here: the p99 and recovery judge it.
- `replay.Stats` gains `func (s *Stats) MarkErrors()` and `func (s *Stats) FirstErrorSinceMark() string`: the first produce error recorded after the last mark (`""` if none). Broker-loss marks at its baseline start, so `first_error` covers broker-loss's whole step.
- The verdict input, with every field filled by Task 5:

  ```go
  type brokerLossFacts struct {
  	NotRun                   string        // a gate or prompt reason
  	Want                     *int32
  	Watched                  int32
  	Left, Returned, Full     bool
  	WrongBroker              bool
  	OtherLeft                []int32
  	Recovery                 time.Duration // IsrFullAt − LeftAt when Full
  	Threshold, Limit         time.Duration // K and 2K
  	Short                    int
  	Signal                   bool
  	Err                      string        // a replay error during broker-loss
  	Gap                      time.Duration // watch.LongestGap
  	Baseline, Peak           window.Value
  	P99Ms                    float64
  	Over, Stall              int
  	Sends                    replay.SendWindow
  	FirstErr                 string
  	Behind                   bool          // understudyBehind
  }
  ```

- `func judgeBrokerLoss(f brokerLossFacts) (status, verdict string, reasons []string)`. The first matching row gives the status and the verdict. Every *other* matching row from 2-12 adds its text to `reasons`, minus the emoji and the `Broker loss: ` prefix. `<n>` and recovery seconds are `math.Ceil` of the seconds, so a recovery is never shown faster than it was. Counts use `Thousands`.

  | # | When | Status | Verdict (exact) |
  |---|---|---|---|
  | 1 | `NotRun != ""` | not run | `⚠️ Broker loss: not run: <NotRun>.` |
  | 2 | `WrongBroker` | inconclusive | `⚠️ Broker loss: broker <Watched> left, not broker <*Want> (tests.brokerLoss.broker); not judged.` |
  | 3 | `len(OtherLeft) > 0` | inconclusive | `⚠️ Broker loss: broker <ids, ", "> also left during the event; not judged.` |
  | 4 | `Signal` | inconclusive | `⚠️ Broker loss: stopped by signal before the event finished.` |
  | 5 | `Err != ""` | inconclusive | `⚠️ Broker loss: <Err>.` |
  | 6 | `Gap > maxPollGap` | inconclusive | `⚠️ Broker loss: metadata unreadable for <ceil Gap> s during the event; not judged.` |
  | 7 | `!Returned` | fail | `❌ Broker loss: broker <Watched> never returned within <Limit s> s.` |
  | 8 | `!Full` | fail | `❌ Broker loss: ISR still short on <Short> partition(s) <Limit s> s after broker <Watched> left.` (`partition` when 1) |
  | 9 | `Recovery > Threshold` | fail | `❌ Broker loss: broker <Watched> left; ISR was full again after <ceil> s, over the <K> s limit.` |
  | 10 | `Sends.Failed > 0` | fail | `❌ Broker loss: <Thousands> sends failed during the event (<FirstErr>).` (` (<FirstErr>)` only when it is set) |
  | 11 | `Behind` | inconclusive | `⚠️ Broker loss: Understudy fell behind its own schedule during the event (sent <Sent> of <Scheduled> scheduled, ack p99 <%.0f> ms); not judged.` |
  | 12 | `!Baseline.OK` | inconclusive | `⚠️ Broker loss: no baseline p99 (<Baseline.Why>); not judged.` |
  | 13 | `Over > 0` | degraded | see below |
  | 14 | otherwise | pass | `✅ Broker loss: broker <Watched> recovered in <ceil> s; p99 stayed under <P> ms (peak <%.0f Peak> ms).` |

  Row 13 (the README's wording):
  - a p99 over P only: `⚠️ Broker loss: recovered in <ceil> s, but p99 hit <%.0f Peak> ms during the event.`
  - a stall only: `⚠️ Broker loss: recovered in <ceil> s, but the observer read nothing for <Stall> s during the event.`
  - both: `⚠️ Broker loss: recovered in <ceil> s, but p99 hit <peak> ms and the observer read nothing for <Stall> s during the event.`

- [ ] **Step 1: Failing tests.** Build `consume.Second` values through a real `consume.Observer` (`RecordE2E`, then `Seconds()`), not struct literals.
  - `TestManagedHost`:
    - `pkc-ab12.us-east-1.aws.confluent.cloud:9092` and the same host in upper case are managed;
    - `kafka.confluent.cloud.example.com:9092` and `localhost:9092` are not (Review Focus 5).
  - `TestBrokerLossGate`:
    - each reason's exact text;
    - managed beats one broker, and one broker beats `capacityLow` 0.5;
    - `capacityLow` 1 with 3 brokers runs.
  - `TestBaselineP99`: seconds with p99 8, 7 and 12 give 12. A second before `from` is ignored. None gives the Why.
  - `TestEventLatency`:
    - p99s 8, 459, 14 with P 100: peak 459, over 1, stall 0;
    - exactly 100 is not over;
    - a second with 500 sent and no reads: over +1, stall 1;
    - two such seconds in a row: stall 2;
    - a second with nothing sent and nothing read: neither.
  - `TestUnderstudyBehind`:
    - sent 9000 of 12000 with ack p99 12: true;
    - the same with ack p99 459: false;
    - throttle at 5% of the event: false;
    - on schedule: false.
  - `TestStatsFirstErrorSinceMark` (`internal/replay`): an error, then `MarkErrors()`, then errors A and B gives A. With no error after the mark: `""`.
  - `TestJudgeBrokerLoss`:
    - Base: Want 12, Watched 12, Left/Returned/Full, Recovery 12.6 s, Threshold 120 s, Limit 240 s, Baseline OK 8, Peak OK 41, P99Ms 100. The base gives `✅ Broker loss: broker 12 recovered in 13 s; p99 stayed under 100 ms (peak 41 ms).`
    - Recovery 12.1 s gives `in 13 s` (ceil).
    - Recovery exactly 120 s passes. 120 s + 1 ms fails, and so does 170 s: `❌ Broker loss: broker 12 left; ISR was full again after 170 s, over the 120 s limit.`
    - Not returned: `❌ Broker loss: broker 12 never returned within 240 s.`
    - Returned, not full, Short 14: `❌ Broker loss: ISR still short on 14 partitions 240 s after broker 12 left.` Short 1 gives `1 partition`.
    - Failed 312 with `NOT_ENOUGH_REPLICAS`: `❌ Broker loss: 312 sends failed during the event (NOT_ENOUGH_REPLICAS).`
    - Recovery 48 s, Peak 410, Over 3: `⚠️ Broker loss: recovered in 48 s, but p99 hit 410 ms during the event.` The stall-only and both texts are checked too.
    - WrongBroker (Watched 13): `⚠️ Broker loss: broker 13 left, not broker 12 (tests.brokerLoss.broker); not judged.`
    - OtherLeft `[11]`, Signal, Err, Gap 5 s (pass), Gap 5.2 s (`for 6 s`), Behind and Baseline unknown, each with its exact text.
    - Precedence:
      - NotRun beats WrongBroker;
      - WrongBroker beats `!Returned`, and `reasons` holds `broker 12 never returned within 240 s.`;
      - Signal beats Gap;
      - `!Returned` beats Behind (a recovery fail stands when Understudy fell behind), and `reasons` holds the behind text;
      - Behind beats Over;
      - Baseline unknown beats Over.
    - The `not run` text with `no broker left within 5 min of the confirmation` is exactly the spec's example.
- [ ] **Step 2: Run** `go test ./internal/run/ -run 'TestManagedHost|TestBrokerLossGate|TestBaselineP99|TestEventLatency|TestUnderstudyBehind|TestJudgeBrokerLoss'` and `go test ./internal/replay/ -run TestStatsFirstErrorSinceMark`. Expected: FAIL (undefined).
- [ ] **Step 3: Implement** per Interfaces.
- [ ] **Step 4: Run** the tests, then `go test ./internal/run/ ./internal/replay/`. Expected: PASS.
- [ ] **Step 5: Mutation rows**, all KILLED:
  - `managedHost`'s lower-casing and port strip;
  - each gate's comparison (`< 2` and `< 1`);
  - `eventLatency`'s `>` (to `>=`), the `Sent > 0` stall condition, and the stall-run reset;
  - `baselineP99`'s window bound;
  - `understudyBehind`'s `!ackSlow` and `!heldBack`;
  - each `judgeBrokerLoss` row's condition;
  - `Recovery > Threshold` (to `>=`);
  - `math.Ceil` (to `math.Round`);
  - the reasons append;
  - `MarkErrors`'s reset (in `replay.tsv`).
- [ ] **Step 6: Commit** `Broker-loss: gates, event latency, behind-schedule split and verdict`.

### Task 4: The prompt, `--confirm`, and the preflight check

**Files:**
- Modify:
  - `internal/run/confirm.go`, `internal/run/confirm_test.go`;
  - `internal/run/brokerloss.go`, `internal/run/brokerloss_test.go`;
  - `internal/run/engine.go` (`Options`, `preflight`);
  - `cmd/understudy/main.go`, `cmd/understudy/main_test.go`.
- Rows go in `brokerloss.tsv` and `cli.tsv`.

**Interfaces:**
- `Options` gains two fields:
  - `ConfirmBrokerLoss bool`: `--confirm broker-loss`;
  - `BrokerLossOperator func(ctx context.Context)`: a test hook, called once in its own goroutine when the wait for the leave begins (R9). Nil in the product.
- `func confirmBrokerLoss(ctx context.Context, out io.Writer, in io.Reader, key string, broker *int32, flag bool, wait time.Duration) (by, notRun string, err error)`:
  - `flag`: returns `"flag"` and prints no prompt, even with a terminal.
  - Otherwise it prints, exactly (the parenthetical is only there when `broker` is set):

    ```
    Broker loss: restart one broker of cluster <key> now (broker <id>, as tests.brokerLoss.broker says).
    Understudy restarts nothing; it watches cluster metadata and measures.
    Type broker-loss when you are about to restart it:
    ```

  - It reads one line, as `confirm` does.
  - `broker-loss` returns `"prompt"`.
  - Anything else returns notRun `declined at the prompt`. What was typed is never repeated.
  - EOF with nothing typed returns notRun `no answer at the prompt` at once. So does `wait` running out.
  - `ctx` done returns `err` (a signal).
- `func brokerLossCheck(c brokerLossPre) (status, detail string)`, with this input:

  ```go
  type brokerLossPre struct {
  	Terminal, Flag bool
  	Broker         *int32
  	Brokers        []int32 // preflight's broker list
  	Bootstrap      []string
  	Topics         []kadmin.Topic  // replayAs
  	Tunings        []kadmin.Tuning // min.insync.replicas per topic
  }
  ```

  It returns the first that applies:
  1. **warn** (not run) for a managed host or a single broker, with the `brokerLossGate` text: `a run won't do broker-loss: <reason>`. My call: when broker-loss won't run there is nothing to confirm, so this comes before the fails.
  2. **fail** with no terminal and no flag: `there is no terminal to ask on: pass --confirm broker-loss to confirm the event ahead, or set tests.brokerLoss.enabled: false`.
  3. **fail** when the broker is set and not listed: `tests.brokerLoss.broker <id> isn't in the cluster's broker list (<ids, ", ">)`.
  4. **warn** for a `replayAs` topic with RF 1, or RF − 1 below its `min.insync.replicas`: `<topic>: replication factor <rf>, min.insync.replicas <m>: losing a broker stops writes to the partitions it holds, so expect broker-loss to fail`. Several topics are joined with `; `. A topic without the tuning isn't warned.
  5. **pass**: `--confirm broker-loss given` or `a run asks you to type broker-loss`, then `; it watches broker <id>` or `; it watches the first broker to leave`.
- In `preflight`, after the catch-up retention check, in mirror mode with broker-loss on: `st, d := brokerLossCheck(…)`, then `e.check("broker-loss", st, "%s", d)`, as catch-up's check does. `Terminal` is `e.o.Prompt != nil`. A `fail` refuses the run before anything is sent, through the existing check path. A `preflight` alone never prompts or waits.
- `cmd/understudy run`:
  - gains `fs.StringVar(&confirmTest, "confirm", "", "broker-loss: confirms the broker-loss event ahead, without the prompt")`;
  - any other value prints `understudy run: --confirm takes only broker-loss` to stderr and exits 2;
  - `broker-loss` sets `Options.ConfirmBrokerLoss`;
  - the usage line becomes `run       [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]`.

- [ ] **Step 1: Failing tests.**
  - `TestConfirmBrokerLoss` (in `confirm_test.go`, as `confirm`'s tests):
    - `broker-loss\n` gives `prompt`, and the output is exactly the three lines with `(broker 12, …)`;
    - broker nil: no parenthetical;
    - `yes\n` gives `declined at the prompt`, and the output lacks `yes`;
    - an empty reader (EOF) gives `no answer at the prompt` within 100 ms;
    - an `io.Pipe` that never writes, with `wait` 50 ms, gives `no answer at the prompt`;
    - the flag with a terminal reader gives `flag`, with nothing printed;
    - a cancelled ctx gives an error.
  - `TestBrokerLossCheck`, one row each:
    - the managed warn beats no terminal or flag;
    - one broker;
    - no terminal and no flag fails, with the exact text;
    - the broker not listed fails, naming `11, 12, 13`;
    - RF 3 with min ISR 3 warns;
    - RF 1 warns;
    - RF 3 with min ISR 2 passes;
    - both pass texts;
    - both "watches" texts.
  - `cmd`:
    - `TestRunPassesConfirmBrokerLoss`: `--confirm broker-loss` reaches `Options`;
    - `TestRunConfirmTakesOnlyBrokerLoss`: `--confirm keep-up` exits 2 with the text.
- [ ] **Step 2: Run** `go test ./internal/run/ -run 'TestConfirmBrokerLoss|TestBrokerLossCheck'` and `go test ./cmd/understudy/ -run 'TestRunPassesConfirmBrokerLoss|TestRunConfirmTakesOnly'`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `go test ./internal/run/ ./cmd/understudy/`. Expected: PASS. Task 5's lab3 tests prove the preflight call.
- [ ] **Step 5: Mutation rows**, all KILLED:
  - the flag short-cut;
  - the `broker-loss` comparison;
  - the EOF branch;
  - the `wait` timer (replace it with a nil channel);
  - each `brokerLossCheck` branch's condition;
  - the RF comparison (`rf-1 < m` to `rf-1 <= m`);
  - `--confirm`'s value check (in `cli.tsv`);
  - the `preflight` call (killed by Task 5's `TestLab3BrokerLossRefusedWithoutTerminalOrFlag`).
- [ ] **Step 6: Commit** `Broker-loss: the operator prompt, --confirm broker-loss and the preflight check`.

### Task 5: Session wiring, results and the 3-broker live known answer

**Files:**
- Create:
  - `internal/run/brokerloss_integration_test.go`;
  - `lab/m4-brokerloss.yaml`.
- Modify:
  - `internal/run/brokerloss.go` (`engine.brokerLoss`, the poller);
  - `internal/run/replaymode.go` (`mirror`, `stepPhase`);
  - `internal/run/engine.go` (`Timing`);
  - `internal/run/result.go` (schema 8, `Result.BrokerLoss`, `Verdicts`);
  - `internal/run/result_test.go`;
  - `internal/run/lag_integration_test.go` (`mirrorSetup`);
  - `internal/config/config.go`, `internal/config/config_test.go`;
  - `cmd/understudy/main_test.go`;
  - `Makefile`.
- Rows go in `brokerloss.tsv`.

**Interfaces:**
- `Timing` gains `LeaveWait time.Duration`, with `func (e *engine) leaveWait() time.Duration` (0 means 5 min). Broker-loss's baseline reuses `e.baseline()`.
- The poller:
  - `func metadataPoller(cl *kgo.Client, topics []string) func(ctx context.Context) brokerPoll`.
  - Each call builds `kmsg.NewPtrMetadataRequest()` for `topics` and sends it with `req.RequestWith(pctx, cl)`, where `pctx` has a `brokerLossPoll` timeout. That path goes through `Client.Request`, which kgo hijacks into a live fetch (`client.go:1962-1966`). Never use kadm's `Metadata` or `BrokerMetadata`, or `RequestCachedMetadata`.
  - The result goes through `pollOf`.
  - The client is a new `kgo.Client` from `e.conn` with `kgo.ClientID("understudy-brokerloss")`. `s.adm` is nil when no group is sampled. It is closed when broker-loss ends.
- The result:
  - `type BrokerLoss struct` with the spec's Outputs fields, json names exactly as the spec writes them:
    - `status`, `verdict`, `reasons,omitempty`;
    - `broker` and `left_broker`, each `*int32`, null when unset or none;
    - `confirmed_by`, `prompt` or `flag`.
  - Times, `time.Time`, `omitzero`: `baseline_started`, `confirmed_at`, `detected_at`, `left_at`, `returned_at`, `isr_full_at`, `tail_started`, `ended_at`. `isr_dropped_at` is `*time.Time`, null if none.
  - Durations: `recovery_seconds` (`*float64`, null if not reached), `out_seconds` (`*float64`, `returned_at − detected_at`), `limit_seconds`, `recovery_threshold_seconds`.
  - Latency: `baseline_p99_ms` and `peak_p99_ms` (`window.Value`), `p99_threshold_ms`, `seconds_over_p99`, `longest_no_read_seconds`.
  - `sends`: `{scheduled, sent, acked, failed, first_error,omitempty, behind, behind_why,omitempty}`.
  - The rest:
    - `partitions_short`;
    - `urp_peak` (`*float64`), the highest per-tick sum over brokers of the scraped `UnderReplicatedPartitions` in the event, null when no tick has it;
    - `poll_interval_ms`, `poll_errors`, `longest_poll_gap_seconds`;
    - `other_brokers_left`;
    - `host` (`window.HostWindow`).
  - `Result.BrokerLoss *BrokerLoss` (`broker_loss,omitempty`).
  - `ResultSchemaVersion = 8`. Its comment gains `8: broker_loss (mirror mode: broker-loss's status, verdict, the event's times, recovery, latency and sends)`.
  - `Verdicts()` returns keep-up, catch-up, broker-loss, then no-loss.
- `func (e *engine) brokerLoss(ctx context.Context, s *session) (stopped bool)` fills `e.r.BrokerLoss`. A signal at any point sets `Signal` and goes to Judge. A `StepUntil` error that isn't a cancel sets `Err` to `replay error during broker-loss: <err>`.
  1. **Gate.** Call `brokerLossGate(target bootstrap, len(preflight brokers), r.KeepUp.CapacityLow)`. A reason gives `not run`. It is logged, and the function returns false.
  2. **Baseline.**
     1. Set `BaselineStarted`, then `s.stats.MarkErrors()`, then `s.resetGroup`.
     2. Start `s.rp.StepUntil(ctx, until, 1, warmup+baseline()+brokerLossAnswerWait+leaveWait()+limit+tail+time.Minute)` in a goroutine.
     3. Log `broker-loss: baseline at 1x for <Span>`, and wait out `warmup+baseline()`.
     4. `Baseline = baselineP99` over the last `baseline()`.
  3. **Prompt.**
     1. Start polling every `brokerLossPoll` into `newWatch(want, preflight brokers, limit)` (Review Focus 1).
     2. Call `confirmBrokerLoss(ctx, e.o.Out, e.o.Prompt, key, want, e.o.ConfirmBrokerLoss, brokerLossAnswerWait)`. Set `ConfirmedAt` and `ConfirmedBy`.
     3. A `notRun` cancels the step and gives `not run` with that reason.
  4. **Wait.**
     1. Log `broker-loss: waiting up to <Span(leaveWait)> for a broker to leave`, then call `e.o.BrokerLossOperator` in a goroutine when it is set.
     2. Log `broker-loss: still waiting, <Span> left` every 30 s.
     3. No leave within `leaveWait()` of `ConfirmedAt` gives `not run` with `no broker left within <Span(leaveWait)> of the confirmation`. A leave detected before `ConfirmedAt` counts.
  5. **Event.**
     1. Log `broker-loss: broker <id> left (clock from <isr drop | the broker list>, detected <%.1f> s later)`.
     2. Poll until `w.recovered()`, `w.overLimit(now)` or `ctx` done.
     3. Log the return (`broker-loss: broker <id> back after <%.1f> s`) and full ISR (`broker-loss: every replayAs partition has its full ISR, <%.1f> s after the leave`).
  6. **Tail.** Set `TailStarted`, wait `tail`, call `w.finish(now)`, cancel `until`, and wait for the step. Set `EndedAt`.
  7. **Judge.**
     1. Fill `brokerLossFacts`:
        - sends: `s.stats.Window(fullSeconds(LeftAt, TailStarted))` and `FirstErrorSinceMark()`;
        - latency: `eventLatency` over [`LeftAt`, `TailStarted`) from `s.obs.Seconds()` and `s.stats.Seconds()`;
        - `Behind` from `understudyBehind`.
     2. Fill `host` and `urp_peak` from the ticks in [`LeftAt`, `EndedAt`], as catch-up's drain does.
     3. Log `broker-loss: <verdict>`.
- `mirror`:
  - after catch-up, `if !aborted && !cuStopped && *Tests.BrokerLoss.Enabled { blStopped = e.brokerLoss(ctx, s) }`;
  - no-loss runs only when none stopped;
  - `blStopped` sets status `aborted` with the reason `stopped by signal during broker-loss; its verdict is not judged`;
  - the doc comment drops "(broker-loss once it is built)".
- `func noLossBrokerNote(bl *BrokerLoss) string`:
  - `""` unless broker-loss left a watched broker that never returned (`left_broker` set, `returned_at` zero);
  - otherwise `No-loss ran after broker-loss with broker <id> still out of the cluster: a record it held that is unread at the deadline is inconclusive, not lost.`
  - `mirror` appends it to `r.Notes` when no-loss runs. That is my call: `NoLoss` has no notes field, and the run's notes are what the report shows.
- `stepPhase(steps []Step, cu *CatchUp, bl *BrokerLoss)`. After catch-up's labels:
  - `broker-loss:baseline` is [`BaselineStarted`, `ConfirmedAt`);
  - `broker-loss:wait` is [`ConfirmedAt`, `LeftAt`);
  - `broker-loss:event` is [`LeftAt`, `TailStarted`);
  - `broker-loss:tail` is [`TailStarted`, `EndedAt`].
  - Check event and tail first: `LeftAt` may come before `ConfirmedAt`. Each bound falls back with `cmp.Or(…, EndedAt)` as catch-up's do.
- `Unsupported` drops `tests.brokerLoss: not built yet (set enabled: false)`.
- `mirrorSetup` gains fields:
  - `brokerLoss bool`: false keeps it off; true sets `brokerLoss.enabled: true`;
  - `broker int`: 0 leaves it unset;
  - `exporters []string`: nil keeps today's. Lab3 passes `localhost:9404`, `localhost:9405` and `localhost:9406`.
- `Makefile`, with `it-lab3` added to `.PHONY`:

  ```make
  # The 3-broker lab (docker compose -f lab/compose.yaml up -d first; this brings nothing up):
  # broker-loss's live tests, which restart broker-2. Only TestLab3* run, with the count printed.
  it-lab3:
  	UNDERSTUDY_IT_LAB3=1 UNDERSTUDY_IT_BOOTSTRAP=$(IT_HOST) \
  	  bash scripts/gotest-count.sh -tags integration -run TestLab3 -timeout 30m ./internal/run/
  ```

- `lab/m4-brokerloss.yaml`, for the 3-broker lab:
  - bootstrap `localhost:9092,localhost:9093,localhost:9094`;
  - exporters `localhost:9404-9406`;
  - the cluster id from preflight;
  - `brokerLoss: {enabled: true, broker: 12}`;
  - `catchUp: {enabled: true, backlogMinutes: 3}`.

  Comments say:
  - run it with `--confirm broker-loss`, and restart broker-2 from another shell when it says it is waiting;
  - how its source window is seeded: the builder's choice, by an idempotent `set -euo pipefail` script beside `lab/seed-java-batches.sh` that prints no secret;
  - broker-2 is node 12.
  - It must pass `TestRepoConfigsLoad`.

- [ ] **Step 1: Failing unit tests.**
  - `TestResultSchemaVersionIs8` (rename from 7).
  - `TestVerdictsOrder`: keep-up, catch-up, broker-loss, no-loss.
  - `TestStepPhaseLabelsBrokerLoss`: one time in each of the four phases, one with `LeftAt` before `ConfirmedAt` labelled `event`, and one after `EndedAt` (`between steps`).
  - `TestNoLossBrokerNote`: a returned broker gives `""`; one still out gives the text; nil gives `""`.
  - `TestUnsupported`: the example lists nothing for `brokerLoss`.
  - `cmd`: `TestRunExitsZeroWhenBrokerLossFails`, with broker-loss `fail` and no-loss `pass`, gives exit 0.
- [ ] **Step 2: Failing live tests** in `brokerloss_integration_test.go`.
  - Each test starts with `lab3(t)`. It skips with `UNDERSTUDY_IT_LAB3 is not set: broker-loss's tests run under make it-lab3` when the env is unset. Then it waits up to 90 s for brokers 11, 12 and 13 to be listed and its topics' ISR full, failing the test if they aren't. That makes `-count=3` safe after a restart.
  - All share `mirrorSetup{members 1, commitMs 1000, seed 6s, multiples "[1]", refine 0, noLoss true, brokerLoss true, broker 12, exporters lab3}` and `Timing{Warmup: 5s, Step: 20s, Baseline: 20s}`.
  - `TestLab3BrokerLossRestartOfBroker2` (the known answer). Use `Options{ConfirmBrokerLoss: true}`, a 10 min context, and `BrokerLossOperator` that records `restartAt := time.Now()` and then runs `docker compose -f <repo>/lab/compose.yaml restart broker-2`. Assert:
    - status `complete`;
    - preflight `broker-loss` passes, containing `--confirm broker-loss given`;
    - `ConfirmedBy` is `flag`;
    - `LeftBroker` is 12, with `ReturnedAt` and `IsrFullAt` set;
    - status `pass` or `degraded`;
    - 5 ≤ `RecoverySeconds` ≤ 60;
    - `DetectedAt − restartAt` ≤ 5 s;
    - `Sends.Failed` is 0;
    - no-loss passes;
    - the output contains the verdict line;
    - `r.Series` has all four broker-loss labels;
    - `len(KeepUp.Steps) == 1`;
    - the group is `Dead`.

    Log the recovery and the detection delay.
  - `TestLab3BrokerLossNotRunWithoutALeave`: no operator, `LeaveWait: 10s`. Assert:
    - broker-loss `not run`, with verdict `⚠️ Broker loss: not run: no broker left within 10 s of the confirmation.`;
    - keep-up's step and no-loss pass;
    - `len(KeepUp.Steps) == 1`.
  - `TestLab3SignalDuringBrokerLossAbortsTheRun`: no operator, `cancelOn` regex `broker-loss: waiting`. Assert:
    - status `aborted`, with the exact reason;
    - broker-loss inconclusive, with `⚠️ Broker loss: stopped by signal before the event finished.`;
    - `r.NoLoss == nil`;
    - the group is `Dead`.
  - `TestLab3BrokerLossRefusedWithoutTerminalOrFlag`: `Options` with no flag and `Prompt` nil. Assert:
    - `errors.Is(err, ErrPreflight)`;
    - the `broker-loss` check is `fail` with the exact text;
    - the target topics' end offsets are unchanged: nothing was sent.
- [ ] **Step 3: Run** the unit tests. Then run `make it-lab3`, with the leak and quota checks on the 3-broker lab before. Expected: FAIL.
- [ ] **Step 4: Implement** per Interfaces.
- [ ] **Step 5: Run the checks.** Each must PASS:
  - the unit tests;
  - `make check`, with the count;
  - `make it-lab3`, with its count: 4 passed and no `WARN` skip lines;
  - the known answer with `-count=3`: paste each recovery and each detection delay. If the 5 s bound fails, widen it only with the reason written in the test.
  - the leak and quota checks afterwards.

  `make it-aio` is the controller's (Task 7), since it needs the other lab.
- [ ] **Step 6: Mutation rows**, live rows on lab3 and run 3 times, all KILLED:
  - `req.RequestWith(pctx, cl)` → `cl.RequestCachedMetadata(pctx, req, 0)` (live: the detection bound);
  - the gate call;
  - the `BrokerLossOperator` call → a comment (live: not run);
  - the `w.recovered()` loop exit → `false` (live: the event runs to the limit and fails);
  - `until`'s cancel after the tail (live: the step runs its long limit; the test's context ends first);
  - the `!cuStopped` guard;
  - the no-loss skip after a broker-loss signal (live);
  - each `stepPhase` broker-loss label;
  - the `Verdicts` broker-loss line;
  - `noLossBrokerNote`'s condition;
  - the `Unsupported` removal (restore the line).
- [ ] **Step 7: Commit** `Run: broker-loss watches an operator's restart and times the recovery`.

### Task 6: Reports

**Files:** `internal/report/markdown.go`, `internal/report/report.go`, `internal/report/report_test.go`; rows in `run-report.tsv`.

**Interfaces:**
- The verdict block comes from `Verdicts()` (Task 5).
- `func brokerLossMarkdown(p func(string, ...any), r *run.Result)` writes `## Broker loss` after catch-up's section, when `r.BrokerLoss != nil`.
  - **not run:** the verdict line, nothing else.
  - **Otherwise, the timeline:** `| t (s) | Event | Source |`. t is `%+.1f` from `left_at`, and each row appears only when its time is set:
    1. `confirmed (<prompt|flag>)` | `operator`;
    2. `broker <id> out of every ISR it replicates` | `metadata`;
    3. `broker <id> gone from the broker list` | `metadata`;
    4. `broker <id> back in the broker list` | `metadata`;
    5. `every replayAs partition has its full ISR` | `metadata`;
    6. `measurement ended` | `Understudy`.
  - **Then a two-column table.** Unknown values read `n/a (why)`, as elsewhere.

    | Row | Value |
    |---|---|
    | Status | the status |
    | Broker | `<left>` and ` (asked: <broker>)` or ` (asked: the first to leave)` |
    | Recovery | `<ceil> s` or `n/a (not reached)`, then ` (threshold <K> s; watched up to <limit> s)` |
    | Out of the broker list | `<%.1f> s` |
    | E2E p99 | `baseline <%.0f> ms; peak <%.0f> ms; <n> s over <P> ms` |
    | No reads | `longest run <n> s` |
    | Sends in the event | `<sent> sent, <acked> acked, <failed> failed of <scheduled> scheduled`, plus `; first error <e>` |
    | Partitions short at the end | `<n>` |
    | URP peak (scrape) | `<%.0f>` or `n/a (no scrape)` |
    | Metadata polls | `every <ms> ms; <n> failed; longest gap <%.1f> s` |
    | Other brokers left | `none` or the ids |
    | Host | `hostCell` |

  - Then each reason as `- <reason>`.
  - Then the note, exactly: `Understudy restarted nothing: the operator did, and Understudy watched. It reads cluster metadata every second, uncached, and starts the clock at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Full ISR means every partition of the replayAs topics, not the cluster's other topics; the scraped under-replicated count is beside it. Failed sends count only non-retriable errors: the producer retries the rest without limit, so a broker going away delays sends rather than failing them. Leadership stays off the restarted broker until the cluster's preferred-leader election runs (leader.imbalance.check.interval.seconds, 300 s by default), and no-loss runs through that.`
- `summary.csv` appends `broker_loss_status`, `broker_loss_recovery_seconds` (empty when null) and `broker_loss_peak_p99_ms` (`num(PeakP99Ms)`), after the last current column. All three cells are empty without `BrokerLoss`.
- `timeseries.csv` gets the labels through `stepPhase` (Task 5): nothing to add here.

- [ ] **Step 1: Failing tests.**
  - `TestMarkdownBrokerLoss`:
    - a degraded fixture renders the exact timeline rows (with an ISR drop at −0.0 and a detection at +2.4), the table rows and the note;
    - `not run` renders the verdict and no table;
    - no ISR drop omits that row;
    - a null recovery renders `n/a (not reached)`.
  - `TestMarkdownOpensWithTheVerdicts` gains broker-loss between catch-up and no-loss.
  - `TestSummaryCSVBrokerLossColumns`: the last three header names, the values, and empty cells without `BrokerLoss`.
- [ ] **Step 2: Run** `go test ./internal/report/ -run 'TestMarkdownBrokerLoss|TestMarkdownOpensWithTheVerdicts|TestSummaryCSVBrokerLoss'`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `go test ./internal/report/`. Expected: PASS.
- [ ] **Step 5: Mutation rows**, all KILLED:
  - the section guard;
  - the not-run branch;
  - the ISR-drop row's guard;
  - the recovery `n/a` branch;
  - each of the three CSV cells.
- [ ] **Step 6: Commit** `Report: broker-loss section, verdict and summary columns`.

### Task 7 (controller): Gates, regression gate, lab run, docs

- [ ] **Step 1: Gates on the committed tree.**
  1. `make check`: paste the count.
  2. **On the all-in-one lab:**
     - `make it-aio`, with the quota and leak checks before and after;
     - `TestLiveKeepUpBracketsABrokerQuota` still brackets;
     - catch-up's live tests pass. `mirrorSetup` changed.
  3. **Switch to the 3-broker lab**, and run `docker events --since 10m` (or `docker ps -a` if it hangs): no other containers.
  4. **On the 3-broker lab:**
     - `make it`: the `TestLab3…` skips show as WARN lines;
     - `make it-lab3`: 4 passed, with the count;
     - the known answer with `-count=3`;
     - the quota and leak checks before and after.
  5. **Every touched mutation TSV, one file at a time**, each on the lab its rows need, with that lab's env: `brokerloss.tsv`, `config.tsv`, `cli.tsv`, `replay.tsv`, `run-report.tsv`. All KILLED, none BROKEN, and lab3 rows 3 times.
- [ ] **Step 2: Regression gate.**
  - On the all-in-one lab, run `lab/m2-keepup.yaml` (broker-loss off) against the reference, with the `ladder-shift.py` procedure from 4.3's plan, Task 7 Step 2.
  - Prove the script first: the identical pair gives 0/32, and a doctored copy gives 32/32.
  - Statuses and reader connections must be equal, and slower cells within same-code noise. If not, A/B against `main` before concluding anything.
- [ ] **Step 3: Lab run.**
  - On the 3-broker lab, run `lab/m4-brokerloss.yaml` once, detached with a log: `nohup caffeinate -is bash scripts/observe.sh -c lab/m4-brokerloss.yaml` with `--confirm broker-loss`.
  - When the log says it is waiting, run `docker compose -f lab/compose.yaml restart broker-2` from another shell.
  - Record the verdict, the timeline and the recovery against the spec's 12.6 s for the PR, and attach the report.
- [ ] **Step 4: Docs.**
  - **README:**
    - The top banner (lines 5-10) names broker-loss as built.
    - The "Works today" line adds `broker-loss`.
    - Status gains a broker-loss bullet after catch-up's. It covers:
      - operator-driven: Understudy restarts nothing;
      - the prompt and `--confirm broker-loss`;
      - detection by uncached metadata every 1 s, with the clock from the first sign;
      - full ISR on the `replayAs` topics, within `recoverySeconds`, watched to 2×;
      - the verdicts;
      - not run on Confluent Cloud, on one broker, or without a 1× pass;
      - that a fail exits 0;
      - where its numbers are (`broker_loss`, the report section, the three `summary.csv` columns);
      - `lab/m4-brokerloss.yaml`.
    - "Not built yet" loses `broker-loss`.
    - The test table, the verdict example and "asks before every step. Nothing restarts without you." stay.
  - **`examples/understudy.yaml`:** comments on the `brokerLoss` block say the operator restarts the broker and Understudy watches; `run --confirm broker-loss` is for no terminal; it is skipped on Confluent Cloud.
  - **`docs/comparison.md`:**
    - the broker-faults row (line 17) moves from **Planned** to what it does: operator-driven, one confirmation, measured through metadata;
    - line 28 no longer says planned;
    - "Still planned" (line 43) loses `broker-loss`.
- [ ] **Step 5:** Update HANDOFF.md, then report to Jeremy. Merging is on green, per his standing answer.
