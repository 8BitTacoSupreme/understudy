# Consumer lag (M4 slice 4.3) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** In mirror mode, Understudy's own consumer group reads the `replayAs` topics through every step, every scrape tick samples committed lag for it and for named groups, and keep-up judges the own group's lag growth (approach A).

**Architecture:** `replay.Group` owns the member clients (join, readiness, step-start reset, rebalance and throttle records, delete). `internal/run` samples lag with one `kadm.Lag` call per tick, stores it on `tick`, turns a step's samples into `StepConsumer` (`lag.go`), and `judge` applies the rule. Reports read the new `run.json` fields.

**Tech Stack:** Go, franz-go v1.22.3 (`kgo`), kadm v1.20.0.

**Spec:** `docs/superpowers/specs/2026-12-15-consumer-lag-design.md` (approved by Jeremy 2026-12-15). Read it first; it is the authority.

## Global Constraints

- Base: `main` after PR #4 merged (busiest-broker throttle rule: `replay.Stats.Window(from, to).Throttle`).
- Test first: every behaviour's test fails for the right reason before the code exists. Paste real output.
- Every new or changed test is mutation-checked: a row in a `testdata/mutations/*.tsv` file (format in `scripts/mutate.sh`), run with `bash scripts/mutate.sh <tsv>`, KILLED. Run only your new rows from a scratch TSV under `$TMPDIR`; the controller runs whole files at the end.
- No `sed`, `awk`, shell redirection or scripted edits to tracked files. Use the editor. The Edit tool drops trailing whitespace: TSV rows end in a package or tag column, never a tab.
- Live tests (`//go:build integration`, `TestLive*`) never skip; they need the lab and this env: `UNDERSTUDY_IT_BOOTSTRAP=localhost:9092 UNDERSTUDY_IT_SASL_BOOTSTRAP=localhost:9095 UNDERSTUDY_IT_SASL_CA=$PWD/lab/aio/secrets/ca.pem UNDERSTUDY_IT_SASL_PASSWORD="$(/bin/cat lab/aio/secrets/sasl.password)"`. Never print that password. A live test that sets a quota or creates topics or groups removes them in `t.Cleanup` with its own context.
- Never interrupt `make it-aio` or a live test that set a quota. After any live work: `docker exec -e KAFKA_OPTS= -e EXTRA_ARGS= -e JMX_PORT= -e KAFKA_JMX_OPTS= broker kafka-configs --bootstrap-server localhost:9092 --describe --entity-type clients` prints nothing.
- Client IDs: members `understudy-consumer` (`replay.GroupClientID`), lag sampler `understudy-lag`. Own group name `understudy-<run_id>`; prefix constant `config.OwnGroupPrefix = "understudy-"`.
- Observed groups are read-only: only `DescribeGroups`, `FetchOffsets`, `ListOffsets` (via `kadm.Lag`). Never join, commit or reset them.
- Nothing printed or written contains a credential. Payloads are never written.
- `run.json` schema goes to 6. `steps.csv` columns are appended, never reordered.
- Reason texts say "Understudy's consumer", never "your consumers".
- Commit per task on branch `consumer-lag` with the repo's noreply identity; never push. Never commit `.serena/` or `.DS_Store`.
- `make check` prints a test count; read it. Darwin runs one more test than CI (`TestLoad1MatchesSysctl`).

## Review Focus

1. `openSession` fails after the group started (producer or observer error): the group is closed and deleted, not left behind. Test in Task 3.
2. A signal stops the ladder mid-step: `session.close` still deletes the group. Assertion added to `TestLiveSignalDuringNoLossAbortsTheRun` in Task 3.
3. `members` above the partition count: idle members, and readiness waits for partitions, not members. Live test in Task 2 (4 members, 3 partitions).
4. An observed group that doesn't exist, or has no commits: samples read unknown with the reason, outputs say `n/a (why)`, the run never fails. Unit tests in Tasks 3 and 6, preflight warn in Task 5.
5. The group delete is refused (no DELETE ACL): the run still completes, with a note naming the group and the manual command. Unit test of the note in Task 3.

---

### Task 1: Config, schema and example

**Files:**
- Modify: `internal/config/config.go` (`Target`, `applyDefaults`, `checkTarget`, `Hash` and its doc comment)
- Modify: `schema/understudy.schema.json` (`target.consumers`, `target.observeGroups`, `thresholds.maxLagGrowthPerMin` description)
- Modify: `examples/understudy.yaml`
- Create: `lab/m2-keepup-nogroup.yaml` (copy of `lab/m2-keepup.yaml` with `name: m2-keepup-nogroup` and `target.consumers.members: 0`; the load-skew gate runs it)
- Test: `internal/config/config_test.go`; rows in `testdata/mutations/config.tsv`

**Interfaces:**
- Produces: `config.Consumers{Members *int; CommitIntervalMs *int}` (yaml `members`, `commitIntervalMs`; json the same); `Target.Consumers Consumers` (yaml/json `consumers`); `Target.ObserveGroups []string` (yaml `observeGroups`, json `observeGroups,omitempty`); `const OwnGroupPrefix = "understudy-"`. Defaults: members 1, commitIntervalMs 5000.

- [ ] **Step 1: Write the failing tests.** Add `TestLoadRejects` rows on `validMirror` (anchor edits on `"  allowClusterIds"`, which occurs once):

| name | inserted under `target:` | want |
|---|---|---|
| members below 0 | `consumers:\n    members: -1` | `target.consumers.members: -1 is below the minimum of 0` |
| commit interval | `consumers:\n    commitIntervalMs: 50` | `target.consumers.commitIntervalMs: 50 is below the minimum of 100` |
| empty group | `observeGroups: [""]` | `target.observeGroups[0]: empty` |
| duplicate group | `observeGroups: [a, a]` | `target.observeGroups[1]: "a" is listed twice` |
| own prefix | `observeGroups: [understudy-x]` | `target.observeGroups[0]: "understudy-x" starts with "understudy-", the prefix of Understudy's own groups` |

`TestOwnGroupCanBeTurnedOff`: `members: 0` loads, `*Consumers.Members == 0`. `TestHashIsTheTestIdentity`: `same` gains `"observed groups"` (`observeGroups: [payments-enricher]`); `differ` gains `"members"` (`members: 2`) and `"commit interval"` (`commitIntervalMs: 1000`).

- [ ] **Step 2: Run** `go test ./internal/config/ -run 'TestLoadRejects|TestOwnGroupCanBeTurnedOff|TestHashIsTheTestIdentity|TestSchema'`. Expected: FAIL (`field consumers not found`, missing rejections).
- [ ] **Step 3: Implement.** Types and defaults as in Interfaces; the five checks in `checkTarget` with exactly the messages above; `Hash` clears `id.Target.ObserveGroups` and its comment lists `target.observeGroups`. Schema: `target.consumers` (object, `additionalProperties: false`, description "Mirror mode only: Understudy's own consumer group…; ignored in observe mode"; `members` integer, minimum 0, default 1, description saying 0 turns the group off and lag isn't judged; `commitIntervalMs` integer, minimum 100, default 5000); `target.observeGroups` (array, `uniqueItems`, items string `minLength: 1` with `"not": {"pattern": "^understudy-"}`, no `default`, description "read-only: lag reported, never judged"); `maxLagGrowthPerMin` description gains the unit: records per minute, the own group's total over its partitions. Example: a `consumers` block (members 1, commitIntervalMs 5000, comments saying why), `observeGroups: ["payments-enricher"]`, and the threshold comment `# records/min; 0: lag may not grow beyond one commit interval`.
- [ ] **Step 4: Run** `go test ./internal/config/` (all, including the drift and repo-config tests). Expected: PASS with the count printed.
- [ ] **Step 5: Mutation rows** in `config.tsv`, one per new comparison (`< 0`, `< 100`, empty, duplicate, prefix) and one for the `Hash` line (replace with a comment). Run them: all KILLED.
- [ ] **Step 6: Commit** `Config: target.consumers and target.observeGroups`. The message says that adding the defaulted `consumers` changes every existing file's test hash.

### Task 2: The own group (`replay.Group`)

**Files:**
- Create: `internal/replay/group.go`, `internal/replay/group_test.go`
- Test (live): `internal/replay/live_integration_test.go`; rows in new `testdata/mutations/lag.tsv` (header comment like the other TSVs)

**Interfaces:**
- Consumes: `replay.Stats` and `throttleHook` (same package) for the consumer's throttle, so the busiest-broker rule is shared, not copied.
- Produces:
  - `const GroupClientID = "understudy-consumer"`
  - `func StartGroup(ctx context.Context, conn []kgo.Opt, name string, members int, commitInterval time.Duration, start map[string]map[int32]int64, wait time.Duration) (*Group, error)`: commits `start` for `name` with `kadm.CommitOffsets` (the group is new and empty), then starts `members` separate `kgo.Client`s with `ConsumerGroup(name)`, `ConsumeTopics(<start's topics>)`, `ClientID(GroupClientID)`, `AutoCommitInterval(commitInterval)`, `BlockRebalanceOnPoll()`, `ConsumeResetOffset(kgo.NewOffset().AtEnd())`, the assign/revoke/lost callbacks and `WithHooks(throttleHook{st})`. It returns once every partition in `start` is assigned to some member. If that doesn't happen within `wait`, or the commit or a client fails, it stops what it started and returns an error that reads `consumer group <name>: <cause>: Understudy's own group needs READ on consumer groups prefixed "understudy-"; set target.consumers.members: 0 to run without it`. On a timeout, `<cause>` is `<n> of <m> partitions assigned after <wait>`.
  - `func (g *Group) ResetTo(ctx context.Context, ends map[string]map[int32]int64) error`: each member, from its own poll loop between polls, calls `SetOffsets` for its assigned partitions and then `CommitUncommittedOffsets`. Returns once every member has done so, or with the first error.
  - `func (g *Group) Rebalances(from, to time.Time) int`: see `rebalances` below.
  - `func (g *Group) Throttle(from, to int64) time.Duration`: `st.Window(from, to).Throttle`, over unix seconds `[from, to)`.
  - `func (g *Group) Close(ctx context.Context) error`: closes every member (they commit and leave), then `kadm.DeleteGroups`, returning the delete's error (or the group's error in the response).
  - `func (g *Group) Name() string`
  - pure: `type groupEvent struct{ At time.Time; Generation int32 }` and `func rebalances(events []groupEvent, from, to time.Time) int`: the number of distinct generations among events with `At` in `[from, to]`. Every assign, revoke or lost callback with a non-empty partition map records one event, with the member's `GroupMetadata()` generation.
- Each member's poll loop: `PollFetches` under a 250 ms timeout (so a reset is served even when nothing flows), drop the records, serve a pending reset, then `AllowRebalance()`.

- [ ] **Step 1: Failing unit test** `TestRebalancesCountsGenerationsInTheWindow`: events at t+1s gen 1, t+2s gen 2 (twice, two members), t+9s gen 3. For window `[t+0, t+5s]` the count is 2. Before the window, 0. On an edge (`At == to`), counted. Empty: 0.
- [ ] **Step 2: Run** `go test ./internal/replay/ -run TestRebalances`. Expected: FAIL (undefined).
- [ ] **Step 3: Failing live tests:**
  - `TestLiveGroupReadsCommitsAndIsDeleted`: 3-partition topic, 300 records, `start` all 0. `StartGroup(…, members 4, commitInterval 100ms, wait 30s)` returns: 4 members on 3 partitions is Review Focus 3. `kadm.Lag` total reaches 0 within 20 s. `Rebalances(readyAt, time.Now()) == 0`. After `Close`, `DescribeGroups` reports state `Dead`.
  - `TestLiveGroupResetToCommitsTheGivenOffsets`: 3 partitions with 100 records each, `start` all 0, `commitInterval` 1 hour (so nothing autocommits); wait 2 s. `ResetTo(each partition → 10)`, then `FetchOffsets` equals exactly 10 on each partition. `ResetTo(ends)` gives exactly the ends. Close.
  - Delete the topics and any group in `t.Cleanup`.
- [ ] **Step 4: Run** them with the it-aio env: `go test -tags integration -run 'TestLiveGroup' ./internal/replay/`. Expected: FAIL (undefined).
- [ ] **Step 5: Implement** `group.go` per Interfaces.
- [ ] **Step 6: Run** the unit and live tests: PASS. Then `go test ./internal/replay/`: PASS.
- [ ] **Step 7: Mutation rows** in `lag.tsv`: the `rebalances` window bounds, the distinct-generation count, the readiness test (all partitions), the `SetOffsets` call, the `CommitUncommittedOffsets` call, and the `DeleteGroups` call. Live rows carry `integration` and `-run TestLiveGroup`. All KILLED.
- [ ] **Step 8: Commit** `Replay: Understudy's own consumer group`.

### Task 3: Session wiring, lag sampling and the time series

**Files:**
- Create: `internal/run/lag.go` (sampling half), `internal/run/lag_test.go`, `internal/run/lag_integration_test.go`
- Modify: `internal/run/session.go`, `internal/run/replaymode.go` (`startScraper`, `keepUp`, `mirror` notes), `internal/run/engine.go` (`measure`), `internal/run/result.go` (schema 6 comment, `tick.Lag`, `Result.Consumer`), `internal/run/analyze.go` (`series`), `internal/run/noloss_integration_test.go` (Review Focus 2)
- Rows in `lag.tsv`

**Interfaces:**
- Consumes: Task 1's config fields; Task 2's `StartGroup`, `ResetTo`, `Close`, `Name`.
- Produces:
  - `type lagSample struct{ Lag window.Value; End int64 }`: one group at one tick. `Lag` is the sum of `GroupMemberLag.Lag`, and `End` the sum of `End.Offset`, over the group's partitions.
  - `func lagSamples(l kadm.DescribedGroupLags, groups []string) map[string]lagSample`. A group's sample is missing (`OK: false`) with these exact `Why`s:
    - absent from `l`: `no answer for the group`;
    - `Error()` non-nil: its text;
    - state `Dead`: `the group doesn't exist`;
    - empty lag: `the group has no committed offsets`;
    - any partition with `Lag < 0`: `partition <topic>[<p>]: <Err>`.
  - `tick.Lag map[string]lagSample`; `startScraper(parent context.Context, start time.Time, lag func(context.Context) map[string]lagSample) *scraper` and `measure` call `lag` (nil means no groups) alongside `scrapeAll`, in parallel, under a `scrapeTimeout()` context, and store the result on the tick stamped `at`.
  - `func (e *engine) lagSampler(groups []string) (func(context.Context) map[string]lagSample, func(), error)`: one `kgo.Client` with `ClientID("understudy-lag")` from `e.conn`, one `kadm.Lag` per call; a failed call marks every group missing with the error. It returns a nil func when `groups` is empty.
  - `func ownGroup(cfg *config.Config, runID string) string`: `config.OwnGroupPrefix + runID` in mirror mode with members > 0, else `""`.
  - `func groupLeftNote(name string, err error) string` = `fmt.Sprintf("consumer group %s was not deleted (%v): delete it with kafka-consumer-groups --bootstrap-server <bootstrap> --delete --group %s", name, err, name)`.
  - `session.group *replay.Group` (nil when off), `session.adm *kadm.Client` (the `understudy-lag` client, also used for step-start end offsets); `Result.Consumer *ConsumerInfo` with `ConsumerInfo{Group string json:"group"; Members int json:"members"; CommitIntervalMs int json:"commit_interval_ms"}`, set in mirror mode (Group `""` when off); `ResultSchemaVersion = 6`.
  - `series` adds, for every tick and every group with `Lag.OK`, `Point{Unix: tick.At, Source: "group:" + name, Metric: "lag_records"}`.
- Wiring:
  - `openSession` runs `StartGroup` after the observer's start offsets are read and before `NewProducer`, with `start` = those offsets and `wait` = 60 s. If anything after `StartGroup` fails, it closes the group (Review Focus 1).
  - Before each step's `rp.Step`, `keepUp` reads the `replayAs` end offsets and calls `ResetTo`. If that fails, the step's verdict is inconclusive with the reason `Understudy's consumer group couldn't start the step at the topics' end: <err>` (like `serr`).
  - `session.close` closes the group last, with a 30 s context, and appends `groupLeftNote` on error.
  - Groups sampled: the own group (if any) plus `cfg.Target.ObserveGroups`, in both modes.

- [ ] **Step 1: Failing unit tests**
  - `TestLagSamples`: one table row per `Why` above, plus an OK group whose two partitions' lags (5, 7) and ends (100, 200) give `Lag {12, OK}` and `End 300`.
  - `TestOwnGroup`: mirror, members 1 gives `understudy-<id>`; members 0 gives `""`; observe gives `""` even with members 2.
  - `TestGroupLeftNote`: the exact string.
  - `TestSeriesAddsLagPoints`: two ticks, one group OK then missing, gives one `group:g` `lag_records` point at the first tick's time.
- [ ] **Step 2: Run** `go test ./internal/run/ -run 'TestLagSamples|TestOwnGroup|TestGroupLeftNote|TestSeriesAddsLagPoints'`: FAIL (undefined).
- [ ] **Step 3: Failing live tests** in `lag_integration_test.go`, seeding like `TestLiveKeepUpBracketsABrokerQuota` (3-partition src and dst, 200 rec/s of 1000 B random values, `Timing{Warmup: 5s, Step: 20s}`, `multiples: [1]`, `refineSteps: 0`, no-loss off):
  - `TestLiveOwnGroupReadsTheReplayAndIsDeleted` (members 1): status complete. `r.Consumer.Group` is `understudy-` + `r.RunID`. The timeseries has `group:<that>` `lag_records` points inside the step's window. After the run, `DescribeGroups` gives `Dead`.
  - `TestLiveGroupOffSamplesObservedGroupsReadOnly` (members 0, `observeGroups: [it-observed-<suffix>]`; the test first commits offset 0 on every dst partition for that group):
    - a goroutine polls `ListGroups` every 500 ms during the run, and no group ending `-it-lag-off-lab` ever appears;
    - the timeseries has `group:it-observed-<suffix>` points;
    - `FetchOffsets` for the observed group is unchanged after the run;
    - the observed group is deleted in cleanup.
  - `TestLiveObserveSamplesObservedGroups`: `liveConfig`-style observe run on `understudy.m1.datagen`, `Timing{5s, 10s}`, with an observed group committed at offset 0. The timeseries has its points, and its commits are unchanged.
  - Review Focus 2: in `TestLiveSignalDuringNoLossAbortsTheRun`, after the run, `DescribeGroups(understudy-<run_id>)` is `Dead`.
- [ ] **Step 4: Run** with the it-aio env: `go test -tags integration -run 'TestLiveOwnGroup|TestLiveGroupOff|TestLiveObserveSamples|TestLiveSignalDuringNoLoss' ./internal/run/`: FAIL.
- [ ] **Step 5: Implement** per Interfaces. The mirror notes gain, when the group is off, `Understudy's consumer group was off (target.consumers.members: 0): consumer lag was not judged.` (Task 4 replaces the old lag note.)
- [ ] **Step 6: Run** the new unit and live tests, then `make check` and `make it-aio` (quota check before and after): PASS. Paste the counts.
- [ ] **Step 7: Mutation rows** in `lag.tsv`, for:
  - each `lagSamples` branch;
  - the `series` lag loop;
  - the `ResetTo` call in `keepUp` (live, `-run TestLiveConsumerQuota`; written now, killed after Task 4);
  - the group close in `session.close` (live, `-run TestLiveOwnGroup`);
  - the close on an `openSession` error.

  All KILLED except the `ResetTo` row, which is marked pending in the report.
- [ ] **Step 8: Commit** `Run: Understudy's consumer group reads every step; lag sampled each tick`.

### Checkpoint A (controller, not a subagent): early load skew

The group reads, and nothing judges it yet. Run the load-skew procedure in Task 7, Step 2, now. A `members: 0` shift against the reference stops the build until it's explained. Record the `members: 1` numbers in the ledger.

### Task 4: The lag judgement (approach A)

**Files:**
- Modify: `internal/run/lag.go` (window half), `internal/run/keepup.go` (`Step`, `judge`), `internal/run/replaymode.go` (`analyzeStep`, `keepUp`'s judge call, the methodology note), `internal/run/engine.go` (`finalize`: `Result.ObservedGroups`), `internal/run/result.go`
- Test: `internal/run/lag_test.go`, `internal/run/keepup_test.go` (existing `judge(s, 100)` calls become `judge(s, 100, lagRule{})`), `internal/run/lag_integration_test.go`; rows in `keepup.tsv` and `lag.tsv`

**Interfaces:**
- Consumes: Task 3's `tick.Lag`, `lagSample`, `session.group`.
- Produces:
  - `type lagPoint struct{ At time.Time; lagSample }`; `func groupPoints(ticks []tick, group string, keep func(tick) bool) []lagPoint`: one point per kept tick, missing samples included.
  - `func lagWindow(points []lagPoint, commit time.Duration) (growth, last window.Value, allowance float64)`:
    - present = points with `Lag.OK`. If `present < 2` or `2*present < len(points)`, growth and last are unknown with Why `<present> of <len> samples in the window`, plus `; last: <why>` of the last missing point if there is one (`no samples in the window` when `len == 0`).
    - growth = least-squares slope of lag against seconds, times 60.
    - last = the last present lag.
    - R = (last present `End` − first present `End`) / seconds between them; allowance = R × `commit.Seconds()`.
  - `type StepConsumer struct{ LagGrowthPerMin window.Value json:"lag_growth_per_min"; LagLast window.Value json:"lag_last"; LagAllowance float64 json:"lag_allowance"; ThrottledMs window.Value json:"throttled_ms"; Rebalances int json:"rebalances" }`
  - `type ObservedGroup struct{ Group string json:"group"; LagGrowthPerMin window.Value json:"lag_growth_per_min"; LagLast window.Value json:"lag_last" }`
  - `Step.Consumer *StepConsumer json:"consumer,omitempty"` and `Step.ObservedGroups []ObservedGroup json:"observed_groups,omitempty"`, filled in `analyzeStep` for every mirror step. When the group is off, the three Values are not OK with Why `groupOffWhy = "the own consumer group is off (target.consumers.members: 0)"`. `ThrottledMs` is the group's `Throttle(a, z)` over the step's full seconds, always measured.
  - `Result.ObservedGroups []ObservedGroup json:"observed_groups,omitempty"`: observe mode, over the window-phase ticks only.
  - `type lagRule struct{ On bool; MaxGrowthPerMin float64 }`; `func judge(s Step, p99Ms float64, lag lagRule) StepVerdict`.
- The rule, run after the producer's switch and before the status:
  1. If `lag.On` is false, skip all of this.
  2. If `Rebalances > 0`: `u("Understudy's consumer group rebalanced %d times in the window")`, and stop.
  3. If growth is unknown: `u("consumer lag unknown (%s)")`, and stop.
  4. `grew := growth > G && last > allowance`. Equal passes both. A draining step passes.
  5. If grew, the reason is `consumer lag grew %.0f records/min (limit %g), %.0f behind at the window's end (one commit interval explains %.0f)`. Then:
     - if held back (`ThrottledMs.OK && V >= minThrottledShare × window ms`): `f(reason + ": " + cnote)`;
     - else if `len(fails) > 0`: `f(reason)`;
     - else `u(reason + ": the cluster showed no sign of saturation, so Understudy's consumer may be the limit (" + hostEvidence(s.Host) + ")")`.
  6. `cnote = fmt.Sprintf("a broker returned %s of throttle time to Understudy's consumer: a client quota or a cluster limit", throttleAmount(T))` when T > 0. On a non-pass step it is appended last unless a reason already contains it, like the producer's note. It never changes the status.
- Methodology note (replaces the `not measured yet` line; copy fixed): `Consumer lag: Understudy's own consumer group (understudy-<run id>) reads the replayAs topics through every step and drops what it reads, committing every target.consumers.commitIntervalMs, so it measures how well the cluster serves fetches, not how fast an application processes. Each scrape tick samples its committed lag (end offset minus commit, summed over partitions). A step's lag grew when the least-squares slope over the window is above thresholds.maxLagGrowthPerMin (records per minute) and the last sample is above what one commit interval explains (the landed rate times the commit interval). That fails the step when another check failed or a broker throttled Understudy's consumer for at least 5% of the window; otherwise the step is inconclusive, since Understudy's consumer may be the limit. Each step starts the group at the topics' end; a rebalance in the window makes the lag check inconclusive. Groups in target.observeGroups are sampled the same way and reported, never judged.` It is written only when the group is on.

- [ ] **Step 1: Failing `TestLagWindow`** (R = 200 rec/s, `End(t) = 1e6 + 200t`, ticks every 5 s over 0–60 s):

| case | lag(t) | commit | growth | last | allowance |
|---|---|---|---|---|---|
| sawtooth in phase | `200 × ((t+2.3) mod 5)` | 5 s | 0 (±1) | 460 | 1000 |
| sawtooth out of phase | `200 × (t mod 7)` | 7 s | 276.9 (±1) | 800 | 1400 |
| ramp | `100t` | 5 s | 6000 (±1) | 6000 | 1000 |

  Plus three unknown cases:
  - 13 points with 6 present: unknown, Why starts `6 of 13 samples in the window; last: `;
  - 1 point: unknown;
  - 0 points: `no samples in the window`.
- [ ] **Step 2: Failing `TestJudgeStepLag`** table. The base is `healthy(1)` plus `Consumer{growth 0, last 100, allowance 1000, throttle 0, rebalances 0}` and `lagRule{On: true, MaxGrowthPerMin: 0}` unless the row says otherwise. Use the exact texts from the rule.
  - growth 120, last 3400: inconclusive, with the host-evidence text.
  - G = 120, growth 120: pass.
  - last equal to the allowance: pass.
  - throttle 3000 ms (exactly 5% of 60 s): fail, `…: a broker returned 3.0 s of throttle time to Understudy's consumer: a client quota or a cluster limit`.
  - throttle 2999 ms: inconclusive, with the cnote as the last reason.
  - E2E 150 plus growth: fail, the lag reason plain, second.
  - growth unknown: inconclusive, `consumer lag unknown (…)`.
  - draining (growth −500, last 5000): pass.
  - measured throttle 0 with steal 10%: inconclusive, and no reason contains `Understudy's consumer`.
  - rebalances 2: inconclusive, `Understudy's consumer group rebalanced 2 times in the window`; with E2E 150: fail.
  - `Send.Acked` 0 and `Send.ThrottledMs` unknown (acks 0), with growth 120 and last 3400: the same verdict as the first row.
  - `lagRule{}` with a growing consumer: pass, no lag reason.
- [ ] **Step 3: Run** `go test ./internal/run/ -run 'TestLagWindow|TestJudgeStep'`: FAIL.
- [ ] **Step 4: Failing live test** `TestLiveConsumerQuotaFailsKeepUpOnLag`:
  - Seed: 6 s window at 200 rec/s of 1000 B. `multiples: [0.25, 1]`, `refineSteps: 1`, `commitIntervalMs: 1000`, `Timing{5s, 30s}`. The quota is `consumer_byte_rate` 150000 on client-id `understudy-consumer`, removed in cleanup.
  - The 1x step fails, with the lag reason and `to Understudy's consumer: a client quota or a cluster limit`.
  - Its growth is within ±30% of `(R_bytes − Q) / b × 60`, where `b = E2E.WireBytes / E2E.Records` and `R_bytes = E2E.WireBytes / window full seconds` of that step.
  - The 0.25x step passes with no reason containing `consumer`.
  - The refine step (0.63x) has `Rebalances == 0`, and its first window `lag_records` point is below `2 × LagAllowance`: the step-start reset. (The spec says "at or below its allowance"; 2× keeps fetch-in-flight records from flaking, and without the reset that sample carries about 1,500 records.)
  - The group is `Dead` after the run.
  - Also add to `TestLiveOwnGroupReadsTheReplayAndIsDeleted`: 1x passes with no reason containing `consumer`; `Consumer` is measured; `Rebalances` is 0.
- [ ] **Step 5: Implement.** `keepUp` passes `lagRule{On: s.group != nil, MaxGrowthPerMin: *cfg.Thresholds.MaxLagGrowthPerMin}`. `finalize` fills `Result.ObservedGroups` from window-phase ticks.
- [ ] **Step 6: Run** the unit tests, then the live test 3 times: `go test -tags integration -run TestLiveConsumerQuotaFailsKeepUpOnLag -count=3 ./internal/run/` with the it-aio env. Then `make check` and `make it-aio` (quota check before and after): PASS. Paste each run's growth against its expected value.
- [ ] **Step 7: Mutation rows:**
  - `keepup.tsv`: each comparison in `grew`, held back (`>=`), the rebalance branch, the unknown branch, the `len(fails) > 0` branch, and the cnote append.
  - `lag.tsv`: the slope, the allowance formula, the half rule (`2*present < len`), `present < 2`, the window filter in `groupPoints`, and the observe-mode phase filter.

  All KILLED, including Task 3's pending `ResetTo` row.
- [ ] **Step 8: Commit** `Keep-up: judge the own group's lag growth`.

### Task 5: Preflight

**Files:** `internal/run/engine.go` (`preflight`), `internal/run/quotas.go`, a new `internal/run/groups.go`; tests in `internal/run/quotas_test.go` and a new `internal/run/groups_test.go`; rows in `quotas.tsv`.

**Interfaces:**
- `checkQuotas(ctx, describe, user string, mirror, group bool)`: with `group`, `clients[replay.GroupClientID] = observerQuotaKeys`, and names read `understudy-replay, understudy-observer or understudy-consumer`. Without `group`, the text is unchanged.
- `func (e *engine) checkOwnGroup()`, mirror only. Check `consumer group`, pass:
  - on: `understudy-<run_id>: <n> member(s) will read <replayAs topics, comma-separated>, committing every <c> ms; its READ ACL is proven when the session opens, before any load`;
  - off: `off (target.consumers.members: 0): no group is made, and consumer lag isn't judged`.
  - Use the singular for 1 member.
- `func (e *engine) checkObservedGroups(ctx, describe func(context.Context, ...string) (kadm.DescribedGroups, error), fetch func(context.Context, string) (kadm.OffsetResponses, error))`: one check per group, named `observed group <name>`, both modes. It never fails a run. Warn texts:
  - describe call error: `cannot describe it: <err>; its lag will read unknown`;
  - group error `GROUP_AUTHORIZATION_FAILED`: `not authorized to describe it: Understudy needs DESCRIBE on group <name>; its lag will read unknown`;
  - state `Dead`: `doesn't exist on the target cluster; its lag will read unknown`;
  - no committed offsets: `has no committed offsets; its lag will read unknown`.
  - Pass: `<state>, <n> members, commits on <k> partitions; reported, never judged`.

- [ ] **Step 1: Failing tests:** `TestCheckQuotas` rows for mirror with the group (pass text, and a warn for a `consumer_byte_rate` quota on `understudy-consumer`); `TestCheckOwnGroup` (on, 1 member; on, 2 members; off); `TestCheckObservedGroups`, one row per text above, with fake describe and fetch.
- [ ] **Step 2: Run:** FAIL. **Step 3: Implement**, called from `preflight` after `checkQuotas`. **Step 4: Run** the package tests: PASS. The quota check also runs live inside `TestLiveConsumerQuotaFailsKeepUpOnLag`: add an assertion that it warns with `{client-id=understudy-consumer} consumer_byte_rate=150000`.
- [ ] **Step 5: Mutation rows** for the group clients line and each warn branch: KILLED. **Step 6: Commit** `Preflight: the own group, its quota, and observed groups`.

### Task 6: Reports

**Files:** `internal/report/markdown.go`, `internal/report/report.go`, `internal/report/report_test.go`; rows in `run-report.tsv`.

**Interfaces:**
- Run label, mirror only (`r.Consumer != nil`), on its own line after the Status line and the Reason:
  - on: `**Understudy's consumer group:** understudy-<run_id>, 1 member, commits every 5000 ms`, with "members" for more than one;
  - off: `**Understudy's consumer group:** off (target.consumers.members: 0)`.
- Step table: two columns before Reasons.
  - `Lag growth /min (end)`: `%+.0f (%.0f)`, or `n/a (<why>)` if growth is unknown, or `n/a` with no `Consumer`.
  - `Consumer throttled s`: `v(c.ThrottledMs, "", 0.001, 1)`.
  - No thousands separators, like the rest of the table.
- `## Observed groups (reported, not judged)`, after the keep-up or headline section and before Preflight, only when `r.Config.Target.ObserveGroups` is non-empty. The table is `| Step | Group | Lag growth /min | Lag at the end |` in mirror mode and `| Group | Lag growth /min | Lag at the end |` in observe mode. Unknown values read `n/a (why)`.
- `steps.csv` appends `lag_growth_per_min`, `lag_last`, `consumer_throttled_ms` (`num(...)`; empty cells when `Consumer` is nil).

- [ ] **Step 1: Failing tests:** `TestMarkdownLabelsTheOwnGroup` (on, 1 member; on, 3 members; off; observe has no label); `TestMarkdownStepLagColumns` (measured `+120 (3400)` and throttle `1.5`, unknown `n/a (2 of 12 samples in the window)`); `TestMarkdownObservedGroups` (mirror, observe, none configured); `TestStepsCSVLagColumns` (the header's last three names, values, empty cells for a schema-5 step).
- [ ] **Step 2: Run:** FAIL. **Step 3: Implement.** **Step 4: Run** `go test ./internal/report/`: PASS.
- [ ] **Step 5: Mutation rows:** KILLED. **Step 6: Commit** `Report: the own group's label, lag columns and observed groups`.

### Task 7 (controller): Gates, load skew, README

- [ ] **Step 1: Gates on the committed tree.**
  - `make check` (paste the count);
  - `make it-aio` with the quota check before and after;
  - every mutation TSV, one file at a time with the it-aio env, all KILLED;
  - `TestLiveConsumerQuotaFailsKeepUpOnLag -count=3`;
  - `TestLiveKeepUpBracketsABrokerQuota` still brackets;
  - the leak check: no `understudy-it-*` topics, no quotas, no `understudy-` groups;
  - `docker events --since 10m` (or `docker ps -a` if it hangs) shows no other containers.
- [ ] **Step 2: Load skew** (spec, "Load skew and the regression gate").
  - Preconditions: AC power, 5 quiet minutes, only the lab on the Docker VM, the leak check clean, Datagen flowing.
  - Rebuild and prove `ladder-shift.py` first if the scratchpad lost it (identical pair: 0/32; +5% doctored copy: 32/32; reader connections 3→4: exit 1).
  - Run order, back to back, each with the same `UNDERSTUDY_WINDOW_FROM` and `UNDERSTUDY_WINDOW_TO` exported once, each `nohup caffeinate -is bash scripts/observe.sh -c <yaml>` with a log:
    1. `lab/m2-keepup-nogroup.yaml`;
    2. `lab/m2-keepup.yaml`;
    3. `lab/m2-keepup-nogroup.yaml`.
  - Gate: each `members: 0` run against the reference set. Statuses and reader connections must be equal, and slower cells must be inside same-code noise (10–16/32). If not, A/B against `main` from a clean worktree before concluding anything.
  - Report: `members: 1` against both `members: 0` runs. Make a per-step table of verdict, landed rate, ack p99, E2E p99, throttled s, host load and Understudy cores, with the 0-vs-0 differences beside it.
- [ ] **Step 3: README.**
  - Status: add a bullet for the own group and the lag rule, observed groups, and `members: 0`. Say a crashed run leaves an empty group that Kafka expires after `offsets.retention.minutes`.
  - Add two lines on the load skew with the lab's numbers.
  - Remove "consumer-lag thresholds" from Not built yet.
  - Rewrite the observe-mode line (`README.md:50`) as the spec says.
- [ ] **Step 4:** HANDOFF.md, then report to Jeremy. Push and the PR wait for his word.
