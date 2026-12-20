# M4 slice 4.4: catch-up (design)

Status: approved by Jeremy, 2026-12-18. Builder check done: its questions are answered
below, as calls marked "after the builder check", or as Jeremy's. Branch `catch-up` off `main`
(`648243c`, 4.3 merged as PR #6).
Plan row: M4 table, slice 4.4, in the M4 plan
(`~/.claude/plans/if-there-s-nothing-left-delegated-conway-of-…md`), with its settled
decision (Jeremy, 2026-12-05): catch-up has a time limit of 3 × `backlogMinutes`, derived,
no new config field; reaching it fails the test, and the verdict gives the records still
behind and whether lag was still falling.

## Why

The README asks "If consumers or a Flink job stop, how fast do they clear the backlog?" and
promises a verdict line for it: "✅ Clears 1 hour of peak backlog in 6 min 10 s." Today
`tests.catchUp` is refused as not built (`config.go:818`), so a mirror run can only say
whether the cluster keeps up while every consumer is healthy.

A change board also wants the other half: after a consumer outage at peak, does the cluster
let consumers recover, and how long does it take? Draining a backlog reads older data,
often from disk rather than the page cache, while new traffic keeps arriving. Keep-up never
exercises that.

4.3 built what catch-up needs: Understudy's own consumer group, `understudy-<run id>`, and its
committed lag sampled every scrape tick (M4 decision 3: catch-up stops the own group only;
named groups are observed, never stopped).

## Goals

1. In mirror mode, after keep-up, catch-up times how long Understudy's own group takes to
   clear `backlogMinutes` of peak backlog after it stops and restarts, with 1× traffic still
   flowing.
2. "Stop" means the members leave the group, as a crashed or redeployed application's would,
   and "restart" means new members join it and resume from the group's commits (Jeremy,
   2026-12-18). The time includes the rejoin.
3. The verdict is one line in the README's block: pass, fail at the time limit, inconclusive
   or not run, each with its reason.
4. A drain is never reported faster than it was: not when retention deleted the backlog, not
   when the group skipped to the end, and not below what the lag sampling can resolve.
5. Groups in `target.observeGroups` keep being sampled and are reported for the catch-up
   phases. They are never stopped.

## Non-goals

- Processing. The group reads records and drops them, so the time is how fast the cluster
  hands the backlog to a consumer that does nothing with it: a best case for a real
  application. The report says so, as 4.3's lag note does.
- Pausing the group instead of stopping it (approach B for "stop", below).
- Stopping, pausing or committing for any named group.
- Catch-up in observe mode: Understudy has no group of its own there.
- Running catch-up without keep-up: it needs keep-up's highest passing multiple.
- A drain-time threshold. Pass means drained within the limit; there's no new config field.
- Flink job lag (M7) and per-partition drain times.
- Stretch replay (`loop: false`, ADR-0004): the backlog is built by looping the window, as
  every keep-up step does.

## Anti-goals (a failure even if it works)

- A fast or passing catch-up because retention deleted backlog the group never read, or
  because rejoining members found their commit out of range and jumped to the end.
- A precise-looking drain time shorter than the sampling can measure.
- The cluster blamed when Understudy's consumer was the slow one.
- Keep-up's results change. Catch-up runs after keep-up and must leave its steps, verdict and
  `steps.csv` exactly as they are (the regression gate).
- A run leaves the group, or a test leaves a quota, behind without saying so.
- Any write to a named group.

## Constraints

- Project rules from the M4 plan's "How every slice is worked": test first; every mutation row
  KILLED (timing-sensitive rows 3 or more times); `make check`, then `make it-aio` with the
  quota check before and after, then the leak check; the keep-up regression gate (this
  touches `internal/run`); `docker events --since 10m` before measuring; the schema↔Go drift
  tests; README Status and HANDOFF.md updated; one PR for the slice, on Jeremy's word.
- The scrape grid is 5 s (`config.ScrapeInterval`); the group commits every
  `target.consumers.commitIntervalMs` (default 5000).
- `replay.Replayer.Step` runs for a fixed duration and loops the window
  (`internal/replay/step.go`).
- `replay.StartGroup` always commits a start position before the members join, and its members
  reset to the end when a commit is out of range (`kgo.ConsumeResetOffset(AtEnd)`,
  `internal/replay/group.go`). `Group.Close` makes each member commit and leave, then deletes
  the group.
- Topic configs, including `retention.ms` and `retention.bytes`, are read in preflight as
  tunings (`engine.go`, `DescribeTopicConfigs`); without DescribeConfigs they are unknown.
- franz-go v1.22.3, kadm v1.20.0.
- `run.json` schema goes to 7.
- With the defaults (`backlogMinutes` 60), catch-up adds the baseline (keep-up's warmup plus a
  minute), 60/M minutes of build at multiple M, and the drain, up to 3 h.

## Approaches considered

**How "stop" works**

| | What happens | Trade-off |
|---|---|---|
| **A. Members leave and rejoin (picked by Jeremy, 2026-12-18)** | The members commit and leave; later new members join the same group and resume from its commits | Matches "consumers stop" and a crashed or redeployed app. The time includes the rejoin's rebalance, a few seconds. |
| B. Members pause | The members stay in the group and stop fetching, then resume | No rebalance, so the time is pure drain. It models a stalled app rather than a stopped one. |

**How the drain is measured and the replay driven**

| | How | Trade-off |
|---|---|---|
| **A. Reuse 4.3's machinery (picked by Jeremy, 2026-12-18)** | Three replay steps in a row on the session (1× baseline, M× build, 1× drain that ends early); the drain ends at the first committed-lag sample, on the 5 s scrape grid, back at the baseline | The lag operators see on their dashboards, and the same number keep-up and the observed groups use. Least new code. Resolution about one scrape interval plus one commit interval (10 s by default). |
| B. A per-second drain clock | As A, but the members report their read position every second and the drain ends when every partition reaches its end offset | About 1 s resolution, but a second lag source that differs from committed lag by up to one commit interval: two lags for one group in one report. |
| C. One continuous replay | One replay through all three phases, changing its rate in place | No gap between phases, but it changes the replayer's core loop, including the pass numbers no-loss uses to tell copies of the window apart, to remove a sub-second gap. |

## Design

### Where it runs

`mirror()` runs keep-up, then catch-up when `tests.catchUp.enabled`, then no-loss, on the one
session, and closes the session last. Catch-up doesn't run when keep-up was stopped by a
signal (the run is aborted, as today). It is skipped, with status "not run" and a reason,
when:

- no keep-up step at 1× or above passed (`KeepUp.CapacityLow < 1`): the cluster can't hold
  the peak, so there is no recovery to time;
- the backlog can't fit in the `replayAs` topics: the sum over their partitions of
  `retention.bytes` is below the backlog's bytes. Deletion would be certain, so the result
  would be inconclusive at best. The inputs (after the builder check):
  - the backlog's bytes are B × 60 × the bytes per second at 1×, taken from the last keep-up
    step at M: its sent bytes over its measured window, divided by M;
  - each topic's `retention.bytes` comes from the topic tunings preflight read, and its
    partition count from preflight's topic metadata;
  - the gate applies only when every `replayAs` topic has a known, finite `retention.bytes`.
    With one at −1 or unknown (no DescribeConfigs), the bytes per topic can't be compared, so
    there is no gate: preflight has already warned, and the runtime guard stays.

A signal during catch-up (after the builder check, matching keep-up's) ends the run as
`aborted`, with the reason "stopped by signal during catch-up; its verdict is not judged".
Catch-up is inconclusive ("stopped by signal before the drain finished"), no-loss doesn't
run, and the session still closes and deletes the group.

**No-loss and memory** (after the builder check). No-loss counts every record on the
`replayAs` topics, so it counts catch-up's sends too: nothing changes in the joiner or
no-loss. The joiner holds only what is in flight: a pair is deleted once it is both acked
and read (`joiner.go`, its `sent` and `read` maps), and the ledger is counters. So memory
follows the observer's lag, and keep-up's passing step at M showed the observer keeps up at
M. A drain step cancelled early leaves copy numbers unused; out-of-order compares
(copy, offset), so a gap in copy numbers is harmless.

**Catch-up's own record** (after the builder check). Catch-up writes a `CatchUp` structure of
its own and nothing to `KeepUp.Steps`. Its host-load window over the drain uses the same
`hostload` code as a step, stored in `catch_up`.

### The three phases

Let R be the window's rate (its records over its length: 1×), M keep-up's highest passing
multiple (`CapacityLow`), and B `backlogMinutes`.

1. **Baseline.** Reset the group to the end (`resetGroup`, as each keep-up step does) and
   replay at 1× for keep-up's warmup plus one minute. The baseline lag is the highest
   committed-lag sample in that last minute, and at least 4.3's allowance (the minute's
   landed rate × the commit interval). The highest sample, because the commit cycle makes lag
   a sawtooth, and the drain is over once lag is back inside its normal sawtooth.
2. **Stop and build.** The members commit and leave (below). Replay at M× for B / M minutes,
   which sends B minutes of peak traffic: the backlog target is B × 60 × R records. The
   actual backlog is the group's committed lag at the rejoin, and is what the verdict
   reports. Mirror mode always loops the window (`loop: false` is refused), so
   `Schedule.Check` accepts a build of any length, and one shorter than a pass sends the
   window's beginning. A build that falls behind its schedule (B / M can be longer than a
   keep-up step) only makes the backlog smaller: the verdict uses the measured backlog, and
   the reason says it fell short when it is under 90% of B. It is not a failure (after the
   builder check).
3. **Rejoin and drain.** Start a 1× step with a limit of 3 × B, then rejoin the group, so
   traffic is flowing when the members come back. The clock starts at the rejoin call. At
   each scrape tick, the newest own-group lag sample is compared with the baseline; the first
   one at or below it ends the drain: cancel the 1× step (a cancelled step is not an error)
   and record the drain time. Reaching the limit ends it too.

Ticks get phase labels `catch-up:baseline`, `catch-up:build` and `catch-up:drain` in the time
series, as keep-up steps label theirs.

### Stopping and rejoining the group

`replay.Group` gains two operations:

- **Stop.** Stop the poll loops and close every member the way `Close` does (each commits what
  it read and leaves), but keep the admin client, the commits and the group. The group is
  then empty.
- **Rejoin.** Start `members` new clients with the same options as `StartGroup`, without its
  initial commit, so they resume from the group's commits. Their throttle hook feeds the same
  stats, so `Throttle` covers the drain, and their reads add to the same count. On an
  out-of-range commit they reset to the earliest offset, not the end, so they read what is
  left instead of skipping it (the retention guard below still makes that inconclusive).
  Rejoin returns once every partition is assigned and every member has joined, as
  `StartGroup` does (`groupStartWait`); the report gives that rejoin time separately.

`Close` still works after `Stop` with no members, so a run stopped mid-catch-up still deletes
the group. Rebalances during the rejoin are expected; ones after the group is ready are
counted and reported, not judged.

### The verdict

| Status | When | Verdict line (examples) |
|---|---|---|
| pass | lag back at the baseline within 3 × B | `✅ Clears 1 hour of peak backlog in 6 min 10 s.` |
| fail | the limit reached, with M ≥ 4/3 or a broker throttling the group | `❌ Catch-up: 1,234,567 records still behind after 3 h; lag was still falling (about 40 min more at the last rate).` or `…; lag had stopped falling.` |
| inconclusive | see below | `⚠️ Catch-up: retention deleted 52,000 records of the backlog before Understudy's consumer read them.` |
| not run | the two cases above | `⚠️ Catch-up: not run: no keep-up step at 1× or above passed.` |

- **Still falling** (after the builder check): the least-squares slope of the own group's lag
  over the drain's last 5 minutes (the whole drain when shorter), with 4.3's `lagWindow`.
  Negative: "still falling", and the time left is (last lag − baseline) ÷ the slope's size.
  Zero or positive: "had stopped falling". When `lagWindow` can't give a slope: "its trend is
  unknown".
- **Backlog size** in the line is the measured backlog (lag at the rejoin ÷ R), in minutes,
  or hours when whole. When it is under 90% of B, the reason says the build fell short and
  why (the build step's send summary).
- **Resolution.** A drain time at or under one scrape interval plus one commit interval is
  written "in under 10 s" (with the run's actual values), never as a smaller number.
- **Throttle.** When one broker throttled the group for at least 5% of the drain (4.3's rule,
  busiest broker), a pass names it ("…in 9 min, while a broker throttled Understudy's consumer
  for 62% of it") and a fail at the limit gives "a client quota or a cluster limit" as its
  cause, as keep-up does.
- **Why a fail at the limit blames the cluster.** Draining 3 × B of backlog in time needs the
  group to read about 4/3 of R: R of new traffic plus B·R spread over 3B. Keep-up's step at
  M passed with the group reading from the tail and its lag flat, which shows the group reads
  at least M × R. So when M ≥ 4/3, a missed limit points at the cluster serving the older
  data, not Understudy's consumer.
- **When M < 4/3** (Jeremy, 2026-12-18: inconclusive, refining the 2026-12-05 rule), the group
  was never shown to read fast enough, so a missed limit is inconclusive, as 4.3 treats
  lag growth that may be Understudy's own: `⚠️ Catch-up: 1,234,567 records still behind after
  3 h; keep-up only showed Understudy's consumer reading at 1.2× the peak, so it may be the
  limit.` A broker that throttled the group for at least 5% of the drain still makes it a
  fail, as "a client quota or a cluster limit".
- **Inconclusive** when:
  - retention deleted backlog the group hadn't read: at the rejoin or any drain tick, a
    partition's log start is above the group's commit; the line gives the records deleted
    unread (the sum of log start − commit where positive);
  - the limit was reached with M < 4/3 and no broker throttling the group (above);
  - lag couldn't be read when it mattered: no baseline sample, or every drain sample unknown
    (a drain that ends on a readable sample after unknown ones is still a pass);
  - the group couldn't stop or rejoin, or the build step's replay returned an error;
  - the run was stopped by a signal during catch-up ("stopped by signal before the drain
    finished").
- **Exit code.** A catch-up fail exits 0, as a keep-up fail does: both are capacity verdicts.
  Only no-loss exits 1.

### Config

No new fields. `tests.catchUp.enabled` (default true) and `backlogMinutes` (default 60,
minimum 1) are as published.

- `Unsupported()` drops "tests.catchUp: not built yet". It adds, for observe mode with catch-up
  on, "tests.catchUp: observe mode has no consumer group of Understudy's to stop (set
  enabled: false)", in the shape of no-loss's observe-mode entry.
- `validate` refuses catch-up on with `target.consumers.members: 0`, naming both fixes (4.3's
  design said it would).
- The keep-up-disabled refusal stays; its text also names catch-up, which needs keep-up's
  capacity.
- Every lab config already sets `catchUp.enabled: false`, so their runs don't change.
  `TestUnsupported` changes to show catch-up is runnable in mirror mode.

### Preflight

- A `catch-up retention` check, when catch-up is on: warn when a `replayAs` topic's
  `retention.ms` (where it isn't −1) is under 4 × B, the oldest a backlog record can get in a
  drain that runs to the limit; warn that it can't be checked when topic configs are unknown.
  A warning, not a refusal: deletion isn't certain, and the runtime guard catches it.
- The group's ACLs are already checked (4.3): READ, and DELETE to delete it at the end.
  Leaving and rejoining needs nothing more.

### Outputs

- **run.json** (schema 7): `catch_up` with status, verdict, reasons, `backlog_minutes`,
  `build_multiple`, `backlog_target_records`, `backlog_records`, `baseline_lag`, the phase
  times (stopped, rejoined, ready, drained or limit), `rejoin_seconds`, `drain_seconds`,
  `limit_seconds`, `resolution_seconds`, `lag_left` and `lag_falling` at the limit, the
  drain's read rate, the group's throttle (busiest broker), rebalances after ready,
  `deleted_unread`, the host load and Understudy's cores over the drain, and the observed
  groups over the drain.
- **report.md**: the catch-up line in the verdict block, and a catch-up section after
  keep-up's with the phases and numbers, and a note that the group drops what it reads, so
  the time is the cluster's side of a recovery.
- **summary.csv**: catch-up status and drain seconds.
- **timeseries.csv**: the phase labels above; the lag rows are 4.3's.
- **Terminal**: a line as each phase starts, a drain progress line each minute (lag, read
  rate, time left to the limit), and the verdict.

### README

Status gains a catch-up bullet: what it does, the leave-and-rejoin stop, the limit, the
retention guard, and that the time is a best case because the group drops records.
"Not built yet" loses `catch-up`. The test table and verdict example stay.

## How we'll know it works

- **Unit** (test first, each seen failing for the right reason):
  - drain end on synthetic lag series: drains, never drains (still falling, and flat), a
    sample exactly at the baseline, unknown samples before a readable one, all unknown;
  - baseline: highest sample in the minute, floored at the allowance;
  - resolution: a drain inside one resolution reads "under N s";
  - the gates: no pass at 1× or above, `retention.bytes` too small, −1 ignored;
  - the retention guard: log start above a commit gives inconclusive with the deleted count;
  - the limit with M just under and just at 4/3, with and without a throttled drain;
  - verdict lines and the 5% throttle naming;
  - config: observe-mode refusal, `members: 0` refusal, `TestUnsupported`, schema drift.
- **Live** (`make it-aio`):
  - the known answer from the M4 plan: a consumer quota Q on the group's client id
    (`understudy-consumer`), set between R and 2R in bytes, makes the drain take about
    backlog bytes ÷ (Q − R bytes); with B = 1 the drain lands within a stated tolerance of
    that, and the verdict names the throttle;
  - stop and rejoin keep the commits, the members rejoin, and the group is deleted at the end
    (leak check), including after a signal mid-drain;
  - the quota check before and after shows nothing left behind.
- **Mutation rows** for the drain end, baseline, resolution, gates, retention guard, throttle
  naming and verdict choice: all KILLED.
- **Regression gate:** `TestLiveKeepUpBracketsABrokerQuota`, and the lab ladder
  (`lab/m2-keepup.yaml`, catch-up off) compared with the reference.
- **On the lab:** a new `lab/m4-catchup.yaml` (a few minutes of backlog) run once without a
  quota and once with one, both reported in the PR.

## Left to the builder

- Type, field and function names; how Stop and Rejoin share code with `StartGroup`.
- How the drain step is cancelled and run beside the tick loop.
- Test hooks for short phases (the way `Options.Timing` shortens keep-up).
- Duration formatting ("1 hour", "6 min 10 s"), and the summary.csv column names.
- The live test's tolerance, from the arithmetic plus one resolution.
- Whether the host-load window reuses keep-up's step code.
