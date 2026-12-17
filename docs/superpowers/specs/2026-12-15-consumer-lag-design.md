# M4 slice 4.3: Understudy's own consumer group and lag (design)

Status: for Jeremy's review, 2026-12-15. Builder check done: its questions are answered
below, as calls marked "after the builder check" or as Jeremy's. The run label and the
load-skew measurement are Jeremy's (2026-12-15), as is moving the reader skew to its own
slice after 4.5. Branch `consumer-lag` off `main` (`3447db1`).
Plan row: M4 table, slice 4.3, in the M4 plan
(`~/.claude/plans/if-there-s-nothing-left-delegated-conway-of-…md`).

## Why

Keep-up today judges only the write side: did the cluster take Understudy's records on
schedule, quickly, without strain? A platform that takes the writes but can't serve its
readers isn't keeping up either. Real peak includes consumers.

- `thresholds.maxLagGrowthPerMin` is in the published schema (default 0, "lag must stay
  flat" in the example), but nothing reads it. Mirror runs print "Consumer lag … is not
  measured yet" (`replaymode.go:211`).
- 4.4 catch-up needs a group Understudy controls, so it can stop it, build a backlog and
  time the drain. M4 decision 3 (Jeremy, 2026-12-05): that's Understudy's own app-like group
  (`target.consumers`). Groups the user names are observed only, never stopped.

## Goals

1. In mirror mode, Understudy's own consumer group reads the `replayAs` topics through every
   keep-up step and commits the way an application does.
2. Every scrape tick samples committed lag for that group and for each group in
   `target.observeGroups`, and the samples go into `timeseries.csv`.
3. Keep-up judges the own group's lag growth against `maxLagGrowthPerMin`, using approach A
   below.
4. Broker throttle on Understudy's consumer is counted per step, the same way as the
   producer's. A step whose lag grew while one broker throttled the consumer for at least 5%
   of the window fails as "a client quota or a cluster limit".
5. Observed groups' lag is reported in `run.json`, `timeseries.csv` and `report.md`, in both
   modes. It never touches the verdict (Jeremy, 2026-12-15: "Report only").

## Non-goals

- Processing. The own group reads records and drops them. It measures how well the cluster
  serves fetches, not how fast an application processes. Its reason texts say "Understudy's
  consumer", never "your consumers".
- Stopping or restarting any group. That's 4.4, for the own group only.
- Flink job lag (M7).
- An own group in observe mode. Observe mode produces nothing, and reading the user's
  traffic would add load the user didn't ask for.
- Lag per partition in the outputs. Each group gets one total. Add partitions only when a
  need shows up.
- The group's own E2E, that is, the reader skew between the observer and the group (Jeremy,
  2026-12-15: its own small slice after 4.5).
  - With more than one member, the group has more fetches in flight per broker than the
    observer, each with a smaller response, so its records can arrive sooner. That's the
    consumer side of "more partitions, more throughput, less latency".
  - 4.3 doesn't time the group's records, so that effect isn't shown.
  - Timing them in mirror mode means changing the replay matcher: it pairs each read with
    its ack and deletes the pair on the first read (`internal/replay/joiner.go:139`).

## Anti-goals (a failure even if it works)

- A healthy step fails because of the commit cycle (lag climbs between commits and drops at
  each one). The published default of 0 has to pass a healthy step.
- The cluster gets blamed when Understudy's own consumer was the slow one.
- Any write to a named group: no join, no commit, no offset reset. Observing uses read-only
  admin calls only.
- The lab ladder's verdicts change without anyone noticing (see "Load skew and the
  regression gate").
- A run leaves a group behind without saying so.

## Constraints

- Project rules from the M4 plan's "How every slice is worked":
  - Test first.
  - Every mutation row KILLED. Timing-sensitive rows run 3 or more times.
  - Gates: `make check`, then `make it-aio` with the quota check before and after, then the
    leak check.
  - The keep-up regression gate, because this touches `internal/run`.
  - `docker events --since 10m` before measuring.
  - The schema↔Go drift tests.
  - README Status and HANDOFF.md updated.
  - One commit for the slice, on Jeremy's word.
- **Depends on PR #4** (the throttle total is the busiest single broker's, not a sum over
  brokers). This is a hard gate: the build starts from `main` once #4 has merged, and the
  consumer-throttle task is written against #4's final code.
  - As #4 stands, `replay.Stats` keeps each second's throttle per broker
    (`throttleMs map[int32]int64`), filled by `throttled(at, broker, d)` from
    `kgo.HookBrokerThrottle` with `BrokerMetadata.NodeID`.
  - `Window` sums each broker over the window and takes the largest total.
  - The consumer's throttle uses the same rule. Sharing that code or duplicating it is the
    builder's call.
- franz-go v1.22.3, kadm v1.20.0:
  - `kadm.Client.Lag` (`groups.go:1601`) gives committed lag per partition: end offset
    minus commit, or −1 with an error.
  - `kgo.HookBrokerThrottle` gives the throttle per broker.
- The scrape grid is 5 s (`config.ScrapeInterval`).
- Members use the run's connection options (`e.conn`: TLS, SASL). Nothing printed or written
  contains a credential. Payloads are never written anywhere.
- `run.json` schema goes to 6.

## Approaches considered (lag judgement)

| | How a step decides lag grew | Trade-off |
|---|---|---|
| **A. Slope, minus the commit cycle (picked by Jeremy, 2026-12-15)** | Fail only when the least-squares slope of the group's total committed lag over the window is above `maxLagGrowthPerMin`, **and** the window's last sample is above what one commit interval explains (landed rate × commit interval) | Keeps the published default of 0 meaningful without false fails. Two conditions to explain in a reason. |
| B. Plain slope | Slope above `maxLagGrowthPerMin` | Simplest. At 0, where samples land in the commit cycle can tip a healthy step into a fail. Fixing that means changing a published default. |
| C. Read position | Lag from the consumer's in-memory position, not its commits | No commit cycle. But it isn't the lag monitoring shows, and observed groups would still use commits: two definitions in one report. |

Observed groups (picked by Jeremy, 2026-12-15): report only. Understudy can't tell whether a
named application is slow or the cluster is, so their lag never enters the verdict.

## Design

### Config: schema and Go

```yaml
target:
  consumers:
    members: 1              # group members, each its own client; members beyond the partition count sit idle
    commitIntervalMs: 5000  # how often members commit (Java's auto.commit.interval.ms default)
  observeGroups: [payments-enricher, ledger-writer]  # read-only: lag reported, never judged
```

- **`target.consumers.members`:** integer, at least 0, default 1.
  - **0 turns the own group off** (Jeremy, 2026-12-15). No group is made, lag isn't judged,
    and every output says so.
  - It's for principals without group ACLs (no Understudy client joins a group today, so
    those principals run keep-up now), and for hosts that can't carry a second reader.
  - 4.4 catch-up needs the group, so it will refuse `members: 0`.
- **`target.consumers.commitIntervalMs`:** integer, at least 100, default 5000.
- **`target.consumers` in observe mode:** ignored. The schema description says it is mirror
  only.
- **`target.observeGroups`:** array of unique, non-empty strings, default empty.
  - Refused if an entry starts with `understudy-`: that prefix belongs to Understudy's own
    groups.
  - Applies in both modes.
- **`thresholds.maxLagGrowthPerMin`:** unchanged (number, minimum 0, default 0).
  - Its unit becomes explicit: **records per minute**, the group's total over its
    partitions.
  - Add that to the schema description and the example's comment.
- **`Unsupported()`:** nothing new. Lag is now built.
- **Test hash:**
  - `target.consumers` is part of the test, because it changes the load: it stays in the
    hash.
  - `target.observeGroups` only watches, so `Hash()` leaves it out (like `output`).
  - Adding the defaulted `consumers` changes every existing file's test hash. Say so in the
    commit message.

### The own group (mirror mode)

- **Name:** `understudy-<run_id>`, for example
  `understudy-20261215T120000Z-payments-month-end-bench`.
  - It's unique per run, so no run inherits another's offsets.
  - It's recorded in `run.json` as `consumer.group`.
- **Start, in `openSession`:**
  - After the observer's start offsets are read, and before the producer starts, commit
    those same `replayAs` end offsets for the group (`kadm.CommitOffsets`). Lag is then
    defined from the first tick, and nothing is skipped.
  - Then start `members` clients, each a separate `kgo.Client`, with:
    - `ConsumerGroup(name)` and `ConsumeTopics(replayAs…)`;
    - `ClientID("understudy-consumer")`, so a quota can target it and preflight can find
      one;
    - autocommit every `commitIntervalMs`;
    - the run's connection options;
    - a `HookBrokerThrottle` feeding per-broker, per-second consumer throttle stats.
  - Members poll and drop what they read.
- **Ready before load:** `openSession` returns only once every `replayAs` partition is
  assigned to a member. The wait is bounded, 60 s.
  - If the group can't be used (a refused commit or join, or no assignment in time), the run
    fails before any load.
  - The reason names the group and the ACL (READ on groups prefixed `understudy-`), and says
    `target.consumers.members: 0` runs without the group.
  - (Call, after the builder check.) Deleting the group needs DELETE on the same prefix.
    Without it, the run still runs; the close note says the group is left behind and why.
- **Lifetime:** (call, after the builder check)
  - The members run for the whole mirror session, from `openSession` to `session.close`,
    through no-loss as well. Lag is judged only on keep-up steps.
  - The group's CPU is Understudy's, so it counts in `understudy_cores`. That's the
    contention evidence working as intended.
- **Each step starts clean:** (call, after the builder check)
  - Before a keep-up step's warmup, the group moves to the topics' current end, so a backlog
    left by a failed step doesn't carry into the next one.
  - Steps stay independent, like the producer's: every step replays the same window from
    scratch.
  - Draining a backlog is catch-up's question (4.4), not keep-up's.
  - Mechanism is the builder's call: for example, members set their assigned partitions to
    the end offsets read at step start, or the group empties, commits and rejoins during
    warmup.
  - A step-start move doesn't count as a rebalance (next bullet).
- **Rebalances:** (call, after the builder check)
  - Members count rebalances (partitions revoked, lost or newly assigned) with their times.
  - A rebalance inside a step's window means the group stalled for a reason Understudy can't
    pin on the cluster. So that step's lag check is inconclusive: `Understudy's consumer
    group rebalanced <n> times in the window`, unless another check already failed the
    step.
  - The count goes into `run.json` (`steps[].consumer.rebalances`).
- **Close, in `session.close`:**
  - Members leave, then `kadm.DeleteGroups`.
  - If the delete fails, add a note naming the group, the missing DELETE ACL when that is the cause, and the command to delete it by hand (the target's brokers, and `--command-config` when the cluster isn't PLAINTEXT), and print it on the terminal.
  - A crashed run leaves an empty group, which Kafka expires after
    `offsets.retention.minutes`. The README says so.

### Lag sampling

- **Each tick:** one `kadm.Lag` call per group (the own group and each observed group), run
  concurrently, on the target cluster. kadm fails a whole call when any topic in it can't be
  described (its metadata request returns TOPIC_AUTHORIZATION_FAILED); a group without
  DESCRIBE fails only itself. One call per group keeps each group's error its own.
  - It uses its own admin client, `ClientID("understudy-lag")`, opened with the session (or,
    in observe mode, with the measurement).
  - It's bounded by `scrapeTimeout()`.
  - It runs alongside `scrapeAll`, so it doesn't push the grid.
  - The sample is stamped with the tick's grid time (`tick.At`).
- **Per group:** the sample is the sum of `Lag` over the group's partitions, plus the sum of
  their end offsets (`GroupMemberLag.End`). The judge reads the landed rate from the end
  offsets.
  - The own group covers the `replayAs` topics.
  - An observed group covers every topic it has commits for, as kadm reports.
  - If any partition reads −1, or the group errors, that group's sample is missing, with the
    reason (a `window.Value` with `OK: false`).
- **Storage:** `tick` gains `Lag map[string]window.Value`, keyed by group name. Ticks from
  `startScraper` and from observe mode's `measure` loop both carry it.
- **Read-only for named groups:** `kadm.Lag` only describes, fetches offsets and lists
  offsets. Nothing in the code path for observed groups may commit or join. A test proves
  their commits are unchanged after a run.

### Step judgement (approach A)

| Input | Meaning |
|---|---|
| Samples | The own group's lag samples at ticks inside `[WindowStart, WindowEnd]` (the same `in` as `analyzeStep`) |
| R | Records landing per second on the `replayAs` topics: the rise in the samples' summed end offsets from the first to the last sample in the window, over the seconds between them. (Call, after the builder check.) Using end offsets, not `Send.Acked`, means R doesn't depend on `acks` (under `acks: "0"` no produce response comes back), and it's exactly what the consumer has to keep up with. If nothing landed, the allowance is 0, but lag can't grow either. |
| C | `commitIntervalMs` / 1000 |
| T | The consumer's throttle in the window, from the busiest single broker (PR #4's rule) |
| G | `maxLagGrowthPerMin` |

- **Group off (`members: 0`):** no lag check, so no lag reason and no status change. The
  step's `consumer` fields read not measured, with why: `the own consumer group is off
  (target.consumers.members: 0)`. Observed groups are still sampled and reported.
- **growth:** the least-squares slope of the samples present, in records per minute.
- **Unknown lag:** fewer than 2 samples, or fewer than half the window's ticks present,
  makes the step's lag unknown. That's inconclusive: `consumer lag unknown (<why>)`.
- **last:** the last sample present in the window.
- **allowance:** `R × C` records, what one commit interval explains.
- **grew:** `growth > G && last > allowance`.
  - Equal to the limit passes, on both comparisons.
  - A draining step (negative slope, last above the allowance) passes. That's the case after
    a failed higher multiple, when the ladder narrows downward.
- **Lag reason text:** `consumer lag grew <growth> records/min (limit <G>), <last> behind at
  the window's end (one commit interval explains <allowance>)`.
- **When `grew` is true**, after the producer's checks, so the count of fails already
  includes them:
  - **Held back:** T is at least `minThrottledShare` (5%) of the window. Fail; the reason
    gets `: a broker returned <T> of throttle time to Understudy's consumer: a client quota
    or a cluster limit`.
  - **Something else already failed the step:** fail with the lag reason.
  - **Otherwise:** inconclusive, with the lag reason plus `: the cluster showed no sign of
    saturation, so Understudy's consumer may be the limit (<hostEvidence>)`.
- **Consumer throttle below 5%** on a step that isn't a pass: named as the last reason, like
  the producer's. It never changes the status.
- **`verdictLine`:** unchanged. It already quotes the first failing step's first reason.

### Outputs

- **`run.json` (schema 6):**
  - `consumer`: `{group, members, commit_interval_ms}`, mirror only.
  - `steps[].consumer`:
    - `lag_growth_per_min` and `lag_last`: `{v, ok, why}`;
    - `lag_allowance`: a number;
    - `throttled_ms`: `{v, ok, why}`.
  - `steps[].observed_groups[]`: `{group, lag_growth_per_min, lag_last}`, both
    `{v, ok, why}`.
  - Observe mode: a top-level `observed_groups[]` with the same fields, over the run's
    measured window. That's only the ticks in the `window` phase, not warmup; "half the
    window's ticks" counts window seconds / 5. (Call, after the builder check.)
  - `steps[].consumer.rebalances`: an integer (see Rebalances).
- **`timeseries.csv`:** one row per tick per group, with source `group:<name>` and metric
  `lag_records`. Lag samples go in no other file.
- **`steps.csv`:** append, never reorder: `lag_growth_per_min`, `lag_last`,
  `consumer_throttled_ms`. A missing value is an empty cell.
- **`report.md`:**
  - **Run label** (Jeremy, 2026-12-15): in mirror mode, one header line after the Status
    line. It reads `Understudy's consumer group: understudy-<run_id>, <n> member(s),
    commits every <c> ms`, or `Understudy's consumer group: off (target.consumers.members:
    0)`. Use the singular for one member. A reader can then tell at a glance whether a run
    carried the group's extra read, and the test hash already tells the runs apart.
  - The step table gains two columns before Reasons: `Lag growth /min (end)` (for example
    `+120 (3,400)`) and `Consumer throttled s`. A missing value reads `n/a (why)`.
  - A new section, `Observed groups (reported, not judged)`: one row per group, per step in
    mirror mode or for the window in observe mode.
- **Methodology note:** replace the "not measured yet" note with the rule above in one
  paragraph, including that the own group reads and drops records.

### Preflight

- **`consumer group`:** prints the group name it will use (mirror mode), or that the group is
  off with `members: 0`. Its ACL is proven at session open, before any load.
- **`client quotas`:** add `understudy-consumer` to `quotasFor`'s clients, with its read keys
  (`consumer_byte_rate`, `request_percentage`).
- **`observed groups`:** for each group, describe it. Warn when:
  - it doesn't exist;
  - it has no commits ("its lag will read unknown");
  - describing it isn't authorized (name the DESCRIBE ACL).

  This check never fails a run.

### README

- **Status:** add a bullet for the own group and the lag rule, and remove "consumer-lag
  thresholds" from "not built yet".
- **Observe-mode line (`README.md:50`):** replace "the verdict rests on broker metrics and
  consumer lag" with words saying that observe mode's verdict rests on broker metrics, and
  that the lag of the groups you name is reported, never judged.
- **The load skew:** two lines saying that the own group adds one full read of the replayed
  bytes to every step, what the lab measured (see below), and that `members: 0` turns it
  off.

## How we'll know it works

- **Unit:**
  - **`judge` table** (`keepup_test.go` style):
    - growth over the limit, and equal to it;
    - last equal to the allowance;
    - held back at exactly 5% and just under;
    - another check already failed;
    - healthy and not throttled, giving inconclusive with host evidence;
    - unknown lag;
    - a draining step;
    - throttle under 5% named last;
    - a measured throttle of 0 naming no throttle;
    - a rebalance in the window, giving inconclusive, and with another check failed, giving
      fail;
    - R taken from end offsets, so `acks: "0"` judges the same as `acks: all`;
    - group off: no lag reason, and the fields read not measured with the why.
  - **Slope function, worked by hand:**
    - a sawtooth with the commit period, sampled at 5 s, gives a slope of about 0 and a last
      sample at or below the allowance;
    - a ramp gives its slope.
  - **Config:**
    - validation errors: members −1, commitIntervalMs 50, a duplicate group, an
      `understudy-`-prefixed group;
    - members 0 is valid;
    - schema↔Go drift;
    - `observeGroups` doesn't change the test hash.
- **Live (`it-aio`):**
  1. **Healthy 1× step, no quota:** no lag reason. The lag rows are in `timeseries.csv`. The
     group is gone after the run (described as Dead or not found).
  2. **Known answer:**
     - Set a `consumer_byte_rate` quota on client-id `understudy-consumer` at Q, below the
       1× byte rate.
     - The step fails with the lag reason and the consumer throttle text.
     - The measured growth is within ±30% of `(R_bytes − Q) / b × 60`, where b is the wire
       bytes per record the observer measured in the same window. Run it 3 times.
     - The quota is removed in `t.Cleanup`, and the quota check runs before and after.
  3. **Group off:** `members: 0` on the same 1× step. No `understudy-` group exists during
     or after the run, and the step has no lag reason.
  4. **Observed group:**
     - Commit fixed offsets for a named group on a lab topic, then run.
     - Its lag is in `timeseries.csv` and the report, and the verdict never mentions it.
     - Its commits are unchanged after the run.
- **Live, step-start reset:** after a step that failed on lag (the quota case), the next
  step's first window sample is at or below its allowance.
- **Load skew and the regression gate** (Jeremy, 2026-12-15):
  - **Why two questions:** the group can only add load to the numbers keep-up judges. It
    sends a second copy of every record out of the brokers, and in the lab it adds CPU on
    the producer's host.
    - It can't speed up the observer, which times each record when its fetch response is
      decoded (`internal/consume/observer.go:83`).
    - So comparing a run with the group against the old reference would mix the group's
      load with real regressions.
  - **When:** as soon as the group reads, before the lag judge exists, so the numbers arrive
    early. Rerun both after the judge lands, for the PR.
  - **How:** same build, same session, back to back, under the measurement rules (AC
    power, `caffeinate -is`, nothing else running, `docker events --since 10m` clean).
    - (Call.) Run order is `members: 0`, then `members: 1`, then `members: 0` again. The
      two `members: 0` runs show the run-to-run noise, so the table can say whether the
      skew is larger than that noise.
  - **Gate: `members: 0` against the reference.**
    - Step verdicts equal the reference, and `TestLiveKeepUpBracketsABrokerQuota` still
      brackets.
    - That proves 4.3 changed nothing else. A shift here stops the build until it's
      explained.
  - **Report: `members: 1` against `members: 0`.** This is the load skew. It's reported,
    never gated.
    - The PR gets a per-step table: verdict, landed rate, ack p99, E2E p99, throttled
      seconds, host load and Understudy cores, with the noise between the two `members: 0`
      runs beside it.
    - A verdict that shifts is a finding the PR states plainly, not a failure. The default
      `members: 1` stands.
    - The README's two lines (see README) quote the result.
- **Mutation rows** (`keepup.tsv`, plus new rows for the lag and consumer code):
  - every comparison in `grew` and in the held-back test;
  - the allowance formula;
  - the slope;
  - the missing-sample rule;
  - the group delete;
  - the read-only guard for observed groups.

## Left to the builder

- Names inside `internal/` (files, types, functions), except the output names fixed above.
- How to wait for the assignment, and how lag sampling runs alongside `scrapeAll`.
- Where the member clients live (for example `internal/consume/group.go`), and where sampling
  and judging live (for example `internal/run/lag.go`).
- Task order and size in the plan.
