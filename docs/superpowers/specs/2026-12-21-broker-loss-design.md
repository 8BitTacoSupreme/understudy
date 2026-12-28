# M4 slice 4.5: broker-loss (design)

Status: draft for the builder, 2026-12-21. Branch `broker-loss` off `main` (`7eecba3`, PR #11
merged). Plan row: M4 table, slice 4.5. Settled decisions (Jeremy, 2026-12-05): broker-loss
is operator-driven. Understudy prompts, the operator restarts a broker, Understudy detects it
and measures. Understudy holds no credentials to restart brokers and never restarts anything.
Without a terminal, `--confirm broker-loss` makes the run wait for a broker to leave, with a
timeout of about 5 minutes. Without the flag the run is refused at preflight, before anything
is sent. A broker that doesn't leave in time gives broker-loss "not run" with a reason, not a
fail, and the other tests keep their results.

Calls in this doc are marked **Ruling** (the controller's, from the brief) or **Designer's
call**, each with its cost if wrong. Everything else follows from the settled decisions or
the code.

## Why

The README asks "What happens to latency and clients when a broker restarts?" and promises a
verdict line for it: "⚠️ Broker loss: recovered in 48 s, but p99 hit 410 ms during the event."
It also promises "`broker-loss` asks before every step. Nothing restarts without you." Today
`tests.brokerLoss` is refused as not built (`internal/config/config.go:824`).

Rolling restarts and lost brokers are the most common events in a cluster's life. A change
board wants to know, before go-live, whether the producers see errors, how high latency goes
while leadership moves, and how long until every partition is fully replicated again.
Keep-up and catch-up never take a broker away.

## Goals

1. In mirror mode, after keep-up and catch-up, broker-loss replays at 1×, asks the operator to
   restart one broker, detects the broker leaving and returning in cluster metadata, and
   times how long until every partition of the `replayAs` topics has its full ISR again.
2. It measures per-second E2E p99 during the event against the baseline before it, and counts
   failed sends.
3. One verdict line in the README's block: pass, degraded, fail, inconclusive or not run, each
   with its reason.
4. Understudy never restarts, stops or signals a broker, and it never moves on without the
   operator's word (the typed key or the flag).
5. Recovery is never reported faster than it was.

## Non-goals

- Restarting brokers: no SSH, no Kubernetes, no Docker calls in the product.
- More than one event per run, or several brokers at once.
- Controller (KRaft quorum) loss. Only brokers in the Metadata broker list are watched.
- Preferred-leader rebalance after the event. It is noted in the report, not waited for.
- Broker-loss in observe mode: Understudy sends nothing there, so there is no load to measure.
- Flink job behaviour during the event (M7).
- Managed services: on Confluent Cloud a broker can't be restarted by the operator.

## Anti-goals (a failure even if it works)

- Understudy restarts or kills anything, or carries on to the event without confirmation.
- A recovery time shorter than the event was: a clock that starts late or reads stale metadata.
- A pass when a different broker from the one asked for left, or when two brokers left.
- A broker-loss result blamed on the cluster when Understudy's own sender was the limit, or
  blamed on Understudy when the cluster held its sends.
- Keep-up's or catch-up's results change. Broker-loss runs after both and must leave their
  steps, verdicts and CSVs exactly as they are (the regression gate).
- A run without a terminal that hangs forever waiting for an answer.
- A live test that skips and reads as passed.

## Constraints

- Project rules from the M4 plan's "How every slice is worked": test first; every mutation row
  KILLED (timing-sensitive rows 3 or more times); `make check`, then the live targets with the
  quota check before and after, then the leak check; the keep-up regression gate; `docker
  events --since 10m` before measuring; the schema↔Go drift tests; README Status and
  HANDOFF.md updated; one PR for the slice.
- franz-go v1.22.3, kadm v1.20.0. The producer sets no `RecordRetries` or
  `RecordDeliveryTimeout` (`internal/replay/producer.go:58-66`), so kgo retries a record
  without limit (`recordRetries: math.MaxInt64`, kgo `config.go:689`) and only a
  non-retriable error fails a send. A broker that goes away delays sends; it doesn't fail them.
- kadm's `Metadata` and `BrokerMetadata` answer from kgo's metadata cache, up to
  `MetadataMinAge` old (5 s by default): kadm `metadata.go:247-251` calls
  `RequestCachedMetadata(ctx, req, 0)`, and 0 means `MetadataMinAge` (kgo `config.go:675`,
  `client.go:1578-1580`). A raw `kmsg.MetadataRequest` sent with `RequestWith` is hijacked into
  a live fetch (kgo `client.go:1962-1966`). See the lab timings below: the cached path saw the
  broker leave 4.1 s late and return 4.6 s late.
- The production prompt (`internal/run/confirm.go:16`) is the pattern: `Options.Prompt` is the
  terminal or nil (`internal/run/engine.go:51-53`, `cmd/understudy/main.go:39,190`), and a flag
  gives the answer ahead (`--confirm-target`, `main.go:182`).
- The scrape grid is 5 s (`config.ScrapeInterval`). Metadata is polled every 1 s, separately.
- `run.json` schema goes from 7 (`internal/run/result.go:28`) to 8.
- With the defaults, broker-loss adds the baseline (keep-up's warmup plus a minute), the
  prompt (up to 5 min), the wait for the leave (up to 5 min), the event (up to
  2 × `recoverySeconds`, 240 s) and a 5 s tail: at most about 18 minutes with a 3-minute warmup.

### Measured on the 3-broker lab (2026-12-21)

`lab/compose.yaml` (cp-server 8.4.1, KRaft, one controller, brokers 11-13, RF 3, min ISR 2,
`broker.session.timeout.ms` 9000, `auto.leader.rebalance.enable` true,
`leader.imbalance.check.interval.seconds` 300). A throwaway probe polled metadata every
250 ms through kadm (the cached path) and produced 500 records/s with acks=all to a 6-partition
RF 3 topic; then `docker compose -f lab/compose.yaml restart broker-2` ran once. Times are
from the broker and controller logs (VM clock within 0.06 s of the host, measured), counted
from the SIGTERM:

| t (s) | Event | Source |
|---|---|---|
| 0.00 | broker 12 `STARTED to SHUTTING_DOWN` | broker-2 log |
| 0.41 | controller moves all 58 partitions off broker 12: leaders elsewhere, 12 out of every ISR | controller log |
| 1.22 | probe (cached) sees 58/58 partitions short of ISR | probe |
| 2.38 | controlled shutdown granted, broker 12 fenced: gone from the Metadata broker list | controller log |
| 3.32 | `docker compose restart` returns (3.35 s in all) | host |
| 5.68 | new broker process `SHUTDOWN to STARTING` | broker-2 log |
| 6.17-10.18 | its registration refused 3 times, `DuplicateBrokerRegistrationException`: the old incarnation's session hasn't timed out | controller log |
| 6.47 | probe (cached) sees broker 12 gone: 4.09 s stale | probe |
| 12.14 | old incarnation fenced on session timeout; new one registered | controller log |
| 12.47 | broker 12 unfenced: back in the broker list | controller log |
| 13.06 | scraped `UnderReplicatedPartitions` back to 0 on brokers 11 and 13 (were 30 and 28) | probe scrape |
| 17.03 | probe (cached) sees broker 12 back and ISR full: 4.56 s stale | probe |

Produce acks: per-second p99 6.6-8 ms before and after; **458.7 ms** in the one second of the
leader move (0.9-1.9 s), and 14.5 ms in the second ISR filled. 0 failed of 113,985 sends: kgo
held about 140 records for under a second and delivered them. Broker 12's exporter was down
from 0.9 s to 6 s. After the restart, broker 12 led no partitions (preflight showed leaders
`[11 13 13 13 11 11]`), so its per-topic bytes-in series didn't exist.

So, in the lab: out of the broker list 10.1 s; leave to full ISR about 10.7 s from the fence,
12.6 s from the ISR drop. A fast restart is dominated by the old session's 9 s timeout, not by
the broker's start.

JMX coverage: preflight against the lab (scratch observe config) found all 17 broker series
`internal/window/coverage.go:20` reads on brokers 11 and 13, and 16 of 17 on 12 (only the
per-topic bytes-in, for the reason above). The catch-all rules (`lab/jmx/catchall-rules.yaml`)
produce the names `internal/window/kafka.go:10-20` reads. No change to the lab's JMX rules is
needed, so `make it` codec tests are unaffected.

## Approaches considered

**How the leave and return are detected**

| | How | Trade-off |
|---|---|---|
| **A. Metadata broker list and ISR, polled every 1 s, uncached (Ruling R4; uncached is a designer's call)** | A broker absent from the Metadata broker list has left; present again has returned. Full ISR is ISR == replicas for every `replayAs` partition | Works on any cluster Understudy can reach, with or without JMX. The list lags the shutdown by the controlled-shutdown time (2.4 s here), which the clock start below corrects. |
| B. JMX: URP, or the broker's exporter going away | Scrape `UnderReplicatedPartitions`, or watch the exporter fail | Needs JMX, on a 5 s grid. An exporter going away isn't a broker leaving (the lab's was down 5 s while the broker was still in the list). Recorded beside A, not used to judge. |
| C. Client events | kgo `OnBrokerDisconnect` hooks | A disconnect isn't a leave: idle connections close, and clients reconnect on their own schedule. |

**How the replay runs through the event**

| | How | Trade-off |
|---|---|---|
| **A. One 1× step with a long limit, cancelled at the end (designer's call)** | As catch-up's drain: one `replay.Replayer.Step` at 1× through baseline, prompt, wait, event and tail, cancelled after the tail (a cancelled step is not an error) | No gap in traffic at the moment of the event. Reuses catch-up's cancel. |
| B. A step per phase | Baseline, wait and event as separate steps | A gap between steps can land on the leave, exactly when the traffic matters. |

## Design

### Where it runs (Ruling R1)

`mirror()` (`internal/run/replaymode.go:180`) runs keep-up, then catch-up, then broker-loss
when `tests.brokerLoss.enabled`, then no-loss, on the one session, and closes the session last.
No-loss counts broker-loss's sends as it counts catch-up's: nothing changes in the joiner.
Observe mode is refused in `Config.Unsupported`, as catch-up is.

*Cost if wrong:* running broker-loss before catch-up would let a skewed leadership (the
restarted broker leads nothing for up to 300 s) slow the drain. After catch-up, only no-loss
runs on the skewed cluster, and it judges counts, not speed.

Broker-loss doesn't run when keep-up or catch-up was stopped by a signal (the run is aborted,
as today). It is "not run", with a reason, when:

- the target is managed: any bootstrap host ends in `.confluent.cloud` (Ruling R7);
- the cluster has one broker in its metadata at preflight;
- no keep-up step at 1× or above passed (`KeepUp.CapacityLow < 1`), as catch-up does
  (**designer's call**: the cluster already can't hold the peak, so the event's p99 says
  nothing new, and the operator isn't asked to restart a broker on it. *Cost if wrong:* a
  cluster that fails 1× gets no broker-loss timing; it failed the main question already);
- the operator declined at the prompt, didn't answer within 5 minutes, or no broker left
  within 5 minutes of the confirmation.

A signal during broker-loss ends the run as `aborted`, reason "stopped by signal during
broker-loss; its verdict is not judged"; broker-loss is inconclusive ("stopped by signal before
the event finished"), no-loss doesn't run, and the session still closes and deletes the group.

### One event per run (Ruling R2)

With `tests.brokerLoss.broker` set, Understudy watches that broker id. Unset, the first broker
to leave is the one watched. A different broker leaving first, or a second broker leaving
during the event, makes the result inconclusive; it is still watched to full ISR or the limit
so the numbers are recorded, but not judged.

*Cost if wrong:* an operator who restarts the wrong broker gets an inconclusive result instead
of a pass. That is the intent: the config said which broker.

### Phases (Ruling R5)

1. **Baseline.** Reset the group to the end (as catch-up's baseline does) and start the 1× step.
   Measure for keep-up's warmup plus one minute. The baseline p99 is the highest per-second E2E
   p99 in that last minute.
2. **Prompt** (Ruling R3, below). The step keeps sending.
3. **Wait for the leave**, up to 5 minutes from the confirmation, polling metadata every 1 s.
4. **Event**: from the leave until the watched broker is back and every `replayAs` partition
   has ISR == replicas, or until 2 × `recoverySeconds` after the leave, whichever is first.
5. **Tail**: one scrape interval (5 s), so the scrape catches the recovered state. Then cancel
   the step.

Ticks and seconds get the phase labels `broker-loss:baseline`, `broker-loss:wait`,
`broker-loss:event` and `broker-loss:tail` in the time series.

*Cost if wrong (R5):* a watch limit of 2 × `recoverySeconds` reports a late recovery with its
real time ("recovered in 170 s, over the 120 s limit") instead of only "not within 120 s". A
recovery slower than that is a fail with the partitions still short.

### The prompt (Ruling R3, with two designer's calls)

With a terminal, after the baseline:

```
Broker loss: restart one broker of cluster <key> now (broker <id>, as tests.brokerLoss.broker says).
Understudy restarts nothing; it watches cluster metadata and measures.
Type broker-loss when you are about to restart it:
```

Typing `broker-loss` confirms. Anything else gives "not run (declined at the prompt)". What was
typed isn't repeated, as `confirm.go` does. Then the terminal prints "Waiting up to 5 min for a
broker to leave", with a line every 30 s.

Without a terminal, `run --confirm broker-loss` skips the typing and goes straight to the wait.
Without a terminal and without the flag, preflight fails the `broker-loss` check and the run is
refused before anything is sent (R3 and the settled decision). `--confirm` takes only
`broker-loss`; any other value is a usage error. With a terminal and the flag, the flag
confirms and the prompt isn't shown.

- **Designer's call:** the typed prompt times out after 5 minutes, and closed input (EOF)
  ends it at once, both as "not run (no answer at the prompt)". *Cost if wrong:* an operator who
  steps away for longer gets "not run" and re-runs; without the timeout, the 1× replay would run
  unattended forever.
- **Designer's call:** `preflight` alone never prompts and never waits; its `broker-loss` check
  says what a run would do ("a run asks you to type broker-loss" or "--confirm broker-loss
  given", or the not-run reason).

*Cost if wrong (R3):* typing the test's name rather than the cluster key means the two prompts
of a production run differ. They confirm different things (sending load; an event the operator
causes), so they should.

### Detection (Ruling R4, with two designer's calls)

Every 1 s, one metadata request for the `replayAs` topics. A broker absent from the broker list
has left; present again has returned. Full ISR is every partition of the `replayAs` topics with
ISR == replicas. The cluster's URP from the scrape is recorded beside it when the scrape has it,
so the result never depends on JMX.

*Cost if wrong (R4):* the ISR of other topics (internal topics, other apps') isn't waited for.
A cluster whose `replayAs` topics recover while `__consumer_offsets` doesn't would pass; the
scraped URP beside it shows the difference.

- **Designer's call: uncached metadata.** Each poll sends a `kmsg.MetadataRequest` with
  `RequestWith` on a kgo client, not kadm's `Metadata` or `BrokerMetadata`, which serve kgo's
  cache up to 5 s old (Constraints). A poll has a 1 s timeout; a failed poll is counted and
  never read as a broker being absent. A gap of more than 5 s between successful polls during
  the event makes the result inconclusive ("metadata unreadable for N s during the event").
  *Cost if wrong:* with the cache, every time is up to 5 s late (4.1 s and 4.6 s measured), and
  a recovery can read up to 5 s short or long.
- **Designer's call: the clock starts at the first sign.** The leave is confirmed by the broker
  list, but its time is the earlier of (a) the first poll in which the broker is absent from the
  list and (b) the first poll, at most 30 s earlier and with no full-ISR poll in between, in
  which the broker is missing from the ISR of every `replayAs` partition it replicates.
  Controlled shutdown takes the broker out of every ISR at once (all 58 partitions, at 0.41 s)
  and leaves the list only when the shutdown completes (2.38 s). An ISR drop alone, with the
  broker still listed, is a slow follower and never counts as a leave. Recovery is full ISR
  minus this time. The result keeps both times. *Cost if wrong:* starting at the list alone
  understates recovery by the controlled-shutdown time (2.4 s in the lab, longer on a broker
  that leads many partitions). Backdating can only lengthen the time, never shorten it.

The other times recorded: detected (first absent poll), returned (first present poll after),
ISR full (first full poll after the return).

### The verdict (Ruling R6, with a designer's call)

The event window is the leave to ISR full plus the tail, or to the limit.

| Status | When | Verdict line (examples) |
|---|---|---|
| pass | ISR full within `recoverySeconds` of the leave, every per-second E2E p99 in the event under `p99Ms`, no failed sends | `✅ Broker loss: broker 12 recovered in 13 s; p99 stayed under 100 ms (peak 41 ms).` |
| degraded | recovered in time, but a per-second p99 went over `p99Ms` during the event | `⚠️ Broker loss: recovered in 48 s, but p99 hit 410 ms during the event.` |
| fail | not recovered within `recoverySeconds`, or sends failed | `❌ Broker loss: broker 12 left; ISR was full again after 170 s, over the 120 s limit.` / `❌ Broker loss: ISR still short on 14 partitions 240 s after broker 12 left.` / `❌ Broker loss: broker 12 never returned within 240 s.` / `❌ Broker loss: 312 sends failed during the event (NOT_ENOUGH_REPLICAS).` |
| inconclusive | below | `⚠️ Broker loss: broker 13 left, not broker 12 (tests.brokerLoss.broker); not judged.` |
| not run | see "Where it runs" | `⚠️ Broker loss: not run: no broker left within 5 min of the confirmation.` |

The degraded wording is the README's, with the run's numbers. Lines use one space after the
emoji, as keep-up and catch-up do in code (`internal/run/catchup.go:294`); the README block
pads with two for alignment.

Inconclusive when: a different broker left (R2), a second broker left during the event, a
signal stopped it, metadata was unreadable for over 5 s during the event, there was no
baseline p99 (the observer read nothing in the baseline minute), or Understudy fell behind its
own schedule (see the call below). Added in the final review (rulings PF33, PF34 and PF38): the
watched broker was already gone at the first metadata poll, so when it left is unknown; the
gap counts from the last poll that saw the broker listed and in its ISRs, so failed polls
around the leave can't hide it; and nothing was due in the event, so no latency was measured
(a read stall while records were due stays a measurement: degraded).

Precedence (**designer's call**): not run; then inconclusive for the wrong or a second broker,
a signal, or a metadata gap; then fail; then inconclusive for Understudy falling behind or a
missing p99; then degraded; then pass. Recovery comes from metadata and doesn't depend on
Understudy's sending, so a recovery fail stands even when Understudy fell behind. *Cost if
wrong:* a fail reported where the run was also partly inconclusive; the reasons list both.

- **Designer's call: whose fault falling behind is.** Keep-up already splits it
  (`internal/run/keepup.go:170-189`): behind schedule with the ack p99 over `p99Ms` means the
  cluster held the sends; behind with fast acks means Understudy was the limit. Broker-loss uses
  the same split over the event window. Only Understudy's own falling behind is inconclusive
  (R6's case); the cluster holding sends is judged by the p99 it caused (degraded) and by
  recovery (fail). *Cost if wrong:* without the split, the one failure broker-loss exists to
  catch (partitions that can't take writes while the broker is away: RF 1, or RF − 1 below
  `min.insync.replicas`) fills the producer's buffer, reads as "Understudy fell behind", and is
  reported inconclusive instead of failing.
- **Failed sends** are only non-retriable errors, since kgo retries the rest without limit
  (Constraints). The report says so, so a 0 isn't read as "no client noticed". The lab's
  restart produced 0 failures and one second of 459 ms acks.
- **Exit code** (R6): a broker-loss fail exits 0, as keep-up and catch-up do. Only no-loss
  exits 1.

*Cost if wrong (R6):* degraded is a warning, not a fail, so a cluster whose p99 spikes during
every restart still exits 0. That matches the README's example and keeps the latency threshold
a steady-state promise.

### Managed clusters (Ruling R7)

Skipped (not run) when any of the target's bootstrap hosts ends in `.confluent.cloud`.
*Cost if wrong:* other managed services (MSK, Aiven) aren't detected; their operator declines
at the prompt and gets "not run (declined at the prompt)". A dedicated Confluent Cloud cluster
on a custom domain would prompt too; nothing restarts unless the operator does it.

### Config

No new fields. The 5-minute waits are constants (the settled "about 5 min").

- `Unsupported()` drops "tests.brokerLoss: not built yet". It adds, for observe mode with
  broker-loss on, "tests.brokerLoss: observe mode sends no load of Understudy's to measure
  during the event (set enabled: false)", in catch-up's shape.
- `tests.brokerLoss.enabled` stays default false (`config.go:380`): the test needs an operator.
- The schema's `tests.brokerLoss.broker` description changes from "Broker ID to restart. The
  operator confirms each step." to "Broker ID the operator will restart; Understudy watches it.
  Unset: the first broker to leave." `thresholds.recoverySeconds` (default 120, minimum 1) and
  `p99Ms` are as published; their descriptions name broker-loss.
- `TestUnsupported` changes to show broker-loss is runnable in mirror mode. Every lab config
  that doesn't set it keeps it off.
- `run` gains `--confirm NAME`, NAME only `broker-loss` for now; `Options` gains the
  confirmation and, for tests, an operator hook called once the wait begins (R9).

### Preflight

A `broker-loss` check when it is enabled:

- **fail** when there is no terminal and no `--confirm broker-loss` (refused before anything is
  sent: R3);
- **fail** when `tests.brokerLoss.broker` isn't in the cluster's broker list, naming the ids
  (**designer's call**: a typo would otherwise wait 5 minutes and end "not run". *Cost if
  wrong:* a broker that is down at preflight can't be named; the operator unsets the field);
- **warn** (not run) for a managed target or a single broker;
- **warn** when a `replayAs` topic has RF 1, or RF − 1 below its `min.insync.replicas` (from the
  topic tunings preflight already reads): losing a broker will stop writes to some partitions,
  so expect a fail. A warning, not a refusal: that is the finding (**designer's call**; *cost if
  wrong:* none beyond a long event the operator was warned about);
- **pass** otherwise, saying how the run will be confirmed.

### Outputs (Ruling R8)

- **run.json** (schema 8): `broker_loss` with `status`, `verdict`, `reasons`; `broker` (asked
  for, or null), `left_broker`; `confirmed_by` (`prompt` or `flag`); the times `confirmed_at`,
  `isr_dropped_at` (null if none), `detected_at`, `left_at` (the clock start), `returned_at`,
  `isr_full_at`, `ended_at`; `recovery_seconds` (`isr_full_at` − `left_at`, null if not
  reached), `out_seconds` (`returned_at` − `detected_at`), `limit_seconds`,
  `recovery_threshold_seconds`; `baseline_p99_ms`, `peak_p99_ms`, `p99_threshold_ms`,
  `seconds_over_p99`; the event window's sends (`scheduled`, `sent`, `acked`, `failed`, first
  error), and whether and why it fell behind; `partitions_short` at the end; `urp_peak` from the
  scrape (null without it); `poll_interval_ms`, `poll_errors`, `longest_poll_gap_seconds`;
  `other_brokers_left`; the host load and Understudy's cores over the event, as catch-up
  records its drain's.
- **report.md**: the broker-loss line in the verdict block after catch-up's and before
  no-loss's; a "Broker loss" section after catch-up's with the timeline (the table above's
  shape, with the run's times) and the numbers; notes that Understudy restarted nothing, that
  detection is metadata every 1 s, that full ISR means the `replayAs` topics, that failed sends
  count only non-retriable errors, and, when a broker left (amended 2026-12-27 from always), that
  leadership stays off the restarted broker until the cluster's preferred-leader election runs
  (300 s by default), which no-loss runs through.
- **summary.csv**: `broker_loss_status`, `broker_loss_recovery_seconds`,
  `broker_loss_peak_p99_ms`, beside catch-up's (`internal/report/report.go:226-227`).
- **timeseries.csv**: the phase labels above.
- **Terminal**: a line as each phase starts, the prompt, a waiting line every 30 s, a line on
  the leave (with the clock start and detection), the return and full ISR, and the verdict.

### README

Status gains a broker-loss bullet: operator-driven, the prompt and `--confirm broker-loss`,
detection by metadata, full ISR on the `replayAs` topics, the verdicts, skipped on Confluent
Cloud. "Not built yet" loses `broker-loss`. The test table, the verdict example and "asks
before every step. Nothing restarts without you." stay; the one prompt per run is that step.

## How we'll know it works

- **Unit** (test first, each seen failing for the right reason), on synthetic poll series:
  - leave, return and full ISR from a poll series; a failed poll is never "absent";
  - the clock start: ISR drop then list absence starts at the drop; list absence alone starts
    there; an ISR drop with the broker still listed and no absence is no leave; a drop more than
    30 s earlier, or one followed by full ISR, isn't used;
  - R2: the watched broker, another broker first, a second broker during the event, unset;
  - the limit: recovered just inside and just outside `recoverySeconds`, and never by
    2 × `recoverySeconds`;
  - a poll gap over 5 s during the event;
  - p99: per-second peak over `p99Ms` gives degraded, at it doesn't;
  - falling behind with slow acks (cluster) versus fast acks (Understudy);
  - the precedence order and every verdict line;
  - the not-run gates: managed host, one broker, no 1× pass, declined, prompt timeout and EOF,
    no leave in time;
  - config: observe-mode refusal, `TestUnsupported`, schema drift; the `--confirm` flag's
    values; the preflight check's fail without a terminal or flag.
- **Live, 3-broker lab** (Ruling R9): `make it-lab3` brings nothing up itself; it needs
  `lab/compose.yaml` up and runs only `-run TestLab3` with `scripts/gotest-count.sh`, so the
  test count is printed. Tests are named `TestLab3…`, not `TestLive…`, so `make it-aio`
  (`-run TestLive`, `Makefile:109-113`) never selects them; under `make it` (`-skip TestLive`)
  they skip unless `UNDERSTUDY_IT_LAB3` is set, and `gotest-count.sh:39-46` prints every skip as
  a WARN line. The test seeds its own source window, uses a ladder of `[1]` and short timings,
  confirms with the flag path, and injects an operator that runs `docker compose -f
  lab/compose.yaml restart broker-2` when the wait begins. The known answer:
  - left broker 12, returned, ISR full; status pass or degraded (the lab's leader move gave a
    459 ms ack second, so degraded is expected at `p99Ms` 100);
  - `recovery_seconds` between 5 and 60 (12.6 s measured);
  - `detected_at` within 5 s of the restart command's start (fence at 2.4 s plus one poll;
    the cached path took 6.5 s, so this bound kills a mutation back to kadm's `Metadata`);
    the builder confirms the bound over 3 runs and widens it only with the reason written down;
  - 0 failed sends, no-loss passes, the verdict line printed;
  - a second case with no restart and a shortened wait: not run, keep-up and no-loss results
    unchanged.
- **Mutation rows** for the leave/return/full-ISR detection, the clock start, the uncached
  poll, R2's broker match, the limit, the p99 comparison, the behind-schedule split, the
  precedence and the not-run gates: all KILLED.
- **Regression gate:** `TestLiveKeepUpBracketsABrokerQuota`, catch-up's live test, and the lab
  ladder compared with the reference (broker-loss off there).
- **On the lab:** a new `lab/m4-brokerloss.yaml` for the 3-broker lab (bootstrap
  `localhost:9092-9094`, exporters `localhost:9404-9406`, cluster id from preflight) run once
  with `--confirm broker-loss` while the builder restarts broker-2 from another shell; the
  report goes in the PR.

## Settled after the builder check (controller's calls, 2026-12-21)

- **No-loss after an unrecovered broker.** No-loss runs after broker-loss whatever broker-loss
  found. Its existing rule already makes a record still unread at its deadline inconclusive,
  not lost, so a broker that is still out can't by itself turn no-loss into a fail and exit 1.
  When broker-loss ended without the watched broker back, no-loss adds a note naming that
  broker. Cost if wrong: one note; the sequencing in `mirror()` doesn't change.
- **An event second with no reads.** A second inside the event in which Understudy sent records
  but the observer read none counts as over `p99Ms`, because a stall is the worst latency, and
  the report gives the longest run of such seconds ("no reads for N s"). A second in which
  Understudy sent nothing is not counted. `seconds_over_p99` counts both kinds. Cost if wrong:
  a stalled event reads as degraded instead of pass, which is the safe side.

## Left to the builder

- Type, field and function names; the time-series label plumbing.
- Which kgo client sends the uncached poll (the session's lag admin client is fine, as long as
  the request goes through `RequestWith`, not kadm's cached calls).
- How the long 1× step is cancelled beside the poll loop (catch-up's drain pattern).
- Test hooks for short phases (`Options.Timing`) and for the 5-minute waits.
- The seeding of the source window for the live test and the lab config (`make it-seed`,
  `Makefile:89`, is the existing pattern for the all-in-one lab).
- Exact terminal wording beyond the prompt above, and duration formatting.
