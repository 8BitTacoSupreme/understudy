# ADR-0004: Understudy produces the load in replay modes

**Status:** Accepted
**Date:** 2026-11-30
**Deciders:** Jeremy Hogan

## Context

The original brief (`docs/spec/k-bench-scope.md`) says the harness "must NOT contain
internal load-generating producers": it observes load that arrives from elsewhere. M1
built exactly that, and it showed the limit. `keep-up` asks whether a platform holds 1×,
2×, 3× and 5× the real peak, so something has to deliver 2×, 3× and 5× on demand, the
same way on every platform. Datagen can't: its rate is set by `tasks.max` and
`max.interval`, not MB/s, and it varies from run to run.

Two ways to get a controllable rate:

1. **A hook to an external generator.** Understudy calls a command with the target rate.
   Accuracy then depends on the generator, and Datagen still can't hold a rate.
2. **Understudy replays the records itself.** The README already commits to this: `mirror`
   replays a recorded window, `shadow` tails a live topic, and Understudy is the producer
   in both.

## Decision

1. **Understudy produces in `mirror` and `shadow` mode**, reversing the brief's "no internal
   producers". `observe` mode still produces nothing. It measures one window at the
   arriving load, so its keep-up has one step (1×) and makes no capacity claim.
2. **The rate is a multiple of the recorded rate.** A record recorded at time `t` in the
   window `[from, to]` is sent at `step start + (t − from) / N` for multiple `N`. The same
   window replayed at the same multiples is the same absolute load on every platform.
   - **Every step replays the same traffic** (decided 2026-11-30). The window loops to
     fill the step (`conditions.loop`, default true in mirror mode). Preflight refuses a
     window longer than one step at the lowest multiple. Otherwise a 1× step would replay
     only the window's beginning and a 5× step five times as much of it, and "sustains
     3×" would compare different traffic. So the window should be just the peak.
   - Replaying a longer stretch faster (`loop: false`) is not built. Clearing a long
     recording as fast as possible is what `catch-up` measures.
     *Note, 2026-12-22 (slice 5.1):* `loop: false` is built, with a different meaning: each
     keep-up step replays the window once instead of looping it, so a step's measured window
     is one pass and its length differs between multiples. It is a traffic condition, not a
     way to clear a long recording; that is still `catch-up`.
3. **Record timestamps are the send time by default** (`target.timestamps: send`).
   - The broker deletes segments whose newest timestamp is older than `retention.ms`.
     Replaying a month-old window with its original timestamps into a topic with 7-day
     retention would delete the replay within one retention check, mid-run.
   - Event-time jobs see a 5× step as five times the event density, which is what a 5×
     peak looks like.
   - `target.timestamps: source` keeps the originals. It is opt-in, and preflight checks
     the target topics' retention against the window first.
   - Keys, values and headers are never changed. Only timing is shaped.
4. **E2E in replay modes is matched by partition and offset, on one monotonic clock.** The
   producer records when it sent each record and the offset the broker gave it. The
   observer, in the same process, records when it read that offset. E2E is the
   difference: one clock (ADR-0003) by construction, without CreateTime or its 1 ms
   resolution.
5. **Nothing is sent before the guards pass.** The target's cluster ID must be in
   `target.allowClusterIds`, checked against the live cluster before the producer client
   exists. A `replayAs` topic must not be one of the source topics on the same cluster.
   `replayAs` topics must already exist: creating them is the operator's job, as is every
   other change to a cluster.
6. **Payloads stay in memory.** Records are read ahead into a bounded buffer and never
   written to disk, logs or reports.

## Consequences

- When the source topics are on the target cluster (the README's example), reading them is
  load on the cluster under test: outbound bytes equal to the replay rate. It is
  measured and shown in the report as replay read load, never hidden. A separate source
  cluster is the setup for ratio-grade runs.
- Understudy can now be the bottleneck. Send delay (actual minus scheduled send time) is
  recorded every second, and a step where Understudy fell behind is labelled
  producer-bound, never counted as a cluster failure.
- The producer is franz-go, not the Java client. `target.producer` is mapped onto
  franz-go's settings, and the effective values are written to `tunings.csv`, because the
  two clients' knobs are not one to one (for example `batch.size` and
  `ProducerBatchMaxBytes`).
- Looping a short window repeats identical records. `no-loss` must count by (partition,
  offset) of what was sent, not by content.
