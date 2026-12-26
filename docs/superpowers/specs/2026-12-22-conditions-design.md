# M5 slice 5.1: traffic conditions (design)

Status: design for the builder, 2026-12-22. Branch `conditions` off `main` (`68b13d5`, v0.4.0
released). Roadmap row M5 5.1: "A pure `Timeline` applied at the one send-time line,
`internal/replay/step.go:123` (`due := start.Add(clock.Next(s.At(...)))`). Burst, pause, and
jitter from a seeded RNG, with the seed stored in `run.json`. `PartitionClock` keeps log order.
`at` counts from each step's start. Update `Period`, `Passes`, `Check` and the preflight length
checks. *`loop: false` in mirror replays the window once per step.* Known answer: unit tables
with hand-worked values (`schedule_test.go` style). Live: a pause shows zero sends then a flush
in the per-second `sent`; a burst compresses as configured."

Amended 2026-12-25 after /falsify M5: `jitterMs` is bounded by the warmup, and under
`loop: false` by a hundredth of the shortest pass, and `warmupMinutes` by the longest duration
(rulings FM5-1, FM5-2, FM5-7, in the fit checks below).

Bound by Jeremy (2026-12-21): `events[].at` counts from each step's start, so every keep-up
step gets the same shape, and the schema text says so. Merge on green; no approval stop on the
design. Already ruled in the roadmap row: `loop: false` in mirror replays the window once per
step.

Every call this doc makes is marked **Ruling Rn**, with its cost if wrong.

## Why

Keep-up replays recorded traffic with its recorded timing, scaled by a multiple. Real traffic
also has events the recording may not hold: a CDC agent that stops for a batch window and then
flushes its backlog, a month-end surge, a noisy network. `source.conditions` has described these
since M1 (`internal/config/config.go:77-95`, the schema's `conditions`, README "Traffic
conditions"), but `Config.Unsupported()` refuses everything except `loop: true`
(`config.go:809-814`). A change board asking "does this cluster sustain 3× with a 3-minute
outage and its flush?" can't get an answer today.

## Goals

1. Each keep-up step can be shaped by bursts, pauses and jitter, timed from the step's start,
   so every step (refine steps too) gets the same shape at its own multiple.
2. The shaping is one pure function at the one send-time line, so it is table-tested by hand
   and keeps each partition's log order by construction.
3. Jitter is reproducible: a seed, stored in `run.json`, gives the same draw for the same record
   in every step, on every platform.
4. `loop: false` runs: each step's measured window replays the recorded window once.
5. A config whose events can't fit its steps is refused by `validate`, not discovered mid-run.
6. Done: both conditions entries in `Unsupported()` are deleted, `TestUnsupported` shows it,
   and README, STATUS.md, `examples/understudy.yaml` and `docs/comparison.md` say conditions are
   built.

## Non-goals

- Conditions in catch-up, broker-loss or no-loss's drain (Ruling R1).
- Shadow mode (5.2 decides what an event means on a live tail).
- `understudy rerun` (6.2). This slice stores what it needs: the seed and the realized events.
- New event kinds: a slowdown (`into` longer than `compress`), a paced release after a pause,
  a rate ramp.
- A seed field in `understudy.yaml` (Ruling R8).
- Changing how a step is judged (Ruling R11).

## Anti-goals (a failure even if it works)

- A record sent before an earlier record of its partition.
- A send inside a pause.
- A pause's hold counted as send delay, time to ack or E2E.
- A capacity verdict that doesn't say it was measured under conditions.
- A step whose measured window holds a different part of the recording than another step's
  (ADR-0004's same traffic), because of where an event or a `loop: false` pass landed.
- Any change to a run without conditions: its due times, steps, outputs and regression gate.

## Constraints

- Pure Go, `CGO_ENABLED=0`, linux amd64/arm64/s390x and darwin. No new module: `hash/fnv`
  and `math/rand/v2` (or `crypto/rand`) from the standard library. Unit tests run under
  `make test-s390x` too (big-endian), which is where the jitter's golden values prove portable.
- Outputs are additive. `run.json` goes from schema 9 (`internal/run/result.go:32`) to 10.
  Every existing `steps.csv`, `summary.csv` and `timeseries.csv` column keeps its name and
  position.
- Reported versus judged stays explicit: conditions change the judged traffic; nothing new is
  judged.
- Project rules as in earlier slices: test first; every mutation row KILLED (timing-sensitive
  rows 3 times); `make check`; `make it-aio` with the quota check before and after, then the
  leak check; the keep-up regression A/B; `docker events --since 10m` before measuring; README,
  STATUS.md and HANDOFF.md updated; one PR.
- Existing mutation rows find their `old` text exactly once (`scripts/mutation-targets.py` in
  `make check`). This slice edits lines that rows target: `testdata/mutations/replay.tsv:15-24`
  (`schedule.go`'s `At`, `Period`, `Passes`, `Check`, `CheckSameTraffic`, `PartitionClock`),
  `:87` (the send-time line) and `:90` (the `Check` call in `StepUntil`). Each such row is
  rewritten for the new line with the same intent and must still be KILLED.

### What the code does today (research)

- **The schedule.** `Schedule.At(ts, pass)` (`internal/replay/schedule.go:20-23`) is
  `(max(ts − From, 0) + pass × Length) / Multiple`: step time, after the multiple. `Period`
  (`:26-28`) is `Length / Multiple`. `Passes(step)` (`:32-39`) is `ceil(step / Period)`.
  `Check(step)` (`:42-48`) refuses a step longer than a pass unless `Loop`.
  `CheckSameTraffic(step, lowest)` (`:54-61`) refuses a window whose pass at the lowest multiple
  is longer than the measured window. `PartitionClock.Next(at)` (`:65-72`) returns
  `max(at, last)`.
- **The send-time line.** `StepUntil` (`step.go:56-139`) takes `start := time.Now()` (`:77`),
  makes one `PartitionClock` per partition for the step (`:82`, `:108-110`), runs one sender per
  partition per pass, a pass's sender starting once the same partition's previous-pass sender is
  done (`:117-121`), and computes `due := start.Add(clock.Next(s.At(rec.Timestamp, pass)))`
  (`:123`). `sendAt` (`:142-159`) counts a record due at or after the step's end as past the
  end, else counts it scheduled in its due second, sleeps until it is due (a record due within
  `sendEarly`, 1 ms, goes at once) and sends.
- **What a send measures.** `Producer.Send` (`producer.go:133-153`) takes `sentAt` just before
  `Produce`; the send delay is `sentAt − due`, time to ack `ackedAt − sentAt`, and the joiner's
  E2E `readAt − sentAt`. `Produce` blocks once 50,000 records or 32 MB are buffered
  (`producer.go:22-31`), after `sentAt` was taken. Per-second `Scheduled` is by due second,
  `Sent` by send second (`producer.go:236-252`); `timeseries.csv` carries them as source
  `replay`, metrics `scheduled` and `sent` (`internal/run/analyze.go:149-150`).
- **The reader.** It holds at most a 256 MB read-ahead, an even share per partition for each of
  two passes, and pauses a partition whose queue is full (`reader.go:20-31`, `:247-251`). A
  paused partition is never "stuck" (`:262-268`, `:376-377`), so a sender sleeping through a
  pause doesn't trip `stuckAfter`.
- **Who calls the replayer.** Keep-up: `s.rp.Step(ctx, m, tm.Warmup+tm.Step)`
  (`internal/run/replaymode.go:309`); the step's `Started` is taken just before
  (`:299`), and its window is `[Started + Warmup, + Step]` (`:300-301`). Catch-up: `Step` for its
  baseline, `Step` at the build multiple, `StepUntil` for the drain (`catchup.go:351`, `:376`,
  `:386`). Broker-loss: one long `StepUntil` at 1× (`brokerloss.go:437`). All share
  `s.rp.Window`, built in preflight with `Loop` from the config (`replaymode.go:148-150`,
  `session.go:100`).
- **Preflight's length checks.** `CheckSameTraffic(tm.Step, lowest)` (`replaymode.go:154-157`)
  and `Check(tm.Warmup + tm.Step)` at the highest multiple (`:159-166`). The second is
  a no-op when the window loops and refuses every keep-up ladder when it doesn't: one pass at the
  lowest multiple must fit the window (`≤ step`), one pass at the highest must cover warmup plus
  step, and with any warmup both can't hold. That is why `loop: false` is unbuilt.
- **Config.** `Conditions{JitterMs, Loop, Events}` (`config.go:77-95`). `Loop` defaults to true
  in mirror (`:346-350`). `checkSource` (`:480-505`) checks jitter ≥ 0, `loop` in mirror only,
  one of burst and pause, and the duration pattern `^[0-9]+(ms|s|m|h)$` (`:275`), which
  `time.ParseDuration` reads. Conditions are inside `Source`, so they are in the test hash.
  `run.json` already carries the whole config.
- **Fixtures that will meet the new checks.** `TestSchemaDefaultsAreTheLoadDefaults` loads a
  pause at `at: 1m` with the default 3-minute warmup (`internal/config/schema_test.go:145-147`);
  `config_test.go:617` adds one at `1m`; `examples/understudy.yaml:18-22` and `README.md:62-68`
  put a 3-minute pause at `25m`, past the default 23-minute step. Each changes with this slice.

### Measured: jitter within one partition (probe, 2026-12-22)

A scratch probe (`/private/tmp/claude-501/s/460213872430/scratchpad/s51probe`) applied jitter of
up to 20 ms to 200,000 evenly spaced records of one partition, kept log order with
`PartitionClock`'s rule, and measured each record's realized delay (send minus schedule):

| Gap between a partition's records | Example | Realized delay, mean / sd (ms) |
|---|---|---|
| 1.56 ms | one of 6 lab partitions at 5× (3,900/s) | 14.30 / 3.12 |
| 7.8 ms | one lab partition at 1× | 10.78 / 5.15 |
| 30 ms, 100 ms | sparse | 10.01 / 5.78 (uniform's 10.0 / 5.77) |

When a partition's records are closer together than the jitter, a record that drew a long delay
holds back the ones behind it: sends clump, the mean delay rises toward the maximum and the
spread narrows. The same probe confirmed the Timeline and `In` tables below.

## Approaches considered

**How conditions reach the send time**

| | How | Trade-off |
|---|---|---|
| **A. A pure Timeline at the send-time line (pick)** | `due = start + clock.Next(T(At(ts, pass) + jitter))`. `T` is a non-decreasing, piecewise-linear map from schedule time to step time; jitter is a per-record delay; the clock is last. | One function, table-tested without Kafka. `T` can't reorder anything; jitter can, and the clock already undoes that. Send delay keeps meaning "behind the (shaped) schedule". |
| B. A time-varying multiple | Conditions become a rate `m(t)`; the schedule integrates it. A burst is `m × C/I` for `I`. | Bursts fit. A pause's flush is an infinite rate at one instant, which a rate can't carry without a special case, and the multiple and the conditions become one knob that the report must split again. |
| C. A wall-clock controller | A goroutine tells the senders "hold", "flush", "go faster"; jitter is a sleep in `sendAt`. | Not pure: tested only with timing. Partitions see a hold at different moments. Send delay would be measured against the unshaped schedule, so every flushed record would read as late and the step would fail `keptSchedule`. |

A follows the row and keeps the invariants (log order, send delay's meaning) in one place.

**How jitter draws are made**

| | How | Trade-off |
|---|---|---|
| **i. Counter-based (pick)** | A record's draw is a fixed 64-bit mix of (seed, topic, partition, offset, pass in the step). | Stateless, so independent of goroutine timing and read-ahead; the same record gets the same draw in every step; the bits are the same on every GOARCH and Go release, because the mix is ours. |
| ii. A stateful PRNG per partition | `math/rand/v2` PCG seeded per (seed, topic, partition), restarted each step | Same draws in practice (each step reads from the window's start), but the stream depends on the standard library's algorithm and on every record being drawn in order. |
| iii. One shared RNG | Every sender draws from one source | Draw order follows goroutine scheduling: not reproducible. |

**What `loop: false` does with a step (the row's ruling, made concrete)**

| | How | Trade-off |
|---|---|---|
| a. One pass from the step's start | The pass starts with the warmup; the step keeps its length and goes quiet when the pass ends. | The warmup eats the start of the recording, by `warmup × multiple`, so each step measures a different part of it (at 5× with a 3-minute warmup, 15 minutes of it). The quiet tail dilutes every averaged check: request-handler idle over a window that is 80% idle passes a broker that was saturated during the pass. |
| b. No warmup; the step is one pass | `warmupMinutes` must be 0; the step lasts one pass. | Simple and honest, but a config error for every user, and catch-up's and broker-loss's baselines lose their warmup too (both use `Timing.Warmup`, `catchup.go:343`, `brokerloss.go:426`). |
| **c. Warmup as usual, then one pass (pick)** | The warmup loops the window as a looped step's does; then the window replays it once, from its first record, and ends with it. | Two replayer calls per step: a second reader client, and the window's first records wait one fetch. The window is one pass long, so its length differs by multiple. |

## Design

### Where conditions apply (Ruling R1)

**Ruling R1. Conditions shape keep-up steps only, refine steps included.** Catch-up (baseline,
build, drain), broker-loss and no-loss's drain replay the plain looped window, with no events,
no jitter and `loop` ignored. The session's `Replayer.Window` always loops; keep-up passes its
conditions with each call, so nothing else can pick them up. *Cost if wrong:* nobody can watch
catch-up drain, or a broker recover, under a bursty source. Catch-up builds its backlog to a set
size and broker-loss judges against a steady 1× baseline; shaping either would change what they
measure. Adding it later is additive.

Observe mode already refuses conditions at Load (`config.go:481-483`); shadow stays refused as a
mode until 5.2.

### The Timeline

Times below are **step time**: wall time from the step's start. `x = Schedule.At(ts, pass)` is
when a record would be sent with no conditions.

**Ruling R2. `at` counts from the step's start, its warmup included**: the moment `run.json`
records as `steps[].started`, which the replayer's own zero follows by a few milliseconds. This
is Jeremy's decision read
literally; in this codebase a step is its warmup plus its window (`keepup.go:29-30`,
`schema`'s `refineSteps`: "Each costs warmupMinutes + stepMinutes"). An event must start at or
after the warmup (R13), so the warmup stays a warmup. The schema's `at` text becomes "Start time
from the beginning of each keep-up step, its warmup included". *Cost if wrong:* users add the
warmup to every `at` (with the default 3-minute warmup, `at: 5m` is 2 minutes into the window).
If Jeremy meant the window's start, it is one offset when the Timeline is built and the
validate messages, before any `run.json` carries events.

**Ruling R3. Every event duration is step time, after the multiple.** `at`, `pause`, `compress`
and `into` are wall-clock durations inside the step. A 30 s pause lasts 30 s at 1× and at 5×,
and holds five times the records at 5×. A burst of `compress: 60s, into: 5s` multiplies the
step's rate by 12 for 5 s, whatever the multiple. That is the same shape at every step. *Cost if
wrong:* at a high multiple, a burst's absolute rate is multiple × compress/into × the recorded
rate (60× for 5 s at 5× with 12:1), which can reach Understudy's own ceiling (the lab kept 500×
of 39 B records); such a step is inconclusive ("Understudy may be the limit"), not failed. Had
events been in recorded time, a pause would shrink to 6 s at 5×.

**Definitions.** Events are sorted by `at` and don't overlap in step time (R6). `G_i` is the
schedule time that bursts before event `i` brought forward: the sum of `compress − into` over
them. Event `i` starts at `a_i = at_i` in step time and covers the schedule-time span starting
at `a_i + G_i`.

- **Burst (`compress` C, `into` I).** Schedule span `[a + G, a + G + C)` maps linearly onto step
  span `[a, a + I)`: `T(y) = a + (y − a − G) × I / C`. Everything after comes `C − I` earlier
  (`G` grows by `C − I`).
- **Pause (P).** Schedule span `[a + G, a + G + P)` maps to the single instant `a + P`: those
  records are held and flushed then. Nothing after it moves.
- **Outside every span:** `T(y) = y − G`, with `G` from every burst whose span ended at or
  before `y`.

`T` is non-decreasing and continuous except one jump at each pause's start (from `a` to
`a + P`). So no event can reorder records, and nothing is ever due inside `(a, a + P)`.

**Ruling R4. A burst is a time warp, not a clump.** `compress` worth of the step's traffic goes
out within `into`, and the replay then carries on from where the burst left it, so the step
replays `C − I` more of the (looping) window than it would have. *Cost if wrong:* if a burst was
meant to leave a gap after it (the same total traffic, bunched), the step sends more than the
user meant. A gap model would only spare the cluster the recovery a real surge doesn't give it.

**Ruling R5. A pause holds, then flushes at once.** Every record whose schedule time falls in
the pause's span is due at `a + P`. Each partition's sender sends them back to back in log
order, as fast as the producer takes them; `Produce` blocks at 50,000 records or 32 MB, which
paces the rest. They are not spread out. This is the schema's "Hold sends for this long, then
flush" and the README's "a CDC agent restarting after a batch window". The reader keeps reading
ahead during the hold, up to its share of the 256 MB budget; past that the flush is fed as fast
as the reader fetches, and the send delay shows it. *Cost if wrong:* a user who wanted a paced
release (late, but at the recorded rate) gets a spike. A paced release could be a later event
kind.

**Ruling R6. Events are listed in order of `at` and may not overlap in step time; touching is
allowed.** A burst occupies `[at, at + into)`, a pause `[at, at + pause)`. Each event is placed
in step time after the ones before it, which is what the `G` bookkeeping does. Overlapping or
out-of-order events are refused at validate (R13), so one order of events is one spelling of a
test. *Cost if wrong:* a pause inside a burst, or two bursts stacked, can't be modelled; the
user places them end to end.

**Hand-worked example.** Burst at 1m0s (`compress: 60s, into: 10s`), then pause at 2m0s for 30s.
The burst brings 50 s forward, so the pause's schedule span is `[170 s, 200 s)`.

| Schedule time y | Step time T(y) | Why |
|---|---|---|
| 0 s | 0 s | before every event |
| 59 s | 59 s | |
| 60 s | 60 s | the burst starts |
| 66 s | 61 s | 60 + 6 × 10/60 |
| 90 s | 65 s | 60 + 30/6 |
| 114 s | 69 s | 60 + 54/6 |
| 120 s | 70 s | the burst's end; from here, 50 s earlier |
| 150 s | 100 s | |
| 169 s | 119 s | just before the pause |
| 170 s | 150 s | held: the pause's span starts at 120 + 50 |
| 185 s | 150 s | held |
| 199 s | 150 s | held |
| 200 s | 150 s | the span's end, continuous |
| 230 s | 180 s | |

### Jitter, and the order of the three

**Ruling R7. Jitter is a delay drawn uniformly from `[0, jitterMs]` per record (1 µs
resolution), added to the schedule time before events; the PartitionClock comes last.**

    due = start + clock.Next(T(At(ts, pass) + jitter(record)))

- **Never early.** The schema says "Random delay added to each send". A delay can't move a
  record before the step's start, and it never needs schedule time the step didn't read, so
  `Passes` needs no margin for it.
- **Before events.** A record jittered into a pause's span is held with the rest, so a pause stays
  exactly silent. A burst compresses jitter with the traffic (by `into/compress`).
- **The clock last.** Jitter is the only part that can put a record before the one ahead of it;
  `PartitionClock.Next` (`max(at, last)`) puts it back, so a partition is never reordered.
  `T` is non-decreasing and only returns values outside every `(a, a + P)`, and `max` of two
  such values is one of them, so the clock can't push a record into a pause either.
- **Clumping, measured above.** When a partition's records are closer together than
  `jitterMs`, the clock turns jitter into clumps: at the lab's 5× (1.56 ms a partition), 20 ms of
  jitter realizes as a mean delay of 14.3 ms with an sd of 3.1 ms, not uniform's 10 and 5.8.
  The report's note says so.

*Cost if wrong:* a user expecting ± jitter, or jitter applied to the actual send after events,
sees a pause that is silent where jitter would have leaked a few records into its first
`jitterMs`, and less jitter inside a burst. Both were judged worse: a pause is an outage, and a
negative draw would need schedule time the step didn't read.

Hand-worked, one partition, draws injected by the test:

| x (ms) | Draw (ms) | y = x + draw | Sent at (ms) |
|---|---|---|---|
| 0 | 7 | 7 | 7 |
| 2 | 1 | 3 | 7 (held behind the first) |
| 4 | 9 | 13 | 13 |
| 6 | 0 | 6 | 13 |
| 8 | 3 | 11 | 13 |

Records 30 ms apart with draws 7, 1 and 9 ms go at 7, 31 and 69 ms: independent noise. With a
pause at 100 ms for 50 ms as the only event, a record at 95 ms with a draw of 8 ms is sent at
150 ms, held, never at 103 ms.

### Seed handling

**Ruling R8. The seed is drawn per run when `jitterMs > 0`, stored in `run.json`, and is not a
config field.** It is drawn from the standard library's auto-seeded source and masked to 53 bits,
so `jq` and JavaScript read it exactly. With `jitterMs: 0` nothing is random, no seed is drawn
and none is written. `Options` gains a seed override: tests set it now, `rerun` (6.2) will set it
from the results folder. The seed is not in the test hash: two runs of one config are the same
test with different noise, as two runs of the same window are. *Cost if wrong:* until `rerun`
exists, a user can't repeat a run's exact jitter. An optional `source.conditions.seed` later is
additive and leaves today's hashes alone (left out, it isn't in the canonical JSON).

**Ruling R9. A record's draw depends only on (seed, topic, partition, offset, pass within the
step)**: approach i. The builder's mix: FNV-1a 64 of the topic, then splitmix64 folded over the
seed, the partition, the offset and the pass; the draw is that value modulo
`jitterMs × 1000 + 1` microseconds (the modulo bias, about the modulus over 2⁶⁴, stays under
10⁻⁹ for any jitter shorter than 5 hours). Every step restarts at pass
0, so a record gets the same draw in every step: the same shape, as R2 wants. *Cost if wrong:*
the same noise at every step correlates the steps; a per-step draw (adding the step index) is a
one-line change before any results depend on it. If the mix ever changes, a stored seed stops
reproducing its run, which the golden table below catches.

### Per-step shape

The Timeline and the jitter settings are built once, at preflight, from the config. Each keep-up
step applies them from its own replayer start: every step has the same events at the same
offsets, and each partition its own `PartitionClock`, as today (`step.go:82`, `:108-110`). The realized
events (R15) are computed from that start, not from `steps[].started`, which is taken a few
milliseconds earlier.

### `Period`, `Passes`, `Check` and the preflight length checks

- **`Period`**: unchanged. It is schedule time: one pass at the multiple.
- **`In(t)`**, new: the schedule time a step has used by step time `t`, `T`'s inverse on its
  rising parts. Outside events `In(t) = t + G`; inside a burst's step span
  `a + G + (t − a) × C / I`; inside a pause's step span `a + G` (its held records are due later).
- **`Passes(step)`**: looped, `ceil(In(step) / Period)`; not looped, 1.
- **`Check(step)`**: looped, nil; not looped, it refuses a call longer than one pass's step time
  plus `jitterMs`. It is a guard: keep-up sizes that call itself.
- **`CheckSameTraffic`**: unchanged. A burst only adds schedule time to a window, so a window
  that held one pass without events still does.
- **Preflight**: `Check(Warmup + Step)` at the highest multiple (`replaymode.go:159-166`) goes. In
  its place, preflight runs R13's checks against the run's own timing (`e.timing()`, which tests
  shorten), and logs one line, for example `PASS conditions  jitter up to 20 ms; 2 events, all
  inside every step's window (3m0s to 21m0s); keep-up steps only`.

Hand-worked, events as in the example above:

| t | In(t) |
|---|---|
| 30 s | 30 s |
| 65 s (in the burst) | 90 s |
| 70 s (the burst's end) | 120 s |
| 100 s | 150 s |
| 130 s (in the pause) | 170 s |
| 150 s (the flush) | 200 s |
| 200 s | 250 s |

| Window, multiple | Step | Events | Passes |
|---|---|---|---|
| 10 min, 5× (period 2m0s) | 4m0s, looped | none | 2 |
| 10 min, 5× | 4m0s, looped | the burst (In 4m50s) | 3 |
| 10 min, 5× | 23m0s, looped | the burst (In 23m50s) | 12 (12 without it) |
| 10 min, 5× | 2m0s, not looped | none | 1 (`Check(2m0s)` passes, `Check(4m0s)` refuses) |

### `loop: false` (the row's ruling, with Ruling R10)

**Ruling R10. With `loop: false`, a keep-up step's warmup loops the window as a looped step's
does, and its window then replays the recorded window once, from its first record, and ends with
it.** Keep-up makes two replayer calls: the warmup (looped, jittered, no events) for
`warmupMinutes`, then the pass (not looped, jittered, with the events) for one pass's step time
plus `jitterMs`, so no record of the pass is dropped by its own jitter. The step's
`window_start` is when the pass starts; `window_end` is `window_start` plus the pass's step time
(`T(Period)`: `Length / multiple`, less what bursts brought forward). The windows differ in length
by multiple; `steps.csv`'s `window_seconds` already shows each. `stepMinutes` caps them:
`CheckSameTraffic` still requires one pass at the lowest multiple to fit in it. Events still count
from the step's start, warmup included (R2): the pass's Timeline is the step's, shifted by the
warmup. Every step's window is exactly the recording once, so ADR-0004's same traffic holds, and
no window has a quiet tail to dilute request-handler idle, steal or lag growth. *Cost if wrong:*
two reader clients per step (`reader_connections` doubles for those steps), and the window's
first records wait one fetch, a few milliseconds of send delay on a handful of records. The
rejected options are in the approaches table.

Hand-worked: a 10-minute window at 5× with a burst at 3m30s (warmup 3m0s; `compress: 30s,
into: 10s`) has a pass of 2m0s − 20s = 1m40s of step time, so the window is 1m40s long and the
event's end (3m40s) is inside its first nine tenths (before 4m30s).

### Keep-up judging under conditions

**Ruling R11. The judge is unchanged; conditions are part of the judged traffic.** A step passes
only if the cluster meets every check under its conditions; that is what a user asks for when
they write a pause into a test.

- **Send delay** is `sentAt − due`, and `due` is the shaped time. A held record is due at the
  flush, so the hold is not "behind schedule". Handing the flush to the producer takes time,
  which is real send delay.
- **Time to ack and E2E** start at `sentAt`, taken when the record is handed over at the flush.
  The hold is in neither. Both include the flush's queueing in Understudy's producer, as any
  producer releasing a backlog would queue.
- **Scheduled, sent, landed** count by due second, send second and ack second as today. A flush
  is scheduled and sent in its own second.
- **Lag growth**: a flush raises the group's lag and it drains; R14 keeps the flush away from
  the window's end, so the slope sees the drain.

*Cost if wrong:* a pause or burst big enough to queue in Understudy's own producer can fail E2E
p99 on client-side queueing (the 50,000-record buffer), the attribution problem keep-up already
has at its ceiling. The reasons name the threshold, and the report shows the events beside them.

**Catch-up** builds its backlog at keep-up's highest passing multiple; under conditions that
multiple was judged under them, so it can be lower and catch-up's build longer. No change.

### No-loss (Ruling R12)

**Ruling R12. No-loss is unchanged.** Conditions change when records go, not which records go.
R13 keeps every event inside the step, so every held record is flushed before the step ends.
Records jittered past a step's end are counted past the step end, never sent, and are not losses,
as today (`producer.go:93-96`). No-loss's inputs (`noloss.go:108-119`) and the joiner are
untouched. *Cost if wrong:* none known; the live test below runs no-loss on to show it.

### Validation (Rulings R13 and R14)

**Ruling R13. The fit checks live in `config`, and run twice: at Load against the file's own
`warmupMinutes`, `stepMinutes`, window and multiples (so `understudy validate` catches them),
and in preflight against the run's timing (`Options.Timing` in tests).** One function serves
both; `config` can't import `replay`, so the arithmetic is plain durations. With a 3-minute
warmup and a 20-minute step (window from 3m0s to 23m0s, its last tenth from 21m0s):

| Input | Error (shape; exact text is the builder's) |
|---|---|
| burst `into: 60s, compress: 60s` | `events[i].burst: into (1m0s) must be shorter than compress (1m0s)` |
| burst `into: 0s` | `events[i].burst.into: must be longer than 0` |
| `pause: 0s` | `events[i].pause: must be longer than 0` |
| pause at 5m for 2m, then a burst at 6m | `events[1]: starts at 6m0s, before events[0] ends at 7m0s: events may not overlap, and are listed in order of at` |
| a burst at 7m after it | accepted (touching) |
| pause at 2m | `events[0].at: 2m0s is inside the 3m0s warmup: at counts from the step's start, warmup included, so the window is 3m0s to 23m0s` |
| pause at 3m | accepted (boundary) |
| pause at 20m for 90s | `events[0]: ends at 21m30s, in the window's last tenth (after 21m0s): its flush would land as the window closes` |
| pause at 20m for 60s | accepted (ends at 21m0s, the boundary) |
| `loop: false`, a 10-minute window, multiples [1, 5], pause at 4m45s for 10s | `events[0]: ends at 4m55s, in the last tenth of the shortest window (one pass at 5x: 2m0s, from 3m0s)` |
| `loop: false`, a 30 s window, multiples [1, 5] | `source.conditions.loop: at 5x one pass of the 30s window lasts 6s, under the two scrape intervals (10s) a window needs` |

Kept from today: `jitterMs ≥ 0`, `loop` in mirror only, one of burst and pause, the duration
pattern. ~~`jitterMs` gets no upper bound: a long one only thins the step's first and last
`jitterMs`, and the first is in the warmup.~~ *Amended 2026-12-25 after /falsify M5 (FM5-1,
FM5-2, FM5-7):* `jitterMs` is bounded by the warmup. A partition's clock carries each record
about `jitterMs` late, so a looped or shadow window's first sends are the traffic of the
`jitterMs` before it, which only a warmup at least that long sends. With one, the window is in
steady state: jitter shifts what is due by up to `jitterMs` rather than leaving the window's
start empty, so the window counts the traffic of a window shifted by up to `jitterMs`, which is
its own traffic on a steady source. A source whose rate changes moves the count by the
difference between its traffic over the `jitterMs` before the window and over the window's
last `jitterMs`, at most about `jitterMs` / the step's length times that change: over the
default 20-minute step, a rate 20% higher at the window's end moves it under 0.1% at 5 s of
jitter and about 3% at the 3 minutes the default warmup allows. So `jitterMs` is best kept
small next to the step.
`CheckFit` refuses a longer `jitterMs`, in mirror and shadow, at Load (against `warmupMinutes`)
and at preflight (against the run's warmup), and says the warmup it needs or the jitter it
allows. Under `loop: false` the window is one pass in a call of its own, so nothing stands in
for the sends jitter carries past its end: there `jitterMs` is also held to a hundredth of the
shortest pass. That bound is in time: the sends that land past a pass's window are those of at
most its last hundredth, about 1% of its length, which is about 1% of its sends when that
hundredth runs at the pass's average rate (more when the pass ends busier), the share of a
window's scheduled records the judge already lets go unsent (`keptSchedule`, 0.99).
`warmupMinutes` is held to 153722867, the longest warmup a duration holds, and the comparison
is in milliseconds, so no `jitterMs` reaches a duration it would wrap. *Cost if wrong:* a fit check at Load refuses files
that loaded before (fixtures with `at: 1m`, the example's pause at 25m). None of them could run,
since `Unsupported` refused them; each is listed above for the builder.

**Ruling R14. An event must end by nine tenths of its window: the tail guard.** For a pause the
end is its flush (`at + pause`), for a burst `at + into`; the window is `stepMinutes`, or, with
`loop: false`, one pass at the highest multiple (refine multiples lie below it and have longer
passes). A flush or burst at the window's very end would leave its acks after the window, so
`landed` (99% of scheduled acked in the window) and the lag slope would fail a cluster that
absorbed it a second later. *Cost if wrong:* too strict, and a user can't put an event in the
last 2 minutes of a 20-minute window; too loose, and a big late flush still fails a step on acks
that land after it. The tenth is a judgement, not a measurement: it scales with the window
(2 s in the live tests' 20 s windows).

### Outputs (Rulings R15 to R17)

**Ruling R15. `run.json` schema 10.**

- `keep_up.seed`: the jitter seed, present only when `jitterMs > 0`.
- `steps[].events`: one entry per configured event, in config order, as it ran in that step:
  `{"kind": "pause", "start": "…Z", "end": "…Z", "records": 1200}`. `start` is the replayer's
  start plus `at`; `end` is the flush (`start + pause`) or the burst's end (`start + into`);
  `records` counts the records the event reshaped: held by the pause, or sent within the burst.
  Omitted when there are no events.
- Schema comment: "10: keep_up.seed (the jitter seed, when source.conditions.jitterMs > 0) and
  steps[].events (each source.conditions event as it ran in that keep-up step: kind, start, end,
  and the records it held or sent)."

The configured conditions are already in `run.json` (`config.source.conditions`). *Cost if
wrong:* `rerun` (6.2) needs the seed, the config and the window's offsets, all here; if it also
needs each record's realized send time, that is a far bigger output, which this slice doesn't
write.

**Ruling R16. The verdict line, the report and the terminal say when conditions applied.**

- **Verdict line**: with any condition set (jitter, events, or `loop: false`), keep-up's line
  gains a last sentence, for example " Steps ran under source.conditions: jitter up to 20 ms, a
  burst and a pause." or "…: the window replayed once per step." Without conditions it is
  byte-identical to today (`verdictLine`'s tests stay as they are). It reaches `summary.csv`'s
  `keep_up_verdict` and `report.md`'s Verdict block unchanged in form.
- **report.md**, keep-up section: after the "Replayed N records …" sentence, one sentence on the
  conditions (jitter with its seed, each event with its `at` and size, "keep-up steps only;
  catch-up and broker-loss replay without them"; with `loop: false`, "each step's window replays
  the window once, so windows differ in length"). After the keep-up table, when there are events,
  a "Conditions per step" table: Step, Multiple, Event ("pause 30s, then flush", "burst 1m0s into
  10s"), From, To (UTC, to the millisecond), Records. Then one note: conditions shape keep-up's
  steps only, timed from each step's start, warmup included; a pause holds what is due during it
  and sends it at its end in each partition's order; a burst sends `compress` of the step's
  traffic within `into` and brings the rest forward; jitter delays each record by up to
  `jitterMs` before either, and since a partition never sends a record before the one ahead of
  it, jitter wider than a partition's gap between records clumps them; send delay is measured
  against the shaped schedule; time to ack and E2E start at the send, so a pause's hold is in
  neither, but a flush's queueing in Understudy's producer is; steps are judged as usual.
- **Terminal**: one line after keep-up's opening line, for example `keep-up: conditions on every
  step: jitter up to 20 ms (seed 4093…), burst at 10m0s (1m0s into 5s), pause at 15m0s (3m0s);
  catch-up and broker-loss replay without them`. The per-step progress line is unchanged.

*Cost if wrong:* a longer verdict line; without it, "sustains 3x" measured under a 12:1 burst
reads like a steady result in `summary.csv`.

**Ruling R17. `steps.csv`, `summary.csv` and `timeseries.csv` gain no columns.** The conditions
are per run, and the realized events are in `run.json` and the report. `summary.csv` carries the
verdict's suffix and the test hash, which conditions change. `timeseries.csv`'s `phase` values
stay as they are; the realized events' times locate a pause's seconds in it. *Cost if wrong:* a
CSV-only reader can't tell how many records a step's pause held; two appended columns
(`held_records`, `burst_records`) would add it later without moving any.

### Unsupported, schema text, docs (Ruling R18)

**Ruling R18. Both conditions entries leave `Unsupported()`** (`config.go:809-814`).
`TestUnsupported` drops its "only loop is built" expectation, and the mirror cases at
`config_test.go:602-620` change: `loop: false` and events are runnable; a mirror config with
jitter, events and `loop: false` lists nothing about conditions. Shadow's own entry stays.
*Cost if wrong:* none beyond the deletions; R13's checks now refuse what `Unsupported` used to.

Schema descriptions (no new keywords): `at` per R2; `jitterMs` "Random delay of 0 to jitterMs
added to each record's send time before events; each partition still sends in log order";
`loop`: "… false: each keep-up step's window replays the window once and ends with it";
`pause`: "Hold the records due in this span, then send them all at its end"; `burst`: "Send
`compress` of the step's traffic within `into`; everything after comes `compress − into`
earlier".

Docs: README:11 and STATUS.md:42 drop "traffic conditions other than loop"; STATUS gains a
built bullet; README's Traffic conditions section and `examples/understudy.yaml` move the pause
to a time that fits (for example `at: 15m`, `pause: 3m` with the default 3 + 20 minutes) and say
`at` counts from the step's start, warmup included, keep-up only, the seed in `run.json`, and
`loop: false`'s meaning; `docs/comparison.md`'s replay row adds bursts, pauses and jitter on top
of the recorded timing (`source.conditions`). `rerun` stays planned there.

### Hot path (Ruling R19)

**Ruling R19. Without conditions, the send-time line computes exactly today's due, with no
per-record work added.** An empty Timeline with `jitterMs: 0` takes a fast path:
`due = start + clock.Next(x)`. With conditions, a record costs one walk over the events (a
handful) and, with jitter, one hash: nanoseconds. Each sender counts its event records in a local
counter and adds them up once when it finishes, so no atomic is added per record. *Cost if
wrong:* a regression in every ladder, which the A/B gate exists to catch.

## How we'll know it works

Test first; each test seen failing for the right reason before the code; each with the known-bad
named, which becomes a mutation row in a new `testdata/mutations/conditions.tsv`.

### Unit (hand-worked tables, `schedule_test.go` style)

| # | Test | Known answer | Known-bad that must fail it |
|---|---|---|---|
| U1 | `T` over the burst-then-pause example | the 14-row table above | slope `I/C` → `C/I` (66 s gives 96 s); `G` not accumulated (150 s gives 150 s, want 100 s); the pause returning `a` (170 s gives 120 s); the pause's span not shifted by `G` (120 s gives 150 s, want 70 s) |
| U2 | events are step time, not recorded time | a record 180 s into a 10-minute window: 2× pass 0, `x` = 90 s, sent at 65 s; 1×, `x` = 180 s, held to 150 s; 60 s in, 2× pass 1, `x` = 330 s, sent at 280 s | events scaled by the multiple |
| U3 | `In` and `Passes` | the two tables above | `Passes` from `step` instead of `In(step)` (2, want 3); `Passes` ignoring `Loop` (2, want 1) |
| U4 | `loop: false`'s pass length and `Check` | 1m40s for the R10 example; `Check` accepts one pass plus `jitterMs`, refuses 1 ms more | `Check`'s `<=` → `<`; the jitter allowance dropped |
| U5 | a pause keeps log order | one partition at `y` = 168, 172, 175, 201 s: sent at 118, 150, 150, 151 s, in that order | the flush spread (held records shifted by `P` instead of held: 172 s gives 152 s) |
| U6 | jitter clumps and never reorders | the jitter table above; 30 ms apart: 7, 31, 69 ms | the clock removed (sends 7, 3, 13, 6, 11) |
| U7 | jitter comes before events | pause at 100 ms for 50 ms: 95 ms + 8 ms sent at 150 ms; 90 ms + 8 ms at 98 ms | jitter added after `T` (103 ms: a send inside the pause) |
| U8 | the draw | 100,000 draws all in `[0, J]`; `J` = 0 gives 0; the same (seed, topic, partition, offset, pass) gives the same draw; seed 8 differs from seed 7 for a named record; golden: seed 1, topic `t`, partition 0, offsets 0 to 4, pass 0, `J` 20 ms, five values computed once and frozen, also under `make test-s390x` | a mix constant changed; the pass left out of the mix |
| U9 | no conditions changes nothing | for a table of `x`, `due` equals `start + clock.Next(x)` exactly | an always-on 1 µs offset |
| U10 | validation | every row of R13's table, both sides of each boundary | each `<` ↔ `<=`; each check removed |
| U11 | preflight re-checks with the run's timing | the R13 function with `Timing{Warmup: 5s, Step: 20s}`: `at` 8 s with a 3 s pause passes; `at` 4 s fails; an end at 23.5 s fails | preflight skipping the check |
| U12 | `Unsupported` | jitter, events and `loop: false` in mirror: no conditions entry; the example loads with none | either entry restored |
| U13 | realized events | from a given replayer start, a pause at 8 s for 3 s spans start + 8 s to + 11 s; a table of `y`s gives 3 held and 2 in the burst | events timed from `steps[0].started` (step 1's are wrong) |
| U14 | keep-up only | the seam that hands keep-up its conditions gives catch-up and broker-loss the plain looped window (the builder names the seam) | catch-up given keep-up's conditions |
| U15 | outputs | schema 10; `keep_up.seed` present only with jitter; `steps[].events` JSON; the verdict suffix only with conditions, and today's line byte for byte without; the report's sentence, table and note; `steps.csv`'s header unchanged (by position from the start) | the seed always written; the suffix always added; the schema version not bumped |

The existing `replay.tsv` rows on the edited lines (`:15-24`, `:87`, `:90`) are rewritten for
the new lines and re-run: all KILLED.

### Live known answers (`make it-aio`)

At the replay level, in `internal/replay/live_integration_test.go`'s pattern: `seedWindow`'s 300
records over 3 s (100 per second, round-robin over 3 partitions), one `Replayer` step, per-second
counts from `stats.Seconds()`, no jitter unless stated. Each timing-sensitive test runs 3 times,
and each known-bad is KILLED 3 times out of 3.

- **L1. A pause shows zero sends, then a flush.** 1×, a 12 s step, pause at 4 s for 4 s. Every
  whole second inside `[start + 4 s, start + 8 s)` (at least 3) has `Sent` 0 and `Scheduled` 0.
  The realized pause holds 400 ± 3 records; the second holding `start + 8 s` and the next sent at
  least that many. The step's send-delay max is under 1 s, so the 4 s hold isn't send delay. The
  step scheduled 1,200 ± 3 (a pause doesn't change the total). *Known-bad:* the pause mapped to
  identity (about 100 sends in each inside second); the flush spread over `P` (no second holds
  400).
- **L2. A burst compresses as configured.** 1×, a 12 s step, burst at 3 s, `compress: 6s, into:
  2s`. The realized burst holds 600 ± 3 records. Every whole second inside `[start + 3 s,
  start + 5 s)` sent 270 to 330 (3× the 100 per second); whole seconds after it, 90 to 110. The
  step scheduled 1,600 ± 3: the burst brought 4 s of traffic forward. *Known-bad:* the slope
  inverted; the shift left out (the total stays near 1,200).
- **L3. `loop: false` replays the window once.** 3×, one pass (1 s) as the call: scheduled = sent
  = acked = 300, nothing past the step's end. *Known-bad:* `Passes` ignoring `loop: false` (the
  second pass's records count past the end).
- **L4. Jitter keeps each partition's order.** 1×, a 3 s step, `jitterMs: 50` against a 30 ms gap
  per partition. Reading the replay topic back, each partition's `seq` headers increase with the
  target offset. *Known-bad:* the clock removed: an adjacent pair inverts with probability 0.08
  (`(20/50)² / 2`), so 300 pairs keep order with probability 0.92³⁰⁰, about 10⁻¹¹.

At the engine level, in `lagMirrorWith`'s pattern (`internal/run/lag_integration_test.go`):

- **L5. Every step has the same shape, recorded.** Mirror, multiples [1, 2], no refine,
  `Options.Timing` 5 s warmup + 20 s step, an injected seed, `jitterMs: 20`, pause at 8 s for 3 s,
  burst at 14 s (`compress: 4s, into: 1s`), no-loss on, catch-up and broker-loss off; the config
  file sets `warmupMinutes: 0` and `stepMinutes: 1` so Load's check passes, and preflight checks
  the 5 + 20 s. `run.json` is schema 10 with `keep_up.seed` equal to the injected seed. Each
  step has 2 events starting within 100 ms of its `started` + `at`, with records above 0; the 2×
  step's pause holds 1.8 to 2.2 times the 1× step's. In each step, the per-second replay `sent`
  in `timeseries` (source `replay`, metric `sent`) is 0 for at least 2 whole seconds inside the
  pause, with jitter on. No-loss passes with nothing lost. The verdict line ends with the
  conditions sentence. *Known-bad:* events timed from the run's start (the 2× step has no zero
  seconds where its pause should be); the seed not stored.

### Gates

- **Regression A/B:** a `lab/m2-keepup.yaml` ladder (no conditions) against the reference with
  `ladder_cmp.py`: statuses and reader connections equal, slower cells in the 10-16 of 32 band;
  `TestLiveKeepUpBracketsABrokerQuota` passes. The send-time line changes for every step, so
  this gate is not a formality (R19).
- `make check`; `make test-s390x` (U8's golden values on big-endian); `make it-aio` with the
  quota check before and after, then the leak check.

**Ruling R20. No lab ladder with conditions.** The roadmap's known answers are the unit tables
and the live per-second counts, which L1 to L5 give exactly at small rates. L5 runs a shaped step
through the whole judge, no-loss included. *Cost if wrong:* the first pause at lab size (a 3-minute
pause at 5× holds about 700,000 records, past the producer's 50,000-record buffer) is seen by a
user before us. A scratch ladder later costs 25 minutes and no code.

## Left to the builder

- Type, field and function names: the Timeline, `In`, the per-call conditions, the `Options`
  seed, the seam keep-up uses (U14).
- Where the parsed event durations live (unexported fields set at Load, or parsed at preflight).
- The exact error and report wording, within R13's and R16's shapes; time formats.
- The splitmix64 constants and the order of the fold (then frozen by U8's golden values).
- How senders return their event counts and the realized events reach the `Step`.
- The live tests' exact lengths and tolerances within the bounds above, with each tolerance's
  reason written down.
- Updating the fixtures R13 now refuses (`schema_test.go:145-147`, `config_test.go:617`, the
  example and README pauses at 25m) and the `replay.tsv` rows on edited lines.

## Noticed, not in scope

- `examples/understudy.yaml`'s window is 4 hours (`:13-15`), so at 1× one pass is longer than
  the 20-minute step and preflight's `CheckSameTraffic` refuses it. The schema's own example
  never preflighted. It predates this slice; fixing the window would change its test hash.
- README:74 says every results bundle records "the conditions as they actually ran" and that
  `rerun` replays them. After this slice `run.json` holds the seed and the realized events;
  `rerun` is still 6.2.
- A per-step distribution of realized jitter would show the clumping above in each run. Not
  built; the note explains it in words.

## Settled after the builder check

The builder check (12 questions) is answered here. Where this section and the text above
disagree, this section wins.

- **S1 (R2 replaced).** `at` counts from the start of each step's **measured window**
  (`WindowStart = Started + Warmup`, replaymode.go:299-301), not from the warmup's start. No
  event may fall in the warmup. The window is what `stepMinutes` measures, the README example
  already reads `at` as a window offset, and every step still has the same shape. The schema
  text says "from the start of each step's measured window". Cost if wrong: Jeremy meant the
  warmup's start, and every `at` shifts by `warmupMinutes`, which is one offset to change
  before any `run.json` carries events.
- **S2 (R10, Q2/Q3/Q9/Q11).** With `loop: false`, call 2's actual start is the window's
  start: `WindowStart` follows it, `at` counts from it, and the gap between the two calls is
  not in the window. `steps[].started` keeps call 1's start. Events must end within the
  non-looping pass's step-time length, `T(Period)` (the recorded window divided by the
  multiple). Validate checks this against the 1× length and preflight against every multiple,
  so a burst that runs past the end of the pass is refused. Call 2 continues the pass count
  from call 1, so its jitter draws differ from the warmup's. `StepUntil` returns its actual
  start (the seam is the builder's choice).
- **S3 (R11, Q4/Q5/Q7): a flush gets attribution, not a new judge.**
  - **Before the run:** at validate and preflight, Understudy estimates each pause's held
    records at every multiple (the recorded rate × multiple × pause) and its held bytes. When
    either exceeds the producer's buffer (50,000 records or 32 MB) or the read-ahead (256 MB),
    it prints a **warning, not a refusal**, saying that the flush will queue in Understudy's
    own producer and show up as send delay.
  - **In the step:** when a step with a pause fails or is inconclusive, its reason names the
    flush ("the pause's flush of N records queued in Understudy's producer: send delay p99
    X"). The report note says that a flush's queueing appears as send delay and the kept
    schedule, while ack latency is almost blind to it.
  - **Unchanged:** the judge itself (R11 stands).
  - **Cost if wrong:** a user still reads a buffer-bound flush as a cluster failure. The
    warning and the reason text are the mitigation.
- **S4 (R20 amended).** it-aio gains one live test whose pause holds more than 50,000
  records at its multiple. It asserts the warning appeared and that the step's reason names
  the flush. It is reported, not a ladder.
- **S5 (Q6).** Preflight is authoritative, because it checks against the run's real timing.
  The Load check exists so that `validate` catches a bad file early. If a timing override
  ever reaches the CLI, preflight's answer wins.
- **S6 (Q8, R19).** The fast path is no events, no jitter and `loop: true`. A bare
  `loop: false` is not on the fast path, because it changes behaviour. A unit test asserts
  that due times are byte-equal to the old `StepUntil` (a golden list taken before the
  change) across a pass boundary, with no conditions.
- **S7 (Q10).** Unsorted or overlapping events are refused at Load. One error names both
  rules ("events are listed in order of `at` and may not overlap") and the offending pair.
- **S8 (Q12).** `validate` prints each event's step-time reading, for example "pause at 30s
  for 10s of step time: holds about N records at 1x, 5N at 5x", so that `at` being in step
  time after the multiple is visible before the run.
