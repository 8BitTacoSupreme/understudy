# Shadow replay (M5 slice 5.2): design

Status: design for the autonomous roadmap (plan decision 1 pre-approves it). Jeremy's answers
(2026-12-21) are marked **(Jeremy)**; my calls are marked **Ruling Dn** with what each costs if
wrong. The builder check's answers are at the end and win over earlier text.

Amended 2026-12-24 after the build: S2, K4, K3b, K5, K7b.
Amended 2026-12-25 after the final review: the tail's lag samples (rulings RS-F1, RS-F4).
Amended 2026-12-25 after /falsify M5: D8's `jitterMs` is no longer than the warmup, which
shifts a step's count by up to `jitterMs`, and K7b's jitter is the 5 s warmup (rulings FM5-1,
FM5-2, FM5-7).

## Intent

The README promises a second replay mode: "`shadow` — tail a live production topic read-only
and replay it to your test cluster as it happens." In shadow mode, as in mirror mode, Understudy
is the producer, so E2E latency comes from one clock and counts toward the verdict. Keep-up's
steps can be shaped by traffic conditions. Shadow tails use follower fetching and cap their
own fetch rate, so they put minimal load on production. Understudy never writes to the source
cluster.

Mirror answers "can the test cluster take last month-end's peak?" Shadow answers "can it take
today's live traffic, and M times it?" It needs no Cluster Link or MirrorMaker 2 mirror topic,
only read access to the live topic.

**Done means:** the `source.mode: shadow` entry in `Config.Unsupported()` is deleted,
`TestUnsupported` shows that, STATUS.md drops "`shadow` replay" from Not built, and the README,
`examples/understudy.yaml`, the schema and `docs/comparison.md` stop calling shadow planned.

## Goals

1. `source.mode: shadow` runs every built test (keep-up, catch-up, broker-loss and no-loss) on
   the same session machinery as mirror: the producer, the observer, the joiner, Understudy's
   own consumer group, the scraper, the judge, the guards and the production prompt.
2. **The tail.** Each call (a keep-up step, catch-up's phases, broker-loss's steady 1×) starts
   at the source partitions' current end offsets, with no group, no commits and no seek back.
   It reads until the call ends. A record is due when the tail receives it (plan row). The
   tail's client is `understudy-replay-reader`, reading uncommitted as mirror's reader does.
   **Ruling D1:** read uncommitted, as mirror does, because the source log holds those records
   too and a Cluster Link would mirror them. Cost if wrong: a transactional source's aborted
   records are replayed as plain records.
3. **Multiples are copies (Jeremy).** At M× each live record is sent M times. The copies use
   the copy numbers mirror's loop passes use: counted across the run, so a call's copy k is
   `base + k`. No-loss counts every copy.
   - **Ruling D2, fractional and sub-1× multiples:** a record gets ⌊M⌋ copies plus one more
     when a stateless draw over (topic, partition, offset) falls below M − ⌊M⌋. The draw is 5.1's
     frozen mix (FNV-1a topic hash + splitmix64) with a fixed key, not the jitter seed, so a rerun
     selects the same records. 0.5× sends about half the records; 1.5× sends every record once and
     half of them twice. Keep-up's refine steps produce such multiples. Cost if wrong: a binomial
     ±1/√n wobble in a fractional step's load, which Scheduled counts exactly (goal 5).
   - The config's refusal of shadow multiples above 1 (`config.go:919-921`) is deleted. Shadow's
     default multiples become mirror's `[1, 2, 3, 5]`. The schema text that says shadow "can't
     raise the rate" is corrected.
4. **No-loss order with copies.** A live record's copies are sent together, so the target log
   holds o/c0, o/c1, o+1/c0… The joiner's order check, (Copy, Offset) per (target partition,
   source partition), would call every interleave out of order. **Ruling D3:** in shadow, each
   copy is its own ordered stream: order is checked per (target partition, source partition,
   copy). Mirror's check doesn't change. Cost if wrong: a reordering across two copies of one
   record goes uncounted; within a copy, order is still checked.
5. **Scheduled is what arrived, times M.** Counting only what the tail fetched would let a tail
   that fell behind the live topic pass. That's a hollow pass, an anti-goal. So, in shadow, a
   step's `Scheduled` is the copies of the records the tail fetched that were due in the window,
   plus M × (tail lag at the window's end − tail lag at its start). Tail lag is the source's end
   offsets minus the tail's next offsets, summed over partitions, from `ListEndOffsets` on the
   source (read-only), sampled as below (amended 2026-12-25, RS-F1). A tail that kept up has lag
   near 0 at both ends, and then Scheduled is exact. A lagging tail adds what it never read, and the existing rule
   "fell behind schedule: sent X of Y" fires unchanged. The judge doesn't change (as 5.1's R11).
   - Each keep-up step whose window was measured at both ends (below) records
     `tail: {lag_start, lag_end, arrived}` in `run.json`, where `arrived` is the records that
     reached the source in the window, and the step's progress line shows the lag at the window's
     end. A step with an unmeasured window, or whose call failed, has neither.
   - **The tail's lag samples (amended 2026-12-25, rulings RS-F1, RS-F4).** The tail reads the
     source's end offsets at each whole second after the call's start, through the last one at or
     before the step's end. Each read has until the next second. A read that fails or times out
     is a miss. A miss records no sample, so it adds no lag adjustment and sets no new cap
     allowance. The next good sample adds the lag's whole growth since the last one to the
     second just ended before it. If no later sample comes, no second gets it. 10 misses in a
     row end the call with an error. A read cut short because the call ended isn't a miss. When a read runs long, the next sample is for the second the clock is then in. The
     seconds before it are skipped, not read late under a past second. The last read may outlive
     the step's end, by at most 1 s.
   - A keep-up window with no sample at its start or at its end is unmeasured (amended
     2026-12-25, RS-F1, RS-F4). The step is inconclusive, its reason names the missing edge or
     edges and their times, and it records no `tail` in `run.json`. So catch-up's arrival rate
     (D10) leaves that step out. A window that starts no later than the call's start second has
     the call's start offsets as its start sample.
   - **Ruling D4:** lag counts offsets, so a transactional source's commit markers count as
     records in a lagging tail's shortfall. Cost if wrong: a lagging tail over a transactional
     topic reads a little further behind than it was. A caught-up tail is exact.
6. **The fetch cap (`source.quotaPercent`, Jeremy: headroom).** The tail fetches at most
   (1 + q/100) × the source topics' arrival rate, in records, over a trailing 10 s. The arrival
   rate comes from the growth of the source's end offsets, sampled every second. The default 20
   caps the fetch at 120% of it. A caught-up tail never meets the cap. A tail catching up (after
   the target pushed back, or after a pause overflowed the tail's memory) catches up at no more
   than 20% over the live rate. The cap pauses partitions; it doesn't drop records.
   - **Ruling D5:** the cap is Understudy's own, client-side. A broker-side client quota would
     be a write to the source cluster's configs, which the README forbids. The README's
     "a client quota" becomes "a fetch cap of its own (`source.quotaPercent`)", and it notes that
     an operator can add a broker quota for the `understudy-replay-reader` client ID. Cost if
     wrong: Jeremy meant a broker quota the operator sets, and the cap is redundant but harmless.
   - **Ruling D6:** records, not bytes. End offsets count records. At the topic's average record
     size the two are the same cap. Cost if wrong: a stream whose catch-up records are much
     larger than its average fetches more bytes than q% over its byte rate.
7. **Follower fetching.** A new optional `clusters.<key>.rack` field is passed to the tail's
   client as `kgo.Rack`, so brokers running `RackAwareReplicaSelector` serve the tail from a
   replica in that rack. Only the tail uses it (Ruling D7: the mirror reader and the observer
   are unchanged; cost: none, it's additive later). Preflight warns when no source broker
   reports that rack, and reports the source brokers' `replica.selector.class` when it's
   readable.
8. **Traffic conditions on a live tail (README: "in shadow mode, once it's built").** 5.1's spec
   left what an event means on a live tail to this slice. A live tail can't send a record before
   it arrives, so in shadow every condition is a delay. **Ruling D8:**
   - `at` counts from the start of each keep-up step's measured window, in wall-clock time.
     Shadow's multiples are copies and never speed up time.
   - `jitterMs`: a delay over [0, jitterMs], as in mirror. *Amended after /falsify M5 (FM5-1,
     FM5-7):* no longer than the warmup, as in mirror. A partition's clock carries each record
     about `jitterMs` late, so with a shorter warmup a window's first sends would be arrivals
     from before the call, which the tail never read, while its last `jitterMs` of arrivals land
     past its end: the step scheduled about half of what arrived under 30 s of jitter and no
     warmup, and passed. With the warmup at least that long, the window is in steady state:
     jitter shifts what is due by up to `jitterMs` rather than leaving the window's start empty,
     so the step schedules M× the arrivals of a window shifted by up to `jitterMs`. On a steady
     source that is M× what arrived: within 1% in
     `TestLiveShadowJitterWithinTheWarmupSchedulesWhatArrived` (Datagen at 1×, 4 s of jitter, a
     5 s warmup, a 60 s step: at 20 s the two 4 s edges' noise put the 1% bound at about 2 sd,
     FM5-10). A source whose rate changes moves it by the difference between
     its arrivals over the `jitterMs` before the window and over the window's last `jitterMs`,
     at most about `jitterMs` / the step's length times that change. Over the default 20-minute
     step, a rate 20% higher at the window's end leaves Scheduled under 0.1% below M× what
     arrived at 5 s of jitter, but about 3% below at the 3 minutes the default warmup allows,
     while the judge's send checks ask for 99% of Scheduled (`keptSchedule`). So keep `jitterMs`
     small next to the step.
   - `pause: p`: records arriving in [at, at+p) are held and sent at at+p, as in mirror.
   - `burst: {compress: C, into: I}`: records arriving in [at, at+C) are held and released over
     [at+C−I, at+C), so C of traffic lands within I. Nothing after moves. Mirror instead sends
     later traffic C−I earlier; a live tail can't. The window holds the same traffic either way.
   - `PartitionClock` is applied last, so each partition still sends in log order.
   - `loop` must be false in shadow (the schema already says so) and means nothing there. A
     shadow step is warmup + step of live tail. 5.1's `loop: false` one-pass mode is mirror's
     only.
   - Fit checks (validate and preflight) are 5.1's step-window rules: in order, no overlap,
     ending by 9/10 of the step's window. Mirror's pass-length rules don't apply.
   - Held records live in the tail's memory. Copies are made at send, so a record is held once.
     If held bytes reach the tail's budget (goal 9), the tail stops fetching and the rest waits on
     the source, then catches up under the cap. Preflight warns as 5.1 does (S3), in copies:
     sampled arrival rate × p × M > 50,000 records.
   - Cost if wrong: Jeremy wanted mirror's burst shift on a live tail, which can't be built.
9. **Memory.** The tail holds at most `readAheadBytes` (256 MiB), split evenly over its
   partitions (one share each, not mirror's two). A partition holding its share is paused until
   half of it has been sent, as in mirror. Payloads never touch disk.
10. **An idle topic is normal.** The tail has no `stuckAfter`: a partition with no new records
    isn't an error. A step with nothing scheduled is inconclusive ("nothing was scheduled in the
    window", as today). Once a call is reading, the errors that end it are a fetch error and 10
    missed lag samples in a row (goal 5; amended 2026-12-25, RS-F1).
11. **Preflight in shadow mode:**
    - connect to the source cluster; describe the source topics; the replay guard (unchanged,
      `replay.Guard`); the `replayAs` topics exist on the target;
    - **the arrival sample:** the source end offsets 10 s apart give the arrival rate, which is
      logged. If it's zero: warn "the source topics received nothing in 10 s: steps may have
      nothing to send". **Ruling D9:** warn, not fail, because an idle topic may wake up. Cost if
      wrong: a run on a dead topic runs its whole ladder and reports every step inconclusive;
    - the rack check (goal 7) and the conditions fit (goal 8);
    - source broker metrics stay optional (PR #18). The production prompt and `allowClusterIds`
      apply to the target unchanged.
12. **Catch-up and broker-loss in shadow.** Catch-up builds its backlog with B copies of live
    traffic while the group is stopped, then drains with 1× flowing. Its rate (mirror: the
    window's) is the arrival rate over keep-up's measured windows. **Ruling D10:** the mean over
    keep-up's windows, not preflight's 10 s sample, since it's the most recent and longest. Cost
    if wrong: a source whose rate shifted after keep-up builds a larger or smaller backlog than
    planned; the backlog is measured and reported either way. Broker-loss replays a steady 1×
    tail through its event.
13. **Outputs.**
    - `run.json` goes to schema 11: `replay.mode`, `replay.rack`, `replay.quota_percent`,
      `replay.arrival_per_sec` (preflight's sample); per step, `tail`.
    - `report.md` and the verdicts say "the live topics' rate" where mirror says "the recorded
      window's rate". A shadow-mode note goes with mirror's mode note.
    - `steps.csv`, `summary.csv` and `timeseries.csv` keep their columns (as 5.1's R17).
    - `tunings.csv` gains the tail's settings (`client.rack`, `fetch.cap`).

## Non-goals

- Starting a shadow tail at a chosen offset or time. It always starts at the end.
- `target.timestamps: source` (still Unsupported), Jolokia (7.1), OAUTHBEARER and GSSAPI (7.3,
  7.4).
- A source topic gaining partitions mid-run. The tail reads the partitions preflight described,
  and a note says so.
- Follower fetching for mirror's reader or the observer.

## Anti-goals (a failure even if it technically works)

- Any write to the source cluster: no records, groups, offsets, configs or quotas.
- A step that passes while Understudy delivered less than M× what arrived on the source.
  *Amended 2026-12-25 after /falsify M5 (FM5-7):* with `jitterMs`, this holds up to the jitter
  shift D8 describes: Scheduled is M× the arrivals of a window shifted by up to `jitterMs`, so
  on a source whose rate changes over the step it can sit up to about `jitterMs` / the step's
  length times that change below M× what arrived (Ruling D8, `jitterMs`).
- Memory that grows with the source's rate or a pause's length past the tail's budget.

## Approaches

- **A, chosen: a live-tail type beside the Replayer.** A new `Tail` in `internal/replay`
  implements the calls the session makes (`Step`, `StepUntil`, `StepWith`, `ReaderConnects`).
  The session holds an interface both satisfy. `engine.mirror` becomes the replay-mode run for
  both modes. Keep-up, catch-up, broker-loss, no-loss, the judge and the reports are reused.
  Shadow-only code: the tail, the copy selection, D3's order key, D5's cap, D8's live timeline
  and goal 5's scheduled adjustment.
- **B: generalize mirror's reader with an open end.** Rejected: the reader is built on passes,
  seeks back to the window's start, a finished window and two-pass read-ahead. An open end breaks
  each, and the mirror A/B would have to prove none of it moved.
- **C: shadow as its own engine path, like observe's `measure`.** Rejected: it duplicates
  keep-up, catch-up, broker-loss and no-loss, and their verdicts would drift apart.

## Constraints

- Pure Go, `CGO_ENABLED=0`, no new module (`kgo.Rack` is franz-go's). `make test-s390x` passes.
- Mirror's send path stays byte-identical (5.1's S6 golden test). Run the keep-up A/B against
  main.
- The tail reaches the source with `kconn.Opts(source cluster)`. The source may be the target
  cluster (the lab), and then preflight warns, as mirror does, that reading adds load.

## Known answers (each a live test on the all-in-one lab, ×3 when timed)

Source: the lab's running Datagen connector (`understudy-m1-datagen`) at its own rate.

- **K1, rate:** at 1× the acked rate over the window is within ±2% of the arrival rate, and at
  2× within ±2% of twice it. No-loss: matched = acked, out of order 0, with copies.
- **K2, read-only:** after a run, the source cluster lists no `understudy-` group. No record in
  the source topics' run range carries Understudy's producer ID (`kgo.Client.ProducerID`), and
  the tail made no OffsetCommit or JoinGroup requests (a kgo hook counts requests by key).
- **K3, falling behind is caught:** a `producer_byte_rate` quota on `understudy-replay` (as
  `TestLiveKeepUpBracketsABrokerQuota` sets one) pushes back on the tail. The step fails
  "fell behind schedule", with `tail.lag_end` > 0 and `Scheduled` > what was fetched.
  Known-bad: with goal 5's adjustment removed, the same step must not read as fell-behind.
- **K3b, a pause overflow is Understudy's own limit** (S4's hollow pass): 1×, a 30 s window, a
  24 s pause from 2 s in, and a tail memory budget of 96 KiB, so each partition's share fills and
  pauses it. The step is inconclusive. A reason starts "fell behind schedule" and says
  "Understudy itself may be the limit", and the last reason starts "Understudy's tail was
  paused" and names its memory share. The tail shows at least 15 s paused at its share, at
  least 1 s by the cap and `lag_end` above 5,000, and `Scheduled` is within 3% of what arrived.
  The conditions line and the keep-up verdict name the pause and no `loop`. Known-bad: with goal
  5's adjustment removed, the step passes.
- **K4, the cap:** catch-up comes from a pause that overflows the tail's memory budget (1×, a
  96 KiB budget, a 20 s pause from 5 s into a 60 s call), not from removing K3's target quota
  mid-step: a quota on `understudy-replay` would throttle the run package's live tests. Over every
  trailing 10 s that ends while a partition has backlog, it fetched at most the window's largest
  allowance (computed by the test from the recorded ticks) plus its largest fetch, per partition
  and summed. The tail is at least 5,000 records behind before the flush, the cap pauses it for at
  least 10 s after, and its lag at the call's end is below the lag before the flush. A caught-up
  partition isn't checked there, because none catches up within the call: RS-T3a is pinned by the
  unit tests `TestTailPartCaughtUpNeverMeetsTheCap` and `TestTailPartWithBacklogMeetsTheCap`
  (ruling RS-T8c). Known-bad: the cap removed, and the tail catches up faster.
- **K5, follower fetching (3-broker lab):** with `broker.rack` set per broker and
  `replica.selector.class=RackAwareReplicaSelector` added to `lab/compose.yaml`, a tail with
  `rack: <a follower's rack>` reads its records from that follower (records fetched from each
  broker, counted by a kgo hook), not the leader. Known-bad: no rack, and it reads from the
  leader. A preflight test on the same lab (`internal/run/shadow_lab3_integration_test.go`) passes the "rack" check with
  `rack-12`: it names broker 12 as in that rack, and `RackAwareReplicaSelector` on every broker.
- **K6, conditions:** a pause shows zero sends in its span, then a flush; a burst sends
  [at, at+C)'s arrivals within [at+C−I, at+C); jitter keeps partition order.
- **K7, idle:** a tail on a topic that gets nothing for 40 s (more than mirror's 30 s
  `stuckAfter`) returns no error, and its step is inconclusive with "nothing was scheduled".
- **K7b, stragglers alone leave catch-up not run** (RS-T6b): an idle topic gets 60 records, once,
  3 s after keep-up's first step starts (amended 2026-12-27 from 1 s, which left none due in the
  window in 7% of draws), under up to 5 s of jitter (the 5 s warmup: amended after /falsify M5
  from 8 s, which FM5-1 refuses). The 1× step passes with records scheduled and `tail.arrived` 0.
  Catch-up is "not run: the live topics received nothing in keep-up's windows", at a peak rate
  of 0.
- **Unit tables** (`schedule_test.go` style): copy selection at 1, 2, 0.5 and 1.5× with
  hand-counted records; the live timeline's delays at the boundaries of each event; the cap's
  token arithmetic; the scheduled adjustment; the order key per copy.

## What's left to the builder

- Names, file layout, and how the interface is spelled.
- How the tail samples end offsets (one source admin client per session, shared by the cap's
  sampler and the lag reads).
- The exact report wording, inside goal 13's rules.

## Settled after the builder check

The builder check (4 questions, `/Volumes/Sidecar/understudy-sdd/s52/builder-check.md`) is
answered here. Where this section and the text above disagree, this section wins.

- **S1 (goal 5: where the adjustment enters).** It enters the per-second buckets, so every reader
  of `SendWindow` gets it: keep-up, catch-up's build and drain, broker-loss and
  `timeseries.csv`'s `scheduled` column. A shadow tail calls `stats.scheduled` per copy at fetch
  time, with the record's due second, as mirror's sender does. Its end-offset sampler (S2) runs on
  the whole-second grid (`gridStart`). Each tick it adds M × (lag now − lag at the last tick) to
  the second just ended. The per-second sums telescope, so a window's `Scheduled`, with a sample
  at both ends, is the fetched copies plus M × (lag at the window's end − lag at its start). A
  second whose lag fell can read below what was fetched in it. A second with no sample gets no
  adjustment: the next good sample adds it to the second just ended before it, and if no later
  sample comes, no second gets it (amended 2026-12-25, RS-F1, RS-F4). `tail` in `run.json` is
  per keep-up step only. Catch-up and broker-loss get the adjustment through `SendWindow`, with
  no record of their own. Cost if wrong: a per-second `scheduled` value is approximate (by one
  tick's fetch timing, or by the missed seconds' growth after a miss); a window's sum is exact
  when it has a sample at both ends (amended 2026-12-25, RS-F1, RS-F4).
- **S2 (goal 6: the cap is per partition).** Each source partition has its own cap, from its own
  end offsets, sampled every second on the grid. It limits only the surplus over the live rate.
  Over any trailing 10 s that ends while the partition has backlog, a partition may fetch what
  arrived on it in those 10 s, plus q/100 × its mean arrival rate since the call started × 10 s,
  and always at least one record. A caught-up partition isn't capped (rulings RS-T3a, RS-T3b).
  The mean since the call started means a partition whose traffic stopped still drains its
  backlog. A pure arrival-rate cap would hold such a partition forever. The partition is paused
  once its allowance is used and resumed when it frees, so it overshoots by at most one fetch.
  K4 asserts per partition and summed. Cost if wrong: a skewed topic drains its hot partitions at
  their own 20%, not a pooled budget's.
- **S3 (no window in shadow).** Shadow's `replayPlan` holds no ranges or `sessionWindow`.
  - The tail is called plain by catch-up, broker-loss and no-loss's drain.
  - `replay.window_offsets` and `replay.window_records` are left out in shadow (omitempty), and
    schema 11 marks them mirror-only. `replay.arrival_per_sec` takes their place.
  - The keep-up start line says "the source topics receive N records/s (10 s sample)" instead of
    "N records in the window".
  - `preflightConditions` takes the step window for shadow: records = the arrival rate × the
    step, length = the step. `CheckFit` applies the step-window rules only, through a live flag in
    `config.Fit`. Mirror's `loop: false` pass rules never apply to shadow.
  - Every reader of these fields (`analyze.go`, `markdown.go`, the CSV writers) gets a
    shadow-mode golden test.
  - Cost if wrong: one output field renamed later.
- **S4 (a shortfall the tail causes itself).** The judge doesn't change: a step that fell behind
  with no cluster signal stays inconclusive, "Understudy itself may be the limit", as today.
  - `tail` gains `budget_paused_seconds` (any partition paused at its memory share),
    `cap_paused_seconds` (any partition paused by the cap) and `source_throttled_ms` (throttle
    time the source's brokers returned to the tail, from a kgo throttle hook).
  - When a step fell behind and any of them is above 0, its reasons gain a last line naming
    them, as 5.1's flush reason does. For example: "Understudy's tail was paused 41 s at its memory
    share and 12 s by its fetch cap (source.quotaPercent)".
  - A pause-overflow backlog reads as Understudy's limit, never as the cluster's, unless the
    cluster also showed a failure sign.
  - Cost if wrong: an operator reads "fell behind" first and has to read on to see it was
    Understudy's own tail.
