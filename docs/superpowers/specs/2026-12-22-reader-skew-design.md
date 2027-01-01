# M4 slice 4.6: reader skew (design)

Status: settled for the builder, 2026-12-22 (builder check answered: see "Settled after the
builder check", S1 to S9). Branch `reader-skew` off `main` (`f4894de`, PR #12
merged). Roadmap row M4 4.6 (Jeremy, 2026-12-15), settled: "The own group times its records
too, so each step reports the group's E2E beside the observer's: the observer is one client
with one fetch per broker in flight, and a group with N members has N, so its records can
arrive sooner. Reported, never judged. The replay matcher must hold each (topic, partition,
offset) pair until both readers have read it (`joiner.go:139` deletes it on the first read).
Depends on 4.3 (the group), the Joiner. Known answer: With `members: 1` the group fetches
exactly as the observer does, so the two E2E distributions agree within run-to-run noise.
Whether more members lower the group's E2E is to be measured, not assumed." Jeremy,
2026-12-21: reader skew is in, right after broker-loss.

**Limited since by D10 of the spec on record sizes** (`2026-12-29-record-sizes-design.md`): a
replay's observer now asks for up to 8 x `target.producer.batchBytes` of a partition in a fetch,
and the group still for 1 MiB. What this doc says of `members: 1` agreeing with the observer
holds for a `batchBytes` of up to 131,072 (the default), where both ask for 1 MiB.

Calls in this doc are marked **Ruling** (the controller's, R1 to R6 in the brief) or
**Designer's call**, each with its cost if wrong. One ruling (R4) is refined, with the
evidence, where following it to the letter would leave memory unbounded inside a step.

## Why

Keep-up's E2E is the observer's: one direct consumer, so one fetch in flight per broker
(franz-go keeps one buffered fetch per broker and issues the next only once it is taken,
kgo `source.go:26-30`). An application's consumer group with N members has N fetches in
flight per broker, each for its share of the partitions. A change board sizing a 12-member
application wants to know whether the single observer overstates what that application would
see. Today the question can't be answered: the joiner deletes a pair on the observer's read
(`internal/replay/joiner.go:138-141`), so the group's reads have nothing to match, and the
group only counts what it polled (`internal/replay/group.go:337`, `:268`).

`members: 1` is also the calibration. With a `batchBytes` of up to 131,072 a one-member group
fetches with the observer's shape, so if the two disagree, the measurement is broken, not the
cluster. With a larger one the observer takes more at a time (the first asymmetry below), and
the two can differ behind a burst of large records though nothing is broken.

## Goals

1. In mirror mode with the group on, every keep-up step reports the group's E2E distribution
   (n, p50, p90, p95, p99, p99.9, max) beside the observer's, from the same sends and on the
   same clock, and how many of the step's acked records the group didn't read in time.
2. Reported, never judged: no verdict, status or exit code depends on it.
3. No-loss, keep-up's verdicts, the observer's E2E and every existing output column are
   unchanged.
4. Memory stays bounded whatever the group does: stalls, rebalances, quotas.
5. With `members: 1` and a `batchBytes` of up to 131,072 the two distributions agree within a
   measured tolerance, and a group whose read times are skewed fails it.
6. Whether more members lower the group's E2E is left to the measurement this makes possible.

## Non-goals

- Timing the group in catch-up (its read time minus send time is backlog age there), in
  broker-loss (designer's call below) or during no-loss's drain.
- Per-member distributions: one distribution for the group.
- A threshold, verdict line or config field for the group's E2E.
- Changing the group's client settings to match the observer's (see the asymmetries).
- New summary.csv or timeseries.csv columns.
- Observe mode, which has no group.

## Anti-goals (a failure even if it works)

- The observer's E2E, a keep-up verdict, no-loss's counts or the regression gate move because
  the group is timed.
- A group read makes a record "read" for no-loss.
- A group distribution that looks better than it was: only the records it read in time,
  without the count it missed.
- A difference between the readers that comes from where each read time is taken rather than
  from how each fetched.
- Memory that grows with a stalled group for the length of a step.
- Catch-up's backlog age reported as E2E.

## Constraints

- Project rules, as in the earlier slices: test first; every mutation row KILLED
  (timing-sensitive rows 3 or more times); `make check`, then `make it-aio` with the quota check
  before and after, then the leak check; the keep-up regression gate; `docker events --since
  10m` before measuring; README Status and HANDOFF.md updated; one PR for the slice.
- franz-go v1.22.3, kadm v1.20.0. `run.json` schema goes from 8 (`internal/run/result.go:30`)
  to 9.
- The 30 mutation rows on `joiner.go` (`testdata/mutations/noloss.tsv`, `replay.tsv`) find
  their `old` text exactly once (`scripts/mutate.sh`). The observer's lines stay as they are,
  and the group's code must not repeat any of those texts (for example `if d < 0 {` and
  `j.ledger.Matched++`), or those rows stop running.
- `steps.csv` consumers: the regression gate's `ladder_cmp.py` reads columns by name
  (`csv.DictReader`: `multiple`, `status`, `reader_connections`, `ack_*` and `e2e_*` p50 to
  p99), so appended columns with new names don't reach it. `TestStepsCSVLagColumns`
  (`internal/report/report_test.go:1007-1029`) pins the last three columns counting from the
  end; it changes to pin them by position from the start.

### What the code does today (research)

- **Joiner.** `Acked` (`joiner.go:101-128`) matches a waiting read or stores the send in
  `sent`; `Read` (`:131-144`) advances `readTo`, matches a waiting send and deletes it
  (`:138-141`), or stores the read in `read`. `match` (`:147-155`) counts `Matched` and records
  `readAt − sentAt`, or `impossible` when negative. `Sweep` (`:169-193`) evicts reads older
  than `maxAge` as foreign and sends as lost (the observer read past them) or unread (older
  than `maxAge`); `Expire` (`:214-226`) counts sends below the log start; `Pending`, `Totals`,
  `Impossible`, `ReadTo`, `AckedTo` and `Ledger` read the state. Callers: the session wires
  observer → `Read` → `match` → `obs.RecordE2E` (`internal/run/session.go:82-83`); `Pending`
  and `Totals` at close (`:160-169`); no-loss drains on `ReadTo`/`AckedTo`, then `Expire`,
  `Sweep(now, 0)` and `Ledger` (`internal/run/noloss.go:108-119`); `stepSweep` sweeps with a
  1-minute `maxAge` at each step's end, and only with no-loss off
  (`internal/run/replaymode.go:277-281`).
- **E2E per step.** The observer buckets every matched E2E by its read second in an HDR
  histogram, packed 10 s later (`internal/consume/observer.go:67-72`, `:116-132`;
  `internal/hdr/hdr.go:22`); a step's distribution merges the whole seconds of its window
  (`replaymode.go:369-370`, `consume.Summarize` at `observer.go:191-212`,
  `fullSeconds` at `internal/run/analyze.go:57-63`).
- **The group.** `join` (`group.go:200-231`) builds every member, for `StartGroup` (`:150-194`)
  and `Rejoin` (`:256-265`) alike, with `kgo.WithHooks(throttleHook{g.st})` as its only hook
  (`:221`). Each member's loop (`:334-347`) polls with a 250 ms timeout (`:27`), adds
  `NumRecords` to the read counter (`:337`), serves a reset between polls and allows
  rebalances. The records (topic, partition, offset) are reachable in the poll's result and in
  a fetch hook. Members split the partitions with kgo's default cooperative-sticky balancer
  (kgo `config.go:715-717`): two members on a 6-partition topic hold 3 each, each with its own
  fetch per broker. Catch-up stops the members and rejoins new ones built by the same `join`
  (`internal/run/catchup.go:373`, `:398`).
- **Where steps are assembled and written.** `keepUp` (`replaymode.go:286-329`): reset the
  group (`:298`), run the step (`:304`), wait for the window's last acks and reads
  (`:306-310`: the scrape timeout, 4 s, plus 200 ms), `stepSweep` (`:315`), `analyzeStep`
  (`:316`, body `:346-384`), `judge` (`:317`), the progress line (`:319-320`). The `Step`
  struct is `internal/run/keepup.go:31-55`. `steps.csv` is `internal/report/report.go:352-395`;
  the report's keep-up table is `internal/report/markdown.go:245-295`.
- **Lab configs that run a group.** `target.consumers.members` defaults to 1
  (`internal/config/config.go:364`). Only `lab/m2-keepup-nogroup.yaml` sets 0; every other
  mirror config (`lab/m2-keepup.yaml`, `m3-sasl.yaml`, `m4-catchup.yaml`, `m4-brokerloss.yaml`,
  `m4-partitions.yaml`) runs a one-member group. So do the live mirror tests, by default
  (`TestLiveKeepUpBracketsABrokerQuota`) or explicitly (`lagMirrorWith`,
  `internal/run/lag_integration_test.go:246-247`), except the group-off one
  (`TestLiveGroupOffSamplesObservedGroupsReadOnly`, members 0). So the regression gate's ladder
  (`lab/m2-keepup.yaml`) gains the new columns and does the new work: the gate must run.

### The clock and where each read time is taken

- Both readers' E2E are `readAt − sentAt` on Go's monotonic clock in one process: `sentAt` is
  taken just before `Produce` (`internal/replay/producer.go:142`), so mirror mode stays
  single-clock (`internal/run/engine.go:335`) for both.
- The observer takes `readAt` in `OnFetchRecordBuffered`, its first statement
  (`observer.go:85-86`). kgo calls that hook when a fetch response has been decoded and
  buffered, before any poll (kgo `source.go:1205-1213`, `hooks.go:368-382`), so the time
  leaves out the poll loop (`observer.go:83-84`).
- Asymmetries between the two clients. Only the first matters while records flow, and only with
  a `batchBytes` over 131,072:
  - `FetchMaxPartitionBytes` (since D10 of the spec on record sizes): the observer asks for 8 x
    `batchBytes` of a partition in a fetch, at least 1 MiB and at most 50 MiB, and the group
    keeps kgo's default of 1 MiB (kgo `config.go:702`). So behind a burst of large records the
    group needs more round trips. In simulations of 30 documents of 1 MB at once beside small
    records, with a `batchBytes` of 1,100,000, the p99 of the observer and of the group was 6 and
    20 ms at a round trip of 1 ms, 42 and 202 ms at 10 ms, and 292 and 1,042 ms at 50 ms. With
    1 MiB for both, the two were equal in each.
  - `FetchMaxWait`: the observer sets 500 ms (`observer.go:263`), the group keeps kgo's
    5 s default (kgo `config.go:234-238`). Both use `FetchMinBytes` 1 (`observer.go:262`; kgo
    default `config.go:700`), so a broker answers as soon as a record lands, and the wait only
    bounds an idle fetch.
  - Isolation: both read uncommitted (`observer.go:264`; kgo default `config.go:705`,
    `:1800-1802`).
  - Poll loops: the observer blocks in `PollFetches` (`observer.go:272-282`); the group polls
    with a 250 ms timeout and serves resets in between. Each takes the buffered fetch at once,
    so the next fetch isn't held back. A slow loop would show (K5sleep5, below).
  - The group's coordinator: members heartbeat (kgo default session timeout 45 s,
    `config.go:720-722`) and can rebalance; the observer joins no group. A rebalance pauses the
    group's fetching; keep-up already counts rebalances per step (`steps[].consumer.rebalances`).
- Measured, below: with one member, the group's mean percentiles sit within 0.09 ms of the
  observer's either way, and at most 0.24 ms off in a 20 s window.

### Cost on the hot path

- The observer's `Read` is unchanged. `Acked` gains one lock and one map write per ack while a
  step is timed; the group's hook one lock, one map lookup and delete, and one histogram record
  per record. At the lab's 5× (3,836 to 3,920 acks/s, `results/*m2-keepup*/steps.csv`) that is
  well under 0.01 of a core.
- Map size, measured with Go 1.26 on this Mac (`/Volumes/Sidecar/understudy-sdd/s46/memprobe`):
  84 to 134 B a pair (`map[recordKey]time.Time`, one shared topic string; 134 B at 1 M and 4 M
  entries). Held for the group:
  - steady state at the lab's 5×: rate × E2E ≈ 3,900/s × 7 ms ≈ 30 pairs;
  - a group stalled for a whole `lab/m2-keepup.yaml` step at 5× (60 s + 300 s): 1.4 M pairs,
    about 190 MB;
  - the default step (3 + 20 min, `config.go:375-376`) at that rate: 5.4 M, about 720 MB;
  - a 60-minute catch-up backlog at the lab's 1× (767/s): 2.8 M, about 370 MB. R1 keeps
    catch-up untimed, so none of it is held.

### Measured: two readers of one stream (2026-12-22)

A throwaway probe (`/Volumes/Sidecar/understudy-sdd/s46/probe/main.go`) ran an observer and a
one-member group with Understudy's client settings (the observer's at `observer.go:257-266`;
the group's at `group.go:205-222`, with its 250 ms poll loop; the producer's at
`producer.go:51-69` with the defaults: acks all, idempotent, zstd, linger 5 ms, batch 131,072
bytes) and timed both in `OnFetchRecordBuffered` against each ack's send time, as approach A
below does. Each run: a fresh topic and group (deleted after; no quota set or left), 10 s of
warmup, then per-second HDR histograms merged into 20 s windows (the live tests' step length)
and the whole span. Ladder shape: 6 B keys, 33 B random values, 6 partitions, like the lab's
Datagen. Every run matched every acked record on both readers, none negative.

Same-code runs, members 1. "Host" runs used `localhost:9092`, through Docker Desktop's port
forward, as `make it-aio` does. "Container" runs ran in a container on the lab network (`broker:29092`), as
`scripts/observe.sh` runs lab ladders. A, B, K and M runs are the ladder's records from the
host; C runs, the ladder's records from a container; L runs, the live tests' records (1,000 B
random values, compression none, 3 partitions) from the host:

| Run | Rate | Windows | Largest \|group − observer\| in a 20 s window, p50 / p90 / p95 / p99 (ms) | Mean group − observer over the run (ms) |
|---|---|---|---|---|
| A1 | 770/s (the lab's 1×) | 10 | 0.080 / 0.112 / 0.148 / 0.184 | +0.048 / +0.052 / +0.068 / +0.088 |
| B1 | 770/s | 10 | 0.140 / 0.164 / 0.184 / 0.236 | +0.016 / +0.020 / +0.020 / +0.016 |
| A5 | 3,900/s (5×) | 10 | 0.050 / 0.040 / 0.044 / 0.084 | +0.026 / +0.016 / +0.028 / +0.044 |
| B5 | 3,900/s | 10 | 0.064 / 0.060 / 0.092 / 0.168 | −0.040 / −0.032 / −0.048 / −0.076 |
| L1a | 200/s × 1 KB, host | 5 | 0.048 / 0.096 / 0.084 / 0.068 | −0.040 / −0.072 / −0.068 / −0.052 |
| L1b | 200/s × 1 KB, host | 5 | 0.060 / 0.084 / 0.100 / 0.080 | −0.048 / −0.064 / −0.064 / −0.056 |
| L2a | 400/s × 1 KB, host | 5 | 0.012 / 0.016 / 0.028 / 0.032 | −0.002 / +0.004 / +0.004 / +0.000 |
| C1 | 770/s, container | 10 | 0.014 / 0.012 / 0.012 / 0.032 | +0.004 / +0.000 / +0.000 / +0.000 |
| C5 | 3,900/s, container | 10 | 0.040 / 0.028 / 0.032 / 0.048 | +0.022 / +0.020 / +0.020 / +0.024 |

Inside the lab network the two readers agree to 0.05 ms; through the host's port forward, to
0.24 ms. The live test runs from the host, so its tolerance has to cover the host's figure.

In the ladder's records the observer read p50 3.4 to 4.0 ms and p99 6.6 to 6.9 ms; in the live
tests' records at 200/s, p50 5.7 ms (the 5 ms linger, with batches that rarely fill). In every
same-code window the group's n was within 0.01% of the observer's. The sign of the mean
difference changes from run to run, so there is no systematic skew between the two clients.

Deliberately skewed groups, same rate and shape:

| Run | Skew | Windows | Smallest \|group − observer\| in a 20 s window, p50 / p90 / p95 / p99 (ms) |
|---|---|---|---|
| K5delay1 | 1 ms added to every group read time | 5 | 0.968 / 0.968 / 0.948 / 0.924 |
| L1delay1 | 1 ms added, 200/s × 1 KB, host | 5 | 0.952 / 0.924 / 0.912 / 0.888 |
| C5delay1 | 1 ms added, 3,900/s, container | 5 | 0.994 / 1.008 / 1.000 / 0.972 |
| K5sleep5 | the group's loop sleeps 5 ms after each poll | 5 | 0.330 / 0.388 / 0.696 / 2.700 (largest p99 3.664) |

K5sleep5 is the fact at `source.go:26-30` in action: the next fetch waits until the buffered
one is taken, so anything slow in a poll loop shows in that reader's E2E even though the read
time is taken in the hook.

Two members (M5two, 3,900/s, 5 windows) sat inside the one-member band (largest 0.064 ms,
mean −0.056 to +0.028 ms). One run on a one-broker lab whose E2E is the producer's 5 ms linger
and acks: a hint, not the measurement the row asks for.

Run-to-run noise of the observer itself:

- the probe, A against B back to back, over the whole 200 s: p50 / p90 / p95 / p99 differ by
  0.018 / 0.032 / 0.036 / 0.032 ms at 1× and 0.062 / 0.040 / 0.056 / 0.072 ms at 5×;
- the lab ladder (`lab/m2-keepup.yaml`, in a container, 300 s windows), four back-to-back
  pairs of one build in `results/`: 2026-12-17 04:15Z, 04:39Z and 05:04Z (members 0, 1, 0;
  HANDOFF.md:61 found group on and off alike), and 2026-12-19 08:42Z and 09:38Z. The
  largest difference per step is 0.188 / 0.108 / 0.124 / 0.484 ms. Both of the p99 figures
  over 0.3 ms (0.444 and 0.484) involve the 04:15Z run, which another project's
  Testcontainers suite interfered with (HANDOFF.md:61). Without that run, the largest p99
  difference is 0.172 ms;
- the 15 complete 1/2/3/5× ladders in `results/` since 2026-12-04 (the code changing between
  them), leaving out three with E2E p99 of 8.9 to 12.8 ms in some steps, outliers against
  every other run (2026-12-07 01:05Z, whose slow 1× HANDOFF.md:377 notes and didn't chase;
  03:22Z; 04:21Z): the spread across runs, per step, is 0.23 to 0.46 ms at p50, 0.13 to 0.21
  at p90, 0.11 to 0.27 at p95 and 0.20 to 0.62 at p99.

## Approaches considered

**How the group's records are matched**

| | How | Trade-off |
|---|---|---|
| **A. A second join for the group, inside the Joiner (designer's call)** | While a step is timed, `Acked` also holds the pair for the group, in the group's own maps under its own lock; the group's fetch hook matches against them. The observer's maps, lines and rules stay as they are. | One more entry per in-flight record (about 30 at the lab's 5×). R3 holds by construction: the group's state never touches `sent`, `read`, `readTo`, `ackedTo` or the ledger, and clearing it at a step's end can't change what no-loss counts. |
| B. One entry per pair, deleted when both have read it (the row's wording) | `sent`'s value becomes the send time plus who has read it; `Read` stops deleting at `:139` | Half the entries, but `Read`, `Sweep`'s lost and unread rules and `Expire` all learn to skip a flag, so the observer's path and no-loss's counting change, and the 30 joiner rows need re-proving. A pair the group never reads would also sit in the observer's map. |
| C. The group times itself from a send time carried in the record | Stamp the send time in a header or CreateTime; the group subtracts it | No matching state, but Understudy never changes key, value or headers (`producer.go:132-134`), `target.timestamps: source` keeps the source's CreateTime (`:138-140`), and CreateTime has 1 ms resolution against the joiner's 1 µs. The two readers' E2E would come from different sources. |

A meets the row: the row's point is that the send time is gone after the observer's read, so
the group can't be timed. A holds a copy of it until the group reads it.

**How the pairs held for the group are bounded (R4)**

| | How | Trade-off |
|---|---|---|
| i. At the step's end only (R4 to the letter: today's `stepSweep`) | Evict what is left when the step ends | Nothing bounds it inside a step: 1.4 M pairs (190 MB) for a group stalled through a lab 5× step, 5.4 M (720 MB) with the default step. |
| **ii. At the step's end, plus a count cap (designer's call)** | As i, and while 1,000,000 pairs are held, new acks aren't held for the group | A hard bound, 1 M × 134 B ≈ 134 MB, whatever the rate or step length. O(1) per record; nothing scans the maps during a window. |
| iii. A `maxAge` sweep during the step | Sweep every scrape tick | Bounded by rate × `maxAge`, which grows with the rate: no fixed bound. The sweep scans under the group's lock, which `Acked` takes on franz-go's promise path; promises run one at a time (`joiner.go:104-105`), so a long scan delays every ack behind it and inflates the ack time keep-up judges (`keepup.go:172`). |

## Design

### The matcher (approach A)

The `Joiner` gains the group's side, under a lock of its own (not `mu`):

- **timed**: whether the group is being timed. Off at start, and always off with members 0.
- **held** (acked while timed, not yet read by the group) and **early** (read by the group
  while timed, not yet acked): maps of `recordKey` to a time, as `sent` and `read` are.
- **ackedTo** for the group: per partition, one past the highest offset acked while timed.
- **refused**: acks not held because of the cap; **impossible** for the group.
- A recorder for the group's E2E, set when the session has a group.

Rules (names are the builder's):

- **Acked**: before the observer's part, which stays as it is: when timed, advance the group's
  `ackedTo`; if the group already read the record (in **early**), match it and delete it;
  otherwise hold the send, unless 1,000,000 pairs are held in **held** and **early** together,
  in which case count it **refused**.
- **The group's read** (topic, partition, offset, read time): when not timed, return before
  taking any lock. When timed: a held send matches (delete it; `readAt − sentAt` goes to the
  group's recorder, a negative one to the group's **impossible**). Otherwise, an offset below
  the group's `ackedTo` for that partition is dropped: its ack came before timing began, was
  refused, or wasn't Understudy's, or it is a re-read after a rebalance, so no ack will come
  for it (acks arrive in offset order per partition, `joiner.go:104-105`). Otherwise hold the read
  in **early**, unless the cap is reached.
- **Start timing**: maps empty; the group's `ackedTo` starts as a copy of the observer's
  `ackedTo` (`joiner.go:112-114`), which between steps is one past everything Understudy has
  had acked; then `timed` on. So a group still reading an earlier step's records (its reset
  failed, `replaymode.go:339`) drops them at once instead of holding them. (Designer's call.
  *Cost if wrong:* starting from empty instead, such a group's old reads would sit in
  **early** until the cap; the step is inconclusive then anyway, but the heap isn't spared.)
- **Stop timing**: `timed` off; return **missed** = held sends left + **refused**; clear both
  maps, `ackedTo` and the counts.

The observer's `Read`, `match`, `Sweep`, `Expire`, `Pending`, `Totals`, `Impossible`, `ReadTo`,
`AckedTo` and `Ledger` are untouched (R3, and the 30 rows).

- **Designer's call: separate lock.** The group's hook and the observer's hook never wait for
  each other; only `Acked` takes both, one after the other, never nested. *Cost if wrong:* with
  one lock, a group with many members would make the observer's reads wait on theirs, the one
  way this slice could move the observer's E2E.
- **Designer's call: the cap is 1,000,000 pairs**, about 134 MB at the measured 134 B a pair:
  256 s of the lab's 5× traffic. *Cost if wrong:* too low, and at a high rate a group a few
  seconds behind (a rebalance) gets records counted missed instead of timed; too high, and a
  stalled group costs up to that much heap until the step ends. The step's progress line and
  the report give the count, so a capped step is visible.
- **Designer's call: drop a read below the group's `ackedTo`.** Without it, reads whose acks
  were refused at the cap would fill **early** up to the cap, after which nothing more is held
  and the rest of the step goes untimed. *Cost if wrong:* if acks ever arrived out of offset
  order within a partition, a read could be dropped whose ack was still coming, and that
  record would count missed. No-loss's out-of-order check rests on the same order
  (`joiner.go:104-111`), so both would be wrong together.

### Where the group's read time is taken (designer's call)

`join` (`group.go:205-222`) adds a second hook to every member: `OnFetchRecordBuffered`, whose
first statement takes `time.Now()`, as the observer's does (`observer.go:86`), and which then
hands topic, partition, offset and that time to the joiner. `StartGroup`'s members and
`Rejoin`'s both get it, from the one place they are built. With timing off the hook returns
after one atomic load: no lock, no map, so catch-up's drain reads as fast as today.

*Cost if wrong:* timing at the poll's return (`group.go:337`) would add the wait between
buffering and polling to every group read and not to the observer's: a skew from the
measurement, which a one-member group would show as a false disagreement.

### The group's per-step distribution (designer's call)

The session keeps a second `consume.Observer` (`consume.NewObserver()`), used only as the
group's E2E store: the joiner's group recorder is its `RecordE2E`, and a step's distribution is
`consume.Summarize(store.Seconds(), a, z)` over the same whole seconds as the observer's
(`replaymode.go:369-370`). So the group's histograms are kept, packed and merged by exactly the
observer's code. *Cost if wrong:* none in behaviour; a dedicated type would copy the packing
and merging. Its record counts stay 0; only its E2E is read.

### When the group is timed (Ruling R1, with a designer's call)

Only during keep-up steps. In `keepUp`'s loop: start timing after `resetGroup` (`:298`) and
before the step (`:304`), when the session has a group; stop it after the wait for the
window's last acks and reads (`:306-310`) and before `analyzeStep`, keeping the step's
**missed**. A signal that breaks the loop (`:311-313`) stops timing too. Nothing is in flight
between steps (the wait drained the last step's acks), so a step starts with empty maps.

The step's distribution is its window only, like the observer's; pairs acked in the warmup
are matched (the group is timed from the step's start) but fall outside the window's seconds.

- **Catch-up** (R1): never timed. Its read time minus send time is backlog age, by design.
- **Designer's call: broker-loss is not timed either.** Its per-second p99 judges the event on
  the observer's reads (`internal/run/brokerloss.go:454`, `eventLatency`), and the roadmap
  row scopes the group's E2E to steps. A second per-second series for the same event, never
  judged, invites reading a verdict into it, and the group adds a cause the observer can't
  have: its members heartbeat to a coordinator that may be the restarted broker, and a member
  that misses its session timeout (45 s) is removed and the group rebalances. A gap between
  the two readers in the event would mix fetch skew with group recovery, which members-1
  agreement on steps doesn't calibrate. *Cost if wrong:* the operator can't see whether an
  N-member application sees the event's spike as the observer did. Adding it later is
  additive: time the group around broker-loss's step and add the group's peak p99 to
  `broker_loss`, with a schema bump.
- No-loss's drain: never timed.

*Cost if wrong (R1):* a group that falls behind in a step only shows its E2E for what it read
before the step ended; the rest is missed (below). That is the honest limit of a step.

### What "group missed" means (Ruling R4, refined)

A pair acked while a step was timed and not matched by the step's end counts as **missed** for
that step: the group hadn't read it by the end of the wait after the window (4.2 s), or it
wasn't held because 1,000,000 pairs already were. It is reported only. A healthy group misses
0 (its E2E is milliseconds; the wait is seconds).

**R4 refined, with evidence.** R4 asks that pairs held for the group be bounded "the same way
unmatched pairs are today (Sweep maxAge / Expire)". Today's sweep runs once per step, at its
end, and only with no-loss off (`replaymode.go:277-281`); with no-loss on, the default and
every lab ladder, nothing is swept until no-loss runs. The same mechanism alone leaves a
stalled group's pairs growing for the whole step: 1.4 M pairs (about 190 MB) through a lab 5×
step, 5.4 M (720 MB) with the default 23-minute step at that rate. So the group's pairs are
evicted at every step's end, with or without no-loss (stricter than today's sweep), and capped
inside the step (approach ii). A `maxAge` sweep inside the step was rejected (approach iii).

`members: 0`: no group, `timed` is never on, and the joiner does exactly what it does today:
the pair is deleted on the observer's read (R4).

### No-loss keeps its contract (Ruling R3)

The group's reads never touch `readTo`, `read`, `sent` or the ledger, so a record the observer
never read stays unread or lost for no-loss whatever the group read. No-loss's inputs
(`noloss.go:108-119`) are unchanged.

### Reported, never judged (Ruling R2)

`judge` (`keepup.go:118-243`), `verdictLine` (`:322-364`), `stepVerdict`, catch-up, broker-loss
and the exit code don't read the group's E2E. The observer's 99%-matched check
(`keepup.go:132-134`) stays the observer's. The keep-up verdict line is unchanged.

### Outputs (Ruling R5, with designer's calls)

- **run.json** (schema 9): each step gains `group_e2e`:
  `{"members": 1, "e2e": {ok, n, min_ms, p50_ms, p90_ms, p95_ms, p99_ms, p999_ms, max_ms},
  "missed": 0, "why": ""}`. The `e2e` object is `hdr.Latency`, the observer's shape. With the
  group off: `members` 0, `e2e.ok` false, `why` "Understudy's consumer group is off
  (target.consumers.members: 0)". Timed but nothing read in the window: `e2e.ok` false, `why`
  "the group read none of the window's records", with `missed` as counted. The schema comment
  line: "9: steps[].group_e2e (mirror mode: Understudy's own group's E2E in each keep-up step's
  window, beside the observer's, with the acked records it missed; reported, never judged)."
- **steps.csv**: eight columns appended after `consumer_throttled_ms`: `group_e2e_n`,
  `group_e2e_p50_ms`, `group_e2e_p90_ms`, `group_e2e_p95_ms`, `group_e2e_p99_ms`,
  `group_e2e_p999_ms`, `group_e2e_max_ms` (from `distributionHead("group_e2e")`, so the
  observer's six percentiles), and `group_missed`. Cells are empty, never 0, when there is no
  distribution (`report.go:64-70`'s rule); `group_e2e_n` and `group_missed` are empty with the
  group off. Every existing column keeps its name and position.
  - **Designer's call: p99.9 and max too.** R5 names p50 to p99 and n; the observer's columns
    come from one list (`report.go:83-93`), and the same list keeps the two comparable.
    *Cost if wrong:* two more columns.
  - **Designer's call: the reason lives in run.json and the report, not the CSV.** No existing
    `steps.csv` column carries a reason; an empty cell is the CSV's n/a. *Cost if wrong:* a CSV
    reader can't tell "off" from "read nothing" without `group_e2e_n` (empty when off, 0 when
    on).
- **report.md**: the keep-up table gains a "Group E2E p50 / p90 / p99 / max" column right after
  "E2E p50 / p90 / p99 / max", formatted by `dist` (`markdown.go:558-563`), "n/a (group off)"
  or "n/a (read none of the window)", and "; N missed" when N > 0. One note after the table:
  the group's members time their reads the way the observer does, from the same sends; with one
  member it fetches as the observer does, or, where `run.json` records a limit over 1 MiB for the
  observer, how much each asks for in a fetch and that the two can differ; reported, never judged.
  The consumer-group header line (`markdown.go:63-73`) is unchanged.
- **Terminal** (designer's call): the step's progress line (`replaymode.go:319-320`) gains
  ", group E2E p99 X ms" after the observer's, and "(N missed)" when N > 0; "n/a" with the
  group off. *Cost if wrong:* a longer line; no test pins it today.
- **summary.csv, timeseries.csv**: unchanged (designer's call: both are run-level or
  per-second, and R5 names neither). *Cost if wrong:* a dashboard on summary.csv doesn't see
  the group's E2E; it reads steps.csv.

### Config, preflight, README

No config field and no preflight check. README: the own-group bullet (`README.md:173-175`)
gains that each keep-up step reports the group's E2E beside the observer's (`run.json`
`steps[].group_e2e`, `steps.csv` `group_e2e_*` and `group_missed`, the report's Group E2E
column), timed the same way and never judged, with the lab's members-1 result; the `steps.csv`
row of the outputs table (`README.md:119`) names the new columns.

## How we'll know it works

- **Unit** (test first, each seen failing for the right reason):
  - joiner, group timed: ack then group read, and group read then ack, each record the group's
    E2E once; the observer's E2E, `Ledger`, `ReadTo`, `Pending` and no-loss's counts are the
    same as with no group (R3);
  - joiner, a group read of a record the observer never read: after `Sweep(now, 0)` the record
    is unread (or lost, if the observer read past it), exactly as without the group (R3);
  - joiner, group not timed (members 0, and between steps): acks and group reads hold nothing,
    and the observer's pair is deleted on its read, as today (R4);
  - the cap (R4): with the cap set low in the test, acks past it are refused, held stays at the
    cap, stop returns held + refused as missed and leaves nothing held; reads of refused
    offsets are dropped, not held, so timing resumes once the group catches up;
  - a read below the group's `ackedTo` is dropped; a read above it waits for its ack;
  - stop then start: nothing carries into the next step;
  - the hook takes the time before anything else, and does nothing when not timed;
  - `analyzeStep`: the group's distribution over the window's seconds only, `why` for off and
    for nothing read, `missed` copied;
  - `judge` and `verdictLine` give the same status, reasons and line for a step whatever its
    `group_e2e` holds (R2);
  - `steps.csv`: the old columns at their old positions (by index from the start), the eight new
    ones at the end, empty cells for off and n/a; `report.md`'s column and cells; the schema
    version 9.
- **Mutation rows** (a new `testdata/mutations/readerskew.tsv`), all KILLED: the group's match
  (wrong reader, or the observer's map), the timed check (always on, always off), the cap
  (`<` to `<=`, removed), the `ackedTo` drop, stop's missed count and clearing, timing started
  in catch-up or broker-loss, the window's seconds, the hook's clock (below), each output cell.
  And the existing 30 joiner rows in `noloss.tsv` and `replay.tsv`, re-run unchanged.
- **The tolerance (Ruling R6; the number is a designer's call from the measurements above).**
  With `members: 1`, per step: the group's p50, p90, p95 and p99 each within **0.5 ms** of the
  observer's; the group's n within 1% of the observer's; 0 missed.
  - *Run-to-run noise:* back-to-back lab ladders of one build differ per step by up to
    0.188 ms at p50, and at p99 by 0.172 ms clean or 0.484 ms with interference. The 15 clean
    ladders spread 0.20 to 0.62 ms at p99. 0.5 ms is the size of that noise, as the row asks
    ("agree within run-to-run noise").
  - *Same-code runs meet it:* the largest same-code difference in any 20 s window was
    0.236 ms (75 windows, nine runs, every shape and place above), under half the tolerance;
    0.10 ms in the live tests' shape.
  - *A skewed reader fails it:* 1 ms added to the group's read times put every window, at
    every percentile, at least 0.888 ms off (15 windows, three runs); a 5 ms stall in the
    group's poll loop put every window's p99 at least 2.7 ms off. A poll-loop stall is the
    weaker known-bad: one window's p50 moved only 0.33 ms, so the gated one is the fixed delay.
  - *What it can't see:* with same-code differences up to 0.236 ms, a systematic skew under
    about 0.26 ms always passes and one over about 0.74 ms always fails; in between it depends
    on the run. The tolerance is the lab's, in milliseconds: it gates a test, never a run (R2).
  - *Cost if wrong:* too tight, and the live test flakes on a noisy lab; too loose, and a skew
    in how the group is timed hides inside it. The builder runs the live test 3 times; a
    same-code failure widens it only with that run's numbers written down.
- **Live known answer** (`make it-aio`), a new test, `TestLive…` (name the builder's), in
  `lagMirrorWith`'s pattern (`internal/run/lag_integration_test.go`): `members: 1`, multiples
  `[1, 2]`, no refine, no-loss off, `Options.Timing` 5 s warmup and 20 s steps, the live tests'
  seed (200 records/s of 1,000 B, 3 partitions, compression none: L1a and L1b above are that
  shape). Each step must meet the tolerance. Logged per step: both distributions and the
  differences, so a near miss shows. (Designer's call: two steps for two rates, no-loss off so
  no drain, 20 s windows because the probe's 20 s windows at 200/s, n ≈ 4,000, stayed within
  0.10 ms. *Cost if wrong:* about 1 minute of `make it-aio`; a shorter window is noisier.)
- **The known-bad it must fail:** a mutation row on the group's hook, `time.Now()` →
  `time.Now().Add(time.Millisecond)` (with enough context that `old` occurs once in its file),
  tagged `integration` and run with `-run` on that test:
  KILLED 3 times out of 3 (timing-sensitive). Measured, that skew puts every window about
  0.95 ms off, against the 0.5 ms tolerance.
- **The gross case, in an existing test:** `TestLiveConsumerQuotaFailsKeepUpOnLag`'s 1× step
  (the group held to 150 KB/s against 200 KB/s offered) also asserts the group's p50 more than
  0.5 ms above the observer's and a missed count above 0: a quota-held group disagrees, and
  says how much it didn't read.
- **Regression gate:** `TestLiveKeepUpBracketsABrokerQuota` (it runs a one-member group by
  default), and a `lab/m2-keepup.yaml` ladder compared with the reference set by
  `ladder_cmp.py`: statuses and reader connections equal, slower-cell count in the usual band.
  This slice adds work to every step of that ladder (the group's hook and matching, in the
  same process as the observer), so the gate is not a formality. The same ladder is the lab
  known answer: in each of its four steps the two distributions meet the tolerance (C1 and C5
  above are its shape, from a container on the lab network). Both go in the PR.
- **The row's open question (designer's call):** one more `lab/m2-keepup.yaml` ladder with
  `members: 6` (a scratch copy of the config: one partition a member), reported in the PR and
  README beside the one-member ladder, never gated. *Cost if wrong:* 25 minutes of lab time;
  without it the slice ships the means to measure and no measurement. On the lab's one broker,
  whose E2E is the producer's 5 ms linger and its acks, expect little (M5two); a multi-broker
  cluster is where it can show.

## Settled after the builder check (controller's calls, 2026-12-22)

These supersede the text above where they differ. Each is a **Ruling** with its cost if wrong.

- **S1. The lab known answer is a gate, read by a checker.** The `lab/m2-keepup.yaml` ladder
  that the regression A/B already runs for this branch (`members: 1`) is the lab known answer:
  no extra ladder. A scratch checker (not a tracked file; beside the A/B's `ladder_cmp.py`)
  reads its `steps.csv` and passes only when every step's group p50, p90, p95 and p99 are within
  0.5 ms of the observer's, `group_e2e_n` is within 1% of `e2e_n`, and `group_missed` is 0. It is
  proven first against a doctored copy (one cell 0.6 ms off, and one `group_missed` of 1: each
  must fail). On a miss: one rerun; still missing after it, a written diagnosis and the slice
  stops for Jeremy, as the regression A/B's rule says. *Cost if wrong:* a lab that is noisier
  than the probe's windows stops the slice for a question.
- **S2. The quota gross case is measured before it is asserted.** The builder first runs
  `TestLiveConsumerQuotaFailsKeepUpOnLag` with the new fields logged and no new assertion,
  3 times. Only a field that clears its bound in all 3 is asserted: the group's p50 more than
  0.5 ms above the observer's if it does, else p99, else `max`; and `group_missed` above 0 only
  if it is above 0 in all 3. If none does, no assertion is added, and the report says so. The
  +1 ms mutant stays the gate for skew. *Cost if wrong:* one more live run; never a flaky
  assertion in an existing gate.
- **S3. What `group_missed` counts.**
  - **Scope:** the step's whole timed span, from timing's start to its stop (warmup, window and
    the wait after it), not the window alone. The report's note and run.json's schema comment
    say "acked during the step and not fetched by the group by the step's end".
  - **Fetched, not processed:** the group's read time is taken when a fetch is buffered, so a
    group that fetched a record and stalled before polling it has not missed it. The note says
    "fetched".
  - **At the cap:** a group read refused at the cap is not remembered, so its ack, held later,
    counts as missed though the group fetched it. Accepted: it happens only when 1,000,000
    pairs are already held, which the count makes visible; the report adds "(cap reached)"
    when any ack or read was refused.
  *Cost if wrong:* a published meaning of `group_missed` changes later with a schema bump.
- **S4. Broker-loss is not timed** (the designer's call stands). A group per-second series
  around the event is a follow-up, not built here.
- **S5. The cap is 1,000,000 pairs** (the designer's call stands).
- **S6. The members-N measurement runs on the 3-broker lab, not the all-in-one.** One broker
  can't show what N fetch sessions add (the designer expects nothing there). On the 3-broker
  lab, a keep-up ladder seeded with `lab/seed-brokerloss.sh` (RF 3, 3 partitions,
  `lab/seed-brokerloss.sh:56`) runs twice back to back, `members: 1` then `members: 3` (one
  partition a member; more would sit idle), everything else equal, catch-up and broker-loss
  off. Both ladders' group and observer distributions go in the PR and the README's own-group
  bullet, never gated; the members-1 ladder also meets S1's checker as a second lab known
  answer. This replaces the members-6 `lab/m2-keepup.yaml` ladder above. *Cost if wrong:*
  about an hour of lab time and two lab switches.
- **S7. Report placement, the progress line and the extra columns** (p99.9, max,
  `group_missed`): the designer's calls stand.
- **S8. The tolerance gates the live test and the lab ladder, never a run.** Reported, never
  judged (R2, Jeremy's) holds for every user's run.
- **S9. The observer's own unswept maps with no-loss on** (noticed, not in scope) go to the
  roadmap ledger as a follow-up.

## Left to the builder

- Type, field and function names; whether the cap is a constant the test lowers or a field.
- How `Acked` calls the group's side without changing the observer's lines.
- Where the hook type lives (`internal/replay`, beside `throttleHook`), and how it reaches the
  joiner: today the group starts before the joiner exists (`session.go:63-69` before `:83`),
  so either the joiner is made first, or the hook tolerates a nil joiner until it is set.
  Nothing is timed before the first keep-up step, but a record read in between (another
  writer's) must not panic.
- Duration and number formatting in the report and the progress line.
- The live test's seeding (`lagMirrorWith`'s pattern) and its exact rate, within the bounds in
  the known answer.

## Noticed, not in scope

- With no-loss on, nothing sweeps the observer's own `sent` and `read` maps until no-loss's
  drain (`replaymode.go:277-281`, `noloss.go:108-119`). So an observer that stalls holds
  every unmatched send for the rest of the run. That is the gap this slice's cap closes for the
  group, and it predates this slice. Not changed here, because R3 keeps the observer's side as
  it is. It may be worth its own row.
