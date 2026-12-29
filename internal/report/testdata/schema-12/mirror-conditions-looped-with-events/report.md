# Understudy run `r1`

**Status:** complete · **Window:** 40 s · **Isolation:**  · **E2E clock:** 

| | |
|---|---|
| Test | t (`lab/u.yaml`, test hash `0123456789ab`) |
| Cluster | g (cluster hash `fedcba987654`, tag `tag`) |
| Traffic | mirror, generator config sha256 `` |
| Window | 2026-11-29 21:00:00Z → 21:00:40Z (warmup 0 min) |
| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |

Reproduce: `understudy run -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.

## Verdict

```
✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.
```

## Keep-up

**✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.**

Replayed 2000 records from users (cluster g) into users.replay, in steps of 5 s warmup + 20 s window.
Each keep-up step ran under source.conditions, timed from its window's start: jitter up to 20 ms (seed 99), pause at 8s (3s), burst at 14s (4s into 1s). Catch-up and broker-loss replay without them.
The replay reader opened 5 broker connections on cluster g (one client per step; steps.csv has each step's count).

The source topics are on the target cluster, so reading them added outbound load equal to the replay rate (ADR-0004).

| Step | Multiple | Result | Landed / sent / scheduled | Sent B/s | Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) | Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1x | pass | 4000 / 4000 / 4000 | 200000 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 12.00 ms | n/a (group off) | 95.0% | 0.400 ms | 12.3 / 3.1 | 4.2 | n/a | n/a |  |
| 1 | 2x | **fail** | 5900 / 6000 / 8000 | 300000 | 900.0 / 1500.0 / 1800.0 / 2500.0 ms | 700.0 / 1200.0 / 1500.0 / 2400.0 ms | 300.00 / 600.00 / 900.00 / 1500.00 ms | n/a (group off) | 10.0% | 9.000 ms | n/a (no samples in the window) / n/a (fewer than two samples in the window) | n/a (acks=0: no produce response carries a throttle) | n/a | n/a | E2E p99 900.0 ms is over the 100 ms threshold; request handlers 10% idle on broker 1 (below 20%) |

**Conditions per step**

| Step | Multiple | Event | From | To | Records |
|---|---|---|---|---|---|
| 0 | 1x | pause 3s, then flush | 12:00:13.000Z | 12:00:16.000Z | 600 |
| 0 | 1x | burst 4s into 1s | 12:00:19.000Z | 12:00:20.000Z | 200 |
| 1 | 2x | pause 3s, then flush | 12:01:03.000Z | 12:01:06.000Z | 1200 |
| 1 | 2x | burst 4s into 1s | 12:01:09.500Z | 12:01:10.500Z | 400 |

Conditions shape keep-up's steps only, timed from the start of each step's window: catch-up and broker-loss replay without them. A pause holds the records due during it and sends them at its end, in each partition's order; a burst sends compress of the step's traffic within into and brings the rest forward. Jitter delays each record by up to jitterMs before either, and since a partition never sends a record before the one ahead of it, jitter wider than a partition's gap between records clumps them. Send delay is measured against the shaped schedule. Time to ack and E2E start when a record is handed to Understudy's producer, so a pause's hold is in neither; a flush that fills the producer's buffer (50,000 records or 32 MB) shows as send delay and in the kept schedule, and what waits in the buffer is in time to ack and E2E too. Steps are judged as usual. A record gets the same jitter in every looped step; with loop: false, each window's draws continue from its warmup's passes, so a record's jitter can differ between steps.

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Step | Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 (1x) | 1 | 5/5 | n/a () | n/a () | 95.0% | n/a () | 0.400 | n/a () | 0 | 0 | n/a () | n/a () |  |
| 1 (2x) | 1 | 4/5 | n/a () | n/a () | 10.0% | n/a () | 9.000 | n/a () | 0 | 0 | n/a () | n/a () |  |

## Nodes

| Step | Node | Scrapes ok | Machine | CPUs | Memory | CPU busy | Steal | iowait | Kernel | OS |
|---|---|---|---|---|---|---|---|---|---|---|

## Hardware

| Entity | Key | Value | Source |
|---|---|---|---|
| observer | goos/goarch | / | detected |
| observer | num_cpu | 0 | detected |
| observer | gomaxprocs | 0 | detected |
| observer | in_container | false | detected |
| cluster | environment_tag | tag | declared |
| cluster | placement.observer | isolated | declared |
| cluster | placement.generator | observer-host | declared |
| cluster | isolation | :  | assessed (ADR-0002) |
| broker:1 | jmx_endpoint | http://b1/metrics | declared |

## Tunings

Values set away from their defaults, with where each came from. The full list, defaults included, is in `tunings.csv`.

| Scope | Resource | Key | Value | Source |
|---|---|---|---|---|
| broker | 1 | min.insync.replicas | 2 | STATIC_BROKER_CONFIG |
| generator | gen.json | max.interval | 10 | archived generator config |
| client | g | security.protocol |  | declared |
| observer | consumer | check.crcs | true | understudy |
| observer | consumer | client.id | understudy-observer | understudy |
| observer | consumer | client.library | franz-go | understudy |
| observer | consumer | fetch.max.wait | 500ms | understudy |
| observer | consumer | fetch.min.bytes | 1 | understudy |
| observer | consumer | group.id | (none: direct partition consumption, nothing committed) | understudy |
| observer | consumer | isolation.level | read_uncommitted | understudy |
| observer | consumer | start.offset | end of log at assignment | understudy |
| producer | understudy-replay | acks | all (RequiredAcks) | understudy |
| producer | understudy-replay | buffer.memory | 33554432 (MaxBufferedBytes) | understudy |
| producer | understudy-replay | client.id | understudy-replay | understudy |
| producer | understudy-replay | linger.ms | 5 (ProducerLinger) | understudy |
| producer | understudy-replay | max.buffered.records | 50000 (MaxBufferedRecords) | understudy |
| producer | understudy-replay | retries | unlimited (RecordRetries and RecordDeliveryTimeout unset: franz-go's defaults) | understudy |
| replay-reader | understudy-replay-reader | client.id | understudy-replay-reader | understudy |
| replay-reader | understudy-replay-reader | read.ahead.bytes | 268435456 (the whole step) | understudy |

## Gaps

Failed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.

- 21:01:10Z step 1 http://b1/metrics: timeout

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
