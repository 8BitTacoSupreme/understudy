# Understudy run `r1`

**Status:** complete · **Window:** 40 s · **Isolation:**  · **E2E clock:** 

**Understudy's consumer group:** understudy-r1, 1 member, commits every 5000 ms

| | |
|---|---|
| Test | t (`lab/u.yaml`, test hash `0123456789ab`) |
| Cluster | g (cluster hash `fedcba987654`, tag `tag`) |
| Traffic | shadow, generator config sha256 `` |
| Window | 2026-11-29 21:00:00Z → 21:00:40Z (warmup 0 min) |
| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |

Reproduce: `understudy run -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.

## Verdict

```
✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.
```

## Keep-up

**✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.**

Tailed understudy.m1.datagen (cluster lab) into understudy-it-dst, in steps of 5 s warmup + 20 s window; the source topics received 812 records/s when preflight sampled them.
Each keep-up step ran under source.conditions, timed from its window's start: jitter up to 20 ms, pause at 8s (3s), burst at 14s (4s into 1s). Catch-up and broker-loss replay without them.
The replay reader opened 5 broker connections on cluster lab (one client per step; steps.csv has each step's count).

| Step | Multiple | Result | Landed / sent / scheduled | Sent B/s | Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) | Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1x | pass | 4000 / 4000 / 4000 | 200000 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 12.00 ms | n/a (group off) | 95.0% | 0.400 ms | 12.3 / 3.1 | 4.2 | n/a | n/a |  |
| 1 | 2x | **fail** | 5900 / 6000 / 8000 | 300000 | 900.0 / 1500.0 / 1800.0 / 2500.0 ms | 700.0 / 1200.0 / 1500.0 / 2400.0 ms | 300.00 / 600.00 / 900.00 / 1500.00 ms | n/a (group off) | 10.0% | 9.000 ms | n/a (no samples in the window) / n/a (fewer than two samples in the window) | n/a (acks=0: no produce response carries a throttle) | n/a | n/a | E2E p99 900.0 ms is over the 100 ms threshold; request handlers 10% idle on broker 1 (below 20%) |

On a live tail every condition is a delay, timed from the start of each keep-up step's window: catch-up and broker-loss tail without them. A pause holds what arrives during it and sends it at its end; a burst holds what arrives during its compress and sends it within that compress's last into, so nothing after it moves. Jitter delays each record by up to jitterMs before either, and each partition still sends in log order. A held record is held once, whatever the multiple: its copies are made as it is sent. A hold that fills the tail's memory share pauses that partition's fetching, so the rest waits on the source and is caught up under source.quotaPercent.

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
| producer | understudy-replay | buffer.memory | 33554432 (MaxBufferedBytes) | understudy |
| producer | understudy-replay | client.id | understudy-replay | understudy |
| producer | understudy-replay | linger.ms | 5 (ProducerLinger) | understudy |
| producer | understudy-replay | max.buffered.records | 50000 (MaxBufferedRecords) | understudy |
| producer | understudy-replay | retries | unlimited (RecordRetries and RecordDeliveryTimeout unset: franz-go's defaults) | understudy |
| replay-reader | understudy-replay-reader | client.id | understudy-replay-reader | understudy |
| replay-reader | understudy-replay-reader | client.rack | rack-12 (Rack) | understudy |
| replay-reader | understudy-replay-reader | connections.max.idle.ms | 540000 (ConnIdleTimeout) | understudy |
| replay-reader | understudy-replay-reader | fetch.cap | 20% over each partition's arrival rate, over a trailing 10 s (source.quotaPercent: Understudy's own cap, not a broker quota) | understudy |
| replay-reader | understudy-replay-reader | fetch.max.partition.bytes | a 32nd of the share, at most 1048576 (FetchMaxPartitionBytes) | understudy |
| replay-reader | understudy-replay-reader | read.ahead.bytes | 268435456 (the whole call: one even share per partition) | understudy |

## Gaps

Failed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.

- 21:01:10Z step 1 http://b1/metrics: timeout

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
