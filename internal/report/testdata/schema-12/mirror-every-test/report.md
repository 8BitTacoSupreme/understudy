# Understudy run `r1`

**Status:** complete · **Window:** 40 s · **Isolation:**  · **E2E clock:** 

**Understudy's consumer group:** understudy-r1, 1 member, commits every 5000 ms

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
✅ Catch-up: drained a 20 min backlog in 2 min.
⚠️ Broker loss: degraded. Recovered in 32 s.
✅ No loss: every record landed.
```

## Keep-up

**✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.**

Replayed 2000 records from users (cluster g) into users.replay, in steps of 5 s warmup + 20 s window.
The replay reader opened 5 broker connections on cluster g (one client per step; steps.csv has each step's count).

The source topics are on the target cluster, so reading them added outbound load equal to the replay rate (ADR-0004).

| Step | Multiple | Result | Landed / sent / scheduled | Sent B/s | Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) | Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1x | pass | 4000 / 4000 / 4000 | 200000 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 12.00 ms | 5.10 / 6.20 / 7.60 / 12.40 ms (cap reached) | 95.0% | 0.400 ms | 12.3 / 3.1 | 4.2 | n/a | n/a |  |
| 1 | 2x | **fail** | 5900 / 6000 / 8000 | 300000 | 900.0 / 1500.0 / 1800.0 / 2500.0 ms | 700.0 / 1200.0 / 1500.0 / 2400.0 ms | 300.00 / 600.00 / 900.00 / 1500.00 ms | n/a (group off) | 10.0% | 9.000 ms | n/a (no samples in the window) / n/a (fewer than two samples in the window) | n/a (acks=0: no produce response carries a throttle) | n/a | n/a | E2E p99 900.0 ms is over the 100 ms threshold; request handlers 10% idle on broker 1 (below 20%) |

Group E2E is Understudy's own consumer group's end-to-end latency, timed as the observer's is: each member takes a record's read time when its fetch is buffered, against the same send times, on the same clock, over the same window. With one member the group fetches as the observer does, so the two should agree; with more, each member has its own fetch per broker. Missed counts records acked during the step that the group had not fetched by the step's end. Cap reached: 1,000,000 records were already waiting for the group, so later ones weren't timed and count as missed. Reported, never judged.

## Catch-up

**✅ Catch-up: drained a 20 min backlog in 2 min.**

| Measure | Value |
|---|---|
| Status | pass |
| Backlog | 1,200,000 records (20 min at the peak; 20 min asked, built at 2x) |
| Baseline lag | 150 records |
| Rejoin | 4.2 s; 1 rebalances after ready |
| Drain | 2 min (limit 1 h; resolution 35 s) |
| Read rate | 10000 records/s |
| Consumer throttled | 5% of the drain (busiest broker) |
| Deleted unread | 0 records |
| Host | 3.5 / 1.5 |

Understudy's consumer group drops what it reads, so the drain time is how fast the cluster hands a backlog to a consumer that does no work: a best case for a real application, which also processes what it reads.

## Broker loss

**⚠️ Broker loss: degraded. Recovered in 32 s.**

| t (s) | Event | Source |
|---|---|---|
| -1.5 | confirmed (prompt) | operator |
| +0.0 | broker 2 out of every ISR it replicates | metadata |
| +2.4 | broker 2 gone from the broker list | metadata |
| +20.0 | broker 2 back in the broker list | metadata |
| +31.5 | every replayAs partition has its full ISR | metadata |
| +36.5 | measurement ended | Understudy |

| Row | Value |
|---|---|
| Status | degraded |
| Broker | 2 (asked: 2) |
| Recovery | 32 s (threshold 120 s; watched up to 240 s) |
| Out of the broker list | 17.6 s |
| E2E p99 | baseline 5 ms; peak 180 ms; 12 s over 100 ms |
| No reads | longest run 3 s |
| Sends in the event | 1000 sent, 990 acked, 4 failed of 1010 scheduled; first error record too large |
| Partitions short at the end | 1 |
| URP peak (scrape) | 6 |
| Metadata polls | every 1000 ms; 2 failed; longest gap 2.0 s |
| Other brokers left | 1, 3 |
| Host | 2.0 / 4.0 |

Understudy restarted nothing: the operator did, and Understudy watched. It reads cluster metadata every second, uncached, and starts the clock at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Full ISR means every partition of the replayAs topics, not the cluster's other topics; the scraped under-replicated count is beside it. Failed sends count only non-retriable errors: the producer retries the rest without limit, so a broker going away delays sends rather than failing them. Leadership stays off the restarted broker until the cluster's preferred-leader election runs (leader.imbalance.check.interval.seconds, 300 s by default), and no-loss runs through that.

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Step | Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 (1x) | 1 | 5/5 | n/a () | n/a () | 95.0% | n/a () | 0.400 | n/a () | 0 | 0 | n/a () | n/a () |  |
| 1 (2x) | 1 | 4/5 | n/a () | n/a () | 10.0% | n/a () | 9.000 | n/a () | 0 | 0 | n/a () | n/a () |  |

Request-handler pool used: none.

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
