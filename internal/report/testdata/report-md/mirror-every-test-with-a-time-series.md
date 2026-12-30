# Understudy run `r1`

**Status:** complete · **Window:** 104 s · **Isolation:** isolated · **E2E clock:** single-clock

**Understudy's consumer group:** understudy-r1, 1 member, commits every 4000 ms

| | |
|---|---|
| Test | orders (`understudy.yaml`, test hash `0123456789ab`) |
| Cluster | staging (cluster hash `fedcba987654`, tag `three brokers`) |
| Traffic | mirror, generator config sha256 `` |
| Window | 2026-11-29 21:00:05Z → 21:01:49Z (warmup 0 min) |
| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |

Reproduce: `understudy run keep-up catch-up broker-loss no-loss -c understudy.yaml --cluster staging`. Two runs ran the same test when their test hashes match.

## Verdict

```
✅ Sustains 3.5x the recorded window's rate and fails at 5x. p99 7.5 ms at 3.5x.
✅ Clears 30 s of peak backlog in 18 s.
✅ Broker loss: broker 12 recovered in 22 s; p99 stayed under 100 ms (peak 40 ms).
✅ No records lost, duplicated or out of order within a partition (383752 checked).
```

## Keep-up

**✅ Sustains 3.5x the recorded window's rate and fails at 5x. p99 7.5 ms at 3.5x.**

Replayed 144000 records from users (cluster staging) into users.replay, in steps of 5 s warmup + 20 s window.
Each keep-up step ran under source.conditions, timed from its window's start: pause at 5.6s (1s), burst at 11.6s (2s into 1s). Catch-up and broker-loss replay without them.
The replay reader opened 8 broker connections on cluster staging (one client per step; steps.csv has each step's count).

The source topics are on the target cluster, so reading them added outbound load equal to the replay rate (ADR-0004).

| Step | Multiple | Result | Landed / sent / scheduled | Sent B/s | Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) | Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1x | pass | 16746 / 16788 / 16788 | 83940 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 16.50 ms | 5.00 / 6.00 / 7.50 / 16.50 ms | 97.5% | 0.400 ms | 12.3 / 3.1 | 0.0 | +4 (330) | 0.0 |  |
| 1 | 2x | pass | 33465 / 33547 / 33547 | 167735 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 16.75 ms | 5.00 / 6.00 / 7.50 / 16.75 ms | 96.5% | 0.400 ms | 12.3 / 3.1 | 0.0 | +4 (330) | 0.0 |  |
| 2 | 5x | **fail** | 52199 / 84204 / 84204 | 421020 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 90.00 / 140.00 / 172.00 / 189.50 ms | 90.00 / 140.00 / 172.00 / 189.50 ms | 12.0% | 0.400 ms | 12.3 / 3.1 | 0.0 | +4 (330) | 0.0 | E2E p99 172.0 ms is over the 100 ms threshold; request handlers 12% idle on broker 12 (below 20%); 52199 of 84204 records acked (below 99%) |
| 3 | 3.5x (refine) | pass | 58619 / 58746 / 58746 | 293730 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 16.00 ms | 5.00 / 6.00 / 7.50 / 16.00 ms | 95.0% | 0.400 ms | 12.3 / 3.1 | 0.0 | +4 (330) | 0.0 |  |

Group E2E is Understudy's own consumer group's end-to-end latency, timed as the observer's is: each member takes a record's read time when its fetch is buffered, against the same send times, on the same clock, over the same window. With one member the group fetches as the observer does, so the two should agree; with more, each member has its own fetch per broker. Missed counts records acked during the step that the group had not fetched by the step's end. Reported, never judged.

**Record sizes**

| Step | Multiple | Size, typical / largest | MB/s, mean / busiest second | Later than 100 ms or never, records / bytes | Later than 1 s or never, records / bytes | Behind at the end |
|---|---|---|---|---|---|---|
| 0 | 1x | 50 B / 1.3 kB | 0.084 / 0.16 | 0.20% / 0.13% | 0.20% / 0.13% | under 1 s |
| 1 | 2x | 50 B / 1.3 kB | 0.17 / 0.32 | 0.20% / 0.16% | 0.20% / 0.16% | under 1 s |
| 2 | 5x | 50 B / 1.3 kB | 0.42 / 0.82 | 62.00% / 61.99% | 38.00% / 37.99% | 4.2 s on users |
| 3 | 3.5x | 50 B / 1.3 kB | 0.29 / 0.56 | 0.20% / 0.18% | 0.20% / 0.18% | under 1 s |

Sizes are of key and value, of the records sent in the window. Later or never: those of them that weren't read back within that time of their send; the largest of these is left out of the bytes. Records that Understudy sent late have no column: where they kept a step from passing, its reasons name them. Behind at the end: how far behind its schedule a partition was when the window ended, because the cluster hadn't acknowledged what was sent before, there or on another topic. What was due there since is in no count.

**Conditions per step**

| Step | Multiple | Event | From | To | Records |
|---|---|---|---|---|---|
| 0 | 1x | pause 1s, then flush | 21:00:11.000Z | 21:00:12.000Z | 814 |
| 0 | 1x | burst 2s into 1s | 21:00:17.000Z | 21:00:18.000Z | 1588 |
| 1 | 2x | pause 1s, then flush | 21:00:39.000Z | 21:00:40.000Z | 1568 |
| 1 | 2x | burst 2s into 1s | 21:00:45.000Z | 21:00:46.000Z | 3220 |
| 2 | 5x | pause 1s, then flush | 21:01:07.000Z | 21:01:08.000Z | 3975 |
| 2 | 5x | burst 2s into 1s | 21:01:13.000Z | 21:01:14.000Z | 8160 |
| 3 | 3.5x | pause 1s, then flush | 21:01:35.000Z | 21:01:36.000Z | 2821 |
| 3 | 3.5x | burst 2s into 1s | 21:01:41.000Z | 21:01:42.000Z | 5502 |

Conditions shape keep-up's steps only, timed from the start of each step's window: catch-up and broker-loss replay without them. A pause holds the records due during it and sends them at its end, in each partition's order; a burst sends compress of the step's traffic within into and brings the rest forward. Jitter delays each record by up to jitterMs before either, and since a partition never sends a record before the one ahead of it, jitter wider than a partition's gap between records clumps them. Send delay is measured against the shaped schedule. Time to ack and E2E start when a record is handed to Understudy's producer, so a pause's hold is in neither; a flush that fills the producer's buffer (50,000 records or 32 MB) shows as send delay and in the kept schedule, and what waits in the buffer is in time to ack and E2E too. Steps are judged as usual. A record gets the same jitter in every looped step; with loop: false, each window's draws continue from its warmup's passes, so a record's jitter can differ between steps.

## Catch-up

**✅ Clears 30 s of peak backlog in 18 s.**

| Measure | Value |
|---|---|
| Status | pass |
| Backlog | 84,300 records (30 s at the peak; 1 min asked, built at 3.5x) |
| Baseline lag | 330 records |
| Rejoin | 0.6 s; 0 rebalances after ready |
| Drain | 18 s (limit 3 min; resolution 5 s) |
| Read rate | 5600 records/s |
| Consumer throttled | 0% of the drain (busiest broker) |
| Deleted unread | 0 records |
| Host | 3.5 / 1.5 |

Understudy's consumer group drops what it reads, so the drain time is how fast the cluster hands a backlog to a consumer that does no work: a best case for a real application, which also processes what it reads.

## Broker loss

**✅ Broker loss: broker 12 recovered in 22 s; p99 stayed under 100 ms (peak 40 ms).**

| t (s) | Event | Source |
|---|---|---|
| -2.4 | confirmed (prompt) | operator |
| +0.0 | broker 12 out of every ISR it replicates | metadata |
| +2.0 | broker 12 gone from the broker list | metadata |
| +17.6 | broker 12 back in the broker list | metadata |
| +22.0 | every replayAs partition has its full ISR | metadata |
| +30.0 | measurement ended | Understudy |

| Row | Value |
|---|---|
| Status | pass |
| Broker | 12 (asked: 12) |
| Recovery | 22 s (threshold 120 s; watched up to 240 s) |
| Out of the broker list | 15.6 s |
| E2E p99 | baseline 8 ms; peak 40 ms; 0 s over 100 ms |
| No reads | longest run 2 s |
| Sends in the event | 24000 sent, 23950 acked, 0 failed of 24000 scheduled |
| Partitions short at the end | 0 |
| URP peak (scrape) | 6 |
| Metadata polls | every 1000 ms; 0 failed; longest gap 1.0 s |
| Other brokers left | none |
| Host | 2.0 / 4.0 |

Understudy restarted nothing: the operator did, and Understudy watched. It reads cluster metadata every second, uncached, and starts the clock at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Full ISR means every partition of the replayAs topics, not the cluster's other topics; the scraped under-replicated count is beside it. Failed sends count only non-retriable errors: the producer retries the rest without limit, so a broker going away delays sends rather than failing them. Leadership stays off the restarted broker until the cluster's preferred-leader election runs (leader.imbalance.check.interval.seconds, 300 s by default).

## Preflight

| Check | Status | Detail |
|---|---|---|
| kafka | PASS | brokers [1 2 12], controller 1 |
| topic users.replay | PASS | 3 partitions, RF 3, leaders [1 2 12] |
| ntp | WARN | no answer from the time server |

## Brokers

| Step | Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 (1x) | 1 | 5/5 | 26400 | 266.7 | 97.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 0 (1x) | 2 | 5/5 | 26400 | 266.7 | 97.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 0 (1x) | 12 | 5/5 | 26400 | 266.7 | 97.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 1 (2x) | 1 | 5/5 | 52800 | 533.3 | 96.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 1 (2x) | 2 | 5/5 | 52800 | 533.3 | 96.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 1 (2x) | 12 | 5/5 | 52800 | 533.3 | 96.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 2 (5x) | 1 | 5/5 | 132000 | 1333.3 | 93.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 2 (5x) | 2 | 5/5 | 132000 | 1333.3 | 93.5% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 2 (5x) | 12 | 5/5 | 132000 | 1333.3 | 12.0% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 3 (3.5x) | 1 | 5/5 | 92400 | 933.3 | 95.0% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 3 (3.5x) | 2 | 5/5 | 92400 | 933.3 | 95.0% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |
| 3 (3.5x) | 12 | 5/5 | 92400 | 933.3 | 95.0% | 99.0% | 0.400 | 120.0 | 0 | 0 | 0 | 0.0006 | OpenJDK 21 |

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
| cluster | environment_tag | three brokers | declared |
| cluster | isolation | isolated: no broker on this host | assessed (ADR-0002) |
| broker:1 | jvm | OpenJDK 21 | detected (jmx_exporter jvm_runtime_info) |
| broker:1 | jmx_endpoint | http://b1/metrics | declared |
| broker:2 | jvm | OpenJDK 21 | detected (jmx_exporter jvm_runtime_info) |
| broker:2 | jmx_endpoint | http://b2/metrics | declared |
| broker:12 | jvm | OpenJDK 21 | detected (jmx_exporter jvm_runtime_info) |
| broker:12 | jmx_endpoint | http://b12/metrics | declared |

## Tunings

Values set away from their defaults, with where each came from. The full list, defaults included, is in `tunings.csv`.

| Scope | Resource | Key | Value | Source |
|---|---|---|---|---|
| generator | gen.json | max.interval | 10 | archived generator config |
| client | staging | security.protocol |  | declared |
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

None: every window scrape succeeded.

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
