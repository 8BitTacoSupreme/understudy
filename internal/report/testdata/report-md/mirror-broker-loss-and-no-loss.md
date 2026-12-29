# Understudy run `r1`

**Status:** complete · **Window:** 40 s

**Understudy's consumer group:** understudy-r1, 1 member, commits every 5000 ms

| | |
|---|---|
| Test | t (`lab/u.yaml`, test hash `0123456789ab`) |
| Cluster | g (cluster hash `fedcba987654`, tag `tag`) |
| Traffic | mirror, generator config sha256 `` |
| Window | 2026-11-29 21:00:00Z → 21:00:40Z (warmup 0 min) |
| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |

Reproduce: `understudy run broker-loss no-loss -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.

## Verdict

```
⚠️ Broker loss: degraded. Recovered in 32 s.
✅ No records lost, duplicated or out of order within a partition (25000 checked at 1× traffic only, 990 of them after broker 2 left; 4 failed sends aren't counted).
```

## Headline

| Measure | Value |
|---|---|
| Observer throughput | 100.0 records/s, n/a () |
| E2E latency (n=3900) | p50 1.00 · p90 1.20 · p95 1.50 · p99 2.00 · p99.9 3.00 · max 9.00 ms (min 0.20) |
| E2E clock | **** (reported only, never gates):  |
| Broker bytes in, target topics | n/a () |
| Cross-check: observer vs broker bytes |  |
| Request handler idle (worst broker) | n/a (broker 2: fewer than 2 successful scrapes in the window (1) unknown; worst of the others 0.9) |
| Network processor idle (worst broker) | n/a (broker 1: ; broker 2: ) |
| Produce / FetchConsumer TotalTimeMs (window mean, worst) | n/a (broker 2:  unknown; worst of the others 0.5) / n/a (broker 1: ; broker 2: ) |
| Node CPU busy / steal / iowait (worst node) | n/a (nothing measured) / n/a (nothing measured) / n/a (nothing measured) |
| RTT floor (min over brokers) | 0.000 ms |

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

Understudy restarted nothing: the operator did, and Understudy watched. It reads cluster metadata every second, uncached, and starts the clock at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Full ISR means every partition of the replayAs topics, not the cluster's other topics; the scraped under-replicated count is beside it. Failed sends count only non-retriable errors: the producer retries the rest without limit, so a broker going away delays sends rather than failing them. Leadership stays off the restarted broker until the cluster's preferred-leader election runs (leader.imbalance.check.interval.seconds, 300 s by default).

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 9/9 | 1000 | n/a () | 90.0% ± 0.1% | n/a () | 0.500 | n/a () | n/a () | n/a () | n/a () | n/a () |  |
| 2 | 1/9 | n/a () | n/a () | n/a (fewer than 2 successful scrapes in the window (1)) | n/a () | n/a () | n/a () | n/a () | n/a () | n/a () | n/a () |  |

## Nodes

| Node | Scrapes ok | Machine | CPUs | Memory | CPU busy | Steal | iowait | Kernel | OS |
|---|---|---|---|---|---|---|---|---|---|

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
| broker:2 | jmx_endpoint | http://b2/metrics | declared |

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

- 21:00:05Z http://b2/metrics: connection refused

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
