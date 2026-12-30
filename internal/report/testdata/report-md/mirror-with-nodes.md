# Understudy run `r1`

**Status:** complete · **Window:** 40 s

| | |
|---|---|
| Test | t (`lab/u.yaml`, test hash `0123456789ab`) |
| Cluster | g (cluster hash `fedcba987654`, tag `tag`) |
| Traffic | mirror, generator config sha256 `` |
| Window | 2026-11-29 21:00:00Z → 21:00:40Z (warmup 3 min) |
| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |

Reproduce: `understudy run -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.

## Verdict

```
✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.
```

## Keep-up

**✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.**

Replayed 2000 records from users (cluster g) into users.replay, in steps of 5 s warmup + 20 s window.
The replay reader opened 7 broker connections on cluster g (one client per step; steps.csv has each step's count).

The source topics are on the target cluster, so reading them added outbound load equal to the replay rate (ADR-0004).

| Step | Multiple | Result | Landed / sent / scheduled | Sent B/s | Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) | Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1x | pass | 4000 / 4000 / 4000 | 200000 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 12.00 ms | n/a (group off) | 95.0% | 0.400 ms | 12.3 / 3.1 | 4.2 | n/a | n/a |  |
| 1 | 2x | **fail** | 5900 / 0 / 8000 | 0 | n/a | 700.0 / 1200.0 / 1500.0 / 2400.0 ms | 300.00 / 600.00 / 900.00 / 1500.00 ms | n/a (group off) | 10.0% | 9.000 ms | n/a (no samples in the window) / n/a (fewer than two samples in the window) | n/a (acks=0: no produce response carries a throttle) | n/a | n/a | E2E p99 900.0 ms is over the 100 ms threshold; request handlers 10% idle on broker 1 (below 20%) |
| 2 | 1.5x (refine) | pass | 4000 / 4000 / 4000 | 200000 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 12.00 ms | n/a (group off) | 95.0% | 0.400 ms | 12.3 / 3.1 | 4.2 | n/a | n/a |  |

**Record sizes**

| Step | Multiple | Size, typical / largest | MB/s, mean / busiest second | Later than 1 s or never, records / bytes | Behind at the end |
|---|---|---|---|---|---|
| 0 | 1x | 1.0 kB / 1.0 kB | 0.20 / 0.21 | 0.00% / 0.00% | 1.1 s on users |
| 1 | 2x | n/a | n/a | n/a | 22.5 s on users |

Sizes are of key and value, of the records sent in the window. Later or never: those of them that weren't read back within that time of their send; the largest of these is left out of the bytes. Records that Understudy sent late have no column: where they kept a step from passing, its reasons name them. Behind at the end: how far behind its schedule a partition was when the window ended, because the cluster hadn't acknowledged what was sent before, there or on another topic. What was due there since is in no count. With one record size it is shown and not judged.

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Step | Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 (1x) | 1 | 5/5 | n/a () | n/a () | 95.0% | n/a () | 0.400 | n/a () | 0 | 0 | n/a () | n/a () |  |
| 1 (2x) | 1 | 4/5 | n/a () | n/a () | 10.0% | n/a () | 9.000 | n/a () | 0 | 0 | n/a () | n/a () |  |
| 2 (1.5x) | 1 | 5/5 | n/a () | n/a () | 95.0% | n/a () | 0.400 | n/a () | 0 | 0 | n/a () | n/a () |  |

## Nodes

| Step | Node | Scrapes ok | Machine | CPUs | Memory | CPU busy | Steal | iowait | Kernel | OS |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 (1x) | n1 | 9/9 | s390x | 4 | 16.0 GiB | 42.1% | 0.3% | 1.2% | 5.14.0 | RHEL 9.4 \| LPAR |
| 0 (1x) | n2 | 8/9 | x86_64 | 16 | 64.0 GiB | 18.7% | 2.1% | 0.4% | 6.8.0 | Ubuntu 24.04 |
| 1 (2x) | n1 | 9/9 | s390x | 4 | 16.0 GiB | 42.1% | 0.3% | 1.2% | 5.14.0 | RHEL 9.4 \| LPAR |
| 1 (2x) | n2 | 8/9 | x86_64 | 16 | 64.0 GiB | 18.7% | 2.1% | 0.4% | 6.8.0 | Ubuntu 24.04 |
| 2 (1.5x) | n1 | 9/9 | s390x | 4 | 16.0 GiB | 42.1% | 0.3% | 1.2% | 5.14.0 | RHEL 9.4 \| LPAR |
| 2 (1.5x) | n2 | 8/9 | x86_64 | 16 | 64.0 GiB | 18.7% | 2.1% | 0.4% | 6.8.0 | Ubuntu 24.04 |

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
| node:n1 | machine | s390x | detected (node_exporter) |
| node:n1 | kernel | 5.14.0 | detected (node_exporter) |
| node:n1 | os | RHEL 9.4 \| LPAR | detected (node_exporter) |
| node:n1 | cpus | 4 | detected (node_exporter) |
| node:n1 | mem_total_bytes | 1.717986918e+10 | detected (node_exporter) |
| node:n1 | endpoint | http://n1/metrics | declared |
| node:n2 | machine | x86_64 | detected (node_exporter) |
| node:n2 | kernel | 6.8.0 | detected (node_exporter) |
| node:n2 | os | Ubuntu 24.04 | detected (node_exporter) |
| node:n2 | cpus | 16 | detected (node_exporter) |
| node:n2 | mem_total_bytes | 6.871947674e+10 | detected (node_exporter) |
| node:n2 | endpoint | http://n2/metrics | declared |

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
- 21:00:15Z step 0 http://n2/metrics: timeout
- 21:01:05Z step 1 http://n2/metrics: timeout
- 21:01:55Z step 2 http://n2/metrics: timeout

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
