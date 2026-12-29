# Understudy run `r1`

**Status:** complete · **Window:** 40 s · **E2E clock:** cross-clock

| | |
|---|---|
| Test | t (`lab/u.yaml`, test hash `0123456789ab`) |
| Cluster | g (cluster hash `fedcba987654`, tag `tag`) |
| Traffic | datagen, generator config sha256 `abcdef012345` |
| Window | 2026-11-29 21:00:00Z → 21:00:40Z (warmup 3 min) |
| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |

Reproduce: `understudy run -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.

## Headline

| Measure | Value |
|---|---|
| Observer throughput | 100.0 records/s, n/a () |
| E2E latency | n/a: no CreateTime record was measured in the window |
| E2E clock | **cross-clock** (reported only, never gates): generator host and observer host differ \| NTP offset unknown |
| Broker bytes in, target topics | n/a () |
| Cross-check: observer vs broker bytes |  |
| Request handler idle (worst broker) | 70.0% ± 0.2% |
| Network processor idle (worst broker) | n/a (broker 1: ; broker 2: ) |
| Produce / FetchConsumer TotalTimeMs (window mean, worst) | n/a (broker 2:  unknown; worst of the others 0.5) / n/a (broker 1: ; broker 2: ) |
| Node CPU busy / steal / iowait (worst node) | 42.1% / 2.1% / 1.2% |
| RTT floor (min over brokers) | 0.000 ms |

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 9/9 | 1000 | n/a () | 90.0% ± 0.1% | n/a () | 0.500 | n/a () | n/a () | n/a () | n/a () | n/a () |  |
| 2 | 1/9 | n/a () | n/a () | 70.0% ± 0.2% | n/a () | n/a () | n/a () | n/a () | n/a () | n/a () | n/a () |  |

Request-handler pool used: RequestHandlerAvgIdlePercent.

## Nodes

| Node | Scrapes ok | Machine | CPUs | Memory | CPU busy | Steal | iowait | Kernel | OS |
|---|---|---|---|---|---|---|---|---|---|
| n1 | 9/9 | s390x | 4 | 16.0 GiB | 42.1% | 0.3% | 1.2% | 5.14.0 | RHEL 9.4 \| LPAR |
| n2 | 8/9 | x86_64 | 16 | 64.0 GiB | 18.7% | 2.1% | 0.4% | 6.8.0 | Ubuntu 24.04 |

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

## Gaps

Failed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.

- 21:00:05Z http://b2/metrics: connection refused
- 21:00:15Z http://n2/metrics: timeout

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
