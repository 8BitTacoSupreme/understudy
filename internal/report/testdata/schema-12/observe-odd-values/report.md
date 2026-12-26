# Understudy run `r1`

**Status:** complete · **Window:** 40 s · **Isolation:**  · **E2E clock:** 

| | |
|---|---|
| Test | t (`lab/u.yaml`, test hash `0123456789ab`) |
| Cluster | g (cluster hash `fedcba987654`, tag `tag`) |
| Traffic | datagen, generator config sha256 `abcdef012345` |
| Window | 2026-11-29 21:00:00Z → 21:00:40Z (warmup 0 min) |
| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |

Reproduce: `understudy run -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.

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

## Observed groups (reported, not judged)

| Group | Lag growth /min | Lag at the end |
|---|---|---|
| orders-<eu> | +12 | n/a (no samples) |

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 9/9 | 1000 | n/a () | 90.0% ± 0.1% | n/a () | 0.500 | n/a () | n/a () | n/a () | n/a () | n/a () |  |
| 2 | 1/9 | n/a () | n/a () | n/a (fewer than 2 successful scrapes in the window (1)) | n/a () | n/a () | n/a () | n/a () | n/a () | n/a () | n/a () |  |

Request-handler pool used: none.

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

## Gaps

Failed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.

- 21:00:05Z http://b2/metrics: connection refused

## Notes

- <b>&amp;</b> | "quoted"
- line sep
- é 🙂

Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
