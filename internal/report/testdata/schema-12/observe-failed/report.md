# Understudy run `f`

**Status:** failed · **Window:** 0 s · **Isolation:**  · **E2E clock:** 

> kafka: cannot describe

| | |
|---|---|
| Test | t (`lab/u.yaml`, test hash ``) |
| Cluster | g (cluster hash ``, tag `tag`) |
| Traffic | datagen, generator config sha256 `abcdef012345` |
| Window | 0001-01-01 00:00:00Z → 00:00:00Z (warmup 0 min) |
| Tool |  |

Reproduce: `understudy run -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.

## Headline

| Measure | Value |
|---|---|
| Observer throughput | n/a () records/s, n/a () |
| E2E latency | n/a: no CreateTime record was measured in the window |
| E2E clock | **** (reported only, never gates):  |
| Broker bytes in, target topics | n/a () |
| Cross-check: observer vs broker bytes |  |
| Request handler idle (worst broker) | n/a (nothing measured) |
| Network processor idle (worst broker) | n/a (nothing measured) |
| Produce / FetchConsumer TotalTimeMs (window mean, worst) | n/a (nothing measured) / n/a (nothing measured) |
| Node CPU busy / steal / iowait (worst node) | n/a (nothing measured) / n/a (nothing measured) / n/a (nothing measured) |
| RTT floor (min over brokers) | 0.000 ms |

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|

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

## Tunings

Values set away from their defaults, with where each came from. The full list, defaults included, is in `tunings.csv`.

| Scope | Resource | Key | Value | Source |
|---|---|---|---|---|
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

None: every window scrape succeeded.

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
