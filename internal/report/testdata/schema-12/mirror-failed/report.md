# Understudy run `r1`

**Status:** failed · **Window:** 40 s · **Isolation:**  · **E2E clock:** 

> lag sampler: boom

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

```

## Keep-up

****

Replayed 2000 records from users (cluster g) into users.replay, in steps of 5 s warmup + 20 s window.
The replay reader opened 0 broker connections on cluster g (one client per step; steps.csv has each step's count).

The source topics are on the target cluster, so reading them added outbound load equal to the replay rate (ADR-0004).

| Step | Multiple | Result | Landed / sent / scheduled | Sent B/s | Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) | Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|

## Preflight

| Check | Status | Detail |
|---|---|---|

## Brokers

| Step | Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|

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

None: every window scrape succeeded.

## Notes


Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.
