# Understudy

**Will your Kafka and Flink platform hold real peak? Find out with your own traffic, in an afternoon, with no performance engineer needed.**

- **Keep-up:** replays a recorded window of your real traffic at 1×, 2×, 3× and 5× its rate, judges each step (including whether Understudy's own consumer group fell behind), and narrows the range between the last pass and the first fail.
- **Catch-up:** times how long the cluster takes to clear a backlog (by default 60 minutes of peak traffic) once Understudy's own consumer group comes back.
- **Broker loss:** times a broker restart that you do, from the broker leaving to every replayed partition having its full ISR again, and judges p99 latency and send failures during the event.
- **No loss:** checks every acknowledged record by topic, partition and offset: each is read back once and in its source partition's order.
- **One binary:** a self-contained Go build for Linux (amd64, arm64, s390x; statically linked) and macOS (Apple silicon, Intel; linked only to macOS's own system libraries); connects over PLAINTEXT, TLS or SASL (PLAIN, SCRAM-SHA-256/512).

What is built and what isn't is in [STATUS.md](STATUS.md). The rest of this README also describes parts that aren't built yet: the TUI and `run --headless`; Flink (its REST metrics, and any `flink:` in the config); and testing Confluent Cloud, or any target cluster whose brokers don't serve Understudy's exporter metric names to Prometheus (details below).

Understudy is a single binary that replays or observes your real production traffic against a Confluent Platform cluster, runs four plain-English tests, and gives you a verdict you can take to a change board.

```
✅  Sustains 3.2× your measured peak. p99 stays under 40 ms.
✅  Clears 1 hour of peak backlog in 6 min 10 s.
⚠️  Broker loss: recovered in 48 s, but p99 hit 410 ms during the event.
✅  No records lost or duplicated (14,203,551 checked).
```

**Any data, any traffic conditions, any platform, one verdict.**

Understudy is built to work wherever your Kafka and Flink clusters live: IBM Z and LinuxONE, on-prem VMs or bare metal, Kubernetes and OpenShift, or any public cloud. It needs to reach the cluster over the network, and to read the target's broker metrics from a Prometheus endpoint that serves the names Understudy's own JMX exporter rules file produces (see [Metrics](#metrics)). **Confluent Cloud can't be tested yet**, and neither can any other target without such an endpoint: `validate` and `run` refuse a run whose target has no Prometheus endpoint, and with other metric names no keep-up step can pass, so catch-up and broker-loss don't run, and in mirror mode preflight refuses `understudy run broker-loss` and `understudy run broker-loss no-loss`. A separate source cluster needs no metrics endpoint, because only the target's broker metrics are read, so a run can replay from Confluent Cloud or MSK. Of the managed services, `broker-loss` recognises only Confluent Cloud, by a bootstrap host that ends in `.confluent.cloud`: a run skips it there, and preflight refuses a run of it without keep-up. On any other it still asks you to restart a broker, so decline it there, or leave it out of the run: don't name it, and don't enable it in the file. Understudy itself runs on Linux (amd64, arm64, **s390x**) and macOS. No JVM, no Kubernetes, nothing else to install.

![Understudy architecture](docs/architecture.png)

---

## Who it's for

Platform and mainframe engineers who own a Kafka or Flink estate but don't live in Kafka tuning. If you know your batch windows and month-end peaks, you know enough. Understudy supplies the Kafka expertise as presets.

## What it tests

| Test | Question it answers |
| --- | --- |
| `keep-up` | Can the platform keep up with 1×, 2×, 3× and 5× our real peak? |
| `catch-up` | If a consumer stops at peak, how fast can the cluster let it clear the backlog? Understudy's own consumer group stands in, and drops what it reads: this is the cluster's side of a recovery, not your consumers' or a Flink job's. |
| `broker-loss` | What happens to latency and clients when a broker restarts? |
| `no-loss` | Did every record arrive, once, in order? |

## Where the data comes from

Understudy never makes up data. Pick one:

- **`mirror`** — replay a Cluster Link or MirrorMaker 2 mirror topic at 1× to 5× speed, keeping the original timing between records.
- **`shadow`** — tail a live production topic read-only and replay it to your test cluster as it happens.
- **`observe`** — produce nothing; measure traffic from your own apps or any generator: ShadowTraffic, the Datagen connector, JMeter, or OpenMessaging Benchmark.

In observe mode, Understudy produces nothing and gives no verdict: it measures and reports broker metrics, end-to-end latency, and the lag of the groups you name in `target.observeGroups`. Its end-to-end latency comes from one clock only when the generator runs on the same host as Understudy; otherwise preflight warns. In mirror and shadow mode, Understudy is the producer, so end-to-end latency always comes from one clock and counts toward the verdict.

Records pass through as opaque bytes. **Payloads are never written to disk, logs or reports.**

## Shadow mode

`source.mode: shadow` needs `source.cluster` (the live cluster) and each topic's `replayAs`, and takes no `source.window`. It runs the same four tests as mirror mode, on records as they arrive, but broker-loss always needs keep-up there.

- **Read-only, from the end.** Each keep-up step, and each replay that catch-up and broker-loss make, starts at the source partitions' current end offsets, with no consumer group, no commits and no seek back. It reads uncommitted, as mirror mode does, so a transactional source's aborted records are replayed too.
- **Multiples are copies.** At M× each record is sent M times. At a fractional multiple each record gets the whole part, and a share of the records one more (0.5× sends about half of them). The share is picked by a fixed draw over topic, partition and offset, not by the jitter seed. No-loss checks every copy, and checks order within each copy (per target partition, source partition and copy).
- **A tail that falls behind is caught.** A step's scheduled count is the copies it fetched that were due in the window, without those too large to send, plus M × the growth of its lag behind the source over the window. So the step is judged against what arrived, not what the tail managed to fetch. Jitter, no longer than the warmup, shifts the counted window by up to `jitterMs` rather than leaving its start empty: on a steady source the count is M × what arrived, and a source whose rate changes moves it by at most about `jitterMs` / the step's length times that change ([Traffic conditions](#traffic-conditions)). When a step that fell behind had its tail paused, or throttled by the source's brokers, its last reason says so. Lag counts offsets, so a transactional source's commit markers count as records in a lagging tail's shortfall. A step whose tail couldn't read the source's end offsets at the window's start or end, within a second, is inconclusive and has no `tail` in `run.json`: its scheduled count wouldn't be the window's.
- **A fetch cap (`source.quotaPercent`, default 20).** It applies to each partition while it has backlog: over a trailing 10 s it may fetch what arrived on it in those 10 s, plus `quotaPercent` of its mean arrival rate since the call started, and always at least one record. Over those 10 s it overshoots the largest allowance in force during them by at most one fetch. A caught-up partition isn't capped. The cap counts records, pauses fetching and drops nothing.
- **Memory.** The tail has a budget of 256 MiB of records, split evenly over the source partitions. A partition holding its share is paused until half of it has been sent, and the rest waits on the source. So a `pause` that holds more than a partition's share makes the tail fall behind by design: the tail fetches no more of that partition until half of the share has been sent, and then catches up only as fast as the fetch cap allows.
- **Follower fetching.** `clusters.<key>.rack` on the source cluster is sent as the tail's `client.rack`. Brokers running `RackAwareReplicaSelector` then serve the tail from a replica in that rack. With a rack set, preflight warns when no source broker reports it, and otherwise names the brokers in it and, where it can read it, each broker's `replica.selector.class`.
- **Arrival sample.** Preflight reads the source topics' end offsets 10 s apart and reports the records per second. If nothing arrived it warns and the run goes on: an idle topic isn't an error, and a step with nothing scheduled is inconclusive.
- **Conditions are delays.** A live tail can't send a record before it arrives. `at` counts wall-clock time from the start of each keep-up step's window. A pause holds what arrives during it and sends it at its end. A burst holds what arrives during its `compress` and sends it within the last `into` of that span; nothing after it moves. Jitter delays each record, and each partition still sends in log order. A live tail can't be looped, so leave `loop` out.
- **Catch-up's rate** is the mean arrival rate over keep-up's measured windows, and catch-up doesn't run when nothing arrived in them. Broker-loss replays a steady 1× of the live traffic.
- **In `run.json`,** a keep-up step has `tail` (`lag_start`, `lag_end`, `arrived`, `budget_paused_seconds`, `cap_paused_seconds` and `source_throttled_ms`) only when the tail's lag was sampled at both its window's start and its end; a step whose window wasn't is inconclusive and has no `tail`. A shadow second's `scheduled` in `timeseries.csv` can be negative: each second also takes M × the change in the tail's lag, and when M × the lag's fall is more than the copies due in that second (a condition can make them due later), it reads below zero.
- **Partitions added during the run aren't read.** The tail reads the partitions preflight described.

## Traffic conditions

In `mirror` and `shadow` mode, Understudy is the producer, so it can shape the traffic of keep-up's steps: bursts, pause-then-flush (a CDC agent restarting after a batch window), jitter, rate multiples and, in mirror mode, looping the peak window or replaying it once. What each does on a live tail is under [Shadow mode](#shadow-mode). It shapes **timing, never content**: keys, values and headers stay exactly as they were.

```yaml
source:
  mode: mirror
  conditions:
    jitterMs: 20                             # each send up to 20 ms late, never out of partition order
    events:
      - at: 10m
        burst: { compress: 60s, into: 5s }   # one minute of the step's traffic in five seconds
      - at: 15m
        pause: 3m                            # upstream outage, then flush
```

- Every keep-up step gets the same shape. `at` counts from the start of the step's measured window, after its warmup, in step time at the step's multiple (wall-clock time in shadow mode). Catch-up's backlog and broker-loss's steady 1× are not shaped.
- Each event must end by nine tenths of its window, so a flush or burst never lands as the window closes. Events are listed in order of `at` and may not overlap. `understudy validate` refuses an event that doesn't fit, says what to change, and in mirror mode prints what each event covers of the recorded window at each multiple (not with keep-up off, which has none).
- In mirror mode, `loop: false` replays the window once per step instead of looping it, so a step's window is one pass and its length differs between multiples.
- `jitterMs` may be no longer than the warmup before each step's window (`tests.keepUp.warmupMinutes`). Jitter delays each send by up to `jitterMs`, and a partition sends in log order, so a busy partition's records run about `jitterMs` late. Looped, and in shadow, a window's first sends then include traffic from the `jitterMs` before it, which the warmup sends, and some of its own last `jitterMs` lands past its end: the window counts the traffic of a window shifted by up to `jitterMs`. That is the same on a steady source, and a source whose rate changes moves it by at most about `jitterMs` / the step's length times that change, so keep `jitterMs` small next to the step: over the default 20-minute step, a rate 20% higher in the window's last `jitterMs` than in the `jitterMs` before it moves the count by under 0.1% at 5 s of jitter, and by about 3% at the 3 minutes the default warmup allows. Under `loop: false` it may also be no more than a hundredth of one pass at the highest multiple, because a pass is replayed on its own and nothing after it stands in for the sends jitter carries past its window. `understudy validate` refuses a longer jitter, and so does preflight against the run's own timing, and each says what to change.
- `preflight` warns when a pause would hold more than 50,000 records (more than Understudy's producer buffers); in shadow mode it estimates that from the arrival sample × the pause × the highest multiple. When a step with a pause doesn't pass, its reasons name the pause and about how many records it held and flushed.
- The jitter seed is drawn per run (a rerun uses the original's) and stored in `run.json` (`keep_up.seed`), and each step's `events` holds the events as they ran. The report adds a conditions table.

In `observe` mode, whoever produces controls these conditions, so set them in your generator.

## Record sizes

Each record is replayed at its own size. One that doesn't fit `target.producer.batchBytes` (131,072 bytes by default, before compression) is never sent. Such records are counted apart, the step is inconclusive, and its reason names the value to set. A record that needs a batch of more than 33,554,432 bytes is never sent, whatever `batchBytes` says. If the cluster then refuses records, raise `max.message.bytes` on the replay topic.

A few large records can hold most of the bytes, and a limit on 99% of the records can't see them. So keep-up judges bytes too. A step doesn't pass when over 1% of its bytes were sent more than 1 s late, or didn't arrive within 1 s of their send (or within `thresholds.p99Ms` where that is longer). The largest of these records is left out, so a single record never fails these checks. When all records have one size, these checks change nothing. A burst of large records can need more than 1 s to arrive on a healthy cluster that is far away. A `thresholds.p99Ms` above 1000 raises that limit, for every record, and can help there. It doesn't raise the one on sending: for a burst that the link, or Understudy's 32 MiB buffer, can't take within 1 s no setting helps, and the step stays inconclusive. Raising `batchBytes` has a cost: Understudy's observer then reads up to 8 x `batchBytes` from a partition at a time (at most 50 MiB), so small records can wait longer behind a burst of large ones, and their p99 can rise, in a simulation of 10 ms and 1 Gbit/s from 67 to 137 ms.

## Same data, same conditions, different platform

In mirror mode, every results bundle records the exact source offsets, the source topics' IDs and the conditions as they actually ran (in `run.json`: the jitter seed and each step's events; never the payloads). `understudy rerun results/<run>/` sends the same records again in the same order within each source partition, with the same jitter draws and events, against the same cluster or, with `--cluster`, another one in your config. The test comes from the folder's `run.json`, not from your config file, so edits to the file's test aren't used. Use it to compare x86 and LinuxONE, two Confluent Platform versions, or a cluster before and after a config change. Every rerun reads the records from the recorded source cluster, so an even comparison of two clusters needs an original recorded with a source cluster separate from its target. When the original's source and target were one cluster, a rerun against another cluster warns, and its numbers favour the new cluster, which doesn't carry the read load. It repeats `mirror` runs whose `run.json` is schema 13 or 14; `observe` and `shadow` runs have no recorded window. Before sending anything, it refuses a test that hashes differently with this build, and a source that no longer holds the recorded records: another cluster, a topic deleted and created again, or offsets past its log's start or end. Compaction inside the window isn't detected. On a source older than Kafka 2.8, which has no topic IDs, neither is a recreated topic, and the rerun warns of that. The ladder follows the rerun's own results, so its steps can differ. When the target's partition counts differ from the original's, records can land on other partitions, keyed ones included, so the partition skew can differ too.

## Quick start

```bash
# 1. Download the binary for your platform
#    Other builds: understudy-linux-amd64, understudy-linux-arm64, understudy-darwin-arm64 (Apple silicon), understudy-darwin-amd64 (Intel Mac)
curl -LO https://github.com/8BitTacoSupreme/understudy/releases/latest/download/understudy-linux-s390x
curl -LO https://github.com/8BitTacoSupreme/understudy/releases/latest/download/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS   # macOS: shasum -a 256 -c --ignore-missing SHA256SUMS
chmod +x understudy-linux-s390x && mv understudy-linux-s390x /usr/local/bin/understudy

# 2. Answer the wizard's questions: it finds your topics and their peak, and writes understudy.yaml
#    (v0.5.0 has neither init nor the HTML report yet: until the next release, build it from source with make build, which writes bin/understudy.
#    With v0.5.0 you can start from a file in lab/ instead: read such a run in the report.md of its results folder, not as in step 5)
understudy init

# 3. Check the setup before you start (connections, topics, metrics, window, quotas, safety)
understudy preflight

# 4. Run the tests (it prints progress lines; the live-view TUI isn't built yet)
understudy run

# 5. Open the report (on Linux: xdg-open)
open results/latest/report.html
```

Prefer no TUI? `understudy run --headless` will do the same for scripts and CI. (Not built yet: with no TUI, `understudy run` already runs in scripts and CI as it is.)

## Safety

- Understudy **never writes to the source cluster**.
- If the target is marked production, the run stops and asks you to type the cluster's key to confirm. Clusters are production unless their config says `production: false`. Scripts and CI pass `--confirm-target <key>` instead.
- A shadow tail has a fetch cap of its own (`source.quotaPercent`), which limits how fast it catches up after falling behind, and with `clusters.<key>.rack` set it can fetch from followers (see [Shadow mode](#shadow-mode)). Multiples don't raise what it reads: the copies are made as they're sent. The cap is Understudy's, not a broker quota; to have the brokers enforce a limit too, an operator can add a client quota for the `understudy-replay-reader` client ID.
- `broker-loss` asks you once per run, before its one event, and Understudy restarts nothing: you restart the broker. `run --confirm broker-loss` gives that answer ahead, with no prompt, for runs without a terminal. It is refused when broker-loss isn't one of the run's tests: name broker-loss too, or, with no test named, enable it in the file. In `mirror` mode, broker-loss named alone or with no-loss has no keep-up ladder before it. Understudy then replays at 1× until broker-loss is over. After keep-up's warmup plus a minute it asks for the restart, but only if the cluster passed keep-up's checks in that minute. No-loss then checks only this 1× traffic, and passes only if records were acked after the broker left. Its verdict line gives both counts. Name keep-up too to check the ladder's traffic.

## What you get

Every run writes `results/<timestamp>-<name>-<cluster>/`:

| File | Use it for |
| --- | --- |
| `report.html` | The full report: verdicts, charts, every table, and the Markdown and CSVs as downloads. One file, opens anywhere, no server needed. It names your hosts and topics, as the folder does |
| `report.md` | Paste into a change ticket, email or deck |
| `run.json` | Raw results per test step, with every fact the outputs state and the recorded window, topic IDs and seed `understudy rerun` repeats; `understudy report <dir>` rebuilds the reports and CSVs from it |
| `timeseries.csv` | Per-second metrics for your own analysis |
| `summary.csv` | One row per run, for spreadsheets: verdict, capacity range, headline numbers |
| `steps.csv` | One row per keep-up step: offered and achieved rate, latency, broker health, the replay reader's broker connections, the host's load and Understudy's CPU (`host_load1`, `understudy_cores`, `cpus`), the most throttle time any one broker returned to Understudy's producer in the step's window, unknown under `acks: "0"` (`throttled_ms`), pass or fail with reasons |
| `hardware.csv` | Every host, broker and JVM fact, each marked detected or declared |
| `tunings.csv` | Effective broker and topic configs with where each came from, plus Understudy's own client settings |

`output.formats` picks which of these files a run writes: `html`, `md`, `csv` (all five) or `json`. `run.json` is always written, because `understudy report` and `understudy rerun` read it. `results/latest` links to the newest run.

## Metrics

| Source | What Understudy reads | Setup needed |
| --- | --- | --- |
| Kafka Admin API | Consumer lag, ISR, partition placement, topic configs | None |
| Flink REST API (not built yet) | Backpressure, busy time, checkpoints, records in and out | None |
| Its own clients | End-to-end latency, send delay, errors | None |
| Prometheus JMX exporter | Broker internals: request latency, handler idle, under-replicated partitions | **[Understudy's exporter rules file](telemetry/kafka-broker-rules.yaml)** (see below) |

**Broker metrics: today, Understudy only recognises metric names produced by its own JMX exporter rules file.** If your brokers already export metrics through a different rules file, such as Confluent for Kubernetes, CP Ansible or your own, the names won't match: those panels will be empty, and no keep-up step can pass (see below). The same goes for Confluent Cloud as a target, which has no JMX exporter at all. Only the target cluster's brokers need these metrics: a source cluster's are never read. You have two options:

- **Replace your brokers' exporter rules with Understudy's.** The exporter rereads its rules file when it changes, so no restart, but dashboards built on your current metric names will break. The two rule sets can't be merged: jmx_exporter uses the first rule that matches each metric.
- **Run a second exporter with Understudy's rules on another port.** As a second javaagent this needs a broker restart, so plan it as a change. As the standalone exporter pointed at the broker's remote JMX port, if it's already open, it needs no restart.

Once its checks pass, `understudy preflight` lists every broker metric it found and every one it couldn't, before the run starts. Missing metrics don't fail a run (the one exception, broker-loss without keep-up, is below): the report marks those panels empty and says why. But keep-up judges every broker's request-handler idle, under-replicated partitions and ISR shrinks, so a step with any of them unknown is inconclusive at best, and catch-up runs only after a keep-up step at 1× or above passed. So does broker-loss, unless keep-up is off: then preflight refuses the run when an exporter lacks one of those three, and says which.

Reading your existing exporter setup as-is is on the roadmap: built-in mappings for common rules files, a custom mapping file, and Jolokia, which reads JMX MBeans directly and needs no mapping.

## Configuration

`understudy init` writes a `mirror` config for you. For the full reference, see the JSON Schema at [`schema/understudy.schema.json`](schema/understudy.schema.json) and the annotated example at [`examples/understudy.yaml`](examples/understudy.yaml).

Before you start `init`, have the paths of your CA and client certificate files and the addresses of the brokers' exporters at hand. With SASL, export the password in an environment variable first: `init` asks for the variable's name, never for the password. With the answers in a pipe, the question that approves the cluster for load takes only the cluster's ID, not `yes`.

## Commands

| Command | What it does |
| --- | --- |
| `understudy init` | Asks about your cluster, topics and endpoints, finds the topics' busiest 20 minutes by number of records, and writes a commented `understudy.yaml` for `mirror` mode on one cluster. Exits 1 if it writes no file, or while something it found is left to do before a run can pass (read-only) |
| `understudy validate` | Checks the config file without connecting: prints its test hash and lists anything it asks for that this build can't run |
| `understudy preflight` | Checks the connections, topics, broker and node metrics, clock, window, retention for catch-up's backlog, client quotas and safety (the approved cluster ID, and whether the cluster is production). It doesn't check ACLs or disk space. Warns when a broker client quota applies to Understudy's producer or observer, since it would cap a step's rate by policy (read-only) |
| `understudy run [test…]` | Runs the tests the file enables (broker-loss is off unless the file turns it on), or only the ones named: `keep-up`, `catch-up`, `no-loss`, `broker-loss`. Catch-up and no-loss bring keep-up with them, except no-loss named with broker-loss in mirror mode |
| `understudy rerun results/<run>/` | Repeats a past run exactly, here or against another cluster |
| `understudy report <dir>` | Rebuilds the report from a results folder |
| `understudy version` | Prints the version, VCS revision, Go version and platform |

## Inspired by

Understudy shares no code with these projects, but its design owes them a lot:

- [Dimster](https://github.com/dimster-hq/dimster) by Jack Vanlightly: per-step test lifecycle, explore and drain-backlog modes, correctness checks, self-contained result bundles.
- [ducktape](https://github.com/confluentinc/ducktape): keeping the service separate from the test, SSH-driven service control, automatic log collection, isolation by default.
- [OpenMessaging Benchmark](https://openmessaging.cloud/docs/benchmarks/): pub delay as the load-generator health signal, named workload libraries, the driver/worker split.

How Understudy compares with these tools, Trogdor and Kafka's own perf tools, question by question, and where they do more: [docs/comparison.md](docs/comparison.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
