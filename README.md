# Understudy

**Will your Kafka and Flink platform hold real peak? Find out with your own traffic, in an afternoon, with no performance engineer needed.**

> **Status: early.** This README describes where Understudy is going. Today the binary
> runs `observe` mode ([milestone 1](docs/milestone-1.md)) and `mirror` replay with the
> `keep-up`, `catch-up`, `broker-loss` and `no-loss` tests and their one-line verdicts, against PLAINTEXT, TLS or SASL
> clusters; binaries are on the [releases page](https://github.com/8BitTacoSupreme/understudy/releases).
> `init`, `shadow`, the TUI and the HTML report aren't built yet, so the
> quick start below is ahead of the code. See [Status](#status).

Understudy is a single binary that replays or observes your real production traffic against a Confluent Platform cluster, runs four plain-English tests, and gives you a verdict you can take to a change board.

```
✅  Sustains 3.2× your measured peak. p99 stays under 40 ms.
✅  Clears 1 hour of peak backlog in 6 min 10 s.
⚠️  Broker loss: recovered in 48 s, but p99 hit 410 ms during the event.
✅  No records lost or duplicated (14,203,551 checked).
```

**Any data, any traffic conditions, any platform, one verdict.**

Understudy is built to work wherever your Kafka and Flink clusters live: IBM Z and LinuxONE, on-prem VMs or bare metal, Kubernetes and OpenShift, any public cloud, or Confluent Cloud. If Understudy can reach the cluster over the network, it can test it. (On fully managed services, `broker-loss` is skipped, because you don't control the brokers.) Understudy itself runs on Linux (amd64, arm64, **s390x**) and macOS. No JVM, no Kubernetes, nothing else to install.

![Understudy architecture](docs/architecture.png)

---

## Who it's for

Platform and mainframe engineers who own a Kafka or Flink estate but don't live in Kafka tuning. If you know your batch windows and month-end peaks, you know enough. Understudy supplies the Kafka expertise as presets.

## What it tests

| Test | Question it answers |
| --- | --- |
| `keep-up` | Can the platform keep up with 1×, 2×, 3× and 5× our real peak? |
| `catch-up` | If consumers or a Flink job stop, how fast do they clear the backlog? |
| `broker-loss` | What happens to latency and clients when a broker restarts? |
| `no-loss` | Did every record arrive, once, in order? |

## Where the data comes from

Understudy never makes up data. Pick one:

- **`mirror`** — replay a Cluster Link or MirrorMaker 2 mirror topic at 1× to 5× speed, keeping the original timing between records.
- **`shadow`** — tail a live production topic read-only and replay it to your test cluster as it happens.
- **`observe`** — produce nothing; measure traffic from your own apps or any generator: ShadowTraffic, the Datagen connector, JMeter, or OpenMessaging Benchmark.

In observe mode, Understudy produces nothing and gives no verdict: it measures and reports broker metrics, end-to-end latency, and the lag of the groups you name in `target.observeGroups`. Its end-to-end latency comes from one clock only when the generator runs on the same host as Understudy; otherwise preflight warns. In mirror and shadow mode, Understudy is the producer, so end-to-end latency always comes from one clock and counts toward the verdict.

Records pass through as opaque bytes. **Payloads are never written to disk, logs or reports.**

## Traffic conditions

In `mirror` and `shadow` mode, Understudy is the producer, so it can shape the traffic: bursts, pause-then-flush (a CDC agent restarting after a batch window), jitter, rate multiples and looping the peak window (mirror only). It shapes **timing, never content**: keys, values and headers stay exactly as they were.

```yaml
source:
  mode: mirror
  conditions:
    events:
      - at: 10m
        burst: { compress: 60s, into: 5s }   # one minute of traffic in five seconds
      - at: 25m
        pause: 3m                            # upstream outage, then flush
```

In `observe` mode, whoever produces controls these conditions, so set them in your generator.

## Same data, same conditions, different platform

Every results bundle records the exact source offsets and the conditions as they actually ran (never the payloads). `understudy rerun results/<run>/` replays the same records with the same timing, against the same cluster or a different one. Use it to compare x86 and LinuxONE, two Confluent Platform versions, or a cluster before and after a config change.

## Quick start

```bash
# 1. Download the binary for your platform
#    Other builds: understudy-linux-amd64, understudy-linux-arm64, understudy-darwin-arm64 (Apple silicon), understudy-darwin-amd64 (Intel Mac)
curl -LO https://github.com/8BitTacoSupreme/understudy/releases/latest/download/understudy-linux-s390x
curl -LO https://github.com/8BitTacoSupreme/understudy/releases/latest/download/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS   # macOS: shasum -a 256 -c --ignore-missing SHA256SUMS
chmod +x understudy-linux-s390x && mv understudy-linux-s390x /usr/local/bin/understudy

# 2. Let the wizard find your clusters and topics, then write understudy.yaml
understudy init

# 3. Check everything before you start (connectivity, ACLs, disk, safety)
understudy preflight

# 4. Run the tests (live view in the terminal)
understudy run

# 5. Open the report
open results/latest/report.html
```

Prefer no TUI? `understudy run --headless` does the same for scripts and CI.

## Safety

- Understudy **never writes to the source cluster**.
- If the target is marked production, the run stops and asks you to type the cluster's key to confirm. Clusters are production unless their config says `production: false`. Scripts and CI pass `--confirm-target <key>` instead.
- Shadow tails use follower fetching and a client quota, so they place minimal load on production.
- `broker-loss` asks before every step. Nothing restarts without you.

## What you get

Every run writes `results/<timestamp>-<name>-<cluster>/`:

| File | Use it for |
| --- | --- |
| `report.html` | The full report. One file, opens anywhere, no server needed |
| `summary.md` | Paste into a change ticket, email or deck |
| `run.yaml` | Resolved config, source offsets, realized schedule and cluster fingerprint; `understudy rerun` repeats the exact run |
| `results.json` | Raw results per test step |
| `timeseries.csv` | Per-second metrics for your own analysis |
| `summary.csv` | One row per run, for spreadsheets: verdict, capacity range, headline numbers |
| `steps.csv` | One row per keep-up step: offered and achieved rate, latency, broker health, the replay reader's broker connections, the host's load and Understudy's CPU (`host_load1`, `understudy_cores`, `cpus`), the most throttle time any one broker returned to Understudy's producer in the step's window, unknown under `acks: "0"` (`throttled_ms`), pass or fail with reasons |
| `hardware.csv` | Every host, broker and JVM fact, each marked detected or declared |
| `tunings.csv` | Effective broker and topic configs with where each came from, plus Understudy's own client settings |

## Metrics

| Source | What Understudy reads | Setup needed |
| --- | --- | --- |
| Kafka Admin API | Consumer lag, ISR, partition placement, topic configs | None |
| Flink REST API | Backpressure, busy time, checkpoints, records in and out | None |
| Its own clients | End-to-end latency, send delay, errors | None |
| Prometheus JMX exporter | Broker internals: request latency, handler idle, under-replicated partitions | **Understudy's exporter rules file** (see below) |

**Broker metrics: today, Understudy only recognises metric names produced by its own JMX exporter rules file.** If your brokers already export metrics through a different rules file, such as Confluent for Kubernetes, CP Ansible or your own, the names won't match and those panels will be empty. You have two options:

- **Replace your brokers' exporter rules with Understudy's.** The exporter rereads its rules file when it changes, so no restart, but dashboards built on your current metric names will break. The two rule sets can't be merged: jmx_exporter uses the first rule that matches each metric.
- **Run a second exporter with Understudy's rules on another port.** As a second javaagent this needs a broker restart, so plan it as a change. As the standalone exporter pointed at the broker's remote JMX port, if it's already open, it needs no restart.

`understudy preflight` lists every broker metric it found and every one it couldn't, before the run starts. Missing metrics never fail a run: the report marks those panels empty and says why.

Reading your existing exporter setup as-is is on the roadmap: built-in mappings for common rules files, a custom mapping file, and Jolokia, which reads JMX MBeans directly and needs no mapping.

## Configuration

`understudy init` writes the config for you. For the full reference, see the JSON Schema at [`schema/understudy.schema.json`](schema/understudy.schema.json) and the annotated example at [`examples/understudy.yaml`](examples/understudy.yaml).

## Commands

| Command | What it does |
| --- | --- |
| `understudy init` | Discovery wizard; writes `understudy.yaml` |
| `understudy validate` | Checks the config file without connecting: prints its test hash and lists anything it asks for that this build can't run |
| `understudy preflight` | Checks connectivity, ACLs, disk, retention, quotas and safety; warns when a broker client quota applies to Understudy's producer or observer, since it would cap a step's rate by policy (read-only) |
| `understudy run [test…]` | Runs all tests, or the ones named |
| `understudy rerun results/<run>/` | Repeats a past run exactly, here or against another cluster |
| `understudy report <dir>` | Rebuilds the report from a results folder |
| `understudy version` | Prints the version, VCS revision, Go version and platform |

## Inspired by

Understudy shares no code with these projects, but its design owes them a lot:

- [Dimster](https://github.com/dimster-hq/dimster) by Jack Vanlightly: per-step test lifecycle, explore and drain-backlog modes, correctness checks, self-contained result bundles.
- [ducktape](https://github.com/confluentinc/ducktape): keeping the service separate from the test, SSH-driven service control, automatic log collection, isolation by default.
- [OpenMessaging Benchmark](https://openmessaging.cloud/docs/benchmarks/): pub delay as the load-generator health signal, named workload libraries, the driver/worker split.

How Understudy compares with these tools, Trogdor and Kafka's own perf tools, question by question, and where they do more: [docs/comparison.md](docs/comparison.md).

## Status

Early (0.x). The config format may change before 1.0.

**Works today:** `observe` mode ([milestone 1](docs/milestone-1.md)), from M2 `mirror` mode with the `keep-up` test, and from M4 the `no-loss`, `catch-up` and `broker-loss` tests.
- `mirror` replays a recorded window at 1×, 2×, 3× and 5× its rate (ADR-0004), judges each step, narrows the range between the last pass and the first fail, and gives a one-line verdict, printed when the run ends and at the top of `report.md`. Every step replays the same window, looped to fill the step, so set the window to just the peak. Try it on the lab with `lab/m2-keepup.yaml`. Each step records its host's 1-minute load average and how many cores Understudy itself used (`run.json` `steps[].host`, the report's `Host load / Understudy cores` column, and `steps.csv`'s `host_load1`, `understudy_cores` and `cpus`); a step that is inconclusive because Understudy "may be the limit" cites both in its reason. Each step also records the most throttle time any one broker returned to Understudy's producer in its window; brokers throttle at the same time, so a sum over brokers would overstate the wait (`run.json` `steps[].send.throttled_ms`, the report's `Throttled s` column, `steps.csv`'s `throttled_ms`; with `acks: "0"` no response carries a throttle, so it reads `n/a` and the CSV cell is empty); a step that fell behind while one broker throttled it for at least 5% of its window fails, with the throttle time and "a client quota or a cluster limit" as its reason, instead of reading as Understudy's own limit; any other non-passing throttled step, including one throttled for less than that, names the throttle as its last reason, and the verdict line names it when the first failing step was throttled.
- In `mirror` mode, Understudy's own consumer group, `understudy-<run id>`, reads the `replayAs` topics for the whole session and drops what it reads (`target.consumers.members`, default 1; `commitIntervalMs`, default 5000). Each keep-up step samples its committed lag. If the lag's slope over the window is above `thresholds.maxLagGrowthPerMin` (records a minute, summed over partitions; default 0) and the window's last sample is above what one commit interval explains (landed rate × commit interval), lag grew. The step then fails when another check failed it, or when a broker throttled the consumer for at least 5% of the window; otherwise it is inconclusive, because Understudy's consumer may be the limit. A rebalance in the window, or lag it couldn't read, also makes the step inconclusive. The group is deleted when the run ends. A crashed run leaves an empty group, which Kafka expires after `offsets.retention.minutes`. `target.consumers.members: 0` turns the group off: no group, and no lag judgement. `target.observeGroups` names other groups, whose lag is sampled at every step and reported in the report and `timeseries.csv`, never judged; preflight warns when one doesn't exist, has no commits, or can't be described. Each group is read with its own call, so a group Understudy can't read never blanks another's lag.
  - ACLs for the group and the lag: READ on groups prefixed `understudy-`, and DELETE on the same prefix to delete the group at the end (without it the run still completes, and names the group left behind, the missing ACL and the command to delete it, on the terminal and in the report); READ on the `replayAs` topics; DESCRIBE on each observed group and on each of its topics. Without DESCRIBE on its topics, an observed group's commits are hidden, so preflight says it has no commits and its lag reads unknown. Checked on a broker with StandardAuthorizer and SASL (cp-server 8.4.1).
  - The group adds load: one more full read of the replayed bytes on every step. On the lab, with the group on, every step of `lab/m2-keepup.yaml` passed as it did without it, at the same landed rate, with p99 ack and end-to-end latency inside the spread of five runs without it, and Understudy used 0.02 to 0.04 more cores. The lab's 5× step is about 3,800 small records a second, so this says little about a busy cluster. To measure without that read, set `members: 0`.
  - Reader skew: in keep-up steps, the group times its fetches the way the observer does, and each step reports the group's own end-to-end latency beside the observer's (`run.json` schema 9, `steps[].group_e2e`; the report's `Group E2E p50 / p90 / p99 / max` column; eight `group_e2e_n` to `group_missed` columns in `steps.csv`; and ", group E2E p99 X ms" on the progress line). It is reported, never judged. With `members: 1` the two agree within 0.5 ms (measured far tighter). Catch-up, broker-loss and no-loss's drain are not timed.
- After the ladder, `catch-up` times how fast the cluster clears a backlog once a consumer comes back. It replays at 1× for keep-up's warmup plus a minute to take a baseline of Understudy's own group's lag. Then the group's members commit and leave, keep-up's highest passing multiple M sends `tests.catchUp.backlogMinutes` (default 60) of peak traffic in `backlogMinutes` ÷ M minutes while no one reads, and the members rejoin from their commits with 1× traffic still flowing. The drain is over when the group's lag is back at the baseline, and the limit is 3 × `backlogMinutes`. A drain no longer than one scrape interval plus one commit interval is written as "under" that time, never as a smaller number. A missed limit fails when keep-up showed the group reading at 4/3 of the peak or more, or when a broker throttled the group for at least 5% of the drain ("a client quota or a cluster limit"); otherwise it is inconclusive, because Understudy's consumer may be the limit. If retention deletes backlog the group hadn't read (a partition's log start above the group's commit, at the rejoin or any drain tick), the verdict is inconclusive and gives the records deleted unread. Preflight warns when a `replayAs` topic's `retention.ms` is under 4 × `backlogMinutes`, and catch-up doesn't run when the topics' `retention.bytes` can't hold the backlog, or when no keep-up step at 1× or above passed. The group drops what it reads, so the time is a best case: the cluster's side of a recovery, not your application's. A catch-up fail exits 0, as a keep-up fail does. Its verdict line follows keep-up's; the numbers are in `run.json` under `catch_up`, in the report's catch-up section and in `summary.csv` (`catch_up_status`, `catch_up_drain_seconds`, `catch_up_resolution_seconds`). It is on unless `tests.catchUp.enabled` is false; with the defaults it adds the baseline, 60 ÷ M minutes of build and a drain of up to 3 h. It needs keep-up's ladder and `target.consumers.members` above 0, and has no group to stop in observe mode. Try it on the lab with `lab/m4-catchup.yaml`.
- After catch-up, `broker-loss` times a broker restart that you do. Understudy restarts nothing and holds no credentials to: it replays at 1× for keep-up's warmup plus a minute to take a baseline of the per-second end-to-end p99, then asks you to restart one broker and to type `broker-loss` when you are about to (an empty line, such as an Enter pressed during the run, asks again). Without a terminal (a file, a pipe or `/dev/null` on stdin isn't one), `run --confirm broker-loss` confirms ahead and the run goes straight to waiting; with neither, preflight refuses the run before anything is sent. It then waits up to 5 minutes for a broker to leave, reading cluster metadata every second, uncached. The clock starts at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Recovery is the time until every partition of the `replayAs` topics has its full ISR again, judged on `thresholds.recoverySeconds` (default 120) and watched to twice that. It passes when recovery is within the limit, every per-second p99 in the event stayed under `p99Ms` and no send failed; it is degraded when the p99 went over but recovery was in time; it fails when recovery was late or never came, or when sends failed (only non-retriable errors count: the producer retries the rest). A different broker leaving than `tests.brokerLoss.broker` names, a second broker leaving, a broker already gone at the first metadata poll (so when it left is unknown), metadata unreadable for over 5 s (counted from the last poll that saw the broker listed and in its ISRs), no end-to-end latency measured during the event because nothing was due, or Understudy falling behind its own schedule makes it inconclusive. It doesn't run on Confluent Cloud, on a one-broker cluster, when no keep-up step at 1× or above passed, or when you decline, don't answer within 5 minutes, or no broker leaves within 5 minutes; preflight warns when a `replayAs` topic's replication can't survive a lost broker. One event per run. A broker-loss fail exits 0. Its verdict line follows catch-up's; the numbers are in `run.json` under `broker_loss`, in the report's broker-loss section (a timeline from the confirmation to full ISR) and in `summary.csv` (`broker_loss_status`, `broker_loss_recovery_seconds`, `broker_loss_peak_p99_ms`). It is off unless `tests.brokerLoss.enabled` is true. Try it on the 3-broker lab with `lab/m4-brokerloss.yaml`.
- After the ladder, catch-up and broker-loss, `no-loss` looks for every record the target acknowledged, by topic, partition and offset: each must be read back once, and land in the order its source partition had them. Once every send is acked, the observer has up to 30 s to read up to the high watermarks and every acked offset; a record still unread then makes the verdict inconclusive, not a fail, and so does one that retention deleted before the observer read it. A lost, duplicated or reordered record, or one Understudy didn't write, fails the test, and `understudy run` exits 1. If a send failed or the final flush didn't finish, a record with no ack may be Understudy's own, so it makes the verdict inconclusive instead. Its verdict line follows keep-up's, catch-up's and broker-loss's, and the counts are in `run.json` under `no_loss`. It counts every record on the `replayAs` topics, so preflight refuses the run if anything else writes to them. It is on unless `tests.noLoss.enabled` is false, needs `acks` other than 0, and has nothing to check in observe mode.
- `understudy run`, `understudy preflight` (lists the broker metrics found and missing) and `understudy validate`, reading `understudy.yaml`. `-c` names another file, and `--cluster` runs the same test against another of its clusters, with the same test hash.
- Connects over PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL, with SASL PLAIN or SCRAM-SHA-256/512, your CA file or the system's, and a client certificate for mTLS. The password is read from the env var `passwordEnv` names, and nothing Understudy prints or writes contains it. Try it on the lab with `lab/m3-sasl.yaml`.
- A `mirror` run against a cluster marked production (`clusters.<key>.production`, true unless set to false) stops at the end of preflight and asks you to type the cluster's key; without a terminal (a file, a pipe or `/dev/null` on stdin isn't one) it needs `--confirm-target <key>`. `run.json` records how the run was confirmed.
- A passive, group-less consumer records end-to-end latency, measured on one clock ([ADR-0003](docs/adr/0003-single-clock-e2e.md)).
- Broker and node metrics come from the Prometheus JMX exporter (with [these rules](telemetry/kafka-broker-rules.yaml)) and node_exporter.
- Effective broker and topic configs come from the Admin API, with where each value came from.
- Output is `report.md`, `run.json` and CSVs for the summary, keep-up steps, time series, hardware and tunings.
- Linux (amd64, arm64, s390x) and macOS (Apple silicon and Intel) builds, with unit tests also run under s390x emulation and, for Intel Macs, under Rosetta. Each `v*` tag publishes the five binaries and their `SHA256SUMS` as a GitHub release (`make release TAG=vX.Y.Z` builds the same locally).
- Two local labs ([`lab/`](lab/README.md)): cp-all-in-one 8.4.1 with Datagen, or ShadowTraffic with your own licence, and a 3-broker cluster for the integration tests; plus scripts for a Linode cluster.

This build runs `observe` and `mirror` mode. `understudy validate` lists anything else a file asks for
that isn't built yet, and `run` refuses such a file.

**Not built yet:**
- `shadow` replay, and traffic conditions other than `loop`;
- `init`, `rerun` and `report`, and naming tests on `understudy run`;
- the HTML report and the TUI;
- Flink and Jolokia, and the OAUTHBEARER and GSSAPI (Kerberos) SASL mechanisms.

Design records are in [`docs/adr/`](docs/adr/). The original brief is
[`docs/spec/k-bench-scope.md`](docs/spec/k-bench-scope.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
