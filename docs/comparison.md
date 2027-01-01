# How Understudy compares

Each row is a question a buyer asks about a Kafka benchmark. Each cell about another tool links
the page or source file it rests on. All of them were read on **2026-12-17** from each project's
default branch, not a pinned release, so they can go stale: check the link before relying on a cell.
"Not in its docs" means we didn't find it in the linked pages, not that the tool can't do it.
What Understudy hasn't built yet is under "Still planned in Understudy" below and in [STATUS.md](../STATUS.md).

| Question | Understudy | OpenMessaging Benchmark | kafka-producer-perf-test / kafka-consumer-perf-test | Trogdor | Dimster |
| --- | --- | --- | --- | --- | --- |
| Does it replay real traffic with its original timing? | **Yes.** `mirror` replays a recorded window of a Cluster Link or MirrorMaker 2 mirror topic at 1× to 5×, keeping the timing between records. Bursts, pause-then-flush and seeded jitter can be layered on the recorded timing (`source.conditions`). `shadow` tails live topics read-only and replays each record as it arrives, sent M times at M×; there, conditions are delays. | **No.** Synthetic load at a set `producerRate`; payloads can come from a file ([Workload.java][omb-workload]). | **No.** A fixed rate, or unthrottled; `--payload-file` bodies are picked at random ([ProducerPerformance.java][perf-producer]). | **No.** Workloads produce generated data at `targetMessagesPerSec` ([README][trogdor]). | **No.** Generated, seeded datasets at a set rate ([data generation][dim-datagen]). |
| Does it give a pass/fail verdict per step? | **Yes.** Keep-up judges every step (pass, fail or inconclusive), narrows the range between the last pass and the first fail, and prints a one-line verdict. It judges bytes as well as records, so a few large records that come late or not at all keep a step from passing too. Observe mode measures and reports, and judges nothing. | **Not in its docs.** It reports rates, latency percentiles and backlog ([docs][omb-docs]). | **No verdict in its source.** It prints throughput and latency ([ProducerPerformance.java][perf-producer]). | **Partly.** A task ends done, with an error set if its operations failed; there are no latency or throughput thresholds ([README][trogdor]). | **Yes, in two modes.** Explore confirms a rate when 80% of its checks pass; correctness passes or fails per detector. Run mode reports numbers ([explore][dim-explore], [correctness][dim-correct]). |
| Does it tell a client limit from a cluster limit? | **Yes.** A step that fell behind while a broker throttled it for at least 5% of its window fails as "a client quota or a cluster limit". One that fell behind with no sign of saturation is inconclusive, "Understudy may be the limit", with the host's load and Understudy's own CPU. It can't tell a client quota from a cluster limit. | **Partly.** "Pub delay" shows production falling behind its schedule; the docs don't say whether the generator or the cluster is the cause ([docs][omb-docs]). | **Not in its source.** Numbers only ([ProducerPerformance.java][perf-producer]). | **Not in its docs** ([README][trogdor]). | **Partly.** Explore flags producers that can't keep up (`publishDelayThresholdMs`), and the resources report lists saturated pods and nodes; neither is named as the limit ([explore][dim-explore], [results][dim-results]). |
| Does it check no-loss by offset? | **Yes.** Every record the target acknowledged, by topic, partition and offset, must be read back once and in its source partition's order. | **Not in its docs or generator source.** It counts sent and received ([WorkloadGenerator.java][omb-generator]). | **Not in its source.** It counts sends and records read; nothing is matched ([ConsumerPerformance.java][perf-consumer]). | **Partly.** RoundTripWorkload reads back what it produced and tracks each message by index, not offset ([README][trogdor]). | **Yes, by sequence number.** Correctness mode checks loss, duplicates, order and CRC ([correctness][dim-correct]). |
| Does it judge consumer lag? | **Yes.** In mirror mode, its own consumer group's lag growth is judged on every keep-up step. Then `catch-up` stops that group, builds a backlog of peak traffic (an hour by default), and times how long the group takes to clear it, against a limit of three times the backlog's length. The lag of the groups you name is reported, never judged, in observe and mirror mode. | **Reports it, no verdict.** Backlog in messages, and a mode that times a backlog drain ([docs][omb-docs]). | **Not in its source.** Consumed volume, rate and fetch times ([ConsumerPerformance.java][perf-consumer]). | **Not in its docs.** ConsumeBench measures consume latency ([README][trogdor]). | **Partly.** Drain-backlog times how long consumers take to catch up; no lag verdict in its docs ([drain backlog][dim-drain]). |
| Can you rerun the same data on another cluster? | **Yes, while the source keeps the window.** `run --cluster <key>` replays the same recorded window against another cluster in the config, with the same test hash. `understudy rerun <dir>` repeats a past mirror run from its results folder, here or against another cluster: the same records in the same order within each source partition, with the same jitter draws, after checking that the source's log still covers them. | **Partly.** The same workload and driver files run against another cluster, but random payloads are generated again ([Kafka page][omb-kafka]). | **Partly.** The same command against another `--bootstrap-server`; `--payload-file` and a key-distribution seed make the input repeatable ([ProducerPerformance.java][perf-producer]). | **Partly.** A task spec is immutable JSON naming its bootstrap servers, so it can be submitted again elsewhere ([README][trogdor]). | **Yes, for its generated data.** The same workload file and seed on each environment; `dimster compare` overlays the results ([comparing][dim-compare], [data generation][dim-datagen]). |
| Does it inject broker faults? | **No; it times one you make.** `broker-loss` asks you to restart a broker (one confirmation per run), then measures the recovery through cluster metadata read every second: the time until the replayed topics have their full ISR again, and the per-second p99 and failed sends during the event, judged on `recoverySeconds` and `p99Ms`. Understudy restarts nothing. | **Not in its docs or repo** ([docs][omb-docs], [repo][omb-repo]). | **No.** Neither tool has fault options ([ProducerPerformance.java][perf-producer]). | **Yes.** Process stop (SIGSTOP, then SIGCONT) and network partition in its README; degraded network and unreadable files in its source ([README][trogdor], [faults][trogdor-faults]). | **Partly.** No built-in faults: hooks run your scripts ("restart brokers" is a documented example), and the availability overlay measures producers and consumers through the disruption ([hooks][dim-hooks], [availability][dim-avail]). |
| Can it generate load from many workers? | **No.** One process. On the lab (39-byte records, Docker Desktop VM) it kept schedule to 500× the recorded rate and fell behind at 1,000×. | **Yes.** A driver splits the topics and the target rate across worker processes on other hosts ([docs][omb-docs], [DistributedWorkersEnsemble.java][omb-workers]). | **No.** Each is a single-process CLI ([ProducerPerformance.java][perf-producer]). | **Yes.** A coordinator runs tasks on agents, one per node. Each shipped produce or consume workload runs on one agent, so more load means more tasks ([README][trogdor]). | **Yes.** A coordinator spreads producers and consumers across N worker pods on Kubernetes ([architecture][dim-arch]). |

## Where the others win

- **OpenMessaging Benchmark** scales load across as many worker hosts as you give it. Understudy is
  one process, and on the lab it falls behind somewhere between 500× and 1,000× of a small-record
  window. For more load than that, let OMB (or any generator) make it and run Understudy in
  `observe` mode beside it. Understudy then measures and reports end-to-end latency, broker
  metrics and the lag of the consumer groups you name, from outside. Observe mode gives no verdict today.
- **Trogdor** injects faults now: process stop, network partition, degraded network and unreadable
  files. Understudy's `broker-loss` injects nothing: it times a broker restart you make.
- **Dimster** has correctness and capacity modes worth naming:
  - `dimster correctness` checks loss, duplicates, ordering and CRC, with a fail switch per detector,
    in `CONCURRENT` or `DRAIN` mode ([correctness][dim-correct]).
  - `dimster explore` finds the highest rate that holds a latency target ([explore][dim-explore]).
  - `dimster drain-backlog` measures how fast consumers catch up ([drain backlog][dim-drain]).
  - The availability overlay measures producers and consumers through a disruption you trigger
    ([availability][dim-avail]).

  Its workers run on Kubernetes. Its README says it is 0.x, "early, expect change" ([README][dim-readme]).
- **kafka-producer-perf-test and kafka-consumer-perf-test** ship with Kafka and need no setup: the
  fastest way to get single-client numbers.

## Still planned in Understudy

The TUI.

## Sources

Read 2026-12-17. The OMB website's footer reads "Copyright 2017~2022", and its Kafka page predates
the repo's latest changes (`master`, last commit 2026-04-07). Kafka's perf tools have no docs page, so
those cells rest on their source. Trogdor's guide moved from `TROGDOR.md` to `trogdor/README.md`.

[omb-docs]: https://openmessaging.cloud/docs/benchmarks/
[omb-kafka]: https://openmessaging.cloud/docs/benchmarks/kafka/
[omb-repo]: https://github.com/openmessaging/benchmark
[omb-workload]: https://github.com/openmessaging/benchmark/blob/master/benchmark-framework/src/main/java/io/openmessaging/benchmark/Workload.java
[omb-generator]: https://github.com/openmessaging/benchmark/blob/master/benchmark-framework/src/main/java/io/openmessaging/benchmark/WorkloadGenerator.java
[omb-workers]: https://github.com/openmessaging/benchmark/blob/master/benchmark-framework/src/main/java/io/openmessaging/benchmark/worker/DistributedWorkersEnsemble.java
[perf-producer]: https://github.com/apache/kafka/blob/trunk/tools/src/main/java/org/apache/kafka/tools/ProducerPerformance.java
[perf-consumer]: https://github.com/apache/kafka/blob/trunk/tools/src/main/java/org/apache/kafka/tools/ConsumerPerformance.java
[trogdor]: https://github.com/apache/kafka/blob/trunk/trogdor/README.md
[trogdor-faults]: https://github.com/apache/kafka/tree/trunk/trogdor/src/main/java/org/apache/kafka/trogdor/fault
[dim-readme]: https://github.com/dimster-hq/dimster
[dim-datagen]: https://github.com/dimster-hq/dimster/blob/main/docs/concepts/data-generation.md
[dim-explore]: https://github.com/dimster-hq/dimster/blob/main/docs/modes/explore-limits.md
[dim-correct]: https://github.com/dimster-hq/dimster/blob/main/docs/modes/correctness.md
[dim-drain]: https://github.com/dimster-hq/dimster/blob/main/docs/modes/drain-backlog.md
[dim-compare]: https://github.com/dimster-hq/dimster/blob/main/docs/concepts/comparing-campaigns.md
[dim-results]: https://github.com/dimster-hq/dimster/blob/main/docs/concepts/results-and-charts.md
[dim-hooks]: https://github.com/dimster-hq/dimster/blob/main/docs/concepts/hooks.md
[dim-avail]: https://github.com/dimster-hq/dimster/blob/main/docs/modes/availability.md
[dim-arch]: https://github.com/dimster-hq/dimster/blob/main/docs/concepts/architecture.md
