# Understudy dev lab

Two labs live here, and they use the same host ports, so run one at a time:

- **`aio/`, the M1 lab:** cp-all-in-one 8.4.1 (vendored verbatim in `aio/upstream/`, tag
  v8.4.1, commit `6cd85d4`) plus a Understudy overlay and the Datagen connector. Start it with
  `bash lab/aio/up.sh`. The top-level README has the M1 steps, local and on Linode.
  For workloads Datagen can't shape, `bash lab/aio/shadowtraffic.sh up
  lab/aio/shadowtraffic/<workload>.json` stops the Datagen connector and runs the workload
  in a ShadowTraffic container; `down` removes it and starts Datagen again. `up` fails unless,
  over 30 s once the workload is flowing, the topic takes at least 95% of the rate the
  workload sets: ShadowTraffic's rate is a ceiling it can fall short of silently. The licence is
  six `LICENSE_*` variables in `lab/.env` (gitignored). `lab/st-payments-1k.yaml` observes
  the first workload.
- **`compose.yaml`, described below:** the 3-broker lab that the codec integration tests
  run against (`make it`), and broker-loss's live tests and the seven runs on record sizes
  (`make it-lab3`), and broker-loss's lab config, `lab/m4-brokerloss.yaml` (setup in its header).

A 3-broker Confluent Platform 8.4 cluster with an isolated KRaft controller, the
Prometheus JMX exporter on every JVM, and node_exporter. It gives the harness real
metrics, configs and records to test against.

**This lab is not a benchmark target.** All brokers share one Docker VM on a laptop,
and `cp-server` images exist only for amd64 and arm64. Run benchmarks against real
clusters; use this to develop and test Understudy.

## Start, check, stop

```bash
bash lab/fetch-agents.sh                     # once: downloads the jmx_exporter jar and verifies its pinned SHA-256
docker compose -f lab/compose.yaml up -d
curl -s localhost:9404/metrics | head        # broker-1 exporter (9404-9406 brokers, 9410 controller)
docker compose -f lab/compose.yaml down -v   # -v also deletes the logs, so the next run starts with fresh topics
```

| Host port | What |
|---|---|
| 9092, 9093, 9094 | Kafka `EXTERNAL` listener on broker-1, -2 and -3 (advertised as `localhost:909x`) |
| 9404, 9405, 9406 | jmx_exporter `/metrics` on broker-1, -2 and -3 |
| 9410 | jmx_exporter `/metrics` on controller-1 |
| 9100 | node_exporter (this reports the Docker VM, not each container) |

Containers joined to the `understudy-lab` network, such as the s390x qemu test runs, reach
the brokers at `broker-N:29092`.

## Settings that differ from cp-all-in-one, and why

- **Self-Balancing is off** (`confluent.balancer.enable=false`). It moves partition
  leaders on its own schedule, and a leader move in the middle of a step invalidates
  that step. With it off, any leader change in the lab is a real event.
- **Telemetry is off.** No metrics leave the laptop.
- **RF is 3 and `min.insync.replicas` is 2**, so the lab exercises the same replication
  path a production cluster does.
- **Auto-create is off.** A typo in a profile cannot create a topic.
- **The JMX rules are a catch-all** (`jmx/catchall-rules.yaml`). They capture what cp-server
  actually exposes, which is the input to P2's curated `telemetry/kafka-broker-rules.yaml`.
  Never use them on a production broker, because per-partition metrics make the output huge.

## Gotcha: Kafka CLI tools inside a broker container

Broker containers set `KAFKA_OPTS=-javaagent:…=9404:…`. A Kafka CLI tool run with
`docker compose exec` inherits that variable. It then tries to start a second exporter
on port 9404, which the broker already holds, and exits with
`Prometheus JMX Exporter exiting`. Clear the variable for CLI tools:

```bash
docker compose -f lab/compose.yaml exec -e KAFKA_OPTS= broker-1 kafka-topics --bootstrap-server broker-1:29092 --list
```

The same thing happens on any real broker host where the exporter is attached through
`KAFKA_OPTS`.

## Integration tests

```bash
make it          # seeds Java-produced batches (lab/seed-java-batches.sh), then runs the -tags integration tests natively
make it-s390x    # the same tests under s390x qemu, from inside the lab network
make it-lab3     # broker-loss's live tests, shadow's rack tests and seven runs on record sizes (TestLab3*): five restart or stop broker-2 and wait for full ISR, about 15 min
```
