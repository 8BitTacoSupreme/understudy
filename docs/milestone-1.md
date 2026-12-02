# Milestone 1: observe one cluster end to end, from anywhere

M1 is the first working slice of Understudy: `observe` mode against a local
cp-all-in-one lab with the Datagen connector, and the same test against a cluster on
Linode. Understudy produces nothing here. It reads the cluster's own signals, plus a
passive, group-less consumer that records end-to-end latency.

Decisions: [ADR-0001](adr/0001-language.md) (Go + franz-go),
[ADR-0002](adr/0002-observer-isolation.md) (the observer never shares compute with
brokers), [ADR-0003](adr/0003-single-clock-e2e.md) (E2E is measured on one clock).

M1 was built on a two-file config (a test and a target). Since M2 it reads one
[`understudy.yaml`](../schema/understudy.schema.json); the M1 test and target files became
`lab/m1-datagen.yaml` and `lab/m1-datagen-5x.yaml`, described below. Results from before
the change carry the old test hashes (`deacba77…`, `5022ef13…`), which the new hashes don't
match.

| Built | Not yet |
|---|---|
| `run` in observe mode (one window at the offered load) | load ladder, the four tests, the verdict |
| `preflight` (the run's checks only, with found and missing broker metrics per broker) | `init`, `rerun`, `report`, replay modes |
| `validate` (checks the file, prints the test and cluster hashes) | |
| passive E2E consumer, JMX and node scrapes, effective configs | HTML report, TUI, Flink |
| `run.json`, `summary.csv`, `timeseries.csv`, `hardware.csv`, `tunings.csv`, `report.md` | SASL/TLS (PLAINTEXT only) |

## Build

Go 1.26. One static binary per platform, no cgo:

```bash
make build        # bin/understudy for this machine
make cross        # dist/understudy-{linux-s390x,linux-amd64,linux-arm64,darwin-arm64,darwin-amd64}
make check        # go vet (incl. integration-tagged files), gofmt, unit tests with counts
make test-s390x   # unit tests under s390x (big-endian) emulation in Docker
make test-darwin-amd64  # unit tests as Intel macOS (under Rosetta on Apple silicon)
```

## One test, two clusters

Each lab file holds the test and both clusters it runs on:

- **The test:** `source` (the topic and the generator config, whose content is hashed into
  the test), `tests.keepUp` (warmup and window) and `thresholds`.
- **`clusters`:** where it runs. `laptop-docker` and `linode`, each with its bootstrap
  servers, jmx_exporter and node_exporter endpoints, the declared placement of observer and
  generator, and the NTP server. `${VAR}` and `${VAR:-default}` are expanded, so one file
  serves any host. A variable only has to be set for the cluster a run uses.

`run.json` records the test hash and the cluster's hash. The test hash leaves out
`clusters`, `target.cluster`, `target.allowClusterIds` and `output`, so two runs ran the same
test exactly when their test hashes match, whichever cluster they used:

```bash
bin/understudy validate -c lab/m1-datagen.yaml
UNDERSTUDY_LINODE_HOST=203.0.113.7 bin/understudy validate -c lab/m1-datagen.yaml --cluster linode
```

The scrape interval (5 s) and the clock-skew limit (2 ms) are fixed now; M1's test files
carried them but never changed them. The windows have a 5-minute minimum, so the 1-minute
smoke test is gone.

## Locally

```bash
bash lab/fetch-agents.sh     # once: the jmx_exporter jar, checked against a pinned SHA-256
bash lab/aio/up.sh           # cp-all-in-one 8.4.1 + exporters + Datagen; fails unless records flow
bash scripts/observe.sh -c lab/m1-datagen.yaml   # 1 min warmup + 5 min window
```

`up.sh` takes two more settings:
- `UNDERSTUDY_PARTITIONS` (default 6) sets the topic layout. It's recorded in each report but isn't part of the test hash.
- `UNDERSTUDY_DATAGEN_CONFIG` sets the generator config. Use the one the test names; for example, `lab/m1-datagen-5x.yaml` runs with `lab/aio/datagen-users-5x.json`, which has 20 tasks and keys on `registertime`. The quickstart's default key, `userid`, has only nine values, so it leaves partitions empty.

`scripts/observe.sh` runs Understudy in a container on Docker Desktop's VM, next to the
generator. That VM's clock isn't the macOS clock, so a native macOS observer would measure
the offset between the two clocks as latency (ADR-0003). Results go to
`results/<run_id>/`. The local lab shares one laptop, so its isolation tag is `contended`.
It gives headroom readings only, never a ratio (ADR-0002).

## Against Linode

The cluster runs on a Dedicated CPU Linode, and the generator and observer stay on the
laptop. The generator stamps CreateTime and the observer reads it on the same clock, so E2E
is still single-clock. It then includes the WAN in both directions, and the report says so.

```bash
# creates billed resources: a firewall allowing only your IP, and a Linode
UNDERSTUDY_ALLOW_CIDR=<your-public-ip>/32 bash lab/linode/provision.sh
UNDERSTUDY_ROLE=load UNDERSTUDY_REMOTE_HOST=<linode-ip> bash lab/aio/up.sh    # Connect + Datagen on the laptop
UNDERSTUDY_LINODE_HOST=<linode-ip> bash scripts/observe.sh -c lab/m1-datagen.yaml --cluster linode
bash lab/linode/destroy.sh                                                    # stops the billing
```

**On a host you already have** (how the first Linode run was done, 2026-11-30):
1. Attach a Cloud Firewall. Keep SSH as it is; open 8081, 9092, 9100 and 9404 to your
   IP only; drop everything else. Docker-published ports bypass firewalld, so the
   host's own firewall doesn't protect them.
2. Copy `lab/aio`, `lab/fetch-agents.sh` and `telemetry` to `/opt/understudy/`.
3. On the host, run `bash /opt/understudy/lab/fetch-agents.sh`, then
   `UNDERSTUDY_ROLE=cluster UNDERSTUDY_ADVERTISED_HOST=<host-ip> bash /opt/understudy/lab/aio/up.sh`.
4. Continue on the laptop with the load role and `observe.sh`, as above.

To check the firewall, test port 9101 (remote JMX, no auth). Upstream publishes it,
but it isn't on the allowlist, so from the laptop it must not connect while 9092 does.

Kafka is PLAINTEXT in M1, so the Cloud Firewall is what keeps the cluster private. Ports
22, 8081, 9092, 9100 and 9404 are open to your address only. There is no tunnel, because
tunnel encryption would add CPU on the broker host being measured.

## Reading the results

- **`report.md`:** status, hashes, the reproduce command, the headline, preflight, per-broker
  and per-node windows, hardware, non-default tunings, gaps and notes.
- **`summary.csv`:** one row for spreadsheets.
- **`timeseries.csv`:** long format (`unix, phase, source, metric, value`). Per second for the
  observer, per scrape interval for brokers and nodes.
- **`hardware.csv`:** every value marked detected or declared, with its source.
- **`tunings.csv`:**
  - effective broker and topic configs from DescribeConfigs, with source and synonyms;
  - the archived generator config;
  - the observer's own consumer settings.
- **`run.json`:** everything above in one file, with `schema_version`.

A value that couldn't be measured is `n/a (reason)` in the report and an empty cell in CSV,
never 0.

The report also does a cross-check: the observer's bytes against the brokers'
BytesInPerSec for the same topics. They are independent sources, and they must agree
within 2%.

## Testing

```bash
make check                                           # unit tests: zero tests run is a failure
make it-aio                                          # against lab/aio: metadata, configs, RTT, known-offset E2E
bash scripts/mutate.sh testdata/mutations/<pkg>.tsv  # each test must fail when its code is broken
```

The known-offset E2E test produces records stamped 250 ms in the past, and the observer
must report a p50 between 250 ms and 250 ms plus one round trip plus 5 ms.

The mutation lists keep each package's tests honest. For each mutant the harness checks
that the unmutated tree passes first, so a test that fails for another reason can't count
as killing it.
