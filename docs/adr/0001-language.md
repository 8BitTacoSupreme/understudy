# ADR-0001: Implementation language — Go

**Status:** Accepted
**Date:** 2026-11-28
**Deciders:** Jeremy Hogan

## Context

Understudy watches a Confluent Platform cluster from outside and scores it. The same observer
has to run in three places:

- a laptop (darwin/arm64) pointing at a remote cluster;
- a LinuxONE or IBM Z host next to z/OS;
- the same Linux-on-Z LPAR as the brokers (linux/s390x).

It also runs against x86 baseline clusters (linux/amd64). The results feed a consolidation
ratio that enterprise architects will challenge, so the observer itself must not be a
variable. Both platforms get identical code, there is no install step on locked-down Z
hosts, and the observer uses as little CPU as possible when it shares an LPAR with brokers.

The source spec (`docs/spec/k-bench-scope.md`) names Python 3.11+ for the control plane and
Java for the telemetry agent.

Facts checked on 2026-11-28:

| Fact | Source |
|---|---|
| `confluent-kafka` (Python) publishes `manylinux_2_28_s390x` wheels, but only since 2.16.0 (2026-10-07) | pypi.org/pypi/confluent-kafka/2.16.2/json |
| `numpy` 2.5.5, `pyarrow` 26.0.1 and `hdrhistogram` 0.10.8 have **no** s390x wheels and must be built from source on Z | pypi.org JSON for each |
| GraalVM native-image has no s390x target, so a Java observer means a JRE on every host | docs.oracle.com/en/graalvm/jdk/25/docs/support |
| Semeru (OpenJ9) is not on Confluent's supported JDK list | docs.confluent.io/platform/8.4/installation/versions-interoperability.html |
| Go ships linux/s390x (a secondary port; z13 minimum) and cross-compiles static binaries with `CGO_ENABLED=0` | go.dev/dl, go.dev/wiki/MinimumRequirements |
| franz-go is pure Go. **Its CI has no s390x job** | github.com/twmb/franz-go/.github/workflows |
| confluent-kafka-go has bundled `librdkafka_glibc_linux_s390x.a` since v2.14.1 (needs cgo) | github.com/confluentinc/confluent-kafka-go/kafka/librdkafka_vendor |

## Decision

Write Understudy in **Go**, with the **franz-go** Kafka client. It ships as one static binary
per target: linux/s390x, linux/amd64 and darwin/arm64. Java appears only as the stock
Prometheus jmx_exporter on brokers. Understudy contains no Java code of its own.

## Options considered

### Option A: Go + franz-go (chosen)

| Dimension | Assessment |
|---|---|
| Install on Z | `scp` one file. No runtime and no package manager |
| Observer CPU cost | Low. Compiled, with no GIL |
| Identical code on every platform | Yes: same source, cross-compiled |
| Risk | franz-go has never been tested on big-endian. Its compression codecs have amd64 assembly and fall back to generic Go on s390x |
| Team familiarity | High. zSizer is Go (`go:embed`, inline-SVG UI) |

### Option B: Python + confluent-kafka (the spec's choice)

| Dimension | Assessment |
|---|---|
| Install on Z | venv plus source builds of numpy, pyarrow and hdrhistogram (gcc, python3-devel, Arrow C++) |
| Observer CPU cost | Higher. The GIL limits work per message, so it needs multiple processes |
| Identical code on every platform | Yes in source, but a different build path on each architecture |
| Risk | The s390x wheels are about a month old. A big-endian `purge()` bug was fixed in 2.16.0 |

### Option C: Java + Apache Kafka client

| Dimension | Assessment |
|---|---|
| Install on Z | Fat JAR plus a JRE. No native-image option |
| Observer CPU cost | JIT warmup and heap overhead on the LPAR it shares with brokers |
| Identical code on every platform | Yes |
| Upside | Reads JMX directly over RMI, so no HTTP exporter is needed |
| Risk | The TUI libraries are immature (TamboUI is pre-1.0) |

## Trade-off analysis

- **Distribution beats native JMX.** On a locked-down LPAR, every runtime or package
  install is a change ticket. A single static binary removes that step. The JMX advantage
  of Java goes away because the exporters already serve HTTP, which brokers expose in the
  cp-ansible and CFK deployments (`jmxexporter_enabled`, port 7778).
- **Big-endian risk is the cost.** We take it on knowingly and settle it early. Phase P0
  runs franz-go's own tests and a consume smoke test under s390x qemu *and* on real s390x
  hardware. If franz-go fails, the fallback is confluent-kafka-go (cgo, bundled s390x
  librdkafka). Only `internal/consume` and `internal/kadmin` import a Kafka client, so a
  swap stays inside those two packages.
- **Codec asymmetry is handled by the methodology, not the language.** Runs that produce a
  ratio must use the same off-cluster observer machine for both platforms
  (`docs/methodology.md`).

## Consequences

- **Easier:** shipping to any target with no install; reusing zSizer's palette, embedded
  templates and test style; testing under s390x qemu with `make test-s390x`.
- **Harder:** Go cannot read JMX over RMI. Brokers must expose jmx_exporter HTTP, either
  as an attached `-javaagent` or as a standalone exporter over remote JMX
  (`telemetry/README.md`).
- **To revisit:** the client choice after the P0 spike; Go's own s390x support if it ever
  stops being maintained.

## Spike results (P0)

All runs used franz-go v1.22.3, kadm v1.20.0, kmsg v1.15.2, Go 1.26, against the
`lab/` cluster (cp-server 8.4.1).

| Where | What ran | Result |
|---|---|---|
| linux/s390x under qemu (2026-11-28) | franz-go's own `kbin`, `kmsg` and `kgo` suites with `KGO_SEEDS` set to the lab and `KGO_TEST_RECORDS=20000` | 660 run, 656 pass, **0 fail**. The 4 skips are SCRAM, OAuth and broker-too-old cases the lab isn't configured for |
| linux/s390x under qemu (2026-11-28) | `internal/consume` integration tests: byte-exact round trip in all 5 codecs, and Java-produced batches decoded in all 5 codecs | 12 run, **12 pass** |
| darwin/arm64 (2026-11-28) | the same integration tests | 12 run, **12 pass** |
| real s390x hardware | — | **pending** |

Both integration tests were mutation-checked. Corrupting one decoded byte fails both
tests, and a hook that ignores the codec fails both codec assertions.

One finding: franz-go sends a batch **uncompressed** when compression would not make it
smaller (`kgo/sink.go`, `len(compressed) < len(toCompress)`). An observer's batch-codec
fingerprint therefore reports what was on the wire, which may differ from the producer's
configured `compression.type`. The methodology treats the configured codec (from the
generator config) and the observed codec as separate facts.

## Action items

1. [x] P0: run the franz-go `kbin`/`kmsg`/`kgo` tests and a consume round trip under qemu s390x (above).
2. [ ] P0: repeat them on the real s390x host and record the result here.
3. [ ] If either fails: switch `internal/consume` and `internal/kadmin` to confluent-kafka-go and update this ADR.
