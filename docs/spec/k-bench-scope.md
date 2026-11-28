# Project Specification: `k-bench-scope` — Cross-Architecture Kafka Sizing & Headroom Harness

## Role & Objective
You are an expert distributed systems engineer and Python/Java developer. Build a local, production-ready repository named `k-bench-scope` that benchmarks and observes Apache Kafka / Confluent Platform clusters from the outside.

The tool must run **apples-to-apples** across both `x86_64` and IBM LinuxONE / z17 (`s390x`) architectures. Its primary goal is to measure true headroom, tail latency, and per-core / per-IFL efficiency to determine accurate hardware consolidation ratios (e.g., 8:1 down to 2:1) across three stages:
1. **Greenfield Lab:** Synthetic traffic generated externally (e.g., ShadowTraffic, `datagen`, or custom Python producers).
2. **Restricted POC:** Shadow replay via Confluent Cluster Linking / MirrorMaker 2 (where schemas and internal traffic generation are restricted).
3. **IRL Production Baseline:** Watching live production traffic passively.

**Crucial Architectural Constraint:** This harness is strictly an **external observer and orchestrator**. It must NOT contain internal load-generating producers. It assumes data is already arriving via an external source (`shadow_traffic`, `cluster_linking`, or `external_live`).

---

## Tech Stack & Cross-Platform Requirements
- **Language (Control Plane, TUI, Consumer, Scraper):** Python 3.11+
- **Language (Broker Telemetry Agent):** Java (Prometheus JMX Exporter configuration + standalone JMX HTTP bridge fallback).
- **Architecture Parity (`x86_64` & `s390x`):** All Python dependencies must be compatible with both `x86_64` and `s390x` (RHEL / Ubuntu / macOS). Use `confluent-kafka` (`librdkafka`), `textual` (TUI), `typer` (CLI), `pydantic` (YAML schema validation), `httpx` (async JMX scraping), `numpy` / `hdrhistogram` (accurate latency percentiles), and `pyarrow` / `rich` (reporting).
- **Package Management:** Use `pyproject.toml` (compatible with `uv` or `pip`).

---

## Directory Structure to Create
Create the following clean repository layout:

```text
k-bench-scope/
├── README.md
├── pyproject.toml
├── Dockerfile                          # Multi-arch build (linux/amd64, linux/s390x)
├── config/
│   └── default-profile.yaml            # Full annotated configuration template
├── java-agent/
│   ├── README.md                       # Setup instructions for attached vs standalone JMX
│   └── kafka-jmx-rules.yaml            # Curated Prometheus JMX exporter MBean rules
├── harness/
│   ├── __init__.py
│   ├── cli.py                          # Typer CLI entrypoint (--tui, --headless, --compare)
│   ├── config.py                       # Pydantic models for YAML config & runtime overrides
│   ├── preflight.py                    # NTP clock skew check, JMX health, Cluster Link lag check
│   ├── consumer_worker.py              # Multiprocess passive E2E latency & throughput consumer
│   ├── jmx_scraper.py                  # Async Prometheus JMX & Node Exporter scraper
│   ├── headroom.py                     # Saturation / "knee-of-the-curve" & headroom calculator
│   ├── scorecard.py                    # JSON/Markdown/Parquet exporter & multi-run comparator
│   └── tui.py                          # Interactive Textual TUI dashboard
└── tests/
    ├── test_config.py
    ├── test_headroom.py
    └── test_scorecard.py
```

---

## Detailed Component Specifications

### 1. Configuration Schema (`harness/config.py` & `config/default-profile.yaml`)
Implement strict Pydantic validation for `harness-config.yaml`. Support environment variable interpolation for secrets (`KAFKA_USER`, `KAFKA_PASS`, `SSL_TRUSTSTORE_PASSWORD`).
Include these sections:
- `run_metadata`: `run_id`, `environment_tag` (e.g., `ibm-z17-s390x`, `x86-m6i`), `compute_units` (integer: count of IFLs or vCPUs for per-core normalization), `architecture_notes` (e.g., `CPACF-enabled`, `IBM-Semeru-21`), `duration_seconds`, `warmup_seconds`.
- `cluster_endpoints`: `bootstrap_servers`, `security_protocol` (`PLAINTEXT`, `SASL_SSL`, `SSL`), `sasl_mechanism`, `jmx_endpoints` (list of `host:port`), `node_exporter_endpoints` (optional list of `host:port`), `confluent_rest_endpoint` (optional, for checking Cluster Linking lag).
- `traffic_source`:
  - `mode`: Enum (`shadow_traffic`, `cluster_linking`, `external_live`).
  - `target_topics`: List of objects `{ name: str, sla_p99_latency_ms: float }`.
  - `cluster_linking`: `{ link_name: str, max_acceptable_lag: int }`.
- `test_modules` (all boolean-toggleable):
  - `passive_e2e_latency`: `{ enabled: bool, consumer_threads: int, sample_rate: float, check_ntp_skew: bool, max_ntp_skew_ms: float }`.
  - `jmx_broker_telemetry`: `{ enabled: bool, scrape_interval_ms: int, capture_gc_pauses: bool, capture_thread_pool_idle: bool }`.
  - `headroom_saturation_probe`: `{ enabled: bool, stop_on_sla_breach: bool, min_request_handler_idle_pct: float }`.
- `output`: `{ directory: str, formats: list[str], baseline_comparison_file: Optional[str] }`.

### 2. Java Telemetry Rules (`java-agent/kafka-jmx-rules.yaml`)
Create a production-tuned Prometheus JMX Exporter ruleset that filters out noisy per-partition metrics and captures only high-signal sizing and headroom MBeans:
- **Throughput:** `kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec`, `BytesOutPerSec`, `MessagesInPerSec` (aggregate & per-topic).
- **Saturation / Headroom:** `kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent` and `kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent`.
- **Broker Internal Latency:** `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=(Produce|FetchConsumer|FetchFollower)` (50th, 95th, 99th percentiles).
- **JVM & GC Overhead:** `java.lang:type=GarbageCollector,name=*` (`CollectionCount`, `CollectionTime`) and `java.lang:type=Memory` (`HeapMemoryUsage`).
- Include instructions in `java-agent/README.md` for running both as a `-javaagent` on brokers and as a standalone JMX-to-HTTP sidecar when broker restarts are not allowed.

### 3. Pre-Flight Verification (`harness/preflight.py`)
Before any benchmark timer starts, execute and report pre-flight checks:
1. **Hardware & Runtime Fingerprint:** Capture `platform.machine()`, CPU count, OS release, and `librdkafka` version.
2. **NTP / Clock Skew Guard:** Query `chronyc tracking` or `ntpq -p` (with Python `ntplib` fallback). If local system clock offset exceeds `max_ntp_skew_ms` (default `2.0ms`), raise a clear warning/abort because `ReceiveTime - CreateTime` relies on synchronized clocks.
3. **JMX & Broker Reachability:** Verify HTTP 200 responses from all configured `jmx_endpoints` and validate Kafka metadata connectivity.
4. **Cluster Linking Lag Guard:** If `traffic_source.mode == "cluster_linking"`, query broker JMX `kafka.server:type=cluster-link-fetcher-manager` (or REST API) to ensure mirror lag is near zero so the benchmark measures live flow rather than historical backlog catch-up.

### 4. Passive Timestamp Consumer (`harness/consumer_worker.py`)
- Spawn configurable worker processes/threads using `confluent_kafka.Consumer`.
- Assign a unique isolated `group.id` (`k-bench-scope-<run_id>`) with `auto.offset.reset = "latest"` and `enable.auto.commit = False` so it never interferes with production consumer groups.
- For each consumed message:
  - Extract `msg.timestamp()` (specifically `TIMESTAMP_CREATE_TIME`). Warn if messages use `LOG_APPEND_TIME` (which only measures broker-to-consumer latency, not true E2E).
  - Compute `e2e_latency_ms = (time.time() * 1000.0) - create_time_ms`.
  - Record payload byte size `len(msg.value() or b"")` and key size.
- Stream aggregated 1-second time-bucketed metrics (`msg_count`, `bytes_total`, `p50`, `p95`, `p99`, `p99_9`) back to the main controller via `multiprocessing.Queue` using `HdrHistogram` for exact percentile accuracy without memory bloat.

### 5. Async JMX & OS Scraper (`harness/jmx_scraper.py`)
- Poll all `jmx_endpoints` (and optional `node_exporter_endpoints`) asynchronously every `scrape_interval_ms`.
- Parse Prometheus text exposition format cleanly without heavy external dependencies.
- Track time-series deltas for counters (`BytesInPerSec`, `CollectionTime`) and gauges (`RequestHandlerAvgIdlePercent`, `NetworkProcessorAvgIdlePercent`, OS CPU user/sys/iowait).

### 6. Headroom & Saturation Engine (`harness/headroom.py`)
Implement the mathematical model that answers "how much headroom is left?":
- **Effective Headroom %:** Computed as a weighted composite of `RequestHandlerAvgIdlePercent`, `NetworkProcessorAvgIdlePercent`, and margin to `sla_p99_latency_ms`.
- **Knee-of-the-Curve Detection:** Detect when ingress throughput increases by >10% while p99 latency spikes >50% or idle % drops below `min_request_handler_idle_pct` (default 20%).
- **Normalized Efficiency Metrics:**
  - `mb_per_sec_per_compute_unit = peak_mb_sec / compute_units`
  - `msgs_per_sec_per_compute_unit = peak_msgs_sec / compute_units`
  - `gc_ms_per_sec = total_gc_time_delta_ms / elapsed_seconds`

### 7. Interactive TUI (`harness/tui.py`) & CLI (`harness/cli.py`)
- **CLI Commands (`typer`):**
  - `k-bench-scope run --config config/default-profile.yaml` (headless execution)
  - `k-bench-scope tui --config config/default-profile.yaml` (interactive terminal dashboard)
  - `k-bench-scope compare <run_a.json> <run_b.json>` (renders a Rich comparison table showing x86 vs. z17 ratios and POC vs. IRL drift)
- **TUI Dashboard (`textual`):**
  - **Left Sidebar:** Interactive `Switch` / `Checkbox` widgets to toggle test modules (`Passive E2E`, `JMX Telemetry`, `Headroom Probe`, `NTP Check`), select `traffic_source.mode`, and edit `compute_units` before starting.
  - **Top Banner:** Live Pre-Flight status indicators (NTP Offset, JMX Status, Cluster Link Lag, Detected Arch `x86_64`/`s390x`).
- Main Panel: Live updating `Sparkline` widgets and `DataTable` showing per-second Ingress MB/s, Msgs/s, p50/p95/p99 E2E latency, and Broker Idle %.
  - Bottom Panel: Live Headroom Gauge (`ProgressBar`) and SLA status indicator. **Controls:** Start, Warmup Skip, Stop & Save Scorecard, Quit.

## 8. Scorecard & Multi-Run Comparator (`harness/scorecard.py`)

- Export a self-contained JSON report containing hardware metadata, config snapshot, time-series buckets, and summary percentiles.
- Also generate a clean Markdown summary report (`<run_id>-report.md`).
- When `--compare` is invoked on two JSON files (e.g., `x86-baseline.json` vs `z17-poc.json`, or `z17-poc.json` vs `z17-irl-live.json`), calculate:
  - **Observed Consolidation Ratio:** `(Run_B_MB_per_unit / Run_A_MB_per_unit)` and `(Run_B_Msgs_per_unit / Run_A_Msgs_per_unit)` at equivalent p99 latency.
  - **Headroom Delta:** Difference in remaining broker idle % and p99 tail latency margin.
