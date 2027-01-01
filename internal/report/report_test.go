package report

import (
	"bytes"
	"encoding/csv"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

var t0 = time.Date(2026, 11, 29, 21, 0, 0, 0, time.UTC)

func ok(x float64) window.Value { return window.Value{V: x, OK: true} }

// sample is a run with one healthy broker and one broker whose window is missing.
func sample() *run.Result {
	return &run.Result{
		RunID: "r1", Status: "complete",
		Config: &config.Config{Name: "t",
			Source:   config.Source{Mode: "observe", Generator: &config.Generator{Kind: "datagen", Config: "../lab/gen.json", ConfigSHA256: "abcdef0123456789"}},
			Clusters: map[string]*config.Cluster{"g": {EnvironmentTag: "tag", Placement: config.Placement{Observer: "isolated", Generator: "observer-host"}}},
		},
		ConfigPath: "lab/u.yaml", TestHash: "0123456789abcdef", Cluster: "g", ClusterHash: "fedcba9876543210",
		Tool:        run.Tool{Version: "understudy dev (rev x, go1.26.0, linux/arm64)"},
		WindowStart: t0, WindowEnd: t0.Add(40 * time.Second),
		E2E: run.E2E{
			Window:        consume.Summary{Records: 3900, E2E: consume.Latency{OK: true, N: 3900, Min: 0.2, P50: 1, P90: 1.2, P95: 1.5, P99: 2, P999: 3, Max: 9}},
			Seconds:       39,
			RecordsPerSec: ok(100),
		},
		Brokers: []run.EndpointBroker{
			{Endpoint: "http://b1/metrics", Coverage: run.Coverage{Attempted: 9, OK: 9},
				Window: window.Broker{ID: "1", RequestHandlerIdle: ok(0.9), RequestHandlerIdleBound: 0.001, ProduceTotalTimeMs: ok(0.5), BytesInPerSec: ok(1000)}},
			{Endpoint: "http://b2/metrics", Coverage: run.Coverage{Attempted: 9, OK: 1, Gaps: []run.Gap{{At: t0.Add(5 * time.Second), Err: "connection refused"}}},
				Window: window.Broker{ID: "2", RequestHandlerIdle: window.Value{Why: "fewer than 2 successful scrapes in the window (1)"}}},
		},
		Tunings: []kadmin.Tuning{
			{Scope: "broker", Resource: "1", Key: "num.io.threads", Value: "8", Source: "DEFAULT_CONFIG", IsDefault: true},
			{Scope: "broker", Resource: "1", Key: "min.insync.replicas", Value: "2", Source: "STATIC_BROKER_CONFIG"},
		},
		Generator:     map[string]string{"max.interval": "10"},
		GeneratorFile: "../lab/gen.json",
		Observer:      maps.Clone(consume.Settings),
	}
}

func TestMarkdownNeverTurnsMissingIntoZero(t *testing.T) {
	md := Markdown(sample())
	for _, want := range []string{
		"| 2 | 1/9 | n/a (", // broker 2's row starts with missing values
		"n/a (fewer than 2 successful scrapes in the window (1))",
		"- 21:00:05Z http://b2/metrics: connection refused", // the gap is listed
		"| Observer throughput | 100.0 records/s",
		"p50 1.00 · p90 1.20 · p95 1.50 · p99 2.00 · p99.9 3.00 · max 9.00 ms",
		"| Tool | understudy dev (rev x, go1.26.0, linux/arm64) |",
		"| broker | 1 | min.insync.replicas | 2 | STATIC_BROKER_CONFIG |",
		"| generator | gen.json | max.interval | 10 | archived generator config |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q", want)
		}
	}
	// Broker 2 has no RH idle, so the worst broker is unknown: it may be broker 2.
	if !strings.Contains(md, "| Request handler idle (worst broker) | n/a (broker 2: fewer than 2 successful scrapes in the window (1) unknown; worst of the others 0.9) |") {
		t.Errorf("worst RH idle with a missing broker must be n/a and name it")
	}
	// Broker 1's own row carries its poll-credit bound.
	if !strings.Contains(md, "| 1 | 9/9 | 1000 | n/a (") || !strings.Contains(md, "| 90.0% ± 0.1% |") {
		t.Errorf("broker 1 row should show RH idle 90.0%% ± 0.1%%")
	}
	// Defaults are left to tunings.csv.
	if strings.Contains(md, "num.io.threads") {
		t.Error("a default config appears in the non-default tunings table")
	}
}

func TestWorstOf(t *testing.T) {
	names := []string{"broker 1", "broker 2", "broker 3"}
	vals := []window.Value{ok(0.9), ok(0.7), ok(0.95)}
	if w := worstOf(names, vals, true); !w.OK || w.V != 0.7 {
		t.Errorf("smallest = %+v, want 0.7", w)
	}
	if w := worstOf(names, vals, false); !w.OK || w.V != 0.95 {
		t.Errorf("largest = %+v, want 0.95", w)
	}
	vals[1] = window.Value{Why: "gap"}
	if w := worstOf(names, vals, true); w.OK || !strings.Contains(w.Why, "broker 2: gap unknown; worst of the others 0.9") {
		t.Errorf("with a missing broker = %+v", w)
	}
	if w := worstOf(nil, nil, true); w.OK {
		t.Errorf("nothing measured = %+v", w)
	}
	if w := worstOf(names[:1], []window.Value{{Why: "gap"}}, true); w.OK || w.Why != "broker 1: gap" {
		t.Errorf("all missing = %+v", w)
	}
}

// A missing half reads n/a (why), like the other columns: never 0, never blank.
func TestHostCell(t *testing.T) {
	gap := window.Value{Why: "gap"}
	for _, c := range []struct {
		name string
		h    window.HostWindow
		want string
	}{
		{"both", window.HostWindow{Load1: ok(12.3), Cores: ok(3.1)}, "12.3 / 3.1"},
		{"load only", window.HostWindow{Load1: ok(12.3), Cores: gap}, "12.3 / n/a (gap)"},
		{"cores only", window.HostWindow{Load1: gap, Cores: ok(3.1)}, "n/a (gap) / 3.1"},
		{"neither", window.HostWindow{Load1: gap, Cores: window.Value{Why: "few"}}, "n/a (gap) / n/a (few)"},
	} {
		if got := hostCell(c.h); got != c.want {
			t.Errorf("%s: hostCell = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestSummaryCSVLeavesMissingCellsEmpty(t *testing.T) {
	r := sample()
	r.Reconcile = run.Reconciliation{BrokerBytesPerSec: window.Value{Why: "gap"}}
	rows := summary(r)
	if len(rows) != 2 || len(rows[0]) != len(rows[1]) {
		t.Fatalf("summary shape %d rows", len(rows))
	}
	got := map[string]string{}
	for i, k := range rows[0] {
		got[k] = rows[1][i]
	}
	if got["broker_topic_bytes_in_per_sec"] != "" || got["reconciliation_diff_pct"] != "" {
		t.Errorf("missing values must be empty cells: %q %q", got["broker_topic_bytes_in_per_sec"], got["reconciliation_diff_pct"])
	}
	if got["observer_records_per_sec"] != "100" || got["e2e_p99_ms"] != "2" {
		t.Errorf("summary values: %v", got)
	}
	if got["rh_idle_min"] != "" {
		t.Errorf("rh_idle_min with broker 2 unknown must be empty, got %q", got["rh_idle_min"])
	}
}

// Every output names the test, its hash and the cluster it ran on, so two results can be
// told apart and matched up as the same test.
func TestReportNamesTheTestAndCluster(t *testing.T) {
	r := sample()
	md := Markdown(r)
	for _, want := range []string{
		"| Test | t (`lab/u.yaml`, test hash `0123456789ab`) |",
		"| Cluster | g (cluster hash `fedcba987654`, tag `tag`) |",
		"| Traffic | datagen, generator config sha256 `abcdef012345` |",
		"Reproduce: `understudy run -c lab/u.yaml --cluster g`.",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q", want)
		}
	}
	rows := summary(r)
	got := map[string]string{}
	for i, k := range rows[0] {
		got[k] = rows[1][i]
	}
	for k, want := range map[string]string{"test": "t", "test_hash": "0123456789abcdef", "cluster": "g",
		"cluster_hash": "fedcba9876543210", "environment_tag": "tag", "traffic_kind": "datagen"} {
		if got[k] != want {
			t.Errorf("summary.csv %s = %q, want %q", k, got[k], want)
		}
	}
	hw := map[string]string{}
	for _, row := range hardware(r)[1:] {
		hw[row[0]+"/"+row[1]] = row[2]
	}
	if hw["cluster/placement.observer"] != "isolated" || hw["cluster/placement.generator"] != "observer-host" || hw["cluster/environment_tag"] != "tag" {
		t.Errorf("hardware.csv cluster rows = %v", hw)
	}
	// In a replay mode there is no generator: the traffic is the replay itself.
	r.Config.Source = config.Source{Mode: "mirror"}
	if got := trafficKind(r); got != "mirror" {
		t.Errorf("traffic kind in mirror mode = %q", got)
	}
}

// tunings.csv says how Understudy connected to each cluster it used: the protocol and SASL
// mechanism, as declared. Nothing about the password is recorded but the config's own fields.
func TestTuningsRecordTheConnection(t *testing.T) {
	r := sample()
	r.Config.Clusters["g"].Security = config.Security{Protocol: "SASL_SSL",
		SASL: &config.SASL{Mechanism: "SCRAM-SHA-512", Username: "bench", PasswordEnv: "BENCH_PASSWORD"}}
	r.Config.Clusters["src"] = &config.Cluster{Security: config.Security{Protocol: "PLAINTEXT"}}
	r.Replay = &run.ReplayInfo{SourceCluster: "src"}
	got := map[string]string{}
	for _, row := range tunings(r)[1:] {
		if row[0] == "client" {
			got[row[1]+" "+row[2]] = row[3] + " (" + row[4] + ")"
		}
	}
	want := map[string]string{
		"g security.protocol":   "SASL_SSL (declared)",
		"g sasl.mechanism":      "SCRAM-SHA-512 (declared)",
		"src security.protocol": "PLAINTEXT (declared)",
	}
	if !maps.Equal(got, want) {
		t.Errorf("client rows = %v, want %v", got, want)
	}
}

// keepUpSample is a mirror run: 1x passed, 2x failed.
func keepUpSample() *run.Result {
	r := sample()
	r.Config.Source = config.Source{Mode: "mirror"}
	r.Brokers, r.Nodes = nil, nil
	healthy := []run.EndpointBroker{{Endpoint: "http://b1/metrics", Coverage: run.Coverage{Attempted: 5, OK: 5},
		Window: window.Broker{ID: "1", RequestHandlerIdle: ok(0.95), ProduceTotalTimeMs: ok(0.4), UnderReplicatedMax: ok(0), ISRShrinks: ok(0)}}}
	busy := []run.EndpointBroker{{Endpoint: "http://b1/metrics", Coverage: run.Coverage{Attempted: 5, OK: 4, Gaps: []run.Gap{{At: t0.Add(70 * time.Second), Err: "timeout"}}},
		Window: window.Broker{ID: "1", RequestHandlerIdle: ok(0.1), ProduceTotalTimeMs: ok(9), UnderReplicatedMax: ok(0), ISRShrinks: ok(0)}}}
	r.KeepUp = &run.KeepUp{WarmupSeconds: 5, StepSeconds: 20, CapacityLow: 1, CapacityHigh: 2,
		Verdict: "✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.",
		Steps: []run.Step{
			{Index: 0, Multiple: 1, WindowStart: t0, WindowEnd: t0.Add(20 * time.Second),
				Send: run.SendSummary{Scheduled: 4000, Sent: 4000, Acked: 4000, BytesPerSec: 200000, ThrottledMs: ok(4200),
					Delay: consume.Latency{OK: true, N: 4000, P50: 0.5, P90: 1, P99: 1.5, Max: 3}, Ack: consume.Latency{OK: true, N: 4000, P50: 2, P90: 3, P99: 4, Max: 8}},
				E2E:     consume.Summary{Records: 4000, E2E: consume.Latency{OK: true, N: 4000, P50: 5, P90: 6, P99: 7.5, Max: 12}},
				Brokers: healthy, Verdict: run.StepVerdict{Status: "pass"}, ReaderConnections: 2,
				Host: window.HostWindow{Load1: ok(12.3), Cores: ok(3.1), CPUs: 10}},
			{Index: 1, Multiple: 2, WindowStart: t0.Add(50 * time.Second), WindowEnd: t0.Add(70 * time.Second), ReaderConnections: 3,
				Host: window.HostWindow{Load1: window.Value{Why: "no samples in the window"}, Cores: window.Value{Why: "fewer than two samples in the window"}},
				Send: run.SendSummary{Scheduled: 8000, Sent: 6000, Acked: 5900, BytesPerSec: 300000,
					ThrottledMs: window.Value{Why: "acks=0: no produce response carries a throttle"},
					Delay:       consume.Latency{OK: true, N: 6000, P50: 900, P90: 1500, P95: 1700, P99: 1800, P999: 2400, Max: 2500},
					Ack:         consume.Latency{OK: true, N: 5900, P50: 700, P90: 1200, P95: 1400, P99: 1500, P999: 2300, Max: 2400}},
				E2E:     consume.Summary{Records: 5900, E2E: consume.Latency{OK: true, N: 5900, P50: 300, P90: 600, P99: 900, Max: 1500}},
				Brokers: busy, Verdict: run.StepVerdict{Status: "fail", Reasons: []string{"E2E p99 900.0 ms is over the 100 ms threshold", "request handlers 10% idle on broker 1 (below 20%)"}}},
		},
	}
	r.Replay = &run.ReplayInfo{SourceCluster: "g", SameCluster: true, WindowRecords: 2000,
		Routes: []replay.Route{{Source: "users", Target: "users.replay", SourcePartitions: 3, TargetPartitions: 3, KeepPartition: true}},
		Producer: map[string]string{"linger.ms": "5 (ProducerLinger)", "acks": "all (RequiredAcks)",
			"client.id": "understudy-replay", "max.buffered.records": "50000 (MaxBufferedRecords)", "buffer.memory": "33554432 (MaxBufferedBytes)",
			"retries": "unlimited (RecordRetries and RecordDeliveryTimeout unset: franz-go's defaults)"},
		Reader: map[string]string{"read.ahead.bytes": "268435456 (the whole step)", "client.id": "understudy-replay-reader"}}
	return r
}

// shadowSample is keepUpSample as a shadow run: the live understudy.m1.datagen of cluster lab
// tailed into understudy-it-dst at 812 records/s, on another cluster than the target's.
func shadowSample() *run.Result {
	r := keepUpSample()
	r.Config.Source.Mode = "shadow"
	q, rate := 20.0, 812.0
	r.Replay = &run.ReplayInfo{Mode: "shadow", SourceCluster: "lab", Rack: "rack-12", QuotaPercent: &q, ArrivalPerSec: &rate,
		Routes: []replay.Route{{Source: "understudy.m1.datagen", Target: "understudy-it-dst", SourcePartitions: 6, TargetPartitions: 6, KeepPartition: true}},
		Producer: map[string]string{"linger.ms": "5 (ProducerLinger)",
			"client.id": "understudy-replay", "max.buffered.records": "50000 (MaxBufferedRecords)", "buffer.memory": "33554432 (MaxBufferedBytes)",
			"retries": "unlimited (RecordRetries and RecordDeliveryTimeout unset: franz-go's defaults)"},
		Reader: replay.TailSettings("rack-12", q)}
	return r
}

// S3: shadow has no window, so the section says what was tailed and at what rate, and the
// reader's sentence stays.
func TestKeepUpShadowReplayLine(t *testing.T) {
	md := Markdown(shadowSample())
	const want = "Tailed understudy.m1.datagen (cluster lab) into understudy-it-dst, in steps of 5 s warmup + 20 s window; the source topics received 812 records/s when preflight sampled them.\n" +
		"The replay reader opened 5 broker connections on cluster lab (one client per step; steps.csv has each step's count).\n"
	if !strings.Contains(md, want) {
		t.Errorf("report.md lacks %q", want)
	}
	if strings.Contains(md, "Replayed ") {
		t.Error("report.md of a shadow run says Replayed")
	}
}

// D8: on a live tail every condition is a delay, so shadow's note and sentence say nothing of
// mirror's looped or one-pass windows, though Load defaults shadow's loop to false.
func TestKeepUpShadowConditionsNote(t *testing.T) {
	r := shadowSample()
	loop := false
	r.Config.Source.Conditions = &config.Conditions{Loop: &loop, Events: []config.Event{{At: "8s", Pause: "3s"}}}
	md := Markdown(r)
	const note = "On a live tail every condition is a delay, timed from the start of each keep-up step's window: catch-up and broker-loss tail without them. A pause holds what arrives during it and sends it at its end; a burst holds what arrives during its compress and sends it within that compress's last into, so nothing after it moves. Jitter delays each record by up to jitterMs before either, and each partition still sends in log order. A held record is held once, whatever the multiple: its copies are made as it is sent. A hold that fills the tail's memory share pauses that partition's fetching, so the rest waits on the source and is caught up under source.quotaPercent."
	if !strings.Contains(md, "\n\n"+note+"\n\n") {
		t.Errorf("report.md lacks shadow's note as its own paragraph:\n  %q", note)
	}
	for _, s := range []string{"brings the rest forward", "Windows differ in length", "replays the window once", "one pass of the window"} {
		if strings.Contains(md, s) {
			t.Errorf("report.md of a shadow run says %q", s)
		}
	}
	if want := "Each keep-up step ran under source.conditions, timed from its window's start: pause at 8s (3s). Catch-up and broker-loss replay without them.\n"; !strings.Contains(md, want) {
		t.Errorf("report.md lacks the conditions sentence %q", want)
	}
}

func TestShadowSameClusterLine(t *testing.T) {
	const want = "\n\nThe source topics are on the target cluster, so tailing them added outbound load equal to their arrival rate (ADR-0004).\n"
	r := shadowSample()
	if md := Markdown(r); strings.Contains(md, "The source topics are on the target cluster") {
		t.Error("report.md of a source on another cluster says it is on the target's")
	}
	r.Replay.SameCluster = true
	md := Markdown(r)
	if !strings.Contains(md, want) {
		t.Errorf("report.md lacks %q", want)
	}
	if strings.Contains(md, "reading them added outbound load equal to the replay rate") {
		t.Error("report.md of a shadow run has mirror's same-cluster sentence")
	}
}

// S3: shadow adds no column to steps.csv, summary.csv or timeseries.csv; the tail's settings
// reach tunings.csv as replay-reader rows.
func TestShadowCSVsKeepTheirColumns(t *testing.T) {
	mirror, shadow := keepUpSample(), shadowSample()
	for _, c := range []struct {
		name string
		of   func(*run.Result) [][]string
	}{{"steps.csv", steps}, {"summary.csv", summary}, {"timeseries.csv", timeseries}} {
		if got, want := c.of(shadow)[0], c.of(mirror)[0]; !slices.Equal(got, want) {
			t.Errorf("%s header = %v, want mirror's %v", c.name, got, want)
		}
	}
	s := summary(shadow)
	if i := slices.Index(s[0], "mode"); i < 0 || s[1][i] != "shadow" {
		t.Errorf("summary.csv: header %v, row %v; want the mode cell %q", s[0], s[1], "shadow")
	}
	rows := map[string]string{}
	for _, row := range tunings(shadow) {
		if row[0] == "replay-reader" && row[1] == "understudy-replay-reader" {
			rows[row[2]] = row[3]
		}
	}
	if got, want := rows["client.rack"], "rack-12 (Rack)"; got != want {
		t.Errorf("tunings.csv client.rack = %q, want %q", got, want)
	}
	if got, want := rows["fetch.cap"], "20% over each partition's arrival rate, "; !strings.HasPrefix(got, want) {
		t.Errorf("tunings.csv fetch.cap = %q, want it to start %q", got, want)
	}
}

// A step measured as never throttled is a real 0: 0.0 in the report, 0 in steps.csv.
func TestMeasuredZeroThrottleIsZero(t *testing.T) {
	r := keepUpSample()
	r.KeepUp.Steps[1].Send.ThrottledMs = ok(0)
	if md := Markdown(r); !strings.Contains(md, " | 0.0 | n/a | n/a | E2E p99 900.0 ms") {
		t.Errorf("report.md has no measured 0.0 throttle cell")
	}
	rows := steps(r)
	last := rows[2][43-1] // throttled_ms, before the three lag columns
	if last != "0" {
		t.Errorf("steps.csv step 1 throttled_ms = %q, want a measured 0", last)
	}
}

func TestKeepUpOutputs(t *testing.T) {
	r := keepUpSample()
	md := Markdown(r)
	for _, want := range []string{
		"## Keep-up",
		"**✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.**",
		"Replayed 2000 records from users (cluster g) into users.replay, in steps of 5 s warmup + 20 s window.",
		"The replay reader opened 5 broker connections on cluster g (one client per step; steps.csv has each step's count).",
		"The source topics are on the target cluster",
		"| Step | Multiple | Result | Landed / sent / scheduled |",
		"| Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max |",
		"| 0 | 1x | pass | 4000 / 4000 / 4000 | 200000 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 12.00 ms | n/a (group off) | 95.0% | 0.400 ms | 12.3 / 3.1 | 4.2 | n/a | n/a |  |",
		"| Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |",
		// Step 1 has no host evidence: n/a with the reasons, never "0.0 / 0.0" and never blank.
		"| 1 | 2x | **fail** | 5900 / 6000 / 8000 | 300000 | 900.0 / 1500.0 / 1800.0 / 2500.0 ms | 700.0 / 1200.0 / 1500.0 / 2400.0 ms | 300.00 / 600.00 / 900.00 / 1500.00 ms | n/a (group off) | 10.0% | 9.000 ms | n/a (no samples in the window) / n/a (fewer than two samples in the window) | n/a (acks=0: no produce response carries a throttle) | n/a | n/a | E2E p99 900.0 ms is over the 100 ms threshold; request handlers 10% idle on broker 1 (below 20%) |",
		"| 1 (2x) | 1 | 4/5 |", // per-step broker row
		"- 21:01:10Z step 1 http://b1/metrics: timeout",
		"| producer | understudy-replay | linger.ms | 5 (ProducerLinger) |",
		"| replay-reader | understudy-replay-reader | read.ahead.bytes | 268435456 (the whole step) |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q", want)
		}
	}
	if strings.Contains(md, "## Headline") {
		t.Error("the observe headline describes one window; a keep-up report has steps instead")
	}
	rows := steps(r)
	if len(rows) != 3 {
		t.Fatalf("steps.csv has %d rows, want header + 2", len(rows))
	}
	col := map[string]int{}
	for i, h := range rows[0] {
		col[h] = i
	}
	for k, want := range map[string]string{"multiple": "2", "status": "fail", "scheduled": "8000", "sent": "6000",
		"e2e_p99_ms": "900", "rh_idle_min": "0.1", "acked": "5900", "reader_connections": "3",
		"send_delay_p50_ms": "900", "send_delay_p90_ms": "1500", "send_delay_p95_ms": "1700", "send_delay_p99_ms": "1800", "send_delay_p999_ms": "2400", "send_delay_max_ms": "2500",
		"ack_p50_ms": "700", "ack_p90_ms": "1200", "ack_p95_ms": "1400", "ack_p99_ms": "1500", "ack_p999_ms": "2300", "ack_max_ms": "2400",
		"e2e_n": "5900", "e2e_p50_ms": "300", "e2e_p90_ms": "600", "e2e_max_ms": "1500",
		"reasons": "E2E p99 900.0 ms is over the 100 ms threshold; request handlers 10% idle on broker 1 (below 20%)"} {
		i, ok := col[k]
		if !ok {
			t.Errorf("steps.csv has no %s column", k)
			continue
		}
		if got := rows[2][i]; got != want {
			t.Errorf("steps.csv step 1 %s = %q, want %q", k, got, want)
		}
	}
	// Step 0 has host evidence and a throttle: the CSV row ends with its columns, appended after reader_connections.
	// The three lag columns follow it.
	if row := rows[1]; len(row) < 54 || row[38] != "2" || row[39] != "12.3" || row[40] != "3.1" || row[41] != "10" || row[42] != "4200" {
		t.Errorf("steps.csv step 0 columns 38-42 are %q, want reader_connections 2, 12.3, 3.1, 10, throttled_ms 4200", row[38:min(43, len(row))])
	}
	// Step 1 ran with acks=0, so no response carried a throttle: an empty cell, never 0.
	if i, ok := col["throttled_ms"]; !ok || rows[2][i] != "" {
		t.Errorf("steps.csv step 1 throttled_ms = %q (column found %v), want an empty cell (acks=0)", rows[2][col["throttled_ms"]], ok)
	}
	for k, want := range map[string]string{"host_load1": "12.3", "understudy_cores": "3.1", "cpus": "10"} {
		if i, ok := col[k]; !ok || rows[1][i] != want {
			t.Errorf("steps.csv step 0 %s = %q (column found %v), want %q", k, rows[1][col[k]], ok, want)
		}
	}
	// Step 1 has none: empty cells, never 0.
	for _, k := range []string{"host_load1", "understudy_cores", "cpus"} {
		if i, ok := col[k]; !ok || rows[2][i] != "" {
			t.Errorf("steps.csv step 1 %s = %q (column found %v), want an empty cell", k, rows[2][col[k]], ok)
		}
	}
	sum := summary(r)
	got := map[string]string{}
	for i, k := range sum[0] {
		got[k] = sum[1][i]
	}
	if got["mode"] != "mirror" || got["capacity_low"] != "1" || got["capacity_high"] != "2" || !strings.HasPrefix(got["keep_up_verdict"], "✅ Sustains 1x") {
		t.Errorf("summary.csv keep-up columns = mode %q, low %q, high %q, verdict %q", got["mode"], got["capacity_low"], got["capacity_high"], got["keep_up_verdict"])
	}
	// Observe mode has no ladder: the keep-up cells are empty, never 0.
	obs := map[string]string{}
	osum := summary(sample())
	for i, k := range osum[0] {
		obs[k] = osum[1][i]
	}
	if obs["mode"] != "observe" || obs["capacity_low"] != "" || obs["capacity_high"] != "" || obs["keep_up_verdict"] != "" {
		t.Errorf("observe summary keep-up cells = %v", obs)
	}
	if len(steps(sample())) != 1 {
		t.Error("observe mode's steps.csv is just the header")
	}
}

// report.md opens with the README's verdict block, before any test's own section. Observe
// mode judges nothing, so it has no block.
func TestMarkdownOpensWithTheVerdicts(t *testing.T) {
	md := Markdown(keepUpSample())
	block := "## Verdict\n\n```\n✅ Sustains 1x the recorded window's rate and fails at 2x. p99 7.5 ms at 1x.\n```\n"
	i, k := strings.Index(md, block), strings.Index(md, "## Keep-up")
	if i < 0 || k < 0 || i > k {
		t.Errorf("report.md: verdict block at %d, keep-up section at %d; want the block first:\n%s", i, k, md)
	}
	if strings.Contains(Markdown(sample()), "## Verdict") {
		t.Error("an observe report has a verdict block")
	}

	r := keepUpSample()
	r.CatchUp = catchUpSample()
	r.BrokerLoss = brokerLossSample()
	r.NoLoss = &run.NoLoss{Verdict: "✅ No loss: every record landed."}
	md = Markdown(r)
	want := "```\n" + r.KeepUp.Verdict + "\n" + r.CatchUp.Verdict + "\n" + r.BrokerLoss.Verdict + "\n" + r.NoLoss.Verdict + "\n```\n"
	if !strings.Contains(md, want) {
		t.Errorf("verdict block should read keep-up, catch-up, broker-loss, no-loss; report.md:\n%s", clip(md))
	}
}

func TestMarkdownNamesTheRunARerunRepeats(t *testing.T) {
	r := fixture(t, "mirror rerun")
	want := "# Understudy run `" + r.RunID + "`\n\nRerun of `20261226T101500Z-m2-keepup-laptop-docker`.\n\n**Status:**"
	if md := Markdown(r); !strings.Contains(md, want) {
		t.Errorf("report.md of a rerun is missing %q; it starts %q", want, md[:min(len(md), 120)])
	}
	for name, r := range map[string]*run.Result{"keep-up": keepUpSample(), "observe": sample()} {
		if strings.Contains(Markdown(r), "Rerun of") {
			t.Errorf("%s: report.md says it is a rerun", name)
		}
	}
}

// A rerun is reproduced from the folder it repeats: `run -c` with the same file can read
// another source cluster, or run another test, under the same test hash. A run's line stays.
func TestMarkdownReproducesARerunFromItsFolder(t *testing.T) {
	const (
		rerunLine = "\nReproduce: `understudy rerun <results folder of 20261226T101500Z-m2-keepup-laptop-docker> -c lab/u.yaml --cluster g`. The test and its window come from that run's run.json, the clusters from the config file.\n"
		runLine   = "\nReproduce: `understudy run -c lab/u.yaml --cluster g`. Two runs ran the same test when their test hashes match.\n"
	)
	for name, want := range map[string]string{"mirror rerun": rerunLine, "mirror, every test": runLine, "observe complete": runLine} {
		md := Markdown(fixture(t, name))
		if _, after, ok := strings.Cut(md, "\nReproduce: "); !ok || !strings.Contains(md, want) || strings.Contains(after, "Reproduce: ") {
			t.Errorf("%s: report.md doesn't hold %q once; it has %q", name, want, "Reproduce: "+after[:min(len(after), 220)])
		}
	}
}

// The Reproduce line names the tests that were on, in the order a run does them, so it runs
// the same test. A rerun's line names none: it takes them from the recorded run.
func TestMarkdownReproducesTheTestsThatWereOn(t *testing.T) {
	for _, c := range []struct {
		named []string
		how   string
	}{
		{[]string{"broker-loss"}, "run broker-loss"},
		{[]string{"catch-up"}, "run keep-up catch-up"},
		{[]string{"broker-loss", "no-loss", "catch-up"}, "run keep-up catch-up broker-loss no-loss"},
	} {
		r := keepUpSample()
		r.Config.WithTests(c.named)
		want := "\nReproduce: `understudy " + c.how + " -c lab/u.yaml --cluster g`. "
		if md := Markdown(r); !strings.Contains(md, want) {
			t.Errorf("%q named: report.md lacks %q; it has %q", c.named, want, reproduce(md))
		}
		r.RerunOf = &run.RerunOf{RunID: "o"}
		want = "\nReproduce: `understudy rerun <results folder of o> -c lab/u.yaml --cluster g`. "
		if md := Markdown(r); !strings.Contains(md, want) {
			t.Errorf("%q named, a rerun: report.md lacks %q; it has %q", c.named, want, reproduce(md))
		}
	}
}

// reproduce is md from its Reproduce line, cut short.
func reproduce(md string) string {
	_, after, _ := strings.Cut(md, "\nReproduce: ")
	return after[:min(len(after), 160)]
}

// Broker-loss alone has no keep-up section: the baseline minute's headline, then the event.
func TestMarkdownBrokerLossAlone(t *testing.T) {
	r := fixture(t, "mirror, broker-loss alone")
	md := Markdown(r)
	for _, want := range []string{
		"| Observer throughput | 100.0 records/s, ",
		"## Broker loss\n\n**" + r.BrokerLoss.Verdict + "**\n",
		"| Recovery | 32 s (",
	} {
		if n := strings.Count(md, want); n != 1 {
			t.Errorf("report.md holds %q %d times, want once:\n%s", want, n, clip(md))
		}
	}
	for _, not := range []string{"## Keep-up", "no-loss runs through that"} {
		if strings.Contains(md, not) {
			t.Errorf("report.md of broker-loss alone says %q", not)
		}
	}
	if want := "300 s by default).\n"; !strings.Contains(md, want) {
		t.Errorf("report.md's broker-loss note doesn't end %q:\n%s", want, clip(md))
	}
	if i, j, k := strings.Index(md, "## Headline"), strings.Index(md, "## Broker loss"), strings.Index(md, "## Preflight"); !(i >= 0 && i < j && j < k) {
		t.Errorf("section order: headline %d, broker loss %d, preflight %d", i, j, k)
	}
}

// A measured run without a ladder says under Gaps what any run does: which scrapes failed, or that
// none did.
func TestMarkdownBrokerLossAloneMeasuredGaps(t *testing.T) {
	r := fixture(t, "mirror, broker-loss alone")
	for _, want := range []string{
		"## Gaps\n\nFailed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.\n\n- 21:00:05Z http://b2/metrics: connection refused\n\n## Notes\n",
		"## Gaps\n\nNone: every window scrape succeeded.\n\n## Notes\n",
	} {
		if md := Markdown(r); !strings.Contains(md, want) {
			t.Errorf("report.md of a measured broker-loss alone is missing %q:\n%s", want, clip(md))
		}
		for i := range r.Brokers { // the second time round, no scrape failed
			r.Brokers[i].Coverage.Gaps = nil
		}
	}
}

// A run without a ladder that ended before its baseline minute was measured has a zero window:
// the report describes none.
func TestMarkdownBrokerLossAloneUnmeasured(t *testing.T) {
	r := fixture(t, "mirror, broker-loss alone")
	r.WindowStart, r.WindowEnd, r.E2E = time.Time{}, time.Time{}, run.E2E{}
	r.Brokers, r.Nodes = nil, nil
	r.BrokerLoss = &run.BrokerLoss{Status: "not run", Verdict: "⚠️ Broker loss: not run: the session didn't open."}
	md := Markdown(r)
	for _, want := range []string{
		" · **Window:** not measured\n",
		"\n| Window | not measured |\n",
		"## Broker loss\n\n**" + r.BrokerLoss.Verdict + "**\n",
		"## Gaps\n\nNo window was measured.\n\n## Notes\n",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q:\n%s", want, clip(md))
		}
	}
	for _, not := range []string{"0001-01-01", "00:00:00Z", "## Headline", "every window scrape succeeded"} {
		if strings.Contains(md, not) {
			t.Errorf("report.md of an unmeasured run says %q", not)
		}
	}
}

// The broker-loss note ends with when the leadership returns. It says nothing of no-loss, with or
// without a ladder: no-loss ends soon after the last ISR is full, before the leaders move back.
func TestMarkdownBrokerLossNoteSaysNothingOfNoLoss(t *testing.T) {
	const end = " (leader.imbalance.check.interval.seconds, 300 s by default).\n"
	for _, c := range []struct {
		named  []string
		ladder bool
	}{
		{[]string{"keep-up", "broker-loss", "no-loss"}, true},
		{[]string{"keep-up", "broker-loss"}, true},
		{[]string{"broker-loss", "no-loss"}, false},
	} {
		r := keepUpSample()
		r.Config.WithTests(c.named)
		if !c.ladder {
			*r.Config.Tests.KeepUp.Enabled, r.KeepUp = false, nil
		}
		r.BrokerLoss = brokerLossSample()
		if md := Markdown(r); !strings.Contains(md, end) {
			t.Errorf("%q named: report.md's broker-loss note doesn't end %q:\n%s", c.named, end, clip(md))
		}
	}
}

// A run that measured no window describes none: no time in the year 0001, no headline, and no claim
// that every scrape succeeded. That is a start that failed, in any mode, a ladder that finished no
// step, and observe mode stopped before two scrapes of its window.
func TestMarkdownWithoutAWindow(t *testing.T) {
	refused := keepUpSample() // the ladder was on, and preflight refused the run
	refused.Status, refused.KeepUp = "failed", nil
	refused.WindowStart, refused.WindowEnd, refused.E2E = time.Time{}, time.Time{}, run.E2E{}
	stopped := keepUpSample() // a signal in step 0
	stopped.Status, stopped.KeepUp.Steps = "aborted", nil
	stopped.WindowStart, stopped.WindowEnd, stopped.E2E = time.Time{}, time.Time{}, run.E2E{}
	inWarmup := sample() // observe's window then ends where it would have started
	inWarmup.Status, inWarmup.WindowEnd = "aborted", inWarmup.WindowStart
	for i := range inWarmup.Brokers {
		inWarmup.Brokers[i].Coverage = run.Coverage{}
	}
	for _, c := range []struct {
		name string
		r    *run.Result
	}{
		{"observe, the start failed", fixture(t, "observe failed")},
		{"a ladder, preflight refused", refused},
		{"a ladder, stopped in step 0", stopped},
		{"a ladder, failed before step 0 ended", fixture(t, "mirror failed")},
		{"observe, stopped in the warmup", inWarmup},
	} {
		md := Markdown(c.r)
		for _, want := range []string{
			" · **Window:** not measured\n",
			"\n| Window | not measured |\n",
			"## Gaps\n\nNo window was measured.\n\n## Notes\n",
		} {
			if !strings.Contains(md, want) {
				t.Errorf("%s: report.md is missing %q:\n%s", c.name, want, clip(md))
			}
		}
		for _, not := range []string{"0001-01-01", "00:00:00Z", "## Headline", "every window scrape succeeded"} {
			if strings.Contains(md, not) {
				t.Errorf("%s: report.md says %q", c.name, not)
			}
		}
	}

	// One scrape of the window is no window, and when it failed the gap is still listed.
	inWarmup.Brokers[1].Coverage = run.Coverage{Attempted: 1, Gaps: []run.Gap{{At: t0, Err: "connection refused"}}}
	if md := Markdown(inWarmup); !strings.Contains(md, "## Gaps\n\nFailed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.\n\n- 21:00:00Z http://b2/metrics: connection refused\n\n## Notes\n") {
		t.Errorf("report.md without a window doesn't list the failed scrape:\n%s", clip(md))
	}
}

// The status line has a label for the isolation and for the clock only when run.json holds a value:
// preflight can fail before it has either, and a replay that never began has the isolation alone.
func TestMarkdownStatusLine(t *testing.T) {
	for _, c := range []struct{ tag, clock, want string }{
		{"isolated", "single-clock", " · **Isolation:** isolated · **E2E clock:** single-clock"},
		{"contended", "", " · **Isolation:** contended"},
		{"", "single-clock", " · **E2E clock:** single-clock"},
		{"", "", ""},
	} {
		r := sample()
		r.Preflight.Isolation.Tag, r.E2E.Clock.Status = c.tag, c.clock
		want := "\n**Status:** complete · **Window:** 40 s" + c.want + "\n"
		if md := Markdown(r); !strings.Contains(md, want) {
			t.Errorf("isolation %q, clock %q: report.md is missing %q:\n%s", c.tag, c.clock, want, clip(md))
		}
	}
}

// The request-handler pools are those of the measured windows: the run's own or, with a ladder, each
// step's. When none is known, report.md says nothing of a pool. A broker whose exporter has neither
// metric still has a pool's name in run.json, the last one looked for: no idle value came from it.
func TestMarkdownNamesTheRequestHandlerPools(t *testing.T) {
	const broker, all = "BrokerRequestHandlerAvgIdlePercent", "RequestHandlerAvgIdlePercent"
	ladder := keepUpSample()
	ladder.KeepUp.Steps[0].Brokers[0].Window.RequestHandlerPool = broker
	mixed := keepUpSample()
	mixed.KeepUp.Steps[0].Brokers[0].Window.RequestHandlerPool = broker
	mixed.KeepUp.Steps[1].Brokers[0].Window.RequestHandlerPool = all
	observe := sample()
	observe.Brokers[0].Window.RequestHandlerPool = all
	unread := keepUpSample()
	for _, s := range unread.KeepUp.Steps {
		s.Brokers[0].Window.RequestHandlerPool, s.Brokers[0].Window.RequestHandlerIdle = all, unknown("not in the first scrape")
	}
	oneRead := sample() // its second broker has no idle value
	oneRead.Brokers[0].Window.RequestHandlerPool, oneRead.Brokers[1].Window.RequestHandlerPool = broker, all
	for _, c := range []struct {
		name string
		r    *run.Result
		want string // between the Brokers table and the Nodes heading
	}{
		{"a ladder", ladder, "\n\nRequest-handler pool used: " + broker + ".\n\n## Nodes\n"},
		{"a ladder, two pools", mixed, "\n\nRequest-handler pool used: " + broker + ", " + all + ".\n\n## Nodes\n"},
		{"one window", observe, "\n\nRequest-handler pool used: " + all + ".\n\n## Nodes\n"},
		{"a ladder, none known", keepUpSample(), " |\n\n## Nodes\n"},
		{"one window, none known", sample(), " |\n\n## Nodes\n"},
		{"a ladder, no idle value read", unread, " |\n\n## Nodes\n"},
		{"one window, one broker's idle value read", oneRead, "\n\nRequest-handler pool used: " + broker + ".\n\n## Nodes\n"},
	} {
		if md := Markdown(c.r); !strings.Contains(md, c.want) {
			t.Errorf("%s: report.md is missing %q:\n%s", c.name, c.want, clip(md))
		}
	}
}

// With a ladder the brokers' and nodes' facts are in its steps. hardware.csv has each endpoint's
// once, from the first step that could name the broker or the node, and never a node of 0 CPUs.
func TestHardwareCSVAfterALadder(t *testing.T) {
	r := keepUpSample()
	broker := func(ep, id, jvm string) run.EndpointBroker {
		return run.EndpointBroker{Endpoint: ep, Window: window.Broker{ID: id, JVM: jvm}}
	}
	node := func(ep string, w window.Node) run.EndpointNode { return run.EndpointNode{Endpoint: ep, Window: w} }
	n1 := window.Node{Nodename: "n1", Machine: "s390x", Release: "5.14", OS: "RHEL 9", CPUs: 4, MemTotalBytes: ok(8589934592)}
	unknownNode := window.Node{MemTotalBytes: unknown("no successful scrape")}
	r.KeepUp.Steps[0].Brokers = []run.EndpointBroker{broker("http://b1/metrics", "1", "IBM J9 17"), broker("http://b2/metrics", "", "")}
	r.KeepUp.Steps[1].Brokers = []run.EndpointBroker{broker("http://b1/metrics", "1", "IBM J9 17"), broker("http://b2/metrics", "2", "IBM J9 21")}
	r.KeepUp.Steps[0].Nodes = []run.EndpointNode{node("http://n1/metrics", n1), node("http://n2/metrics", unknownNode)}
	r.KeepUp.Steps[1].Nodes = []run.EndpointNode{node("http://n1/metrics", unknownNode), node("http://n2/metrics", unknownNode)}
	const jmx, exporter = "detected (jmx_exporter jvm_runtime_info)", "detected (node_exporter)"
	want := [][]string{
		{"broker:1", "jvm", "IBM J9 17", jmx},
		{"broker:1", "jmx_endpoint", "http://b1/metrics", "declared"},
		{"broker:2", "jvm", "IBM J9 21", jmx},
		{"broker:2", "jmx_endpoint", "http://b2/metrics", "declared"},
		{"node:n1", "machine", "s390x", exporter},
		{"node:n1", "kernel", "5.14", exporter},
		{"node:n1", "os", "RHEL 9", exporter},
		{"node:n1", "cpus", "4", exporter},
		{"node:n1", "mem_total_bytes", "8589934592", exporter},
		{"node:n1", "endpoint", "http://n1/metrics", "declared"},
		{"node:", "endpoint", "http://n2/metrics", "declared"}, // it never answered
	}
	var got [][]string
	for _, row := range hardware(r)[1:] {
		if strings.HasPrefix(row[0], "broker:") || strings.HasPrefix(row[0], "node:") {
			got = append(got, row)
		}
	}
	if !slices.EqualFunc(got, want, slices.Equal[[]string]) {
		t.Errorf("hardware.csv's broker and node rows = %q\nwant %q", got, want)
	}
}

// Broker-loss and no-loss without a ladder: no-loss's verdict, with what it covered, is at the top,
// there is no keep-up section, and the Reproduce line names the two tests.
func TestMarkdownBrokerLossAndNoLoss(t *testing.T) {
	r := fixture(t, "mirror, broker-loss and no-loss")
	md := Markdown(r)
	for _, want := range []string{
		"## Verdict\n\n```\n" + r.BrokerLoss.Verdict + "\n" +
			"✅ No records lost, duplicated or out of order within a partition (25000 checked at 1× traffic only, 990 of them after broker 2 left; 4 failed sends aren't counted).\n```\n",
		"\nReproduce: `understudy run broker-loss no-loss -c lab/u.yaml --cluster g`. ",
	} {
		if n := strings.Count(md, want); n != 1 {
			t.Errorf("report.md holds %q %d times, want once:\n%s", want, n, clip(md))
		}
	}
	for _, not := range []string{"## Keep-up", "no-loss runs through that"} {
		if strings.Contains(md, not) {
			t.Errorf("report.md of a run without a ladder says %q", not)
		}
	}
}

// brokerLossSample is a degraded broker-loss: broker 2 dropped out of its ISRs at the clock
// start, left the broker list 2.4 s later, was back 20 s in and had its full ISR at 31.5 s.
func brokerLossSample() *run.BrokerLoss {
	left := t0.Add(10 * time.Minute)
	at := func(s float64) time.Time { return left.Add(time.Duration(s * float64(time.Second))) }
	broker, asked := int32(2), int32(2)
	urp, dropped := 6.0, left
	recovery, out := 31.5, 17.6
	return &run.BrokerLoss{
		Status: "degraded", Verdict: "⚠️ Broker loss: degraded. Recovered in 32 s.",
		Broker: &asked, LeftBroker: &broker, ConfirmedBy: "prompt",
		ConfirmedAt: at(-1.5), IsrDroppedAt: &dropped, DetectedAt: at(2.4), LeftAt: left,
		ReturnedAt: at(20), IsrFullAt: at(31.5), EndedAt: at(36.5),
		RecoverySeconds: &recovery, OutSeconds: &out, LimitSeconds: 240, RecoveryThresholdSeconds: 120,
		BaselineP99Ms: ok(5.2), PeakP99Ms: ok(180.4), P99ThresholdMs: 100, SecondsOverP99: 12, LongestNoReadSeconds: 3,
		Sends:           run.BrokerLossSends{Scheduled: 1010, Sent: 1000, Acked: 990, Failed: 4, FirstError: "record too large"},
		PartitionsShort: 1, UrpPeak: &urp, PollIntervalMs: 1000, PollErrors: 2, LongestPollGapSeconds: 2,
		OtherBrokersLeft: []int32{1, 3},
		Host:             window.HostWindow{Load1: ok(2), Cores: ok(4)},
	}
}

const brokerLossNote = "Understudy restarted nothing: the operator did, and Understudy watched. It reads cluster metadata every second, uncached, and starts the clock at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Full ISR means every partition of the replayAs topics, not the cluster's other topics; the scraped under-replicated count is beside it. Failed sends count only non-retriable errors: the producer retries the rest without limit, so a broker going away delays sends rather than failing them. Leadership stays off the restarted broker until the cluster's preferred-leader election runs (leader.imbalance.check.interval.seconds, 300 s by default)."

func TestMarkdownBrokerLoss(t *testing.T) {
	r := keepUpSample()
	if strings.Contains(Markdown(r), "## Broker loss") {
		t.Error("no broker-loss result: no section")
	}

	r.CatchUp = catchUpSample()
	r.BrokerLoss = brokerLossSample()
	r.BrokerLoss.Reasons = []string{"p99 stayed over 100 ms for 12 s"}
	md := Markdown(r)
	for _, want := range []string{
		"## Broker loss\n\n**" + r.BrokerLoss.Verdict + "**\n\n| t (s) | Event | Source |\n|---|---|---|\n" +
			"| -1.5 | confirmed (prompt) | operator |\n" +
			"| +0.0 | broker 2 out of every ISR it replicates | metadata |\n" +
			"| +2.4 | broker 2 gone from the broker list | metadata |\n" +
			"| +20.0 | broker 2 back in the broker list | metadata |\n" +
			"| +31.5 | every replayAs partition has its full ISR | metadata |\n" +
			"| +36.5 | measurement ended | Understudy |\n\n" +
			"| Row | Value |\n|---|---|\n",
		"| Status | degraded |",
		"| Broker | 2 (asked: 2) |",
		"| Recovery | 32 s (threshold 120 s; watched up to 240 s) |",
		"| Out of the broker list | 17.6 s |",
		"| E2E p99 | baseline 5 ms; peak 180 ms; 12 s over 100 ms |",
		"| No reads | longest run 3 s |",
		"| Sends in the event | 1000 sent, 990 acked, 4 failed of 1010 scheduled; first error record too large |",
		"| Partitions short at the end | 1 |",
		"| URP peak (scrape) | 6 |",
		"| Metadata polls | every 1000 ms; 2 failed; longest gap 2.0 s |",
		"| Other brokers left | 1, 3 |",
		"| Host | 2.0 / 4.0 |",
		"\n- p99 stayed over 100 ms for 12 s\n",
		"\n" + brokerLossNote + "\n",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q:\n%s", want, clip(md))
		}
	}
	if i, j, k, l := strings.Index(md, "## Keep-up"), strings.Index(md, "## Catch-up"), strings.Index(md, "## Broker loss"), strings.Index(md, "## Preflight"); !(i < j && j < k && k < l) {
		t.Errorf("section order: keep-up %d, catch-up %d, broker loss %d, preflight %d", i, j, k, l)
	}

	// No ISR drop: the clock started at the broker list, and the row is omitted.
	r.BrokerLoss.IsrDroppedAt = nil
	r.BrokerLoss.LeftAt = r.BrokerLoss.DetectedAt
	md = Markdown(r)
	if strings.Contains(md, "| broker 2 out of every ISR it replicates |") || !strings.Contains(md, "| +0.0 | broker 2 gone from the broker list | metadata |") {
		t.Errorf("no ISR drop: the row should be omitted and the list absence be t = 0:\n%s", clip(md))
	}

	// A recovery that wasn't reached, a broker that never left, a first-to-leave ask, no scrape.
	r.BrokerLoss = brokerLossSample()
	r.BrokerLoss.RecoverySeconds, r.BrokerLoss.OutSeconds, r.BrokerLoss.UrpPeak = nil, nil, nil
	r.BrokerLoss.Broker, r.BrokerLoss.OtherBrokersLeft = nil, nil
	r.BrokerLoss.IsrFullAt = time.Time{}
	md = Markdown(r)
	for _, want := range []string{
		"| Recovery | n/a (not reached) (threshold 120 s; watched up to 240 s) |",
		"| Out of the broker list | n/a (never returned) |",
		"| Broker | 2 (asked: the first to leave) |",
		"| URP peak (scrape) | n/a (no scrape) |",
		"| Other brokers left | none |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q:\n%s", want, clip(md))
		}
	}
	if strings.Contains(md, "full ISR |") {
		t.Errorf("no full ISR time: the row should be omitted:\n%s", clip(md))
	}

	// No broker left, whichever was asked for: nobody is said to have restarted one, and nothing is
	// said of a restarted broker's leadership.
	r.BrokerLoss.LeftBroker = nil
	two := int32(2)
	for _, c := range []struct {
		broker *int32
		asked  string
	}{{nil, "the first to leave"}, {&two, "2"}} {
		r.BrokerLoss.Broker = c.broker
		md = Markdown(r)
		for _, want := range []string{
			"| Broker | n/a (no broker left) (asked: " + c.asked + ") |",
			"\nUnderstudy restarts nothing; no broker left while it watched. It reads cluster metadata every second, uncached, ",
			", so a broker going away delays sends rather than failing them.\n",
		} {
			if !strings.Contains(md, want) {
				t.Errorf("no broker left, asked: %s: report.md is missing %q:\n%s", c.asked, want, clip(md))
			}
		}
		for _, not := range []string{"the operator did", "Leadership", "no-loss runs through that"} {
			if strings.Contains(md, not) {
				t.Errorf("no broker left, asked: %s: report.md says %q:\n%s", c.asked, not, clip(md))
			}
		}
	}

	// Unknown p99 values say why, never 0.
	r.BrokerLoss.BaselineP99Ms, r.BrokerLoss.PeakP99Ms = unknown("no reads"), unknown("no reads")
	if md = Markdown(r); !strings.Contains(md, "| E2E p99 | baseline n/a (no reads); peak n/a (no reads); 12 s over 100 ms |") {
		t.Errorf("unknown p99:\n%s", clip(md))
	}
}

func TestMarkdownBrokerLossNotRun(t *testing.T) {
	r := keepUpSample()
	r.BrokerLoss = &run.BrokerLoss{Status: "not run", Verdict: "⚠️ Broker loss: not run: catch-up never passed.", Reasons: []string{"catch-up never passed"}}
	md := Markdown(r)
	if !strings.Contains(md, "## Broker loss\n\n**"+r.BrokerLoss.Verdict+"**\n") {
		t.Errorf("not run: missing the verdict line:\n%s", clip(md))
	}
	for _, not := range []string{"| t (s) |", "| Row | Value |", "- catch-up never passed", brokerLossNote} {
		if strings.Contains(md, not) {
			t.Errorf("not run must not contain %q", not)
		}
	}
}

// catchUpSample is a catch-up that passed: a 20 minute backlog built at 2x, drained in 2 min.
func catchUpSample() *run.CatchUp {
	return &run.CatchUp{
		Status: "pass", Verdict: "✅ Catch-up: drained a 20 min backlog in 2 min.",
		BacklogMinutes: 20, BuildMultiple: 2, PeakRate: 1000,
		BacklogRecords: ok(1200000), BaselineLag: ok(150),
		Rejoined: t0, Ready: t0.Add(4200 * time.Millisecond), Ended: t0.Add(200 * time.Second),
		RejoinSeconds: 4.2, Rebalances: 1,
		DrainSeconds: ok(120), LimitSeconds: 3600, ResolutionSeconds: 35,
		ReadPerSec: 10000, ThrottledMs: ok(6000), DeletedUnread: 0,
		Host: window.HostWindow{Load1: ok(3.5), Cores: ok(1.5), CPUs: 10},
	}
}

// clip is the start of a report, enough to see what a failing assertion was looking at.
func clip(md string) string {
	if len(md) > 1200 {
		return md[:1200] + "\n..."
	}
	return md
}

const catchUpNote = "Understudy's consumer group drops what it reads, so the drain time is how fast the cluster hands a backlog to a consumer that does no work: a best case for a real application, which also processes what it reads."

func TestMarkdownCatchUp(t *testing.T) {
	r := keepUpSample()
	if strings.Contains(Markdown(r), "## Catch-up") {
		t.Error("no catch-up result: no section")
	}

	r.CatchUp = catchUpSample()
	r.CatchUp.Reasons = []string{"a broker throttled it"}
	md := Markdown(r)
	for _, want := range []string{
		"## Catch-up\n\n**" + r.CatchUp.Verdict + "**\n\n| Measure | Value |\n|---|---|\n",
		"| Status | pass |",
		"| Backlog | 1,200,000 records (20 min at the peak; 20 min asked, built at 2x) |",
		"| Baseline lag | 150 records |",
		"| Rejoin | 4.2 s; 1 rebalances after ready |",
		"| Drain | 2 min (limit 1 h; resolution 35 s) |",
		"| Read rate | 10000 records/s |",
		"| Consumer throttled | 5% of the drain (busiest broker) |",
		"| Deleted unread | 0 records |",
		"| Host | 3.5 / 1.5 |",
		"\n- a broker throttled it\n",
		"\n" + catchUpNote + "\n",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q:\n%s", want, clip(md))
		}
	}
	if i, j, k := strings.Index(md, "## Keep-up"), strings.Index(md, "## Catch-up"), strings.Index(md, "## Preflight"); !(i < j && j < k) {
		t.Errorf("section order: keep-up %d, catch-up %d, preflight %d", i, j, k)
	}
}

func TestMarkdownCatchUpNotRun(t *testing.T) {
	r := keepUpSample()
	r.CatchUp = &run.CatchUp{Status: "not run", Verdict: "⚠️ Catch-up: not run: keep-up never passed.", Reasons: []string{"keep-up never passed"}}
	md := Markdown(r)
	if !strings.Contains(md, "## Catch-up\n\n**⚠️ Catch-up: not run: keep-up never passed.**\n\n") {
		t.Errorf("not run: the section should hold the verdict line:\n%s", clip(md))
	}
	for _, not := range []string{"| Backlog |", "| Drain |", "- keep-up never passed", catchUpNote} {
		if strings.Contains(md, not) {
			t.Errorf("not run: report.md has %q", not)
		}
	}
}

func TestMarkdownCatchUpUnknowns(t *testing.T) {
	r := keepUpSample()
	r.CatchUp = catchUpSample()
	r.CatchUp.Status = "inconclusive"
	r.CatchUp.DrainSeconds = unknown("the lag never fell to the baseline")
	r.CatchUp.BacklogRecords = unknown("lag couldn't be read")
	r.CatchUp.BaselineLag = unknown("no samples")
	r.CatchUp.Host = window.HostWindow{Load1: unknown("no samples"), Cores: unknown("few samples")}
	md := Markdown(r)
	for _, want := range []string{
		"| Drain | n/a (the lag never fell to the baseline) (limit 1 h; resolution 35 s) |",
		"| Baseline lag | n/a (no samples) |",
		"| Backlog | n/a (lag couldn't be read) (20 min asked, built at 2x) |",
		"| Host | n/a (no samples) / n/a (few samples) |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q:\n%s", want, clip(md))
		}
	}
}

// Consumer throttled is a share of the drain when it finished, and of the interval the
// throttle was measured over (rejoin to end) when it didn't.
func TestMarkdownCatchUpThrottledDenominator(t *testing.T) {
	row := func(c *run.CatchUp) string {
		r := keepUpSample()
		r.CatchUp = c
		for _, l := range strings.Split(Markdown(r), "\n") {
			if strings.HasPrefix(l, "| Consumer throttled |") {
				return l
			}
		}
		return "(no row)"
	}

	c := catchUpSample() // 6000 ms over a 120 s drain: 5%
	c.Ended = t0.Add(600 * time.Second)
	if got, want := row(c), "| Consumer throttled | 5% of the drain (busiest broker) |"; got != want {
		t.Errorf("drained: %q, want %q", got, want)
	}

	c = catchUpSample() // no drain: 10000 ms over rejoin to end (200 s) is 5%
	c.DrainSeconds = unknown("did not drain")
	c.ThrottledMs = ok(10000)
	if got, want := row(c), "| Consumer throttled | 5% of the drain (busiest broker) |"; got != want {
		t.Errorf("undrained: %q, want %q", got, want)
	}

	c = catchUpSample()
	c.DrainSeconds = unknown("did not drain")
	c.Ended = time.Time{}
	if got, want := row(c), "| Consumer throttled | n/a (the drain interval is unknown) |"; got != want {
		t.Errorf("no interval: %q, want %q", got, want)
	}

	c = catchUpSample()
	c.ThrottledMs = unknown("no members")
	if got, want := row(c), "| Consumer throttled | n/a (no members) |"; got != want {
		t.Errorf("unknown throttle: %q, want %q", got, want)
	}
}

// catchUpSection is the report's catch-up section, its heading up to the next one.
func catchUpSection(md string) string {
	i := strings.Index(md, "## Catch-up\n")
	if i < 0 {
		return ""
	}
	sec := md[i:]
	if j := strings.Index(sec, "\n## "); j >= 0 {
		sec = sec[:j+1]
	}
	return sec
}

// catchUpRow is the catch-up section's table row named name.
func catchUpRow(md, name string) string {
	for _, l := range strings.Split(catchUpSection(md), "\n") {
		if strings.HasPrefix(l, "| "+name+" |") {
			return l
		}
	}
	return "(no " + name + " row)"
}

// The Drain row is never finer than the sampling, as the verdict line above it isn't: a
// drain at or under one resolution reads "under" it (anti-goal 2).
func TestMarkdownCatchUpDrainNeverFinerThanTheResolution(t *testing.T) {
	for _, c := range []struct {
		drain float64
		want  string
	}{
		{1.37, "| Drain | under 6 s (limit 1 h; resolution 6 s) |"},
		{6, "| Drain | under 6 s (limit 1 h; resolution 6 s) |"},
		{7, "| Drain | 7 s (limit 1 h; resolution 6 s) |"},
	} {
		r := keepUpSample()
		r.CatchUp = catchUpSample()
		r.CatchUp.DrainSeconds, r.CatchUp.ResolutionSeconds = ok(c.drain), 6
		if got := catchUpRow(Markdown(r), "Drain"); got != c.want {
			t.Errorf("drain %v s: %q, want %q", c.drain, got, c.want)
		}
	}
}

// A catch-up that stopped early leaves what it never reached at zero. The table prints no
// number for any of it, and every n/a says why: the phase that didn't run, or the value's
// own reason. Each fixture is what engine.catchUp leaves on one early way out.
func TestMarkdownCatchUpSaysWhatWasntMeasured(t *testing.T) {
	// Stopped in the baseline (a reset or replay error, or a signal): only what catch-up sets
	// before its phases, the baseline's start and the end.
	early := func(mod func(*run.CatchUp)) *run.CatchUp {
		c := &run.CatchUp{Status: "inconclusive", Verdict: "⚠️ Catch-up: replay error during the baseline: boom.",
			BacklogMinutes: 20, BuildMultiple: 2, PeakRate: 1000, BacklogTargetRecords: 1_200_000,
			BaselineStarted: t0, Ended: t0.Add(10 * time.Second),
			DrainSeconds: unknown("not drained"), LimitSeconds: 3600, ResolutionSeconds: 35}
		if mod != nil {
			mod(c)
		}
		return c
	}
	const noDrain = "n/a (the drain didn't start)"
	beforeTheRejoin := map[string]string{
		"Backlog":            noDrain + " (20 min asked, built at 2x)",
		"Rejoin":             noDrain,
		"Drain":              noDrain + " (limit 1 h; resolution 35 s)",
		"Read rate":          noDrain,
		"Consumer throttled": noDrain,
		"Deleted unread":     noDrain,
		"Host":               noDrain,
	}
	with := func(base map[string]string, more map[string]string) map[string]string {
		out := maps.Clone(base)
		maps.Copy(out, more)
		return out
	}
	for _, c := range []struct {
		name string
		cu   *run.CatchUp
		want map[string]string // row: value
	}{
		{"stopped in the baseline", early(nil),
			with(beforeTheRejoin, map[string]string{"Baseline lag": "n/a (the baseline didn't finish)"})},
		{"baseline unreadable", early(func(c *run.CatchUp) { c.BaselineLag = unknown("no lag sample in the baseline minute") }),
			with(beforeTheRejoin, map[string]string{"Baseline lag": "n/a (no lag sample in the baseline minute)"})},
		{"stopped in the build", early(func(c *run.CatchUp) { c.BaselineLag, c.Stopped = ok(150), t0.Add(5*time.Second) }),
			with(beforeTheRejoin, map[string]string{"Baseline lag": "150 records"})},
		// The rejoin's sample was taken and the drain phase's window measured, but the group
		// never came back: no rejoin time, no drain.
		{"rejoin failed", early(func(c *run.CatchUp) {
			c.BaselineLag, c.Stopped, c.Rejoined, c.Ended = ok(150), t0.Add(5*time.Second), t0.Add(65*time.Second), t0.Add(95*time.Second)
			c.BacklogRecords, c.ThrottledMs, c.ReadPerSec = ok(1_200_000), ok(0), 12
			c.Host = window.HostWindow{Load1: ok(3.5), Cores: ok(1.5), CPUs: 10}
		}), map[string]string{
			"Backlog":            "1,200,000 records (20 min at the peak; 20 min asked, built at 2x)",
			"Baseline lag":       "150 records",
			"Rejoin":             "n/a (the rejoin didn't finish)",
			"Drain":              "n/a (the rejoin didn't finish) (limit 1 h; resolution 35 s)",
			"Read rate":          "12 records/s",
			"Consumer throttled": "0% of the drain (busiest broker)",
			"Deleted unread":     "0 records",
			"Host":               "3.5 / 1.5",
		}},
		// The rejoin's sample is the one that sees deletions (past it the members commit from the
		// log start), so without it a 0 isn't a measure. A drain tick that saw some still is.
		{"rejoin sample unreadable", func() *run.CatchUp { c := catchUpSample(); c.BacklogRecords = unknown("timed out"); return c }(),
			map[string]string{"Backlog": "n/a (timed out) (20 min asked, built at 2x)", "Deleted unread": "n/a (timed out)"}},
		{"rejoin sample unreadable, a drain tick saw deletions", func() *run.CatchUp {
			c := catchUpSample()
			c.BacklogRecords, c.DeletedUnread = unknown("timed out"), 7
			return c
		}(), map[string]string{"Deleted unread": "7 records"}},
	} {
		r := keepUpSample()
		r.CatchUp = c.cu
		md := Markdown(r)
		for row, want := range c.want {
			if got, want := catchUpRow(md, row), "| "+row+" | "+want+" |"; got != want {
				t.Errorf("%s: %q, want %q", c.name, got, want)
			}
		}
		if sec := catchUpSection(md); sec == "" || strings.Contains(sec, "n/a ()") {
			t.Errorf("%s: no section, or an n/a without its reason:\n%s", c.name, sec)
		}
	}
}

func TestSummaryCSVBrokerLossColumns(t *testing.T) {
	cells := func(r *run.Result) (head []string, last map[string]string) {
		rows := summary(r)
		last = map[string]string{}
		for i, k := range rows[0] {
			last[k] = rows[1][i]
		}
		return rows[0], last
	}

	r := keepUpSample()
	r.BrokerLoss = brokerLossSample()
	head, got := cells(r)
	n := len(head)
	if g := strings.Join(head[n-3:], ","); g != "broker_loss_status,broker_loss_recovery_seconds,broker_loss_peak_p99_ms" {
		t.Fatalf("summary.csv ends with columns %q", g)
	}
	if got["broker_loss_status"] != "degraded" || got["broker_loss_recovery_seconds"] != "31.5" || got["broker_loss_peak_p99_ms"] != "180.4" {
		t.Errorf("broker-loss cells = %q, %q, %q", got["broker_loss_status"], got["broker_loss_recovery_seconds"], got["broker_loss_peak_p99_ms"])
	}

	r.BrokerLoss.RecoverySeconds, r.BrokerLoss.PeakP99Ms = nil, unknown("no reads")
	if _, got = cells(r); got["broker_loss_status"] != "degraded" || got["broker_loss_recovery_seconds"] != "" || got["broker_loss_peak_p99_ms"] != "" {
		t.Errorf("unknown values: cells = %q, %q, %q; want degraded and empty", got["broker_loss_status"], got["broker_loss_recovery_seconds"], got["broker_loss_peak_p99_ms"])
	}

	r.BrokerLoss = nil
	if head, got = cells(r); len(head) != n || got["broker_loss_status"] != "" || got["broker_loss_recovery_seconds"] != "" || got["broker_loss_peak_p99_ms"] != "" {
		t.Errorf("no broker-loss: %d columns (want %d), cells %q, %q, %q; want empty", len(head), n,
			got["broker_loss_status"], got["broker_loss_recovery_seconds"], got["broker_loss_peak_p99_ms"])
	}
}

func TestSummaryCSVCatchUpColumns(t *testing.T) {
	cells := func(r *run.Result) (head []string, last map[string]string) {
		rows := summary(r)
		last = map[string]string{}
		for i, k := range rows[0] {
			last[k] = rows[1][i]
		}
		return rows[0], last
	}

	r := keepUpSample()
	r.CatchUp = catchUpSample()
	head, got := cells(r)
	n := len(head)
	// The drain stays raw, as in run.json, with the resolution beside it: a spreadsheet's 1.37
	// must not stand alone when the sampling can't resolve under 6 s (R11).
	// Broker-loss's three columns follow catch-up's, appended and never reordered.
	if g := strings.Join(head[n-6:n-3], ","); g != "catch_up_status,catch_up_drain_seconds,catch_up_resolution_seconds" {
		t.Fatalf("summary.csv's columns before broker-loss's are %q", g)
	}
	if got["catch_up_status"] != "pass" || got["catch_up_drain_seconds"] != "120" || got["catch_up_resolution_seconds"] != "35" {
		t.Errorf("catch-up cells = %q, %q, %q", got["catch_up_status"], got["catch_up_drain_seconds"], got["catch_up_resolution_seconds"])
	}

	r.CatchUp.DrainSeconds, r.CatchUp.ResolutionSeconds = ok(1.37), 6
	if _, got = cells(r); got["catch_up_drain_seconds"] != "1.37" || got["catch_up_resolution_seconds"] != "6" {
		t.Errorf("a drain under the resolution: cells %q, %q; want it raw beside the resolution", got["catch_up_drain_seconds"], got["catch_up_resolution_seconds"])
	}

	r.CatchUp.DrainSeconds = unknown("did not drain")
	if _, got = cells(r); got["catch_up_status"] != "pass" || got["catch_up_drain_seconds"] != "" {
		t.Errorf("unknown drain: cells = %q, %q; want pass and empty", got["catch_up_status"], got["catch_up_drain_seconds"])
	}

	r.CatchUp = nil
	if head, got = cells(r); len(head) != n || got["catch_up_status"] != "" || got["catch_up_drain_seconds"] != "" || got["catch_up_resolution_seconds"] != "" {
		t.Errorf("no catch-up: %d columns (want %d), cells %q, %q, %q; want empty", len(head), n,
			got["catch_up_status"], got["catch_up_drain_seconds"], got["catch_up_resolution_seconds"])
	}
}

// A result built from uncommitted code can't be traced to a commit, so it says so.
func TestDirtyBuildIsStamped(t *testing.T) {
	r := sample()
	r.Tool.Version = "understudy dev (rev abc123+dirty, go1.26.0, linux/arm64)"
	if md := Markdown(r); !strings.Contains(md, "**built from uncommitted code: no commit reproduces this result**") {
		t.Error("report.md doesn't flag the dirty build")
	}
	cell := func(r *run.Result) string {
		rows := summary(r)
		for i, k := range rows[0] {
			if k == "dirty_build" {
				return rows[1][i]
			}
		}
		return "(no column)"
	}
	if got := cell(r); got != "true" {
		t.Errorf("summary dirty_build = %q, want true", got)
	}
	if got := cell(sample()); got != "false" {
		t.Errorf("clean build: dirty_build = %q, want false", got)
	}
	if strings.Contains(Markdown(sample()), "built from uncommitted code") {
		t.Error("a clean build is flagged")
	}
}

func TestFailedPreflightStillRenders(t *testing.T) {
	r := &run.Result{RunID: "f", Status: "failed", Reason: "kafka: cannot describe",
		Config: &config.Config{Name: "t"}, Cluster: "g"}
	md := Markdown(r)
	if !strings.Contains(md, "**Status:** failed") || !strings.Contains(md, "> kafka: cannot describe") {
		t.Errorf("failed report:\n%s", md)
	}
	if strings.Contains(md, "E2E latency") {
		t.Error("a run that measured nothing must not show a latency")
	}
}

func TestWriteProducesEveryFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	if _, err := Write(dir, sample()); err != nil {
		t.Fatal(err)
	}
	for _, f := range Files {
		st, err := os.Stat(filepath.Join(dir, f))
		if err != nil || st.Size() == 0 {
			t.Errorf("%s: %v (size %v)", f, err, st)
		}
	}
	fh, err := os.Open(filepath.Join(dir, "tunings.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	rows, err := csv.NewReader(fh).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	// header + 2 cluster tunings + 1 generator key + the client's security.protocol + observer
	// consumer settings
	if want := 1 + 2 + 1 + 1 + len(consume.Settings); len(rows) != want {
		t.Errorf("tunings.csv has %d rows, want %d", len(rows), want)
	}
}

// filesIn is the names in dir, sorted.
func filesIn(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// allFiles is every name in a results folder, in the order that Write writes them.
var allFiles = append([]string{"run.json"}, derivedFiles...)

// output.formats says which files a run writes, and the last line of report.md, on disk or inside the
// page, names them. run.json is always one of them. A rebuild writes every file, whatever the run did.
func TestFormats(t *testing.T) {
	const all = "run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md"
	for _, c := range []struct {
		name    string
		formats []string
		want    []string
		last    string // "" when neither report.md nor the page is written
	}{
		{"none recorded", nil, allFiles, "Files: " + all + "."}, // as every run before output.formats counted
		{"all four", []string{"html", "md", "json", "csv"}, allFiles, "Files the run wrote: " + all + ", report.html."},
		{"html", []string{"html"}, []string{"run.json", "report.html"}, "Files the run wrote: run.json, report.html."},
		{"md", []string{"md"}, []string{"run.json", "report.md"}, "Files the run wrote: run.json, report.md."},
		{"csv", []string{"csv"}, allFiles[:6], ""},
		{"json", []string{"json"}, allFiles[:1], ""},
		{"html and md", []string{"html", "md"}, []string{"run.json", "report.md", "report.html"}, "Files the run wrote: run.json, report.md, report.html."},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			r := sample()
			r.SchemaVersion, r.Config.Output.Formats = run.ResultSchemaVersion, c.formats
			got, err := Write(dir, r)
			if err != nil || !slices.Equal(got, c.want) {
				t.Errorf("Write = %q, %v; want %q", got, err, c.want)
			}
			if got, want := filesIn(t, dir), slices.Sorted(slices.Values(c.want)); !slices.Equal(got, want) {
				t.Errorf("the folder holds %q, want %q", got, want)
			}
			md := map[string][]byte{}
			if slices.Contains(c.want, "report.md") {
				md["report.md"] = readFile(t, filepath.Join(dir, "report.md"))
			}
			if slices.Contains(c.want, "report.html") {
				md["report.md inside the page"] = download(t, readFile(t, filepath.Join(dir, "report.html")), "report.md")
			}
			for where, b := range md {
				lines := strings.Split(strings.TrimSpace(string(b)), "\n")
				if got := lines[len(lines)-1]; got != c.last {
					t.Errorf("%s ends with %q, want %q", where, got, c.last)
				}
			}

			if _, _, err := Rebuild(dir); err != nil {
				t.Fatal(err)
			}
			if got, want := filesIn(t, dir), slices.Sorted(slices.Values(allFiles)); !slices.Equal(got, want) {
				t.Errorf("after a rebuild the folder holds %q, want %q", got, want)
			}
		})
	}
}

// D9: a page that can't be made or written costs a run nothing else. The other seven files are there by
// the time it is made, and the error says which file is missing and why.
func TestWriteWhenThePageFails(t *testing.T) {
	t.Cleanup(func() { makePage = page })
	seven := allFiles[:7]
	whole := writeFixture(t, fixture(t, "mirror, every test"))
	for _, c := range []struct {
		name string
		page func(*run.Result, map[string][]byte) ([]byte, error) // nil: a folder is in the page's place
		why  string
	}{
		{"it panics", func(*run.Result, map[string][]byte) ([]byte, error) { panic("boom") }, "boom"},
		{"it returns an error", func(*run.Result, map[string][]byte) ([]byte, error) { return nil, errors.New("no such field") }, "no such field"},
		{"it can't be written", nil, "file exists"},
	} {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				if v := recover(); v != nil {
					t.Fatalf("the page's panic (%v) comes through", v)
				}
			}()
			// folder is an empty results folder, but for what stands in the page's way.
			folder := func() string {
				dir := t.TempDir()
				if c.page == nil {
					if err := os.Mkdir(filepath.Join(dir, "report.html"), 0o755); err != nil {
						t.Fatal(err)
					}
				}
				return dir
			}
			dir := folder()
			p := filepath.Join(dir, "report.html")
			called := false
			makePage = page
			if c.page != nil {
				makePage = func(r *run.Result, files map[string][]byte) ([]byte, error) {
					called = true
					sameBytes(t, seven, whole, dir) // written before the page is made
					return c.page(r, files)
				}
			}
			r := fixture(t, "mirror, every test")
			r.SchemaVersion = run.ResultSchemaVersion
			got, err := Write(dir, r)
			var pageErr *PageError
			if !errors.As(err, &pageErr) || pageErr.Path != p {
				t.Fatalf("Write's error = %v, want a *PageError for %s", err, p)
			}
			if want := p + ": can't make the page (" + c.why + "); the other files are written"; err.Error() != want {
				t.Errorf("the error is %q, want %q", err, want)
			}
			if c.page != nil && !called {
				t.Error("Write made no page")
			}
			if !slices.Equal(got, seven) {
				t.Errorf("Write names %q, want %q", got, seven)
			}
			sameBytes(t, seven, whole, dir)
			there := slices.DeleteFunc(filesIn(t, dir), func(name string) bool { return name == "report.html" }) // the folder, if any
			if want := slices.Sorted(slices.Values(seven)); !slices.Equal(there, want) {
				t.Errorf("beside the page's place the folder holds %q, want %q", there, want)
			}

			// A rebuild renders before it writes: without a page it writes nothing.
			dir = folder()
			p = filepath.Join(dir, "report.html")
			if err := os.WriteFile(filepath.Join(dir, "run.json"), readFile(t, filepath.Join(whole, "run.json")), 0o644); err != nil {
				t.Fatal(err)
			}
			if c.page != nil {
				makePage = c.page
				_, states, err := Rebuild(dir)
				if want := filepath.Join(dir, "run.json") + ": can't render it (" + c.why + "): it was likely edited by hand"; err == nil || err.Error() != want || states != nil {
					t.Errorf("Rebuild = %v, %v; want the refusal %q", states, err, want)
				}
				noDerived(t, dir)
				return
			}
			_, states, err := Rebuild(dir)
			if want := p + ": is a directory"; err == nil || err.Error() != want || !slices.Equal(states, statesOf(Written)[:6]) {
				t.Errorf("Rebuild = %v, %v; want six files written and %q", states, err, want)
			}
			sameBytes(t, seven, whole, dir)
		})
	}
}

// The page is written beside its place and moved into it. Written in place, one that stops midway, as on a
// full disk, would stand there cut off, and a browser shows half a page as if it were all of it. A hard
// link tells the two apart: what is written in place changes behind it too.
func TestThePageIsMovedIntoPlace(t *testing.T) {
	dir := writeFixture(t, fixture(t, "mirror, every test"))
	p := filepath.Join(dir, "report.html")
	whole := readFile(t, p)
	mode := func(name string) os.FileMode {
		t.Helper()
		st, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return st.Mode()
	}
	rebuilt := func(want string) {
		t.Helper()
		if _, states, err := Rebuild(dir); err != nil || states[6] != (FileState{"report.html", want}) {
			t.Fatalf("Rebuild = %v, %v; want the page %s", states, err, want)
		}
		if !bytes.Equal(readFile(t, p), whole) {
			t.Errorf("the page that is %s isn't the run's", want)
		}
		if got, want := filesIn(t, dir), slices.Sorted(slices.Values(allFiles)); !slices.Equal(got, want) {
			t.Errorf("the folder holds %q, want %q", got, want)
		}
	}
	if got, want := mode("report.html"), mode("report.md"); got != want {
		t.Errorf("a run writes the page with the mode %v and report.md with %v", got, want)
	}

	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	rebuilt(Written)
	if got, want := mode("report.html"), mode("report.md"); got != want {
		t.Errorf("a rebuild writes the page with the mode %v, report.md has %v", got, want)
	}

	// An old page that only its owner may read stays so, like every file that is written in place.
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	kept := filepath.Join(t.TempDir(), "kept.html")
	if err := os.Link(p, kept); err != nil {
		t.Fatal(err)
	}
	rebuilt(Updated)
	if got := string(readFile(t, kept)); got != "old" {
		t.Errorf("the old page's own bytes are now %.20q: the new page was written over them", got)
	}
	if got := mode("report.html"); got != 0o600 {
		t.Errorf("a page with the mode 0600 has %v after a rebuild", got)
	}
}

// A file other than the page that can't be written ends Write there: the error names it, and it isn't a
// *PageError, which says that only the page is missing.
func TestWriteWhenAnotherFileFails(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "timeseries.csv")
	if err := os.Mkdir(bad, 0o755); err != nil {
		t.Fatal(err)
	}
	r := fixture(t, "mirror, every test")
	r.SchemaVersion = run.ResultSchemaVersion
	got, err := Write(dir, r)
	if want := bad + ": is a directory"; err == nil || err.Error() != want {
		t.Errorf("Write's error = %v, want %q", err, want)
	}
	var pageErr *PageError
	if errors.As(err, &pageErr) {
		t.Errorf("Write's error %v is a *PageError: the run would say that only the page is missing", err)
	}
	if want := []string{"run.json", "summary.csv", "steps.csv"}; !slices.Equal(got, want) {
		t.Errorf("Write names %q, want %q", got, want)
	}
}

func unknown(why string) window.Value { return window.Value{Why: why} }

func TestMarkdownLabelsTheOwnGroup(t *testing.T) {
	members := func(n int) *int { return &n }
	for _, tc := range []struct {
		name string
		info *run.ConsumerInfo
		want string
	}{
		{"one member", &run.ConsumerInfo{Group: "understudy-r1", Members: 1, CommitIntervalMs: 5000},
			"**Understudy's consumer group:** understudy-r1, 1 member, commits every 5000 ms"},
		{"three members", &run.ConsumerInfo{Group: "understudy-r1", Members: 3, CommitIntervalMs: 5000},
			"**Understudy's consumer group:** understudy-r1, 3 members, commits every 5000 ms"},
		{"off", &run.ConsumerInfo{Members: 0},
			"**Understudy's consumer group:** off (target.consumers.members: 0)"},
	} {
		r := keepUpSample()
		r.Config.Target.Consumers.Members = members(tc.info.Members)
		r.Consumer = tc.info
		r.Reason = "a reason"
		md := Markdown(r)
		if !strings.Contains(md, "\n"+tc.want+"\n") {
			t.Errorf("%s: report.md has no line %q", tc.name, tc.want)
		}
		// On its own line after the Status line and the Reason.
		if s, g, rs := strings.Index(md, "**Status:**"), strings.Index(md, tc.want), strings.Index(md, "> a reason"); !(s < rs && rs < g) {
			t.Errorf("%s: label at %d, status at %d, reason at %d: want status < reason < label", tc.name, g, s, rs)
		}
	}
	if md := Markdown(sample()); strings.Contains(md, "consumer group:**") {
		t.Error("observe mode has no own group, so no label")
	}
}

func TestMarkdownStepLagColumns(t *testing.T) {
	r := keepUpSample()
	r.Consumer = &run.ConsumerInfo{Group: "understudy-r1", Members: 1, CommitIntervalMs: 5000}
	r.KeepUp.Steps[0].Consumer = &run.StepConsumer{LagGrowthPerMin: ok(120), LagLast: ok(3400), ThrottledMs: ok(1500)}
	r.KeepUp.Steps[1].Consumer = &run.StepConsumer{LagGrowthPerMin: unknown("2 of 12 samples in the window"), LagLast: unknown("2 of 12 samples in the window"), ThrottledMs: ok(0)}
	md := Markdown(r)
	for _, want := range []string{
		"| 4.2 | +120 (3400) | 1.5 |  |",
		"carries a throttle) | n/a (2 of 12 samples in the window) | 0.0 | E2E p99",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report.md is missing %q", want)
		}
	}
	if strings.Contains(md, "3,400") {
		t.Error("the step table has no thousands separators")
	}
	// Known growth with an unknown last lag: the unknown half says why, never 0.
	r.KeepUp.Steps[1].Consumer = &run.StepConsumer{LagGrowthPerMin: ok(120), LagLast: unknown("x"), ThrottledMs: ok(0)}
	if md := Markdown(r); !strings.Contains(md, "| +120 (n/a (x)) | 0.0 |") {
		t.Errorf("report.md is missing %q for known growth with an unknown last lag", "+120 (n/a (x))")
	}
}

func TestMarkdownObservedGroups(t *testing.T) {
	const title = "## Observed groups (reported, not judged)"
	if md := Markdown(keepUpSample()); strings.Contains(md, title) {
		t.Error("no observeGroups configured: no section")
	}

	r := keepUpSample()
	r.Config.Target.ObserveGroups = []string{"billing"}
	r.KeepUp.Steps[0].ObservedGroups = []run.ObservedGroup{{Group: "billing", LagGrowthPerMin: ok(-30), LagLast: ok(900)}}
	r.KeepUp.Steps[1].ObservedGroups = []run.ObservedGroup{{Group: "billing", LagGrowthPerMin: unknown("group not found"), LagLast: unknown("group not found")}}
	md := Markdown(r)
	for _, want := range []string{
		title + "\n\n| Step | Group | Lag growth /min | Lag at the end |",
		"| 0 (1x) | billing | -30 | 900 |",
		"| 1 (2x) | billing | n/a (group not found) | n/a (group not found) |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("mirror report.md is missing %q", want)
		}
	}
	if i, j, k := strings.Index(md, "## Keep-up"), strings.Index(md, title), strings.Index(md, "## Preflight"); !(i < j && j < k) {
		t.Errorf("section order: keep-up %d, observed %d, preflight %d", i, j, k)
	}
	if strings.Contains(md, "catch-up drain") {
		t.Error("no catch-up: no drain row")
	}

	r.CatchUp = catchUpSample()
	r.CatchUp.ObservedGroups = []run.ObservedGroup{{Group: "billing", LagGrowthPerMin: ok(-4000), LagLast: ok(77)}}
	md = Markdown(r)
	if want := "| 1 (2x) | billing | n/a (group not found) | n/a (group not found) |\n| catch-up drain | billing | -4000 | 77 |\n"; !strings.Contains(md, want) {
		t.Errorf("the drain row should follow the steps' rows; missing %q:\n%s", want, clip(md))
	}
	r.CatchUp = &run.CatchUp{Status: "not run", Verdict: "⚠️ Catch-up: not run: x.",
		ObservedGroups: []run.ObservedGroup{{Group: "billing", LagGrowthPerMin: ok(1), LagLast: ok(2)}}}
	if strings.Contains(Markdown(r), "catch-up drain") {
		t.Error("catch-up not run: no drain row")
	}

	o := sample()
	o.Config.Target.ObserveGroups = []string{"billing"}
	o.ObservedGroups = []run.ObservedGroup{{Group: "billing", LagGrowthPerMin: ok(5), LagLast: unknown("no commits")}}
	md = Markdown(o)
	for _, want := range []string{
		title + "\n\n| Group | Lag growth /min | Lag at the end |",
		"| billing | +5 | n/a (no commits) |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("observe report.md is missing %q", want)
		}
	}
	if i, j, k := strings.Index(md, "## Headline"), strings.Index(md, title), strings.Index(md, "## Preflight"); !(i < j && j < k) {
		t.Errorf("section order: headline %d, observed %d, preflight %d", i, j, k)
	}
}

func TestStepsCSVLagColumns(t *testing.T) {
	r := keepUpSample()
	r.KeepUp.Steps[0].Consumer = &run.StepConsumer{LagGrowthPerMin: ok(120), LagLast: ok(3400), ThrottledMs: ok(1500)}
	r.KeepUp.Steps[1].Consumer = &run.StepConsumer{LagGrowthPerMin: unknown("few samples"), LagLast: unknown("few samples"), ThrottledMs: unknown("no members")}
	rows := steps(r)
	head, n := rows[0], len(rows[0])
	// The lag columns sit at 43-45 from the start; the group's eight are appended after them.
	if got := strings.Join(head[43:46], ","); got != "lag_growth_per_min,lag_last,consumer_throttled_ms" {
		t.Fatalf("steps.csv columns 43-45 are %q", got)
	}
	if got := strings.Join(rows[1][43:46], ","); got != "120,3400,1500" {
		t.Errorf("step 0 lag cells = %q, want 120,3400,1500", got)
	}
	if got := strings.Join(rows[2][43:46], ","); got != ",," {
		t.Errorf("step 1 (unknown) lag cells = %q, want three empty cells", got)
	}
	// A schema-5 step has no Consumer: empty cells, and the row is as wide as the header.
	r.KeepUp.Steps[0].Consumer = nil
	rows = steps(r)
	if len(rows[1]) != n || strings.Join(rows[1][43:46], ",") != ",," {
		t.Errorf("schema-5 step: %d cells (header %d), lag cells %q, want three empty cells", len(rows[1]), n, rows[1][43:46])
	}
}

// The 46 columns that existed before reader skew keep their names and positions, and the
// group's eight are appended after them.
func TestStepsCSVKeepsItsColumns(t *testing.T) {
	want := strings.Split("step,multiple,refine,status,reasons,window_start,window_seconds,scheduled,sent,acked,failed,send_bytes_per_sec,"+
		"send_delay_p50_ms,send_delay_p90_ms,send_delay_p95_ms,send_delay_p99_ms,send_delay_p999_ms,send_delay_max_ms,"+
		"ack_p50_ms,ack_p90_ms,ack_p95_ms,ack_p99_ms,ack_p999_ms,ack_max_ms,"+
		"e2e_n,e2e_p50_ms,e2e_p90_ms,e2e_p95_ms,e2e_p99_ms,e2e_p999_ms,e2e_max_ms,"+
		"rh_idle_min,produce_total_time_ms_max,under_replicated_max,isr_shrinks,node_cpu_busy_max,node_cpu_steal_max,reconciliation_diff_pct,reader_connections,"+
		"host_load1,understudy_cores,cpus,throttled_ms,lag_growth_per_min,lag_last,consumer_throttled_ms", ",")
	if len(want) != 46 {
		t.Fatalf("the pinned list has %d names, want 46", len(want))
	}
	rows := steps(keepUpSample())
	head := rows[0]
	if len(head) != 54 {
		t.Fatalf("steps.csv has %d columns, want 54", len(head))
	}
	if got, w := strings.Join(head[:46], ","), strings.Join(want, ","); got != w {
		t.Errorf("the first 46 columns changed:\n got %s\nwant %s", got, w)
	}
	if got, w := strings.Join(head[46:], ","), "group_e2e_n,group_e2e_p50_ms,group_e2e_p90_ms,group_e2e_p95_ms,group_e2e_p99_ms,group_e2e_p999_ms,group_e2e_max_ms,group_missed"; got != w {
		t.Errorf("the appended columns = %s, want %s", got, w)
	}
}

func TestStepsCSVGroupE2ECells(t *testing.T) {
	r := keepUpSample()
	r.KeepUp.Steps[0].GroupE2E = run.GroupE2E{Members: 1, Missed: 3,
		E2E: consume.Latency{OK: true, N: 3990, P50: 5.1, P90: 6.2, P95: 6.9, P99: 7.6, P999: 10.2, Max: 12.4}}
	r.KeepUp.Steps[1].GroupE2E = run.GroupE2E{Members: 3, Missed: 12, Why: "the group read none of the window's records"}
	r.KeepUp.Steps = append(r.KeepUp.Steps, r.KeepUp.Steps[0])
	r.KeepUp.Steps[2].GroupE2E = run.GroupE2E{Why: "Understudy's consumer group is off (target.consumers.members: 0)"}
	rows := steps(r)
	for i, want := range []string{"3990,5.1,6.2,6.9,7.6,10.2,12.4,3", "0,,,,,,,12", ",,,,,,,"} {
		if len(rows[i+1]) != len(rows[0]) {
			t.Errorf("step %d has %d cells, header has %d", i, len(rows[i+1]), len(rows[0]))
			continue
		}
		if got := strings.Join(rows[i+1][46:], ","); got != want {
			t.Errorf("step %d group cells = %q, want %q", i, got, want)
		}
	}
}

func TestMarkdownGroupE2ECell(t *testing.T) {
	d := consume.Latency{OK: true, N: 3990, P50: 5.1, P90: 6.2, P95: 6.9, P99: 7.6, P999: 10.2, Max: 12.4}
	const dd = "5.10 / 6.20 / 7.60 / 12.40 ms"
	for _, c := range []struct {
		name string
		g    run.GroupE2E
		want string
	}{
		{"missed", run.GroupE2E{Members: 1, E2E: d, Missed: 3}, dd + "; 3 missed"},
		{"clean", run.GroupE2E{Members: 1, E2E: d}, dd},
		{"cap, nothing missed", run.GroupE2E{Members: 1, E2E: d, CapReached: true}, dd + " (cap reached)"},
		{"none read, cap, missed", run.GroupE2E{Members: 1, Missed: 12, CapReached: true}, "n/a (read none of the window); 12 missed (cap reached)"},
		{"off", run.GroupE2E{Why: "Understudy's consumer group is off (target.consumers.members: 0)"}, "n/a (group off)"},
	} {
		r := keepUpSample()
		r.KeepUp.Steps = r.KeepUp.Steps[:1]
		r.KeepUp.Steps[0].GroupE2E = c.g
		md := Markdown(r)
		if want := "| E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) |"; !strings.Contains(md, want) {
			t.Errorf("%s: the header lacks %q", c.name, want)
		}
		if want := "\n|" + strings.Repeat("---|", 16) + "\n"; !strings.Contains(md, want) {
			t.Errorf("%s: the separator row isn't 16 columns wide", c.name)
		}
		if want := "| 5.00 / 6.00 / 7.50 / 12.00 ms | " + c.want + " | 95.0% |"; !strings.Contains(md, want) {
			t.Errorf("%s: report.md lacks %q", c.name, want)
		}
		if got, on := strings.Contains(md, "Group E2E is Understudy's own consumer group's end-to-end latency"), c.g.Members > 0; got != on {
			t.Errorf("%s: note present = %v, want %v", c.name, got, on)
		}
	}
	r := keepUpSample()
	r.KeepUp.Steps[0].GroupE2E = run.GroupE2E{Members: 1, E2E: d}
	r.KeepUp.Steps[1].GroupE2E = run.GroupE2E{Members: 1, E2E: d, Missed: 12, CapReached: true}
	r.Consumer = &run.ConsumerInfo{Group: "understudy-r1", Members: 1, CommitIntervalMs: 5000, MaxHeld: 1_000_000}
	const note = "Group E2E is Understudy's own consumer group's end-to-end latency, timed as the observer's is: each member takes a record's read time when its fetch is buffered, against the same send times, on the same clock, over the same window. With one member the group fetches as the observer does, so the two should agree; with more, each member has its own fetch per broker. Missed counts records acked during the step that the group had not fetched by the step's end. Cap reached: 1,000,000 records were already waiting for the group, so later ones weren't timed and count as missed. Reported, never judged."
	if md := Markdown(r); !strings.Contains(md, "\n\n"+note+"\n") {
		t.Errorf("report.md lacks the group note as its own paragraph")
	}
	// No step reached the cap: max_held alone doesn't say that one did, though the group missed some.
	r.KeepUp.Steps[1].GroupE2E.CapReached = false
	if md := Markdown(r); !strings.Contains(md, "had not fetched by the step's end. Reported, never judged.\n") || strings.Contains(md, "Cap reached") {
		t.Errorf("report.md of a run that never reached the cap speaks of it:\n%s", clip(md))
	}
}

// With a batchBytes over 131,072 the observer asks for more of a partition in a fetch than the group does, so the
// note can't say that one member should agree with it. "Asks for", because a batch that is
// larger than the limit comes whole. What the run recorded decides, not its batchBytes: an older build read
// 1 MiB whatever that was, and its folder has to rebuild byte for byte.
func TestGroupNoteComparesTheFetchLimits(t *testing.T) {
	const agree = "With one member the group fetches as the observer does, so the two should agree; with more, each member has its own fetch per broker."
	differ := func(observer string) string {
		return "With one member the two can differ behind a burst of large records, because the group asks for at most 1,048,576 bytes of a partition in a fetch and the observer for at most " + observer + "; with more, each member has its own fetch per broker."
	}
	for _, c := range []struct {
		name       string
		batchBytes int
		recorded   bool
		want       string
	}{
		{"an older build, batchBytes raised", 1_100_000, false, agree},
		{"the default batchBytes", 131_072, true, agree},
		{"a byte over the default", 131_073, true, differ("1,048,584")},
		{"batchBytes 1,100,000", 1_100_000, true, differ("8,800,000")},
	} {
		r := keepUpSample()
		r.KeepUp.Steps[0].GroupE2E = run.GroupE2E{Members: 1}
		r.Config.Target.Producer.BatchBytes = &c.batchBytes
		r.Observer = maps.Clone(consume.Settings)
		if c.recorded {
			r.Observer["fetch.max.partition.bytes"] = consume.PartitionLimit(c.batchBytes)
		}
		note := "Group E2E is Understudy's own consumer group's end-to-end latency, timed as the observer's is: each member takes a record's read time when its fetch is buffered, against the same send times, on the same clock, over the same window. " +
			c.want + " Missed counts records acked during the step that the group had not fetched by the step's end. Reported, never judged."
		if md := Markdown(r); !strings.Contains(md, "\n\n"+note+"\n") {
			_, got, _ := strings.Cut(md, "over the same window. ")
			got, _, _ = strings.Cut(got, " Missed counts")
			t.Errorf("%s: report.md says %q, want %q", c.name, got, c.want)
		}
		if n := holding(pageOf(t, r).id("keep-up"), note); n != 1 {
			t.Errorf("%s: report.html has the note %d times, want once", c.name, n)
		}
	}
}

// conditionsSample is keepUpSample run under jitter 20 (seed 99), a pause at 8s for 3s and a
// burst at 14s (4s into 1s), looped or not.
func conditionsSample(loop bool) *run.Result {
	r := keepUpSample()
	r.Config.Source.Conditions = &config.Conditions{JitterMs: 20, Loop: &loop, Events: []config.Event{
		{At: "8s", Pause: "3s"}, {At: "14s", Burst: &config.Burst{Compress: "4s", Into: "1s"}}}}
	seed := uint64(99)
	r.KeepUp.Seed = &seed
	return r
}

// conditionsNote is the keep-up section's note on conditions; its last sentence is C-F14's. It names
// the phases that replay, so not no-loss, which sends nothing.
const conditionsNote = "Conditions shape keep-up's steps only, timed from the start of each step's window: catch-up and broker-loss replay without them. A pause holds the records due during it and sends them at its end, in each partition's order; a burst sends compress of the step's traffic within into and brings the rest forward. Jitter delays each record by up to jitterMs before either, and since a partition never sends a record before the one ahead of it, jitter wider than a partition's gap between records clumps them. Send delay is measured against the shaped schedule. Time to ack and E2E start when a record is handed to Understudy's producer, so a pause's hold is in neither; a flush that fills the producer's buffer (50,000 records or 32 MB) shows as send delay and in the kept schedule, and what waits in the buffer is in time to ack and E2E too. Steps are judged as usual." +
	" A record gets the same jitter in every looped step; with loop: false, each window's draws continue from its warmup's passes, so a record's jitter can differ between steps."

// R16: right after the "Replayed …" line, one sentence names the conditions, the seed with the
// jitter; with loop: false it says the windows differ in length. The Replayed line and the
// reader's sentence agree with it (final review I2): with loop: false a step's window is one
// pass of the source window, not stepMinutes, and a warmup opens a second reader client.
func TestKeepUpConditionsSentence(t *testing.T) {
	const differ = " Windows differ in length by multiple (steps.csv's window_seconds)."
	const looped, once = "in steps of 5 s warmup + 20 s window.", "in steps of 5 s warmup + one pass of the window at the step's multiple."
	const oneClient, twoClients = "(one client per step; steps.csv has each step's count).", "(two clients per step, the warmup's and the window's pass; steps.csv has each step's count)."
	for _, c := range []struct {
		name             string
		loop             bool
		warmup           float64
		replayed, reader string
		want             string
	}{
		{"looped", true, 5, looped, oneClient, "Each keep-up step ran under source.conditions, timed from its window's start: jitter up to 20 ms (seed 99), pause at 8s (3s), burst at 14s (4s into 1s). Catch-up and broker-loss replay without them."},
		{"loop: false", false, 5, once, twoClients, "Each keep-up step ran under source.conditions, timed from its window's start: jitter up to 20 ms (seed 99), pause at 8s (3s), burst at 14s (4s into 1s), each step's window replays the window once. Catch-up and broker-loss replay without them." + differ},
		{"loop: false, no warmup: one call, so one client", false, 0, strings.Replace(once, "5 s warmup", "0 s warmup", 1), oneClient,
			"Each keep-up step ran under source.conditions, timed from its window's start: jitter up to 20 ms (seed 99), pause at 8s (3s), burst at 14s (4s into 1s), each step's window replays the window once. Catch-up and broker-loss replay without them." + differ},
	} {
		r := conditionsSample(c.loop)
		r.KeepUp.WarmupSeconds = c.warmup
		md := Markdown(r)
		if want := c.replayed + "\n" + c.want + "\nThe replay reader opened 5 broker connections on cluster g " + c.reader + "\n"; !strings.Contains(md, want) {
			t.Errorf("%s: report.md lacks the Replayed line's end, the sentence and the reader's:\n  %q", c.name, want)
		}
		if got := strings.Count(md, differ); got != map[bool]int{true: 0, false: 1}[c.loop] {
			t.Errorf("%s: %q appears %d times", c.name, differ, got)
		}
	}
}

// R16: after the keep-up table and the group E2E note, the events as each step ran them (UTC,
// to the millisecond, whatever zone they carry), then the note. With jitter alone there is no
// event, so no table, but the note stays.
func TestKeepUpConditionsTable(t *testing.T) {
	r := conditionsSample(true)
	r.KeepUp.Steps[0].GroupE2E = run.GroupE2E{Members: 1}
	t0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	at := func(d time.Duration) time.Time { return t0.Add(d).In(time.FixedZone("EST", -5*3600)) }
	r.KeepUp.Steps[0].Events = []replay.Realized{
		{Kind: "pause", Start: at(13 * time.Second), End: at(16 * time.Second), Records: 600},
		{Kind: "burst", Start: at(19 * time.Second), End: at(20 * time.Second), Records: 200}}
	r.KeepUp.Steps[1].Events = []replay.Realized{
		{Kind: "pause", Start: at(63 * time.Second), End: at(66 * time.Second), Records: 1200},
		{Kind: "burst", Start: at(69500 * time.Millisecond), End: at(70500 * time.Millisecond), Records: 400}}
	const table = "**Conditions per step**\n\n" +
		"| Step | Multiple | Event | From | To | Records |\n" +
		"|---|---|---|---|---|---|\n" +
		"| 0 | 1x | pause 3s, then flush | 12:00:13.000Z | 12:00:16.000Z | 600 |\n" +
		"| 0 | 1x | burst 4s into 1s | 12:00:19.000Z | 12:00:20.000Z | 200 |\n" +
		"| 1 | 2x | pause 3s, then flush | 12:01:03.000Z | 12:01:06.000Z | 1200 |\n" +
		"| 1 | 2x | burst 4s into 1s | 12:01:09.500Z | 12:01:10.500Z | 400 |\n\n"
	md := Markdown(r)
	group, tbl, note, preflight := strings.Index(md, "Group E2E is Understudy's own"), strings.Index(md, table), strings.Index(md, "\n\n"+conditionsNote+"\n\n"), strings.Index(md, "## Preflight")
	if tbl < 0 {
		t.Errorf("report.md lacks the table:\n%s", table)
	}
	if note < 0 {
		t.Errorf("report.md lacks the note as its own paragraph:\n  %q", conditionsNote)
	}
	if !(group >= 0 && group < tbl && tbl < note && note < preflight) {
		t.Errorf("positions: group note %d, table %d, note %d, Preflight %d; want them in that order", group, tbl, note, preflight)
	}

	// A Result whose config doesn't list a step's event, with no conditions or fewer events than
	// the step ran, names that event by its kind alone rather than panicking.
	for _, c := range []struct {
		name string
		cd   *config.Conditions
		want string
	}{
		{"no conditions", nil, "| 0 | 1x | pause | 12:00:13.000Z | 12:00:16.000Z | 600 |\n| 0 | 1x | burst | 12:00:19.000Z | 12:00:20.000Z | 200 |\n"},
		{"fewer events than the step ran", &config.Conditions{Events: r.Config.Source.Conditions.Events[:1]},
			"| 0 | 1x | pause 3s, then flush | 12:00:13.000Z | 12:00:16.000Z | 600 |\n| 0 | 1x | burst | 12:00:19.000Z | 12:00:20.000Z | 200 |\n"},
	} {
		unlisted := conditionsSample(true)
		unlisted.KeepUp.Steps[0].Events = r.KeepUp.Steps[0].Events
		unlisted.Config.Source.Conditions = c.cd
		if md := Markdown(unlisted); !strings.Contains(md, c.want) {
			t.Errorf("%s: report.md lacks the rows:\n%s", c.name, c.want)
		}
	}

	md = Markdown(conditionsSample(true)) // jitter, but no step carries events
	if strings.Contains(md, "Conditions per step") {
		t.Error("a table with no events")
	}
	if !strings.Contains(md, "\n\n"+conditionsNote+"\n\n") {
		t.Error("the note is missing when no step carries events")
	}
}

// Review Focus 5: conditions: {} or loop: true alone is no conditions, so report.md is byte for
// byte the one without a conditions block.
func TestKeepUpWithoutConditionsIsUnchanged(t *testing.T) {
	plain := Markdown(keepUpSample())
	looped := true
	for _, c := range []struct {
		name string
		cd   *config.Conditions
	}{
		{"no conditions block", nil},
		{"conditions: {}", &config.Conditions{}},
		{"loop: true only", &config.Conditions{Loop: &looped}},
	} {
		r := keepUpSample()
		r.Config.Source.Conditions = c.cd
		md := Markdown(r)
		for _, s := range []string{"source.conditions", "Conditions per step", "Conditions shape"} {
			if strings.Contains(md, s) {
				t.Errorf("%s: report.md contains %q", c.name, s)
			}
		}
		if md != plain {
			t.Errorf("%s: report.md differs from the run without a conditions block", c.name)
		}
	}
}

// Schema 12: tunings.csv's observer, generator, producer and reader rows state what the run
// stored, not what this binary would use.
func TestTuningsStateTheRunsOwnSettings(t *testing.T) {
	scope := func(rows [][]string, name string) (out [][]string) {
		for _, row := range rows {
			if row[0] == name {
				out = append(out, row)
			}
		}
		return out
	}

	r := keepUpSample()
	r.Observer = map[string]string{"client.id": "bench-observer-7", "fetch.max.wait": "250ms"}
	r.Replay.Producer["client.id"] = "bench-producer-7"
	r.Replay.Reader["client.id"] = "bench-reader-7"
	rows := tunings(r)
	want := [][]string{
		{"observer", "consumer", "client.id", "bench-observer-7", "understudy", "", ""},
		{"observer", "consumer", "fetch.max.wait", "250ms", "understudy", "", ""},
	}
	if got := scope(rows, "observer"); !slices.EqualFunc(got, want, slices.Equal[[]string]) {
		t.Errorf("observer rows = %v, want %v", got, want)
	}
	for _, c := range []struct {
		scope, resource string
		n               int
	}{{"producer", "bench-producer-7", 6}, {"replay-reader", "bench-reader-7", 2}} {
		got := scope(rows, c.scope)
		if len(got) != c.n {
			t.Errorf("%d %s rows, want %d: %v", len(got), c.scope, c.n, got)
		}
		for _, row := range got {
			if row[1] != c.resource {
				t.Errorf("%s row's resource = %q, want %q", c.scope, row[1], c.resource)
			}
		}
	}
	for _, row := range rows {
		for _, cell := range row {
			if cell == "understudy-observer" || cell == "understudy-replay" || cell == "understudy-replay-reader" {
				t.Errorf("row %v holds the binary's client ID %q", row, cell)
			}
		}
	}

	r = sample()
	r.GeneratorFile = "gens/peak-2026.json"
	r.Config.Source.Generator.Config = "elsewhere/other.json"
	for _, resource := range []string{"peak-2026.json", ""} {
		if resource == "" {
			r.GeneratorFile = ""
		}
		want := [][]string{{"generator", resource, "max.interval", "10", "archived generator config", "", ""}}
		if got := scope(tunings(r), "generator"); !slices.EqualFunc(got, want, slices.Equal[[]string]) {
			t.Errorf("generator rows = %q, want %q", got, want)
		}
	}
}

// report.md's buffer limits, poll interval, retries and group cap are the run's own; a fact
// the file lacks drops its words.
func TestMarkdownStatesTheRunsOwnNumbers(t *testing.T) {
	has := func(name string, r *run.Result, want string) string {
		t.Helper()
		md := Markdown(r)
		if !strings.Contains(md, want) {
			t.Errorf("%s: report.md lacks %q", name, want)
		}
		return md
	}
	lacks := func(name, md, not string) {
		t.Helper()
		if strings.Contains(md, not) {
			t.Errorf("%s: report.md contains %q", name, not)
		}
	}

	r := conditionsSample(true)
	r.Replay.Producer["max.buffered.records"] = "20000 (MaxBufferedRecords)"
	r.Replay.Producer["buffer.memory"] = "16777216 (MaxBufferedBytes)"
	lacks("buffer", has("buffer", r, "a flush that fills the producer's buffer (20,000 records or 16 MB) shows as send delay"), "50,000")
	delete(r.Replay.Producer, "max.buffered.records")
	delete(r.Replay.Producer, "buffer.memory")
	has("no buffer", r, "a flush that fills the producer's buffer shows as send delay")

	r = keepUpSample()
	r.BrokerLoss = brokerLossSample()
	for _, c := range []struct {
		ms   int
		want string
	}{
		{500, "It reads cluster metadata every 500 ms, uncached,"},
		{2000, "It reads cluster metadata every 2 s, uncached,"},
		{1000, "It reads cluster metadata every second, uncached,"},
		{0, "It reads cluster metadata, uncached,"},
	} {
		r.BrokerLoss.PollIntervalMs = c.ms
		has("poll interval", r, c.want)
	}
	r.Replay.Producer["retries"] = "5 (RecordRetries)"
	lacks("bounded retries", has("bounded retries", r, "Failed sends count only non-retriable errors. Leadership stays off the restarted broker"), "without limit")
	delete(r.Replay.Producer, "retries")
	lacks("no retries", has("no retries", r, "Failed sends count only non-retriable errors. Leadership stays off the restarted broker"), "without limit")

	d := consume.Latency{OK: true, N: 3990, P50: 5.1, P90: 6.2, P95: 6.9, P99: 7.6, P999: 10.2, Max: 12.4}
	r = keepUpSample()
	r.KeepUp.Steps[0].GroupE2E = run.GroupE2E{Members: 1, E2E: d, CapReached: true}
	r.Consumer = &run.ConsumerInfo{Group: "understudy-r1", Members: 1, CommitIntervalMs: 5000, MaxHeld: 250000}
	has("cap", r, "Cap reached: 250,000 records were already waiting for the group, so later ones weren't timed and count as missed.")
	r.Consumer.MaxHeld = 0
	lacks("no cap", has("no cap", r, "by the step's end. Reported, never judged."), "Cap reached:")
}

func TestBufferLimits(t *testing.T) {
	limits := func(records, memory string) *run.ReplayInfo {
		m := map[string]string{"max.buffered.records": records}
		if memory != "" {
			m["buffer.memory"] = memory
		}
		return &run.ReplayInfo{Producer: m}
	}
	for _, c := range []struct {
		rp   *run.ReplayInfo
		want string
	}{
		{limits("50000 (MaxBufferedRecords)", "33554432 (MaxBufferedBytes)"), "50,000 records or 32 MB"},
		{limits("20000", "16777216"), "20,000 records or 16 MB"},
		{limits("100 (x)", "1000 (y)"), "100 records or 1,000 bytes"},
		{limits("50000", ""), ""},
		{limits("many (x)", "33554432"), ""},
		{limits("0 (x)", "33554432"), ""},
		{nil, ""},
	} {
		if got := bufferLimits(c.rp); got != c.want {
			var m map[string]string
			if c.rp != nil {
				m = c.rp.Producer
			}
			t.Errorf("bufferLimits(%q) = %q, want %q", m, got, c.want)
		}
	}
	// What a run stores must parse: a reformatted value would silently drop the sizes.
	idempotent, linger, batch := true, 5, 1<<20
	p := config.Producer{Acks: "all", Idempotent: &idempotent, Compression: "none", LingerMs: &linger, BatchBytes: &batch}
	real := &run.ReplayInfo{Producer: replay.ProducerSettings(p, "send")}
	if got, want := bufferLimits(real), "50,000 records or 32 MB"; got != want {
		t.Errorf("bufferLimits(ProducerSettings) = %q, want %q", got, want)
	}
}

func TestPollEvery(t *testing.T) {
	for _, c := range []struct {
		ms   int
		want string
	}{{1000, "every second"}, {2000, "every 2 s"}, {500, "every 500 ms"}, {1500, "every 1500 ms"}, {0, ""}, {-5, ""}} {
		if got := pollEvery(c.ms); got != c.want {
			t.Errorf("pollEvery(%d) = %q, want %q", c.ms, got, c.want)
		}
	}
}
