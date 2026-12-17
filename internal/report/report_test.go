package report

import (
	"encoding/csv"
	"maps"
	"os"
	"path/filepath"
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
		Generator: map[string]string{"max.interval": "10"},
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
		Routes:   []replay.Route{{Source: "users", Target: "users.replay", SourcePartitions: 3, TargetPartitions: 3, KeepPartition: true}},
		Producer: map[string]string{"linger.ms": "5 (ProducerLinger)", "acks": "all (RequiredAcks)"},
		Reader:   map[string]string{"read.ahead.bytes": "268435456 (the whole step)"}}
	return r
}

// A step measured as never throttled is a real 0: 0.0 in the report, 0 in steps.csv.
func TestMeasuredZeroThrottleIsZero(t *testing.T) {
	r := keepUpSample()
	r.KeepUp.Steps[1].Send.ThrottledMs = ok(0)
	if md := Markdown(r); !strings.Contains(md, " | 0.0 | n/a | n/a | E2E p99 900.0 ms") {
		t.Errorf("report.md has no measured 0.0 throttle cell")
	}
	rows := steps(r)
	last := rows[2][len(rows[2])-4] // throttled_ms, before the three lag columns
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
		"| Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max |",
		"| 0 | 1x | pass | 4000 / 4000 / 4000 | 200000 | 0.5 / 1.0 / 1.5 / 3.0 ms | 2.0 / 3.0 / 4.0 / 8.0 ms | 5.00 / 6.00 / 7.50 / 12.00 ms | 95.0% | 0.400 ms | 12.3 / 3.1 | 4.2 | n/a | n/a |  |",
		"| Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |",
		// Step 1 has no host evidence: n/a with the reasons, never "0.0 / 0.0" and never blank.
		"| 1 | 2x | **fail** | 5900 / 6000 / 8000 | 300000 | 900.0 / 1500.0 / 1800.0 / 2500.0 ms | 700.0 / 1200.0 / 1500.0 / 2400.0 ms | 300.00 / 600.00 / 900.00 / 1500.00 ms | 10.0% | 9.000 ms | n/a (no samples in the window) / n/a (fewer than two samples in the window) | n/a (acks=0: no produce response carries a throttle) | n/a | n/a | E2E p99 900.0 ms is over the 100 ms threshold; request handlers 10% idle on broker 1 (below 20%) |",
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
	if row, n := rows[1], len(rows[1]); n < 8 || row[n-8] != "2" || row[n-7] != "12.3" || row[n-6] != "3.1" || row[n-5] != "10" || row[n-4] != "4200" {
		t.Errorf("steps.csv step 0 ends %q, want ...,reader_connections 2, 12.3, 3.1, 10, throttled_ms 4200, three lag cells", row[max(0, n-8):])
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
	if !strings.Contains(md, "| E2E latency | n/a") {
		t.Error("a failed run must not show a latency")
	}
}

func TestWriteProducesEveryFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	if err := Write(dir, sample()); err != nil {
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
	if got := strings.Join(head[n-3:], ","); got != "lag_growth_per_min,lag_last,consumer_throttled_ms" {
		t.Fatalf("steps.csv ends with columns %q", got)
	}
	if got := strings.Join(rows[1][n-3:], ","); got != "120,3400,1500" {
		t.Errorf("step 0 lag cells = %q, want 120,3400,1500", got)
	}
	if got := strings.Join(rows[2][n-3:], ","); got != ",," {
		t.Errorf("step 1 (unknown) lag cells = %q, want three empty cells", got)
	}
	// A schema-5 step has no Consumer: empty cells, and the row is as wide as the header.
	r.KeepUp.Steps[0].Consumer = nil
	rows = steps(r)
	if len(rows[1]) != n || strings.Join(rows[1][n-3:], ",") != ",," {
		t.Errorf("schema-5 step: %d cells (header %d), tail %q, want three empty cells", len(rows[1]), n, rows[1][n-3:])
	}
}
