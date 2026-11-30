package report

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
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
			Window:        consume.Summary{Records: 3900, E2E: consume.Latency{OK: true, N: 3900, Min: 0.2, P50: 1, P95: 1.5, P99: 2, P999: 3, Max: 9}},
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
		"p50 1.00 · p95 1.50 · p99 2.00 · p99.9 3.00 · max 9.00 ms",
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
	// header + 2 cluster tunings + 1 generator key + observer consumer settings
	if want := 1 + 2 + 1 + len(consume.Settings); len(rows) != want {
		t.Errorf("tunings.csv has %d rows, want %d", len(rows), want)
	}
}
