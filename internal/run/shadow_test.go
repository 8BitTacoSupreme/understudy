package run

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// shadowConditionsConfig is a shadow config with that source.conditions body (as
// conditionsConfig's), loaded as a run gets it. The target lab is in rack-a and the source
// prod, which the tail dials, in rack-b. Its own step is 20 minutes.
func shadowConditionsConfig(t *testing.T, conditions, multiples string) *config.Config {
	t.Helper()
	block := ""
	if conditions != "" {
		block = "  conditions:" + conditions + "\n"
	}
	body := `version: 1
name: shadow-conditions
source:
  mode: shadow
  cluster: prod
  topics:
    - name: payments
      replayAs: bench.payments
` + block + `clusters:
  lab:
    bootstrap: localhost:9092
    rack: rack-a
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
  prod:
    bootstrap: localhost:9093
    rack: rack-b
    security:
      protocol: PLAINTEXT
target:
  cluster: lab
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
tests:
  keepUp:
    multiples: ` + multiples + `
    stepMinutes: 20
  catchUp:
    enabled: false
  noLoss:
    enabled: false
`
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatalf("Load must accept every config these tests use: %v", err)
	}
	return cfg
}

// Goal 13: every verdict verdictLine can give speaks of the live topics in shadow, and the
// one with no rate in it is unchanged.
func TestVerdictSaysLiveTopics(t *testing.T) {
	failed := func(m float64) Step {
		return Step{Multiple: m, Verdict: StepVerdict{Status: "fail", Reasons: []string{"E2E p99 150.0 ms is over the 100 ms threshold"}}}
	}
	inconclusive := func(m float64) Step {
		return Step{Multiple: m, Verdict: StepVerdict{Status: "inconclusive", Reasons: []string{"no E2E was measured"}}}
	}
	pass := func(m float64) Step { return stepWith(m, "pass", false) }
	for _, c := range []struct {
		name  string
		steps []Step
		want  string
	}{
		{"all passed", []Step{pass(1), pass(5)}, "✅ Sustains at least 5x the live topics' rate: every step passed."},
		{"bracketed", []Step{pass(3), failed(5)}, "✅ Sustains 3x the live topics' rate and fails at 5x."},
		{"first fails", []Step{failed(1)}, "❌ Doesn't sustain 1x the live topics' rate: E2E p99 150.0 ms is over the 100 ms threshold."},
		{"first inconclusive", []Step{inconclusive(1)}, "⚠️ Inconclusive at 1x: no E2E was measured."},
		{"inconclusive after a pass", []Step{pass(1), inconclusive(2)}, "✅ Sustains 1x the live topics' rate; 2x was inconclusive (no E2E was measured)."},
		{"no step", nil, "⚠️ No keep-up step ran."},
	} {
		if got := liveRate(verdictLine(c.steps)); got != c.want {
			t.Errorf("%s: liveRate = %q, want %q", c.name, got, c.want)
		}
	}
}

// S4: a step that fell behind schedule names the tail's own pauses and throttle as its last
// reason. It is attribution only, so the status never changes.
func TestTailReason(t *testing.T) {
	const behind = "fell behind schedule: sent 7700 of 16000 scheduled records, p99 send delay 900 ms"
	const other = "E2E p99 150.0 ms is over the 100 ms threshold"
	verdict := func(status string, reasons ...string) StepVerdict {
		return StepVerdict{Status: status, Reasons: reasons}
	}
	both := &replay.TailWindow{BudgetPausedSeconds: 41, CapPausedSeconds: 12}
	const pausedBoth = "Understudy's tail was paused 41 s at its memory share and 12 s by its fetch cap (source.quotaPercent)"
	for _, c := range []struct {
		name   string
		status string
		reason string
		tw     *replay.TailWindow
		want   string // the line added; "" for none
	}{
		{"both pauses", "fail", behind, both, pausedBoth},
		{"inconclusive, fell behind", "inconclusive", behind, both, pausedBoth},
		{"the share only", "fail", behind, &replay.TailWindow{BudgetPausedSeconds: 41}, "Understudy's tail was paused 41 s at its memory share"},
		{"the cap only", "fail", behind, &replay.TailWindow{CapPausedSeconds: 12}, "Understudy's tail was paused 12 s by its fetch cap (source.quotaPercent)"},
		{"throttle only", "fail", behind, &replay.TailWindow{SourceThrottledMs: 3200}, "Understudy's tail was throttled 3.2 s by the source's brokers"},
		{"the share and throttle", "fail", behind, &replay.TailWindow{BudgetPausedSeconds: 41, SourceThrottledMs: 450},
			"Understudy's tail was paused 41 s at its memory share, and throttled 450 ms by the source's brokers"},
		{"a pass", "pass", behind, both, ""},
		{"not behind schedule", "inconclusive", other, both, ""},
		{"behind schedule named mid-reason", "fail", "replay error: fell behind schedule", both, ""},
		{"no tail", "fail", behind, nil, ""},
		{"all zeros", "fail", behind, &replay.TailWindow{LagEnd: 12, Arrived: 16000}, ""},
	} {
		got := tailReason(verdict(c.status, c.reason), c.tw)
		want := verdict(c.status, c.reason)
		if c.want != "" {
			want.Reasons = append(want.Reasons, c.want)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: tailReason = %s %q, want %s %q", c.name, got.Status, got.Reasons, want.Status, want.Reasons)
		}
	}
	// The reason that says so need not be the first, and the tail's line goes last.
	got := tailReason(verdict("fail", other, behind), both)
	if want := []string{other, behind, pausedBoth}; !slices.Equal(got.Reasons, want) {
		t.Errorf("fell behind named second: reasons %q, want %q", got.Reasons, want)
	}
}

// RS-F1 (4) and RS-F4, final review I1: a step whose tail has no sample at the window's end, or
// at its start, is inconclusive, whatever the judge said, and records no tail. Without the end
// sample its Scheduled lacks the multiple times the lag's growth since the last sample; without
// the start's, it carries the growth from the sample before the window, so a lag that fell
// there under-counts it. Either way a pass could hide a tail that fell behind, and the window's
// lag and arrived would be an earlier tick's. A measured window, or no tail, changes nothing.
func TestUnmeasuredTail(t *testing.T) {
	from := time.Date(2026, 12, 24, 11, 59, 45, 0, time.UTC).Unix()
	to := time.Date(2026, 12, 24, 12, 0, 5, 0, time.UTC).Unix()
	missed := &replay.TailWindow{LagStart: 3, LagEnd: 9, Arrived: 16000, BudgetPausedSeconds: 4, MissingTo: to}
	missedStart := &replay.TailWindow{LagStart: 3, LagEnd: 9, Arrived: 16000, MissingFrom: from}
	missedBoth := &replay.TailWindow{LagStart: 3, LagEnd: 9, Arrived: 16000, MissingFrom: from, MissingTo: to}
	const why = "Understudy's tail didn't measure its lag at the window's end, so the step's scheduled count isn't the window's: its read of the source's end offsets at 2026-12-24T12:00:05Z failed or timed out"
	const whyStart = "Understudy's tail didn't measure its lag at the window's start, so the step's scheduled count isn't the window's: its read of the source's end offsets at 2026-12-24T11:59:45Z failed or timed out"
	const whyBoth = "Understudy's tail didn't measure its lag at the window's start and end, so the step's scheduled count isn't the window's: its reads of the source's end offsets at 2026-12-24T11:59:45Z and 2026-12-24T12:00:05Z failed or timed out"
	unmeasured := StepVerdict{Status: "inconclusive", Reasons: []string{why}}
	measured := &replay.TailWindow{LagStart: 3, LagEnd: 9, Arrived: 16000}
	const behind = "fell behind schedule: sent 7700 of 16000 scheduled records, p99 send delay 900 ms"
	for _, c := range []struct {
		name     string
		v        StepVerdict
		tw       *replay.TailWindow
		want     StepVerdict
		wantTail *replay.TailWindow
	}{
		{"a pass, unmeasured", StepVerdict{Status: "pass"}, missed, unmeasured, nil},
		{"a fail, unmeasured", StepVerdict{Status: "fail", Reasons: []string{behind}}, missed, unmeasured, nil},
		{"inconclusive, unmeasured", StepVerdict{Status: "inconclusive", Reasons: []string{behind}}, missed, unmeasured, nil},
		{"a pass, its start unmeasured: Scheduled may be under-counted", StepVerdict{Status: "pass"}, missedStart,
			StepVerdict{Status: "inconclusive", Reasons: []string{whyStart}}, nil},
		{"a fail, both ends unmeasured", StepVerdict{Status: "fail", Reasons: []string{behind}}, missedBoth,
			StepVerdict{Status: "inconclusive", Reasons: []string{whyBoth}}, nil},
		{"a pass, measured", StepVerdict{Status: "pass"}, measured, StepVerdict{Status: "pass"}, measured},
		{"a fail, measured", StepVerdict{Status: "fail", Reasons: []string{behind}}, measured, StepVerdict{Status: "fail", Reasons: []string{behind}}, measured},
		{"no tail (mirror, or a failed call)", StepVerdict{Status: "pass"}, nil, StepVerdict{Status: "pass"}, nil},
	} {
		got, tail := unmeasuredTail(c.v, c.tw)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: verdict %s %q, want %s %q", c.name, got.Status, got.Reasons, c.want.Status, c.want.Reasons)
		}
		if tail != c.wantTail {
			t.Errorf("%s: tail %+v, want %+v", c.name, tail, c.wantTail)
		}
	}
}

func TestTailProgress(t *testing.T) {
	if got := tailProgress(nil); got != "" {
		t.Errorf("tailProgress(nil) = %q, want none", got)
	}
	if got, want := tailProgress(&replay.TailWindow{LagStart: 3, LagEnd: 12}), ", tail lag 12 at the window's end"; got != want {
		t.Errorf("tailProgress = %q, want %q", got, want)
	}
}

// The run's first note says what the mode did. Mirror's is today's, word for word.
func TestModeNote(t *testing.T) {
	for _, c := range []struct{ mode, want string }{
		{"mirror", "Mirror mode: each step replays the window at a multiple of its recorded rate. E2E is send to read, matched by partition and offset on Understudy's own clock (ADR-0004), so it includes the producer's linger and batching."},
		{"shadow", "Shadow mode: each step tails the source topics from their end, read-only, and sends every record that arrives a multiple of times: copies, all counted by no-loss, with a fractional multiple adding one more copy to a fixed share of records. A step's scheduled count is the copies it fetched, without those too large to send, plus the multiple times the growth of the tail's lag behind the source, so a tail that fell behind can't pass. E2E is send to read, matched by partition and offset on Understudy's own clock (ADR-0004), so it includes the producer's linger and batching. The tail reads the partitions preflight described: a partition added during the run isn't read."},
	} {
		if got := modeNote(c.mode); got != c.want {
			t.Errorf("modeNote(%q) = %q, want %q", c.mode, got, c.want)
		}
	}
}

// Shadow's conditions are timed on a live tail, where loop means nothing (D8), so neither the
// terminal line nor the verdict's sentence says the window replays once.
func TestShadowConditionsWording(t *testing.T) {
	cfg := shadowConditionsConfig(t, " {events: [{at: 8s, pause: 3s}]}", "[1]")
	if cd := cfg.Source.Conditions; cd == nil || cd.Loop == nil || *cd.Loop {
		t.Fatalf("fixture: shadow's source.conditions = %+v, want loop defaulted to false", cd)
	}
	const line = "keep-up: conditions on every step, timed from each window's start: pause at 8s (3s); catch-up and broker-loss replay without them"
	if got := conditionsLine(cfg.KeepUpConditions(), nil); got != line {
		t.Errorf("conditionsLine = %q, want %q", got, line)
	}
	steps := []Step{stepWith(1, "pass", false)}
	const end = " Steps ran under source.conditions: a pause."
	if got := keepUpVerdict(steps, cfg.KeepUpConditions()); !strings.HasSuffix(got, end) {
		t.Errorf("keepUpVerdict = %q, want it to end %q", got, end)
	}
}

func listed(topic string, offsets ...int64) kadm.ListedOffsets {
	out := kadm.ListedOffsets{topic: {}}
	for p, o := range offsets {
		out[topic][int32(p)] = kadm.ListedOffset{Topic: topic, Partition: int32(p), Offset: o}
	}
	return out
}

func TestArrivalRate(t *testing.T) {
	withErr := listed("t", 100, 200)
	withErr["t"][1] = kadm.ListedOffset{Topic: "t", Partition: 1, Offset: -1, Err: errors.New("NOT_LEADER_FOR_PARTITION")}
	missing := listed("t", 150)
	for _, c := range []struct {
		name          string
		before, after kadm.ListedOffsets
		want          float64
		err           string
	}{
		{"growth over 10 s, summed over partitions", listed("t", 100, 200), listed("t", 150, 260), 11, ""},
		{"equal offsets", listed("t", 100, 200), listed("t", 100, 200), 0, ""},
		// A truncated log must not read as negative arrivals.
		{"a truncated partition counts as 0", listed("t", 100, 200), listed("t", 40, 260), 6, ""},
		{"an error in after", listed("t", 100, 200), withErr, 0, "t[1]"},
		{"an error in before", withErr, listed("t", 150, 260), 0, "t[1]"},
		{"a partition missing from after", listed("t", 100, 200), missing, 0, "t[1]"},
	} {
		got, err := arrivalRate(c.before, c.after, 10*time.Second)
		switch {
		case c.err == "" && err != nil:
			t.Errorf("%s: error = %v", c.name, err)
		case c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)):
			t.Errorf("%s: error = %v, want one containing %q", c.name, err, c.err)
		case got != c.want:
			t.Errorf("%s: rate = %v, want %v", c.name, got, c.want)
		}
	}
	// The division is by the sample's seconds, not by a fixed 10.
	if got, err := arrivalRate(listed("t", 0), listed("t", 100), 4*time.Second); err != nil || got != 25 {
		t.Errorf("100 records over 4s = %v, %v, want 25", got, err)
	}
}

func TestRackCheck(t *testing.T) {
	brokers := []kadmin.Broker{{ID: 11, Rack: "rack-11"}, {ID: 12, Rack: "rack-12"}, {ID: 13, Rack: "rack-13"}}
	aware := map[int32]string{
		11: "org.apache.kafka.common.replica.RackAwareReplicaSelector",
		12: "org.apache.kafka.common.replica.RackAwareReplicaSelector",
		13: "org.apache.kafka.common.replica.RackAwareReplicaSelector",
	}
	const rackAware = "org.apache.kafka.common.replica.RackAwareReplicaSelector"
	for _, c := range []struct {
		name, rack         string
		brokers            []kadmin.Broker
		selectors          map[int32]string
		wantStatus, detail string
	}{
		{"no rack: no check", "", brokers, aware, "", ""},
		{"all selectors rack-aware", "rack-12", brokers, aware, "pass",
			`brokers [12] are in rack "rack-12"; replica.selector.class ` + rackAware + ` on brokers [11 12 13]`},
		{"selectors unreadable", "rack-12", brokers, nil, "pass", `brokers [12] are in rack "rack-12"`},
		{"two groups, sorted, unset spelled out", "rack-11", brokers, map[int32]string{11: "", 12: "x.Y"}, "pass",
			`brokers [11] are in rack "rack-11"; replica.selector.class unset on brokers [11]; replica.selector.class x.Y on brokers [12]`},
		{"(null) reads unset, with the unset", "rack-13", brokers, map[int32]string{13: "(null)", 11: "", 12: ""}, "pass",
			`brokers [13] are in rack "rack-13"; replica.selector.class unset on brokers [11 12 13]`},
		{"two brokers in the rack", "rack-a", []kadmin.Broker{{ID: 2, Rack: "rack-a"}, {ID: 1, Rack: "rack-a"}}, nil, "pass",
			`brokers [1 2] are in rack "rack-a"`},
		{"an unknown rack", "rack-9", brokers, aware, "warn",
			`no source broker reports rack "rack-9" (racks [rack-11 rack-12 rack-13]): each partition's leader serves the tail`},
		{"racks sorted and distinct", "rack-9", []kadmin.Broker{{ID: 1, Rack: "b"}, {ID: 2, Rack: "a"}, {ID: 3, Rack: "b"}}, nil, "warn",
			`no source broker reports rack "rack-9" (racks [a b]): each partition's leader serves the tail`},
		{"a broker with no rack isn't a rack", "rack-9", []kadmin.Broker{{ID: 1}, {ID: 2, Rack: "a"}}, nil, "warn",
			`no source broker reports rack "rack-9" (racks [a]): each partition's leader serves the tail`},
		{"brokers with no racks", "rack-9", []kadmin.Broker{{ID: 1}, {ID: 2}}, nil, "warn",
			`no source broker reports rack "rack-9" (racks []): each partition's leader serves the tail`},
	} {
		status, detail := rackCheck(c.rack, c.brokers, c.selectors)
		if status != c.wantStatus || detail != c.detail {
			t.Errorf("%s: rackCheck = (%q, %q)\nwant (%q, %q)", c.name, status, detail, c.wantStatus, c.detail)
		}
	}
}

// selectorClasses reads each broker's replica.selector.class out of DescribeBrokerConfigs: a
// null or missing value is "", and a broker whose config didn't load is left out.
func TestSelectorClasses(t *testing.T) {
	class := "org.apache.kafka.common.replica.RackAwareReplicaSelector"
	cfg := func(key string, v *string) []kadm.Config {
		return []kadm.Config{{Key: "log.dirs"}, {Key: key, Value: v}}
	}
	rcs := kadm.ResourceConfigs{
		{Name: "11", Configs: cfg("replica.selector.class", &class)},
		{Name: "12", Configs: cfg("replica.selector.class", nil)},
		{Name: "13", Configs: cfg("log.retention.hours", &class)}, // no selector key at all
		{Name: "14", Configs: cfg("replica.selector.class", &class), Err: errors.New("BROKER_NOT_AVAILABLE")},
		{Name: "controller", Configs: cfg("replica.selector.class", &class)},
	}
	want := map[int32]string{11: class, 12: "", 13: ""}
	got := selectorClasses(rcs)
	if len(got) != len(want) {
		t.Fatalf("selectorClasses = %v, want %v", got, want)
	}
	for id, w := range want {
		if g, ok := got[id]; !ok || g != w {
			t.Errorf("broker %d: selector = %q (present %t), want %q", id, g, ok, w)
		}
	}
}

// Review Focus 1: the tail dials source.cluster, so it sends that cluster's rack, not the
// target's. (Shadow requires source.cluster, so there is no defaulted case.)
func TestTailRackIsTheSourceClusters(t *testing.T) {
	cfg := shadowConditionsConfig(t, "", "[1]")
	if cfg.Target.Cluster != "lab" || cfg.Clusters["lab"].Rack != "rack-a" {
		t.Fatalf("the fixture's target = %q in rack %q, want lab in rack-a", cfg.Target.Cluster, cfg.Clusters["lab"].Rack)
	}
	if got := tailRack(cfg); got != "rack-b" {
		t.Errorf("tailRack = %q, want the source cluster prod's rack-b", got)
	}
}

// Schema 11 (S3, S4): shadow's replay writes its mode, rack, cap and arrival sample and no
// window; mirror's keeps its window and none of shadow's fields. A step's tail is written
// under the spec's names, and only when the step has one.
func TestShadowJSON(t *testing.T) {
	keys := func(v any) map[string]json.RawMessage {
		t.Helper()
		out, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(out, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	q, rate := 20.0, 812.5
	sh := keys(ReplayInfo{Mode: "shadow", Rack: "rack-12", QuotaPercent: &q, ArrivalPerSec: &rate})
	for _, k := range []struct{ key, want string }{
		{"mode", `"shadow"`}, {"rack", `"rack-12"`}, {"quota_percent", "20"}, {"arrival_per_sec", "812.5"},
	} {
		if got := string(sh[k.key]); got != k.want {
			t.Errorf("shadow: replay.%s = %s, want %s", k.key, got, k.want)
		}
	}
	for _, k := range []string{"window_offsets", "window_records"} {
		if v, ok := sh[k]; ok {
			t.Errorf("shadow: replay.%s = %s, want no %s key (mirror only)", k, v, k)
		}
	}

	mi := keys(ReplayInfo{Mode: "mirror", WindowRecords: 2000, WindowOffsets: replay.Ranges{"payments": {0: {Start: 10, End: 2010}}}})
	for _, k := range []struct{ key, want string }{
		{"mode", `"mirror"`}, {"window_records", "2000"}, {"window_offsets", `{"payments":{"0":{"start":10,"end":2010}}}`},
	} {
		if got := string(mi[k.key]); got != k.want {
			t.Errorf("mirror: replay.%s = %s, want %s", k.key, got, k.want)
		}
	}
	for _, k := range []string{"rack", "quota_percent", "arrival_per_sec"} {
		if v, ok := mi[k]; ok {
			t.Errorf("mirror: replay.%s = %s, want no %s key (shadow only)", k, v, k)
		}
	}

	st := keys(Step{Tail: &replay.TailWindow{LagStart: 0, LagEnd: 12, Arrived: 16000}})
	want := `{"lag_start":0,"lag_end":12,"arrived":16000,"budget_paused_seconds":0,"cap_paused_seconds":0,"source_throttled_ms":0}`
	if got := string(st["tail"]); got != want {
		t.Errorf("a step's tail = %s, want %s", got, want)
	}
	if v, ok := keys(Step{})["tail"]; ok {
		t.Errorf("a step without a tail writes tail %s, want no tail key", v)
	}
}

// F5 (falsify M5): run.json's replay block for a shadow run, as preflight builds it.
// quota_percent is the run's source.quotaPercent, its default 20 or a set 35, beside the plan's
// rack, routes, clusters and sampled rate.
func TestShadowReplay(t *testing.T) {
	cfg := shadowConditionsConfig(t, "", "[1]") // source prod in rack-b; quotaPercent defaults to 20
	dst := &kadmin.Cluster{ClusterID: "MkU3OEVBNTcwNTJENDM2Qk", Topics: []kadmin.Topic{
		{Name: "payments", Partitions: []int32{0, 1}}, {Name: "bench.payments", Partitions: []int32{0, 1}}}}
	a, err := replay.Guard(cfg, dst, dst)
	if err != nil {
		t.Fatal(err)
	}
	src := &kadmin.Cluster{ClusterID: "c3JjLWNsdXN0ZXItaWQ"}
	for _, q := range []float64{0, 35} {
		want := `{"mode":"shadow","source_cluster":"prod","source_cluster_id":"c3JjLWNsdXN0ZXItaWQ","target_cluster_id":"MkU3OEVBNTcwNTJENDM2Qk",` +
			`"same_cluster":false,"rack":"rack-b","quota_percent":20,"arrival_per_sec":812.5}`
		if q != 0 {
			cfg.Source.QuotaPercent = &q
			want = strings.Replace(want, `"quota_percent":20`, `"quota_percent":35`, 1)
		}
		info := shadowReplay(cfg, "prod", src, dst, a, "rack-b", 812.5)
		b, err := json.Marshal(info)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		// The keys this test pins; routes, producer and reader are the plan's and replay's own.
		pinned := map[string]json.RawMessage{}
		for _, k := range []string{"mode", "source_cluster", "source_cluster_id", "target_cluster_id", "same_cluster", "rack", "quota_percent", "arrival_per_sec"} {
			if v, ok := m[k]; ok {
				pinned[k] = v
			}
		}
		if got, _ := json.Marshal(pinned); string(got) != canonicalJSON(t, want) {
			t.Errorf("quotaPercent %v: replay = %s, want %s", *cfg.Source.QuotaPercent, got, canonicalJSON(t, want))
		}
		if !slices.Equal(info.Routes, a.Routes()) || !reflect.DeepEqual(info.Reader, replay.TailSettings("rack-b", *cfg.Source.QuotaPercent)) {
			t.Errorf("quotaPercent %v: routes %v and reader %v, want the plan's %v and TailSettings(rack-b, %v)",
				*cfg.Source.QuotaPercent, info.Routes, info.Reader, a.Routes(), *cfg.Source.QuotaPercent)
		}
	}
	if info := shadowReplay(cfg, "prod", dst, dst, a, "", 0); !info.SameCluster || info.Rack != "" || *info.ArrivalPerSec != 0 {
		t.Errorf("a source on the target, no rack, nothing arrived: %+v; want same_cluster, no rack and a rate of 0", *info)
	}
}

// canonicalJSON is s re-marshalled through a map, so key order is json.Marshal's.
func canonicalJSON(t *testing.T, s string) string {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// F6 (falsify M5): in shadow, a step's window at 1x holds what arrives over the run's step at
// the sampled rate: 707 records/s over a 30 s step is 21,210, so a 24 s pause holds about
// 16,968. At 2,100 records/s it holds 50,400, past the producer's 50,000-record buffer, so
// shadow reaches S3's flush warning.
func TestShadowConditionsEstimate(t *testing.T) {
	for _, c := range []struct {
		rate    float64
		reading string
		warn    bool
	}{
		{707, "events[0]: pause at 2s for 24s of step time: holds about 16968 records at 1x", false},
		{2100, "events[0]: pause at 2s for 24s of step time: holds about 50400 records at 1x", true},
	} {
		var out strings.Builder
		e := &engine{o: Options{Timing: Timing{Warmup: 5 * time.Second, Step: 30 * time.Second}, Out: &out},
			r: &Result{}, cfg: shadowConditionsConfig(t, pauseAt("2s", "24s"), "[1]")}
		if _, err := e.shadowConditions(c.rate); err != nil {
			t.Fatalf("%v records/s: %v", c.rate, err)
		}
		if !strings.Contains(out.String(), c.reading) {
			t.Errorf("%v records/s: output lacks %q:\n%s", c.rate, c.reading, out.String())
		}
		want := []Check{{"conditions", "pass", "pause at 2s (24s); keep-up steps only"}}
		if c.warn {
			want = append(want, Check{"conditions", "warn", "events[0]: the pause holds about 50400 records at 1x, more than Understudy's producer buffers (50000 records, or 32 MB): its flush will queue in Understudy's own producer and show up as send delay"})
		}
		if got := e.r.Preflight.Checks; !reflect.DeepEqual(got, want) {
			t.Errorf("%v records/s: checks = %q, want %q", c.rate, got, want)
		}
	}
}

// D10: catch-up's peak rate is the recorded window's in mirror. In shadow it is the live
// topics' mean arrival rate over keep-up's measured windows; a step without a tail is left
// out, and with no tails it is 0.
func TestCatchUpRate(t *testing.T) {
	at := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	step := func(start time.Time, tail *replay.TailWindow) Step {
		return Step{WindowStart: start, WindowEnd: start.Add(20 * time.Second), Tail: tail}
	}
	result := func(mode string, steps ...Step) *Result {
		// WindowRecords is set in shadow too, so a mirror reading there gives a wrong rate, not 0.
		return &Result{Replay: &ReplayInfo{Mode: mode, WindowRecords: 1200}, KeepUp: &KeepUp{Steps: steps}}
	}
	tails := []Step{step(at, &replay.TailWindow{Arrived: 16000}), step(at.Add(time.Minute), &replay.TailWindow{Arrived: 16400})}
	for _, c := range []struct {
		name string
		r    *Result
		want float64
	}{
		{"mirror: the window's records over its length", result("mirror"), 20},
		{"shadow: arrivals over the windows' seconds", result("shadow", tails...), 810},
		{"shadow: a step without a tail is left out", result("shadow", append(slices.Clone(tails), step(at.Add(2*time.Minute), nil))...), 810},
		{"shadow: no steps", result("shadow"), 0},
	} {
		if got := catchUpRate(c.r, time.Minute); got != c.want {
			t.Errorf("%s: catchUpRate = %v, want %v", c.name, got, c.want)
		}
	}
}

// Task 6 review: a keep-up step records the tail over its window only when its call ran. A
// call that failed measured no window of its own (Window would answer from nothing, or from an
// earlier call), so the step has no tail and D10's rate leaves it out. Mirror has no tail.
func TestStepTailOnlyWhenTheCallRan(t *testing.T) {
	at := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	st := &Step{WindowStart: at, WindowEnd: at.Add(20 * time.Second)}
	tail := replay.NewTail(nil, "", nil, nil, 20, nil, 0)
	if got := stepTail(tail, st, nil); got == nil {
		t.Error("a call that ran: no tail, want the tail over the window")
	}
	if got := stepTail(tail, st, errors.New("replay tail: reading the source's start offsets: unable to dial")); got != nil {
		t.Errorf("a call that failed: tail %+v, want none", *got)
	}
	if got := stepTail(nil, st, nil); got != nil {
		t.Errorf("mirror: tail %+v, want none", *got)
	}
}

// Review Focus 1: the session's replay is mirror's Replayer over the plan's window, or in
// shadow a Tail that dials the plan's source connection with the source cluster's rack, reads
// only the plan's partitions under source.quotaPercent and the tail budget, and sends
// through the session's producer.
func TestNewReplayerByMode(t *testing.T) {
	cfg := shadowConditionsConfig(t, "", "[1]") // source prod in rack-b; quotaPercent defaults to 20
	cl := &kadmin.Cluster{ClusterID: "MkU3OEVBNTcwNTJENDM2Qk", Topics: []kadmin.Topic{
		{Name: "payments", Partitions: []int32{0, 1}}, {Name: "bench.payments", Partitions: []int32{0, 1}}}}
	a, err := replay.Guard(cfg, cl, cl)
	if err != nil {
		t.Fatal(err)
	}
	plan := &replayPlan{approved: a, srcConn: []kgo.Opt{kgo.SeedBrokers("localhost:9093")},
		ranges:     replay.Ranges{"payments": {0: {Start: 10, End: 2010}}},
		window:     replay.Schedule{From: time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC), Length: time.Hour, Loop: true},
		partitions: map[string][]int32{"s": {0, 1}}}
	prod := &replay.Producer{}
	sameConn := func(got []kgo.Opt) bool { return len(got) == len(plan.srcConn) && &got[0] == &plan.srcConn[0] }

	t.Run("shadow", func(t *testing.T) {
		old := tailBudget
		t.Cleanup(func() { tailBudget = old })
		tailBudget = 4096
		rp, tail := (&engine{cfg: cfg, replay: plan}).newReplayer(prod)
		tl, ok := rp.(*replay.Tail)
		if !ok {
			t.Fatalf("shadow's replayer is %T, want *replay.Tail", rp)
		}
		if tail != tl {
			t.Errorf("the session's tail is %p, want the replayer %p", tail, tl)
		}
		if !sameConn(tl.Source) || tl.Rack != "rack-b" || tl.QuotaPercent != 20 || tl.Budget != 4096 || tl.Producer != prod {
			t.Errorf("tail: plan's source %t, rack %q, quotaPercent %v, budget %d, session's producer %t; want true, rack-b, 20, 4096, true",
				sameConn(tl.Source), tl.Rack, tl.QuotaPercent, tl.Budget, tl.Producer == prod)
		}
		if !reflect.DeepEqual(tl.Partitions, plan.partitions) || !slices.Equal(tl.Routes, a.Routes()) {
			t.Errorf("tail reads %v over routes %v, want the plan's %v over %v", tl.Partitions, tl.Routes, plan.partitions, a.Routes())
		}
	})
	t.Run("mirror", func(t *testing.T) {
		mirror := *cfg
		mirror.Source.Mode = "mirror"
		rp, tail := (&engine{cfg: &mirror, replay: plan}).newReplayer(prod)
		r, ok := rp.(*replay.Replayer)
		if !ok {
			t.Fatalf("mirror's replayer is %T, want *replay.Replayer", rp)
		}
		if tail != nil {
			t.Errorf("mirror's session has a tail %p, want nil", tail)
		}
		if !sameConn(r.Source) || r.Producer != prod || !slices.Equal(r.Routes, a.Routes()) ||
			!reflect.DeepEqual(r.Ranges, plan.ranges) || !reflect.DeepEqual(r.Window, plan.window) {
			t.Errorf("replayer: plan's source %t, session's producer %t, routes %v, ranges %v, window %+v; want the plan's %v, %v, %+v",
				sameConn(r.Source), r.Producer == prod, r.Routes, r.Ranges, r.Window, a.Routes(), plan.ranges, plan.window)
		}
	})
}
