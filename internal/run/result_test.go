package run

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// The README's verdict block: one line per test that ran. Observe mode judges nothing, so
// it has none.
func TestVerdictsListEachTestThatRan(t *testing.T) {
	if v := (&Result{}).Verdicts(); len(v) != 0 {
		t.Errorf("observe mode: Verdicts() = %q, want none", v)
	}
	r := &Result{KeepUp: &KeepUp{Verdict: "✅ Sustains at least 5x the recorded window's rate: every step passed."}}
	if v := r.Verdicts(); !slices.Equal(v, []string{r.KeepUp.Verdict}) {
		t.Errorf("keep-up only: Verdicts() = %q, want [%q]", v, r.KeepUp.Verdict)
	}
	r.NoLoss = &NoLoss{Verdict: "✅ No records lost, duplicated or out of order (5 checked)."}
	if v := r.Verdicts(); !slices.Equal(v, []string{r.KeepUp.Verdict, r.NoLoss.Verdict}) {
		t.Errorf("keep-up and no-loss: Verdicts() = %q, want keep-up then no-loss", v)
	}
}

// Catch-up's and broker-loss's lines come between keep-up's and no-loss's: the order the
// tests run in.
func TestVerdictsOrder(t *testing.T) {
	r := &Result{KeepUp: &KeepUp{Verdict: "keep-up"}, CatchUp: &CatchUp{Verdict: "catch-up"}, NoLoss: &NoLoss{Verdict: "no-loss"}}
	if v := r.Verdicts(); !slices.Equal(v, []string{"keep-up", "catch-up", "no-loss"}) {
		t.Errorf("Verdicts() = %q, want keep-up, catch-up, no-loss", v)
	}
	r.BrokerLoss = &BrokerLoss{Verdict: "broker-loss"}
	if v := r.Verdicts(); !slices.Equal(v, []string{"keep-up", "catch-up", "broker-loss", "no-loss"}) {
		t.Errorf("Verdicts() = %q, want keep-up, catch-up, broker-loss, no-loss", v)
	}
	r = &Result{BrokerLoss: &BrokerLoss{Verdict: "broker-loss"}}
	if v := r.Verdicts(); !slices.Equal(v, []string{"broker-loss"}) {
		t.Errorf("broker-loss only: Verdicts() = %q, want [broker-loss]", v)
	}
}

// run.json version 14 counts the records that were too large to send, and a step's bytes.
func TestResultSchemaVersionIs14(t *testing.T) {
	if ResultSchemaVersion != 14 {
		t.Errorf("ResultSchemaVersion = %d, want 14 (too_large, steps[].volume, send.behind_ms)", ResultSchemaVersion)
	}
}

// Schema 14's too_large, under the spec's names, for the run and for a step, each written only when
// there is one.
func TestRunJSONNamesTheSchema14Fields(t *testing.T) {
	marshal := func(v any) string {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	const want = `"too_large":{"records":34,"needs_batch_bytes":866905}`
	tooLarge := &replay.TooLarge{Records: 34, Needs: 866_905}
	for name, c := range map[string]struct{ with, without any }{
		"replay":       {ReplayInfo{TooLarge: tooLarge}, ReplayInfo{}},
		"steps[].send": {SendSummary{TooLarge: tooLarge}, SendSummary{}},
	} {
		if got := marshal(c.with); !strings.Contains(got, want) {
			t.Errorf("%s lacks %s: %s", name, want, got)
		}
		if got := marshal(c.without); strings.Contains(got, "too_large") {
			t.Errorf("%s has too_large with nothing to say: %s", name, got)
		}
	}
}

// Schema 13's two new fields, under the spec's names, each written only when there is one.
func TestRunJSONNamesTheSchema13Fields(t *testing.T) {
	marshal := func(r *Result) string {
		t.Helper()
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	got := marshal(&Result{
		RerunOf: &RerunOf{RunID: "20261226T101500Z-m2-keepup-lab", RunJSONSHA256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"},
		Replay:  &ReplayInfo{SourceTopicIDs: map[string]string{"orders": "q7Lb3kKZTq2bWlvqVYcWYQ=="}},
	})
	for _, want := range []string{
		`"rerun_of":{"run_id":"20261226T101500Z-m2-keepup-lab","run_json_sha256":"9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"}`,
		`"source_topic_ids":{"orders":"q7Lb3kKZTq2bWlvqVYcWYQ=="}`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("run.json lacks %s: %s", want, got)
		}
	}
	empty := marshal(&Result{Replay: &ReplayInfo{}})
	for _, unwanted := range []string{`"rerun_of"`, `"source_topic_ids"`} {
		if strings.Contains(empty, unwanted) {
			t.Errorf("run.json has %s with nothing to say: %s", unwanted, empty)
		}
	}
}

// Schema 12's three new fields, under the spec's names: observer is always written, the
// generator file and the group's cap only when there is one.
func TestRunJSONNamesTheSchema12Fields(t *testing.T) {
	marshal := func(r *Result) string {
		t.Helper()
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	got := marshal(&Result{
		Observer:      map[string]string{"client.id": "understudy-observer"},
		GeneratorFile: "gens/peak.json",
		Consumer:      &ConsumerInfo{Group: "understudy-x", Members: 1, CommitIntervalMs: 5000, MaxHeld: 1_000_000},
	})
	for _, want := range []string{`"observer":{"client.id":"understudy-observer"}`, `"generator_file":"gens/peak.json"`, `"max_held":1000000`} {
		if !strings.Contains(got, want) {
			t.Errorf("run.json lacks %s: %s", want, got)
		}
	}
	empty := marshal(&Result{Consumer: &ConsumerInfo{}})
	if !strings.Contains(empty, `"observer":null`) {
		t.Errorf("run.json lacks \"observer\":null: %s", empty)
	}
	for _, unwanted := range []string{`"generator_file"`, `"max_held"`} {
		if strings.Contains(empty, unwanted) {
			t.Errorf("run.json has %s with nothing to say: %s", unwanted, empty)
		}
	}
}

// U15: keep_up.seed is written only when there is one, 0 included; steps[].events only when the
// step has events, each under the spec's names (R15).
func TestConditionsJSON(t *testing.T) {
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
	if s, ok := keys(KeepUp{})["seed"]; ok {
		t.Errorf("KeepUp without a seed writes seed %s, want no seed key", s)
	}
	zero := uint64(0)
	if s := keys(KeepUp{Seed: &zero})["seed"]; string(s) != "0" {
		t.Errorf("KeepUp with seed 0 writes seed %q, want 0", s)
	}
	at := time.Date(2026, 12, 22, 12, 0, 8, 0, time.UTC)
	st := Step{Events: []replay.Realized{{Kind: "pause", Start: at, End: at.Add(3 * time.Second), Records: 600}}}
	want := `[{"kind":"pause","start":"2026-12-22T12:00:08Z","end":"2026-12-22T12:00:11Z","records":600}]`
	if e := keys(st)["events"]; string(e) != want {
		t.Errorf("a step's events = %q, want %s", e, want)
	}
	if e, ok := keys(Step{})["events"]; ok {
		t.Errorf("a step without events writes events %s, want no events key", e)
	}
}

// The json names are the spec's Outputs, exactly; unset times are omitted (omitzero), the
// pointers are null, and the reasons and the sends' text fields are omitted when empty.
func TestBrokerLossJSONNames(t *testing.T) {
	out, err := json.Marshal(&Result{BrokerLoss: &BrokerLoss{}})
	if err != nil {
		t.Fatal(err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(out, &top); err != nil {
		t.Fatal(err)
	}
	if _, ok := top["broker_loss"]; !ok {
		t.Fatalf("no broker_loss in %s", out)
	}
	var bl map[string]json.RawMessage
	if err := json.Unmarshal(top["broker_loss"], &bl); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"status", "verdict", "broker", "left_broker", "confirmed_by", "isr_dropped_at",
		"recovery_seconds", "out_seconds", "limit_seconds", "recovery_threshold_seconds",
		"baseline_p99_ms", "peak_p99_ms", "p99_threshold_ms", "seconds_over_p99", "longest_no_read_seconds",
		"sends", "partitions_short", "urp_peak", "poll_interval_ms", "poll_errors", "longest_poll_gap_seconds",
		"other_brokers_left", "host"} {
		if _, ok := bl[k]; !ok {
			t.Errorf("broker_loss has no %q", k)
		}
	}
	for _, k := range []string{"broker", "left_broker", "isr_dropped_at", "recovery_seconds", "out_seconds", "urp_peak"} {
		if string(bl[k]) != "null" {
			t.Errorf("unset %q = %s, want null", k, bl[k])
		}
	}
	for _, k := range []string{"reasons", "baseline_started", "confirmed_at", "detected_at", "left_at", "returned_at",
		"isr_full_at", "tail_started", "ended_at"} {
		if _, ok := bl[k]; ok {
			t.Errorf("unset %q = %s, want it omitted", k, bl[k])
		}
	}
	var sends map[string]json.RawMessage
	if err := json.Unmarshal(bl["sends"], &sends); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"scheduled", "sent", "acked", "failed", "behind"} {
		if _, ok := sends[k]; !ok {
			t.Errorf("sends has no %q", k)
		}
	}
	for _, k := range []string{"first_error", "behind_why"} {
		if _, ok := sends[k]; ok {
			t.Errorf("empty sends %q present, want omitted", k)
		}
	}
	// Set times and reasons appear, under the spec's names.
	at := t0
	out, _ = json.Marshal(&BrokerLoss{Reasons: []string{"r"}, BaselineStarted: at, ConfirmedAt: at, DetectedAt: at,
		LeftAt: at, ReturnedAt: at, IsrFullAt: at, TailStarted: at, EndedAt: at, IsrDroppedAt: &at})
	var set map[string]json.RawMessage
	if err := json.Unmarshal(out, &set); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"reasons", "baseline_started", "confirmed_at", "detected_at", "left_at", "returned_at",
		"isr_full_at", "tail_started", "ended_at", "isr_dropped_at"} {
		if _, ok := set[k]; !ok {
			t.Errorf("set %q missing from %s", k, out)
		}
	}
}

// The time series labels broker-loss's ticks after keep-up's steps and catch-up's phases:
// baseline from its start to the confirmation, wait to the leave, event to the tail, tail to
// the end.
func TestStepPhaseLabelsBrokerLoss(t *testing.T) {
	at := func(d time.Duration) float64 { return float64(t0.Add(d).UnixNano()) / 1e9 }
	steps := []Step{{Index: 0, Started: t0, WindowStart: t0.Add(5 * time.Second), WindowEnd: t0.Add(25 * time.Second)}}
	bl := &BrokerLoss{BaselineStarted: t0.Add(30 * time.Second), ConfirmedAt: t0.Add(60 * time.Second),
		LeftAt: t0.Add(80 * time.Second), TailStarted: t0.Add(140 * time.Second), EndedAt: t0.Add(150 * time.Second)}
	phase := stepPhase(steps, nil, bl)
	for _, c := range []struct {
		at   time.Duration
		want string
	}{
		{27 * time.Second, "between steps"},
		{30 * time.Second, "broker-loss:baseline"},
		{59 * time.Second, "broker-loss:baseline"},
		{60 * time.Second, "broker-loss:wait"},
		{79 * time.Second, "broker-loss:wait"},
		{80 * time.Second, "broker-loss:event"},
		{139 * time.Second, "broker-loss:event"},
		{140 * time.Second, "broker-loss:tail"},
		{150 * time.Second, "broker-loss:tail"},
		{151 * time.Second, "between steps"},
	} {
		if got := phase(at(c.at)); got != c.want {
			t.Errorf("t0+%v: %q, want %q", c.at, got, c.want)
		}
	}
	// A broker that left before the confirmation (the operator restarted it before
	// answering): the event starts at the leave, so a time between the leave and the
	// confirmation is event, and there is no wait.
	early := &BrokerLoss{BaselineStarted: t0.Add(30 * time.Second), LeftAt: t0.Add(45 * time.Second),
		ConfirmedAt: t0.Add(60 * time.Second), TailStarted: t0.Add(140 * time.Second), EndedAt: t0.Add(150 * time.Second)}
	phase = stepPhase(steps, nil, early)
	for _, c := range []struct {
		at   time.Duration
		want string
	}{
		{40 * time.Second, "broker-loss:baseline"},
		{50 * time.Second, "broker-loss:event"},
		{70 * time.Second, "broker-loss:event"},
		{145 * time.Second, "broker-loss:tail"},
	} {
		if got := phase(at(c.at)); got != c.want {
			t.Errorf("left before the confirmation, t0+%v: %q, want %q", c.at, got, c.want)
		}
	}
	// Not run after the baseline: the later phases never started and label nothing.
	cut := &BrokerLoss{BaselineStarted: t0.Add(30 * time.Second), ConfirmedAt: t0.Add(60 * time.Second), EndedAt: t0.Add(70 * time.Second)}
	phase = stepPhase(steps, nil, cut)
	for _, c := range []struct {
		at   time.Duration
		want string
	}{
		{40 * time.Second, "broker-loss:baseline"},
		{65 * time.Second, "broker-loss:wait"},
		{75 * time.Second, "between steps"},
	} {
		if got := phase(at(c.at)); got != c.want {
			t.Errorf("cut short, t0+%v: %q, want %q", c.at, got, c.want)
		}
	}
	// A signal in the event: it ends at EndedAt, and no tail ever started.
	mid := &BrokerLoss{BaselineStarted: t0.Add(30 * time.Second), ConfirmedAt: t0.Add(60 * time.Second),
		LeftAt: t0.Add(80 * time.Second), EndedAt: t0.Add(100 * time.Second)}
	phase = stepPhase(steps, nil, mid)
	for _, c := range []struct {
		at   time.Duration
		want string
	}{
		{90 * time.Second, "broker-loss:event"},
		{105 * time.Second, "between steps"},
	} {
		if got := phase(at(c.at)); got != c.want {
			t.Errorf("signal in the event, t0+%v: %q, want %q", c.at, got, c.want)
		}
	}
	if got := stepPhase(steps, nil, nil)(at(40 * time.Second)); got != "between steps" {
		t.Errorf("no broker-loss, t0+40s: %q, want between steps", got)
	}
}

// No-loss after a broker-loss that left a broker out says so: a record it held that is unread
// is inconclusive, not lost.
func TestNoLossBrokerNote(t *testing.T) {
	id := int32(12)
	out := &BrokerLoss{LeftBroker: &id, LeftAt: t0}
	want := "No-loss ran after broker-loss with broker 12 still out of the cluster: a record it held that is unread at the deadline is inconclusive, not lost."
	if got := noLossBrokerNote(out); got != want {
		t.Errorf("still out: %q, want %q", got, want)
	}
	back := &BrokerLoss{LeftBroker: &id, LeftAt: t0, ReturnedAt: t0.Add(time.Second)}
	if got := noLossBrokerNote(back); got != "" {
		t.Errorf("returned: %q, want none", got)
	}
	if got := noLossBrokerNote(&BrokerLoss{}); got != "" {
		t.Errorf("no leave: %q, want none", got)
	}
	if got := noLossBrokerNote(nil); got != "" {
		t.Errorf("nil: %q, want none", got)
	}
}

// The time series labels catch-up's ticks by phase, after keep-up's steps: baseline from its
// start to the stop, build from the stop to the rejoin, drain from the rejoin to the end.
func TestStepPhaseLabelsCatchUp(t *testing.T) {
	at := func(d time.Duration) float64 { return float64(t0.Add(d).UnixNano()) / 1e9 }
	steps := []Step{{Index: 0, Started: t0, WindowStart: t0.Add(5 * time.Second), WindowEnd: t0.Add(25 * time.Second)}}
	cu := &CatchUp{BaselineStarted: t0.Add(30 * time.Second), Stopped: t0.Add(55 * time.Second),
		Rejoined: t0.Add(115 * time.Second), Ready: t0.Add(118 * time.Second), Ended: t0.Add(200 * time.Second)}
	phase := stepPhase(steps, cu, nil)
	for _, c := range []struct {
		at   time.Duration
		want string
	}{
		{10 * time.Second, "step 0 window"},
		{27 * time.Second, "between steps"},
		{40 * time.Second, "catch-up:baseline"},
		{55 * time.Second, "catch-up:build"},
		{90 * time.Second, "catch-up:build"},
		{115 * time.Second, "catch-up:drain"},
		{150 * time.Second, "catch-up:drain"},
		{200 * time.Second, "catch-up:drain"},
		{205 * time.Second, "between steps"},
	} {
		if got := phase(at(c.at)); got != c.want {
			t.Errorf("t0+%v: %q, want %q", c.at, got, c.want)
		}
	}
	// A signal in the baseline: it ends at Ended, and the phases that never started label
	// nothing.
	cut := &CatchUp{BaselineStarted: t0.Add(30 * time.Second), Ended: t0.Add(45 * time.Second)}
	phase = stepPhase(steps, cut, nil)
	for _, c := range []struct {
		at   time.Duration
		want string
	}{
		{27 * time.Second, "between steps"},
		{40 * time.Second, "catch-up:baseline"},
		{50 * time.Second, "between steps"},
	} {
		if got := phase(at(c.at)); got != c.want {
			t.Errorf("baseline cut short, t0+%v: %q, want %q", c.at, got, c.want)
		}
	}
	if got := stepPhase(steps, nil, nil)(at(40 * time.Second)); got != "between steps" {
		t.Errorf("no catch-up, t0+40s: %q, want between steps", got)
	}
}
