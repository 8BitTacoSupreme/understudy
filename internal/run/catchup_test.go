package run

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

func okv(v float64) window.Value { return window.Value{V: v, OK: true} }

func tune(topic, key, value string) kadmin.Tuning {
	return kadmin.Tuning{Scope: "topic", Resource: topic, Key: key, Value: value}
}

func TestTopicRetentions(t *testing.T) {
	tunings := []kadmin.Tuning{
		tune("known", "retention.bytes", "1000000"),
		tune("unlimited", "retention.bytes", "-1"),
		tune("unparsable", "retention.bytes", "lots"),
		tune("nobytes", "retention.ms", "1000"),
		{Scope: "broker", Resource: "missing", Key: "retention.bytes", Value: "5"},
	}
	topics := []kadmin.Topic{
		{Name: "known", Partitions: []int32{0, 1, 2}},
		{Name: "unlimited", Partitions: []int32{0}},
	}
	got := topicRetentions(tunings, topics, []string{"known", "unlimited", "unparsable", "nobytes", "missing"})
	want := []topicRetention{
		{Topic: "known", Bytes: 1000000, Known: true, Partitions: 3},
		{Topic: "unlimited", Bytes: -1, Known: true, Partitions: 1},
		{Topic: "unparsable"},
		{Topic: "nobytes"},
		{Topic: "missing"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d retentions, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("retention %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestCatchUpGate(t *testing.T) {
	three := topicRetention{Topic: "a", Bytes: 1_000_000, Known: true, Partitions: 3}
	tests := []struct {
		name string
		low  float64
		rate float64
		need float64
		rs   []topicRetention
		want string
	}{
		{"below 1x", 0.99, 200, 1, nil, "no keep-up step at 1× or above passed"},
		{"exactly 1x runs", 1, 200, 1, []topicRetention{three}, ""},
		{"too small", 1, 200, 3_100_000, []topicRetention{three},
			"the backlog's 3.1 MB won't fit in the replayAs topics' retention.bytes (3.0 MB in all), so retention would delete it unread"},
		{"exactly fits", 1, 200, 3_000_000, []topicRetention{three}, ""},
		{"no topics runs", 1, 200, 3_000_000, nil, ""},
		{"one unlimited", 1, 200, 9e12, []topicRetention{three, {Topic: "b", Bytes: -1, Known: true, Partitions: 1}}, ""},
		{"one unknown", 1, 200, 9e12, []topicRetention{three, {Topic: "b"}}, ""},
		// RS-T6b: a shadow step can pass on a straggler while nothing arrived in any keep-up
		// window. A peak rate of 0 leaves no backlog to build or clear.
		{"nothing arrived", 1, 0, 1, []topicRetention{three}, "the live topics received nothing in keep-up's windows"},
		{"a small rate runs", 1, 0.05, 1, []topicRetention{three}, ""},
		{"below 1x first", 0.99, 0, 1, nil, "no keep-up step at 1× or above passed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := catchUpGate(tc.low, tc.rate, tc.need, tc.rs); got != tc.want {
				t.Errorf("catchUpGate = %q, want %q", got, tc.want)
			}
		})
	}
}

// lagPoints makes one point a second from t0 with the given lags; a negative lag is a missing sample.
func lagPoints(lags ...float64) []lagPoint {
	var out []lagPoint
	for i, l := range lags {
		p := lagPoint{At: t0.Add(time.Duration(i) * time.Second)}
		if l >= 0 {
			p.lagSample = lagSample{Lag: okv(l), End: int64(i) * 1000}
		} else {
			p.lagSample = lagSample{Lag: window.Value{Why: "gone"}}
		}
		out = append(out, p)
	}
	return out
}

func TestBaselineLag(t *testing.T) {
	// End advances 1000/s, so a 1 s commit interval explains 1000 records.
	if got := baselineLag(lagPoints(900, 1400, 1100), time.Second); got != okv(1400) {
		t.Errorf("highest = %+v, want 1400", got)
	}
	if got := baselineLag(lagPoints(300, 300, 300), time.Second); got != okv(1000) {
		t.Errorf("floored = %+v, want 1000 (the allowance)", got)
	}
	got := baselineLag(lagPoints(-1, -1), time.Second)
	if got.OK || got.Why != "no lag sample in the baseline minute; last: gone" {
		t.Errorf("none present = %+v, want the Why", got)
	}
	if got := baselineLag(nil, time.Second); got.OK || got.Why != "no lag sample in the baseline minute" {
		t.Errorf("no points = %+v", got)
	}
}

func TestDrainEnd(t *testing.T) {
	p, found := drainEnd(lagPoints(500, 300, 90, 50), 100)
	if !found || p.Lag.V != 90 {
		t.Errorf("crossing = %+v %v, want the 90 point", p.Lag, found)
	}
	if _, found := drainEnd(lagPoints(500, 300, 200), 100); found {
		t.Error("a series above the baseline ended")
	}
	if p, found := drainEnd(lagPoints(500, 100, 50), 100); !found || p.Lag.V != 100 {
		t.Errorf("exactly at the baseline = %+v %v, want it to end", p.Lag, found)
	}
	if p, found := drainEnd(lagPoints(500, -1, -1, 80), 100); !found || p.Lag.V != 80 {
		t.Errorf("unknown then readable = %+v %v, want the 80 point", p.Lag, found)
	}
	if _, found := drainEnd(lagPoints(-1, -1), 100); found {
		t.Error("unknown samples ended the drain")
	}
}

// The drain loop's decision, from the facts' baseline and limit: over at the first sample
// back at the baseline (drained), once retention deleted records unread (at the rejoin or
// since), or at the limit.
func TestDrainOver(t *testing.T) {
	limit := 3 * time.Minute
	falling := lagPoints(5000, 3000)
	facts := func() catchUpFacts { return catchUpFacts{Baseline: okv(400), Limit: limit} }
	f := facts()
	if _, over := f.drainOver(falling, 10*time.Second); f.Drained || f.DeletedUnread != 0 || over {
		t.Errorf("lag still above the baseline: drained %v, deleted %d, over %v; want it to go on", f.Drained, f.DeletedUnread, over)
	}
	f = facts()
	if end, over := f.drainOver(lagPoints(5000, 300, 200), 10*time.Second); !f.Drained || !over || end.Lag.V != 300 {
		t.Errorf("back at the baseline: end %+v, drained %v, over %v; want drained at the 300 sample", end.Lag, f.Drained, over)
	}
	f = facts()
	if _, over := f.drainOver(falling, limit-time.Millisecond); f.Drained || over {
		t.Errorf("just under the limit: drained %v, over %v; want it to go on", f.Drained, over)
	}
	f = facts()
	if _, over := f.drainOver(falling, limit); f.Drained || !over {
		t.Errorf("at the limit: drained %v, over %v; want over, not drained", f.Drained, over)
	}
	// The rejoin's sample is usually the only sign of records deleted unread: past it the
	// members start at the log start and commit past it, so the drain's samples read 0.
	f = facts()
	f.rejoinSample(lagSample{Lag: okv(12_000), DeletedUnread: 50})
	if f.Backlog != okv(12_000) {
		t.Errorf("backlog %+v, want the rejoin sample's 12,000", f.Backlog)
	}
	if _, over := f.drainOver(falling, 10*time.Second); f.Drained || f.DeletedUnread != 50 || !over {
		t.Errorf("deleted at the rejoin, 0 since: drained %v, deleted %d, over %v; want over with the rejoin's 50", f.Drained, f.DeletedUnread, over)
	}
	gone := lagPoints(5000, 3000, 2000)
	gone[1].DeletedUnread = 7
	f = facts()
	f.rejoinSample(lagSample{Lag: okv(12_000), DeletedUnread: 2})
	if _, over := f.drainOver(gone, 10*time.Second); f.DeletedUnread != 7 || !over {
		t.Errorf("deleted at a drain tick: deleted %d, over %v; want over with the most, 7", f.DeletedUnread, over)
	}
}

// A phase that ends early stops catch-up with the signal, which wins over its error, or with
// its error, named for the phase. A cancelled step returns nil: the signal alone stops it.
func TestPhaseStop(t *testing.T) {
	boom := errors.New("boom")
	for p, want := range map[catchUpPhase]string{
		phaseReset:    "Understudy's consumer group couldn't start at the topics' end: boom",
		phaseBaseline: "replay error during the baseline: boom",
		phaseBuild:    "replay error during the build: boom",
		phaseRejoin:   "Understudy's consumer group couldn't rejoin: boom",
	} {
		var f catchUpFacts
		f.phaseStop(p, false, boom)
		if f.Err != want || f.Signal {
			t.Errorf("phase %d error: err %q, signal %v; want %q", p, f.Err, f.Signal, want)
		}
		f = catchUpFacts{}
		f.phaseStop(p, true, boom)
		if !f.Signal || f.Err != "" {
			t.Errorf("phase %d signalled: err %q, signal %v; want the signal alone", p, f.Err, f.Signal)
		}
	}
	var f catchUpFacts
	f.phaseStop(phaseBuild, true, nil)
	if !f.Signal || f.Err != "" {
		t.Errorf("cancelled step: err %q, signal %v; want the signal", f.Err, f.Signal)
	}
}

// The drain's 1x step's error stops catch-up, unless a signal ended the step (the drain loop
// records it) or an earlier error, a failed rejoin, stands.
func TestDrainStepEnded(t *testing.T) {
	boom := errors.New("boom")
	var f catchUpFacts
	if f.drainStepEnded(boom, false); f.Err != "replay error during the drain: boom" {
		t.Errorf("step error: err %q, want the drain's", f.Err)
	}
	f = catchUpFacts{}
	if f.drainStepEnded(boom, true); f.Err != "" || f.Signal {
		t.Errorf("step error after a signal: err %q, signal %v; want neither", f.Err, f.Signal)
	}
	rejoin := "Understudy's consumer group couldn't rejoin: x"
	f = catchUpFacts{Err: rejoin}
	if f.drainStepEnded(boom, false); f.Err != rejoin {
		t.Errorf("step error after a failed rejoin: err %q, want the rejoin's to stand", f.Err)
	}
	f = catchUpFacts{}
	if f.drainStepEnded(nil, false); f.Err != "" {
		t.Errorf("no step error: err %q", f.Err)
	}
}

// lagTick is a tick at at with group g's lag.
func lagTick(at time.Time, lag float64) tick {
	return tick{At: at, Lag: map[string]lagSample{"g": {Lag: okv(lag)}}}
}

// The baseline is the group's lag over span up to end, both ends in: the lag a failed ladder
// step left just before it, or the build's just after, must not raise it.
func TestBaselineOver(t *testing.T) {
	end := t0.Add(time.Minute)
	from := end.Add(-20 * time.Second)
	ticks := []tick{
		lagTick(from.Add(-time.Second), 50_000),
		lagTick(from, 300),
		lagTick(from.Add(10*time.Second), 200),
		lagTick(end, 250),
		lagTick(end.Add(time.Second), 90_000),
	}
	if got := baselineOver(ticks, "g", end, 20*time.Second, 0); got != okv(300) {
		t.Errorf("baseline %+v, want 300: the window's highest, its first tick included", got)
	}
	ticks[3] = lagTick(end, 400)
	if got := baselineOver(ticks, "g", end, 20*time.Second, 0); got != okv(400) {
		t.Errorf("baseline %+v, want 400: the tick at end included", got)
	}
}

// Catch-up's notes beside its verdict: a short build only once the backlog was read (so the
// build ran), and rebalances after the group was ready.
func TestCatchUpReasons(t *testing.T) {
	cu := func(backlog window.Value, rebalances int) *CatchUp {
		return &CatchUp{BacklogMinutes: 1, PeakRate: 200, BacklogTargetRecords: 12_000, BacklogRecords: backlog, Rebalances: rebalances}
	}
	build := replay.SendWindow{Scheduled: 12_000, Sent: 6_000}
	short := "the build fell short: 30 s of backlog against 1 min asked (it sent 6,000 of 12,000 scheduled records)"
	moved := "2 rebalances after the group was ready; reported, not judged"
	for _, c := range []struct {
		name string
		cu   *CatchUp
		want []string
	}{
		{"full", cu(okv(12_000), 0), nil},
		{"short", cu(okv(6_000), 0), []string{short}},
		{"backlog unread", cu(window.Value{Why: "timed out"}, 0), nil},
		{"rebalances", cu(okv(12_000), 2), []string{moved}},
		{"both", cu(okv(6_000), 2), []string{short, moved}},
	} {
		if got := catchUpReasons(c.cu, build); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: reasons %q, want %q", c.name, got, c.want)
		}
	}
}

// The verdict's "still behind" is the drain's last readable sample; with none readable it
// says why the last one wasn't.
func TestLastLag(t *testing.T) {
	if got := lastLag(lagPoints(5000, 3000, -1)); got != okv(3000) {
		t.Errorf("last readable = %+v, want 3000", got)
	}
	if got := lastLag(lagPoints(-1, -1)); got.OK || got.Why != "gone" {
		t.Errorf("none readable = %+v, want the last one's why", got)
	}
	if got := lastLag(nil); got.OK || got.Why != "no lag sample in the drain" {
		t.Errorf("no samples = %+v", got)
	}
}

// engine.catchUp's gate runs before it touches the session: a gated catch-up is "not run",
// says why, and returns. The backlog's bytes are B × 60 × the last keep-up step at M's send
// rate ÷ M; the retention comes from preflight's topic configs and partitions.
func TestCatchUpNotRunWhenGated(t *testing.T) {
	backlog, commit := 1, 1000
	cfg := &config.Config{}
	cfg.Tests.CatchUp.BacklogMinutes = &backlog
	cfg.Target.Consumers.CommitIntervalMs = &commit
	for _, c := range []struct {
		name string
		low  float64
		want string
	}{
		{"no pass at 1x", 0.5, "⚠️ Catch-up: not run: no keep-up step at 1× or above passed."},
		// 1 min × 60 × 400,000 B/s ÷ 2 = 12 MB, against 1 MB on each of 3 partitions.
		{"retention.bytes", 2, "⚠️ Catch-up: not run: the backlog's 12.0 MB won't fit in the replayAs topics' retention.bytes (3.0 MB in all), so retention would delete it unread."},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out strings.Builder
			r := &Result{
				KeepUp: &KeepUp{CapacityLow: c.low, Steps: []Step{
					{Multiple: 2, Send: SendSummary{BytesPerSec: 900_000}},
					{Multiple: 1, Send: SendSummary{BytesPerSec: 200_000}},
					{Multiple: 2, Send: SendSummary{BytesPerSec: 400_000}},
				}},
				Replay:    &ReplayInfo{WindowRecords: 1200},
				Tunings:   []kadmin.Tuning{tune("dst", "retention.bytes", "1000000")},
				Preflight: Preflight{Cluster: &kadmin.Cluster{Topics: []kadmin.Topic{{Name: "dst", Partitions: []int32{0, 1, 2}}}}},
			}
			e := &engine{o: Options{Out: &out}, r: r, cfg: cfg, topics: []string{"dst"},
				replay: &replayPlan{window: replay.Schedule{Length: 6 * time.Second}}}
			if stopped := e.catchUp(context.Background(), nil); stopped {
				t.Error("a gated catch-up says a signal stopped it")
			}
			// R = 1200 records over 6 s; the limit is 3 × B; the resolution a scrape plus a commit.
			want := &CatchUp{Status: "not run", Verdict: c.want, BacklogMinutes: 1, BuildMultiple: c.low, PeakRate: 200,
				BacklogTargetRecords: 12_000, LimitSeconds: 180, ResolutionSeconds: 6}
			if !reflect.DeepEqual(r.CatchUp, want) {
				t.Errorf("catch_up = %+v\nwant %+v", r.CatchUp, want)
			}
			if !strings.Contains(out.String(), "catch-up: "+c.want+"\n") {
				t.Errorf("output %q doesn't log the verdict", out.String())
			}
		})
	}
}

// RS-T6b, through engine.catchUp: a shadow run whose keep-up windows received nothing (a step
// passed on a straggler) has a peak rate of 0, so catch-up is not run, and says so before the
// retention check, which would fail here too (12 MB against 3 MB).
func TestCatchUpNotRunWhenNothingArrived(t *testing.T) {
	backlog, commit := 1, 1000
	cfg := &config.Config{}
	cfg.Tests.CatchUp.BacklogMinutes = &backlog
	cfg.Target.Consumers.CommitIntervalMs = &commit
	at := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	var out strings.Builder
	r := &Result{
		KeepUp: &KeepUp{CapacityLow: 2, Steps: []Step{{Multiple: 2, WindowStart: at, WindowEnd: at.Add(20 * time.Second),
			Send: SendSummary{BytesPerSec: 400_000}, Tail: &replay.TailWindow{}}}},
		Replay:    &ReplayInfo{Mode: "shadow"},
		Tunings:   []kadmin.Tuning{tune("dst", "retention.bytes", "1000000")},
		Preflight: Preflight{Cluster: &kadmin.Cluster{Topics: []kadmin.Topic{{Name: "dst", Partitions: []int32{0, 1, 2}}}}},
	}
	e := &engine{o: Options{Out: &out}, r: r, cfg: cfg, topics: []string{"dst"}, replay: &replayPlan{}}
	if stopped := e.catchUp(context.Background(), nil); stopped {
		t.Error("a gated catch-up says a signal stopped it")
	}
	verdict := "⚠️ Catch-up: not run: the live topics received nothing in keep-up's windows."
	want := &CatchUp{Status: "not run", Verdict: verdict, BacklogMinutes: 1, BuildMultiple: 2, LimitSeconds: 180, ResolutionSeconds: 6}
	if !reflect.DeepEqual(r.CatchUp, want) {
		t.Errorf("catch_up = %+v\nwant %+v", r.CatchUp, want)
	}
	if !strings.Contains(out.String(), "catch-up: "+verdict+"\n") {
		t.Errorf("output %q doesn't log the verdict", out.String())
	}
}

func TestDrainTrend(t *testing.T) {
	// A point a minute: rises for 6 minutes, then falls for 4. The last 5 minutes' window starts at
	// the point 5 min before the last, so it holds the peak and the fall: negative. The whole series would
	// have a positive slope.
	var pts []lagPoint
	lags := []float64{0, 100, 200, 300, 400, 500, 600, 480, 360, 240, 120}
	for i, l := range lags {
		pts = append(pts, lagPoint{At: t0.Add(time.Duration(i) * time.Minute), lagSample: lagSample{Lag: okv(l)}})
	}
	// Last point is minute 10, so the cut is minute 5: points 500, 600, 480, 360, 240, 120.
	got := drainTrend(pts)
	if !got.OK || got.V >= 0 {
		t.Fatalf("trend = %+v, want negative", got)
	}
	// Points at minutes 5..10 only; the slope of those is about -87.4/min. Including minute 4 (400) would change it.
	if got.V < -100 || got.V > -80 {
		t.Errorf("trend = %v, want about -87", got.V)
	}
}

func TestSpan(t *testing.T) {
	tests := map[time.Duration]string{
		6*time.Minute + 10*time.Second: "6 min 10 s",
		3 * time.Hour:                  "3 h",
		40 * time.Minute:               "40 min",
		10 * time.Second:               "10 s",
		time.Hour + 5*time.Minute:      "1 h 5 min",
		time.Hour:                      "1 h",
		time.Minute:                    "1 min",
		59 * time.Second:               "59 s",
		1500 * time.Millisecond:        "2 s",
	}
	for d, want := range tests {
		if got := Span(d); got != want {
			t.Errorf("Span(%v) = %q, want %q", d, got, want)
		}
	}
}

func TestCatchUpRetention(t *testing.T) {
	const unknown = "topic configs are unknown, so retention can't be checked against catch-up's backlog; the run says so if retention deletes it unread"
	const pass = "retention.ms covers 4 × tests.catchUp.backlogMinutes (40 min) on every replayAs topic"
	tests := []struct {
		name       string
		tunings    []kadmin.Tuning
		topics     []string
		known      bool
		wantStatus string
		wantDetail string
	}{
		{"unknown", []kadmin.Tuning{tune("a", "retention.ms", "-1")}, []string{"a"}, false, "warn", unknown},
		{"unlimited", []kadmin.Tuning{tune("a", "retention.ms", "-1")}, []string{"a"}, true, "pass", pass},
		{"exactly 4B", []kadmin.Tuning{tune("a", "retention.ms", "2400000")}, []string{"a"}, true, "pass", pass},
		{"4B less 1 ms", []kadmin.Tuning{tune("a", "retention.ms", "2399999")}, []string{"a"}, true, "warn",
			"a keeps records 40 min (retention.ms), under 4 × tests.catchUp.backlogMinutes (40 min): retention may delete the backlog before it is read; the run says so if it does"},
		{"two topics, one short", []kadmin.Tuning{tune("a", "retention.ms", "-1"), tune("b", "retention.ms", "60000"), tune("c", "retention.ms", "120000")},
			[]string{"a", "b", "c"}, true, "warn",
			"b keeps records 1 min (retention.ms), under 4 × tests.catchUp.backlogMinutes (40 min): retention may delete the backlog before it is read; the run says so if it does; " +
				"c keeps records 2 min (retention.ms), under 4 × tests.catchUp.backlogMinutes (40 min): retention may delete the backlog before it is read; the run says so if it does"},
		{"missing tuning", []kadmin.Tuning{tune("a", "retention.ms", "-1")}, []string{"a", "b"}, true, "warn", unknown},
		{"other key only", []kadmin.Tuning{tune("a", "retention.bytes", "-1")}, []string{"a"}, true, "warn", unknown},
		{"unparsable", []kadmin.Tuning{tune("a", "retention.ms", "lots")}, []string{"a"}, true, "warn", unknown},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, d := catchUpRetention(tc.tunings, tc.topics, 10, tc.known)
			if st != tc.wantStatus || d != tc.wantDetail {
				t.Errorf("catchUpRetention = %q, %q\nwant %q, %q", st, d, tc.wantStatus, tc.wantDetail)
			}
		})
	}
}

func TestBacklogSpan(t *testing.T) {
	tests := []struct {
		records float64
		want    string
	}{
		{720000, "1 hour"}, {1440000, "2 hours"}, {12000, "1 min"}, {6000, "30 s"}, {600000, "50 min"},
		{9000, "45 s"}, {30000, "3 min"},
	}
	for _, tc := range tests {
		if got := BacklogSpan(tc.records, 200); got != tc.want {
			t.Errorf("BacklogSpan(%v, 200) = %q, want %q", tc.records, got, tc.want)
		}
	}
}

func TestThousands(t *testing.T) {
	for n, want := range map[int64]string{0: "0", 999: "999", 1000: "1,000", 52000: "52,000", 1234567: "1,234,567", -1234: "-1,234"} {
		if got := Thousands(n); got != want {
			t.Errorf("Thousands(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestBuildShortReason(t *testing.T) {
	// Rate 200/s, target 720000 (60 min); 89% is 640800 records.
	got := buildShortReason(640800, 720000, 200, 60, 1_000_000, 1_200_000)
	want := "the build fell short: 53 min of backlog against 60 min asked (it sent 1,000,000 of 1,200,000 scheduled records)"
	if got != want {
		t.Errorf("89%% = %q, want %q", got, want)
	}
	if got := buildShortReason(648000, 720000, 200, 60, 1, 1); got != "" {
		t.Errorf("90%% = %q, want empty", got)
	}
}

func TestJudgeCatchUp(t *testing.T) {
	base := catchUpFacts{
		Multiple: 2, Rate: 200, Baseline: okv(1000), Backlog: okv(720000), Drained: true,
		Drain: 6*time.Minute + 10*time.Second, Limit: 3 * time.Hour, Resolution: 10 * time.Second,
	}
	atLimit := func(mod func(*catchUpFacts)) catchUpFacts {
		f := base
		f.Drained, f.Drain = false, 0
		f.Last, f.Trend = okv(1234567), okv(-30839.175)
		if mod != nil {
			mod(&f)
		}
		return f
	}
	tests := []struct {
		name       string
		f          catchUpFacts
		wantStatus string
		want       string
	}{
		{"pass", base, "pass", "✅ Clears 1 hour of peak backlog in 6 min 10 s."},
		{"pass with a zero drain", func() catchUpFacts { f := base; f.Drain = 0; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in under 10 s."},
		{"pass at resolution", func() catchUpFacts { f := base; f.Drain = 10 * time.Second; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in under 10 s."},
		{"pass past resolution", func() catchUpFacts { f := base; f.Drain = 11 * time.Second; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in 11 s."},
		{"pass throttled", func() catchUpFacts { f := base; f.ThrottledMs = 229400; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in 6 min 10 s, while a broker throttled Understudy's consumer for 62% of it."},
		{"pass throttled at exactly 5%", func() catchUpFacts { f := base; f.ThrottledMs = 18500; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in 6 min 10 s, while a broker throttled Understudy's consumer for 5% of it."},
		{"fail throttled at exactly 5% of the limit", atLimit(func(f *catchUpFacts) { f.Multiple, f.ThrottledMs = 1.2, 540000 }), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; lag was still falling (about 40 min more at the last rate). A broker throttled Understudy's consumer for 5% of the drain: a client quota or a cluster limit."},
		{"pass barely throttled", func() catchUpFacts { f := base; f.ThrottledMs = 18130; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in 6 min 10 s."},
		{"pass wide resolution", func() catchUpFacts { f := base; f.Resolution, f.Drain = 35*time.Second, 30*time.Second; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in under 35 s."},
		{"fail falling", atLimit(nil), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; lag was still falling (about 40 min more at the last rate)."},
		{"fail rising", atLimit(func(f *catchUpFacts) { f.Trend = okv(5) }), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; lag had stopped falling."},
		{"fail flat", atLimit(func(f *catchUpFacts) { f.Trend = okv(0) }), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; lag had stopped falling."},
		{"fail trend unknown", atLimit(func(f *catchUpFacts) { f.Trend = window.Value{Why: "x"} }), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; its trend is unknown."},
		{"inconclusive low multiple", atLimit(func(f *catchUpFacts) { f.Multiple = 1.33 }), "inconclusive",
			"⚠️ Catch-up: 1,234,567 records still behind after 3 h; keep-up only showed Understudy's consumer reading at 1.33× the peak, so it may be the limit."},
		{"fail at 4/3", atLimit(func(f *catchUpFacts) { f.Multiple = 4.0 / 3 }), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; lag was still falling (about 40 min more at the last rate)."},
		{"fail held back", atLimit(func(f *catchUpFacts) { f.Multiple, f.ThrottledMs = 1.2, 600000 }), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; lag was still falling (about 40 min more at the last rate). A broker throttled Understudy's consumer for 6% of the drain: a client quota or a cluster limit."},
		{"low multiple barely throttled", atLimit(func(f *catchUpFacts) { f.Multiple, f.ThrottledMs = 1.2, 530000 }), "inconclusive",
			"⚠️ Catch-up: 1,234,567 records still behind after 3 h; keep-up only showed Understudy's consumer reading at 1.2× the peak, so it may be the limit."},
		{"retention beats drained", func() catchUpFacts { f := base; f.DeletedUnread = 52000; return f }(), "inconclusive",
			"⚠️ Catch-up: retention deleted 52,000 records of the backlog before Understudy's consumer read them."},
		{"err beats drained", func() catchUpFacts { f := base; f.Err = "replay error during the drain: x"; return f }(), "inconclusive",
			"⚠️ Catch-up: replay error during the drain: x."},
		{"rejoin err", func() catchUpFacts { f := base; f.Err = "Understudy's consumer group couldn't rejoin: y"; return f }(), "inconclusive",
			"⚠️ Catch-up: Understudy's consumer group couldn't rejoin: y."},
		{"signal beats err", func() catchUpFacts { f := base; f.Err, f.Signal = "boom", true; return f }(), "inconclusive",
			"⚠️ Catch-up: stopped by signal before the drain finished."},
		{"no baseline", func() catchUpFacts { f := base; f.Baseline = window.Value{Why: "no lag sample"}; return f }(), "inconclusive",
			"⚠️ Catch-up: lag couldn't be read: no baseline (no lag sample)."},
		{"no backlog", func() catchUpFacts { f := base; f.Backlog = window.Value{Why: "coordinator down"}; return f }(), "inconclusive",
			"⚠️ Catch-up: lag couldn't be read at the rejoin (coordinator down)."},
		{"no last", atLimit(func(f *catchUpFacts) { f.Last = window.Value{Why: "all missing"} }), "inconclusive",
			"⚠️ Catch-up: lag couldn't be read during the drain (all missing)."},
		// A drain that ended after the limit didn't clear within it: the limit's rows judge it,
		// as if it hadn't drained (R12), never a pass. One that ends at the limit is within it.
		{"pass at exactly the limit", func() catchUpFacts { f := base; f.Drain = f.Limit; return f }(), "pass",
			"✅ Clears 1 hour of peak backlog in 3 h."},
		{"drained past the limit fails", atLimit(func(f *catchUpFacts) { f.Drained, f.Drain = true, f.Limit+time.Minute }), "fail",
			"❌ Catch-up: 1,234,567 records still behind after 3 h; lag was still falling (about 40 min more at the last rate)."},
		{"drained past the limit, low multiple", atLimit(func(f *catchUpFacts) { f.Drained, f.Drain, f.Multiple = true, f.Limit+time.Millisecond, 1.2 }), "inconclusive",
			"⚠️ Catch-up: 1,234,567 records still behind after 3 h; keep-up only showed Understudy's consumer reading at 1.2× the peak, so it may be the limit."},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			status, verdict := judgeCatchUp(tc.f)
			if status != tc.wantStatus || verdict != tc.want {
				t.Errorf("judge = %q %q\nwant   %q %q", status, verdict, tc.wantStatus, tc.want)
			}
		})
	}
}
