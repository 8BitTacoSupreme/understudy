package run

import (
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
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
		need float64
		rs   []topicRetention
		want string
	}{
		{"below 1x", 0.99, 1, nil, "no keep-up step at 1× or above passed"},
		{"exactly 1x runs", 1, 1, []topicRetention{three}, ""},
		{"too small", 1, 3_100_000, []topicRetention{three},
			"the backlog's 3.1 MB won't fit in the replayAs topics' retention.bytes (3.0 MB in all), so retention would delete it unread"},
		{"exactly fits", 1, 3_000_000, []topicRetention{three}, ""},
		{"no topics runs", 1, 3_000_000, nil, ""},
		{"one unlimited", 1, 9e12, []topicRetention{three, {Topic: "b", Bytes: -1, Known: true, Partitions: 1}}, ""},
		{"one unknown", 1, 9e12, []topicRetention{three, {Topic: "b"}}, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := catchUpGate(tc.low, tc.need, tc.rs); got != tc.want {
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
