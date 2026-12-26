package run

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

func partLag(topic string, p int32, lag, end int64, err error) kadm.GroupMemberLag {
	return kadm.GroupMemberLag{Topic: topic, Partition: p, Lag: lag, End: kadm.ListedOffset{Offset: end}, Err: err}
}

func lagOf(parts ...kadm.GroupMemberLag) kadm.GroupLag {
	g := kadm.GroupLag{}
	for _, m := range parts {
		if g[m.Topic] == nil {
			g[m.Topic] = map[int32]kadm.GroupMemberLag{}
		}
		g[m.Topic][m.Partition] = m
	}
	return g
}

func TestLagSamples(t *testing.T) {
	tests := []struct {
		name    string
		l       kadm.DescribedGroupLags
		want    window.Value
		wantEnd int64
	}{
		{"absent", kadm.DescribedGroupLags{}, window.Value{Why: "no answer for the group"}, 0},
		{"describe error", kadm.DescribedGroupLags{"g": {State: "Stable", DescribeErr: errors.New("coordinator unavailable")}},
			window.Value{Why: "coordinator unavailable"}, 0},
		{"fetch error", kadm.DescribedGroupLags{"g": {State: "Stable", FetchErr: errors.New("fetch offsets failed")}},
			window.Value{Why: "fetch offsets failed"}, 0},
		{"dead", kadm.DescribedGroupLags{"g": {State: "Dead"}}, window.Value{Why: "the group doesn't exist"}, 0},
		{"no commits", kadm.DescribedGroupLags{"g": {State: "Empty"}}, window.Value{Why: "the group has no committed offsets"}, 0},
		{"bad partition", kadm.DescribedGroupLags{"g": {State: "Stable", Lag: lagOf(
			partLag("t", 0, 5, 100, nil), partLag("t", 1, -1, 0, errors.New("offset out of range")))}},
			window.Value{Why: "partition t[1]: offset out of range"}, 0},
		{"ok", kadm.DescribedGroupLags{"g": {State: "Stable", Lag: lagOf(
			partLag("t", 0, 5, 100, nil), partLag("t", 1, 7, 200, nil))}},
			window.Value{V: 12, OK: true}, 300},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := lagSampleOf(tc.l, "g")
			if got.Lag != tc.want || got.End != tc.wantEnd {
				t.Errorf("sample = %+v (end %d), want %+v (end %d)", got.Lag, got.End, tc.want, tc.wantEnd)
			}
		})
	}
}

func TestSeriesAddsLagPoints(t *testing.T) {
	ticks := []tick{
		{At: t0, Lag: map[string]lagSample{"g": {Lag: window.Value{V: 12, OK: true}, End: 300}}},
		{At: t0.Add(time.Second), Lag: map[string]lagSample{"g": {Lag: window.Value{Why: "the group doesn't exist"}}}},
	}
	var got []Point
	for _, p := range series(ticks, nil, nil, nil, nil, nil, warmupThen(t0), nil) {
		if p.Metric == "lag_records" {
			got = append(got, p)
		}
	}
	if len(got) != 1 || got[0].Source != "group:g" || got[0].Value != 12 || got[0].Unix != float64(t0.UnixNano())/1e9 {
		t.Errorf("lag points = %+v, want one group:g point of 12 at the first tick", got)
	}
}

func TestLagSamplerWithNoGroupsIsNil(t *testing.T) {
	e := &engine{}
	f, closeLag, err := e.lagSampler(nil)
	if err != nil || f != nil || closeLag == nil {
		t.Fatalf("lagSampler(nil) = func nil %v, close nil %v, err %v; want a nil func, a callable close, no error", f == nil, closeLag == nil, err)
	}
	closeLag()
}

func TestLagSampleFuncFailedCallMarksEveryGroupMissing(t *testing.T) {
	call := func(context.Context, ...string) (kadm.DescribedGroupLags, error) {
		return nil, errors.New("broker down")
	}
	got := lagSampleFunc(call, []string{"a", "b"})(context.Background())
	if len(got) != 2 {
		t.Fatalf("got %d samples, want 2: %+v", len(got), got)
	}
	for _, g := range []string{"a", "b"} {
		if got[g].Lag.OK || got[g].Lag.Why != "broker down" {
			t.Errorf("group %s = %+v, want missing with Why %q", g, got[g].Lag, "broker down")
		}
	}
}

// kadm fails a whole Lag call when any group in it is unauthorized (DescribeGroups returns
// *AuthError for the call, never in the group's Err), so one call per group keeps a denied
// observed group from blanking Understudy's own group.
func TestLagSampleFuncKeepsEachGroupsErrorItsOwn(t *testing.T) {
	call := func(_ context.Context, groups ...string) (kadm.DescribedGroupLags, error) {
		if slices.Contains(groups, "denied") {
			return nil, &kadm.AuthError{Err: kerr.GroupAuthorizationFailed}
		}
		out := kadm.DescribedGroupLags{}
		for _, g := range groups {
			out[g] = kadm.DescribedGroupLag{Group: g, State: "Stable", Lag: lagOf(partLag("t", 0, 5, 100, nil))}
		}
		return out, nil
	}
	got := lagSampleFunc(call, []string{"denied", "understudy-R1"})(context.Background())
	want := map[string]lagSample{
		"denied":        {Lag: window.Value{Why: "GROUP_AUTHORIZATION_FAILED: Not authorized to access group: Group authorization failed."}},
		"understudy-R1": {Lag: window.Value{V: 5, OK: true}, End: 100},
	}
	if !maps.Equal(got, want) {
		t.Errorf("samples = %+v, want %+v", got, want)
	}
}

func TestSampleTickRunsTheLagFuncOnlyWhenGiven(t *testing.T) {
	e := &engine{}
	_, none := e.sampleTick(context.Background(), nil, nil)
	if none != nil {
		t.Errorf("nil lag func gave sample %+v, want nil", none)
	}
	want := map[string]lagSample{"g": {Lag: window.Value{V: 3, OK: true}}}
	_, got := e.sampleTick(context.Background(), nil, func(context.Context) map[string]lagSample { return want })
	if got["g"] != want["g"] {
		t.Errorf("sample = %+v, want %+v", got, want)
	}
}

func TestGroupCap(t *testing.T) {
	for members, want := range map[int]int{1: 1_000_000, 3: 1_000_000, 0: 0} {
		if got := groupCap(members); got != want {
			t.Errorf("groupCap(%d) = %d, want %d", members, got, want)
		}
	}
}

func TestOwnGroup(t *testing.T) {
	cfg := func(mode string, members int) *config.Config {
		return &config.Config{Source: config.Source{Mode: mode}, Target: config.Target{Consumers: config.Consumers{Members: &members}}}
	}
	tests := []struct {
		name string
		cfg  *config.Config
		want string
	}{
		{"mirror, one member", cfg("mirror", 1), "understudy-20261215T120000Z-bench-lab"},
		{"mirror, group off", cfg("mirror", 0), ""},
		// Shadow reuses Understudy's own group (spec goal 1).
		{"shadow, two members", cfg("shadow", 2), "understudy-20261215T120000Z-bench-lab"},
		{"shadow, group off", cfg("shadow", 0), ""},
		{"observe, two members", cfg("observe", 2), ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ownGroup(tc.cfg, "20261215T120000Z-bench-lab"); got != tc.want {
				t.Errorf("ownGroup = %q, want %q", got, tc.want)
			}
		})
	}
}

// windowPoints are points every 5 s over 0–60 s, landing 200 records/s (End(t) = 1e6 +
// 200t), with lag(t).
func windowPoints(lag func(t float64) float64) []lagPoint {
	var ps []lagPoint
	for s := 0; s <= 60; s += 5 {
		ps = append(ps, lagPoint{At: t0.Add(time.Duration(s) * time.Second),
			lagSample: lagSample{Lag: window.Value{V: lag(float64(s)), OK: true}, End: 1_000_000 + 200*int64(s)}})
	}
	return ps
}

func TestLagWindow(t *testing.T) {
	ramp := func(t float64) float64 { return 100 * t }
	// without blanks the points at idx, each missing with its own reason.
	without := func(ps []lagPoint, idx ...int) []lagPoint {
		for _, i := range idx {
			ps[i].lagSample = lagSample{Lag: window.Value{Why: fmt.Sprintf("miss %d", i)}}
		}
		return ps
	}
	known := []struct {
		name                    string
		points                  []lagPoint
		commit                  time.Duration
		growth, last, allowance float64
	}{
		// The commit sawtooth sampled in phase: flat, under one commit interval's records.
		{"sawtooth in phase", windowPoints(func(t float64) float64 { return 200 * math.Mod(t+2.3, 5) }), 5 * time.Second, 0, 460, 1000},
		// Out of phase the samples alias into a slope; the last sample is under the allowance.
		{"sawtooth out of phase", windowPoints(func(t float64) float64 { return 200 * math.Mod(t, 7) }), 7 * time.Second, 276.9, 800, 1400},
		{"ramp", windowPoints(ramp), 5 * time.Second, 6000, 6000, 1000},
		// Exactly half present is enough; the landed rate is read between the present ends.
		{"half present", without(windowPoints(ramp)[:12], 0, 2, 4, 6, 8, 10), 5 * time.Second, 6000, 5500, 1000},
		{"two points", windowPoints(ramp)[3:5], 5 * time.Second, 6000, 2000, 1000},
	}
	for _, c := range known {
		t.Run(c.name, func(t *testing.T) {
			growth, last, allowance := lagWindow(c.points, c.commit)
			if !growth.OK || math.Abs(growth.V-c.growth) > 1 {
				t.Errorf("growth = %+v, want %v (±1) records/min", growth, c.growth)
			}
			if !last.OK || math.Abs(last.V-c.last) > 1e-6 {
				t.Errorf("last = %+v, want %v", last, c.last)
			}
			if math.Abs(allowance-c.allowance) > 1e-6 {
				t.Errorf("allowance = %v, want %v", allowance, c.allowance)
			}
		})
	}
	unknown := []struct {
		name   string
		points []lagPoint
		why    string
	}{
		{"fewer than half present", without(windowPoints(ramp), 0, 2, 4, 6, 8, 10, 12), "6 of 13 samples in the window; last: miss 12"},
		{"one point", windowPoints(ramp)[:1], "1 of 1 samples in the window"},
		{"no points", nil, "no samples in the window"},
	}
	for _, c := range unknown {
		t.Run(c.name, func(t *testing.T) {
			growth, last, allowance := lagWindow(c.points, 5*time.Second)
			want := window.Value{Why: c.why}
			if growth != want || last != want || allowance != 0 {
				t.Errorf("lagWindow = %+v, %+v, %v; want %+v for both, allowance 0", growth, last, allowance, want)
			}
		})
	}
}

// groupPoints keeps one point per selected tick, a missing sample included.
func TestGroupPoints(t *testing.T) {
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	gone := lagSample{Lag: window.Value{Why: "coordinator unavailable"}}
	ticks := []tick{
		{At: at(0), Lag: map[string]lagSample{"g": {Lag: val(1), End: 10}}},
		{At: at(5), Lag: map[string]lagSample{"g": gone}},
		{At: at(10), Lag: map[string]lagSample{"g": {Lag: val(3), End: 30}, "h": {Lag: val(9), End: 90}}},
		{At: at(15), Lag: map[string]lagSample{"g": {Lag: val(4), End: 40}}},
	}
	got := groupPoints(ticks, "g", func(t tick) bool { return !t.At.Before(at(5)) && !t.At.After(at(10)) })
	want := []lagPoint{{At: at(5), lagSample: gone}, {At: at(10), lagSample: lagSample{Lag: val(3), End: 30}}}
	if !slices.Equal(got, want) {
		t.Errorf("groupPoints = %+v\nwant %+v", got, want)
	}
}

// R10: with the group off, a step's consumer values read not measured, with the why.
func TestStepConsumer(t *testing.T) {
	ramp := windowPoints(func(t float64) float64 { return 100 * t })
	off := window.Value{Why: "the own consumer group is off (target.consumers.members: 0)"}
	if got := stepConsumer(false, ramp, 5*time.Second, 3*time.Second, 2); *got != (StepConsumer{LagGrowthPerMin: off, LagLast: off, ThrottledMs: off}) {
		t.Errorf("group off: %+v, want every value not measured with %q", *got, off.Why)
	}
	got := stepConsumer(true, ramp, 5*time.Second, 3*time.Second, 2)
	if !got.LagGrowthPerMin.OK || math.Abs(got.LagGrowthPerMin.V-6000) > 1 || got.LagLast != val(6000) || got.LagAllowance != 1000 ||
		got.ThrottledMs != val(3000) || got.Rebalances != 2 {
		t.Errorf("group on: %+v, want growth 6000, last 6000, allowance 1000, throttled 3000 ms, 2 rebalances", *got)
	}
}

// Mirror mode: each step reports the observed groups over its own window, and with the
// group off its consumer values are not measured.
func TestAnalyzeStepObservedGroupsAreTheWindows(t *testing.T) {
	at := func(s int, lag float64) tick {
		return tick{At: t0.Add(time.Duration(s) * time.Second), Lag: map[string]lagSample{"obs": {Lag: val(lag), End: 100 * int64(s)}}}
	}
	ticks := []tick{at(0, 9000), at(10, 100), at(11, 100), at(12, 100), at(20, 1)}
	e := &engine{cfg: &config.Config{Target: config.Target{ObserveGroups: []string{"obs"}}}}
	st := &Step{WindowStart: t0.Add(10 * time.Second), WindowEnd: t0.Add(12 * time.Second)}
	e.analyzeStep(st, ticks, nil, replay.NewStats(), nil)
	if want := []ObservedGroup{{Group: "obs", LagGrowthPerMin: val(0), LagLast: val(100)}}; !slices.Equal(st.ObservedGroups, want) {
		t.Errorf("observed groups = %+v, want %+v", st.ObservedGroups, want)
	}
	off := window.Value{Why: groupOffWhy}
	if st.Consumer == nil || *st.Consumer != (StepConsumer{LagGrowthPerMin: off, LagLast: off, ThrottledMs: off}) {
		t.Errorf("consumer = %+v, want not measured (group off)", st.Consumer)
	}
}

// Observe mode reports the observed groups over the window phase only, not the warmup.
func TestFinalizeObservedGroupsAreTheWindowPhase(t *testing.T) {
	at := func(s int, phase string, lag float64) tick {
		return tick{At: t0.Add(time.Duration(s) * time.Second), Phase: phase, Lag: map[string]lagSample{"obs": {Lag: val(lag), End: 100 * int64(s)}}}
	}
	ticks := []tick{at(0, "warmup", 9000), at(5, "warmup", 5000), at(10, "window", 100), at(15, "window", 100), at(20, "window", 100)}
	e := &engine{cfg: &config.Config{Target: config.Target{ObserveGroups: []string{"obs"}}}, r: &Result{}}
	e.finalize(ticks, consume.NewObserver(), t0.Add(10*time.Second))
	if want := []ObservedGroup{{Group: "obs", LagGrowthPerMin: val(0), LagLast: val(100)}}; !slices.Equal(e.r.ObservedGroups, want) {
		t.Errorf("observed groups = %+v, want %+v", e.r.ObservedGroups, want)
	}
}

func TestGroupLeftNote(t *testing.T) {
	clusterOf := func(protocol string, brokers ...string) *config.Cluster {
		return &config.Cluster{Brokers: brokers, Security: config.Security{Protocol: protocol}}
	}
	const secured = " --command-config <client.properties>"
	const securedNote = " (<client.properties>: a properties file with the cluster's security settings)"
	for _, c := range []struct {
		name string
		err  error
		cl   *config.Cluster
		want string
	}{
		{"auth error, PLAINTEXT, two brokers", kerr.GroupAuthorizationFailed, clusterOf("PLAINTEXT", "b1:9092", "b2:9092"),
			"consumer group understudy-r1 was not deleted (GROUP_AUTHORIZATION_FAILED: Not authorized to access group: Group authorization failed.): Understudy needs DELETE on groups prefixed understudy-. Delete it with: kafka-consumer-groups --bootstrap-server b1:9092,b2:9092 --delete --group understudy-r1"},
		{"other error, SASL_SSL", context.DeadlineExceeded, clusterOf("SASL_SSL", "b1:9095"),
			"consumer group understudy-r1 was not deleted (context deadline exceeded). Delete it with: kafka-consumer-groups --bootstrap-server b1:9095" + secured + " --delete --group understudy-r1" + securedNote},
		{"wrapped auth error, SSL", fmt.Errorf("delete: %w", kerr.GroupAuthorizationFailed), clusterOf("SSL", "b1:9094"),
			"consumer group understudy-r1 was not deleted (delete: GROUP_AUTHORIZATION_FAILED: Not authorized to access group: Group authorization failed.): Understudy needs DELETE on groups prefixed understudy-. Delete it with: kafka-consumer-groups --bootstrap-server b1:9094" + secured + " --delete --group understudy-r1" + securedNote},
		{"other error, PLAINTEXT", errors.New("boom"), clusterOf("PLAINTEXT", "b1:9092"),
			"consumer group understudy-r1 was not deleted (boom). Delete it with: kafka-consumer-groups --bootstrap-server b1:9092 --delete --group understudy-r1"},
	} {
		if got := groupLeftNote("understudy-r1", c.err, c.cl); got != c.want {
			t.Errorf("%s: groupLeftNote =\n %q\nwant\n %q", c.name, got, c.want)
		}
	}
}

// fakeGroup is a group whose Close returns err, recording that it was called and whether
// its context had a deadline.
type fakeGroup struct {
	err         error
	closed      int
	hasDeadline bool
}

func (g *fakeGroup) Close(ctx context.Context) error {
	g.closed++
	_, g.hasDeadline = ctx.Deadline()
	return g.err
}
func (g *fakeGroup) Name() string { return "understudy-r1" }

func TestCloseGroupNotesAGroupLeftBehind(t *testing.T) {
	failing := &fakeGroup{err: errors.New("GROUP_AUTHORIZATION_FAILED")}
	cl := &config.Cluster{Brokers: []string{"b1:9092"}, Security: config.Security{Protocol: "PLAINTEXT"}}
	var out bytes.Buffer
	got := closeGroup(failing, []string{"earlier"}, cl, &out)
	note := groupLeftNote("understudy-r1", failing.err, cl)
	want := []string{"earlier", note}
	if !slices.Equal(got, want) || failing.closed != 1 || !failing.hasDeadline {
		t.Errorf("failing close: notes %q, closed %d times, deadline %v; want %q, once, with a deadline", got, failing.closed, failing.hasDeadline, want)
	}
	if out.String() != note+"\n" {
		t.Errorf("failing close printed %q, want the note and a newline %q", out.String(), note+"\n")
	}
	ok := &fakeGroup{}
	out.Reset()
	if got := closeGroup(ok, []string{"earlier"}, cl, &out); !slices.Equal(got, []string{"earlier"}) || ok.closed != 1 || out.Len() != 0 {
		t.Errorf("succeeding close: notes %q, closed %d times, printed %q; want only the earlier note, once, nothing printed", got, ok.closed, out.String())
	}
}

func TestLagSamplesDeletedUnread(t *testing.T) {
	part := func(p int32, commitAt, start int64, startErr error) kadm.GroupMemberLag {
		m := partLag("t", p, 10, 500, nil)
		m.Commit = kadm.Offset{At: commitAt}
		m.Start = kadm.ListedOffset{Offset: start, Err: startErr}
		return m
	}
	tests := []struct {
		name  string
		parts []kadm.GroupMemberLag
		want  int64
	}{
		{"log start past the commit", []kadm.GroupMemberLag{part(0, 100, 150, nil)}, 50},
		{"equal", []kadm.GroupMemberLag{part(0, 100, 100, nil)}, 0},
		{"start error ignored", []kadm.GroupMemberLag{part(0, 100, 150, errors.New("x"))}, 0},
		{"no commit ignored", []kadm.GroupMemberLag{part(0, -1, 150, nil)}, 0},
		{"summed", []kadm.GroupMemberLag{part(0, 100, 150, nil), part(1, 10, 40, nil), part(2, 90, 80, nil)}, 80},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := lagSampleOf(kadm.DescribedGroupLags{"g": {State: "Stable", Lag: lagOf(tc.parts...)}}, "g")
			if got.DeletedUnread != tc.want {
				t.Errorf("DeletedUnread = %d, want %d", got.DeletedUnread, tc.want)
			}
		})
	}
}
