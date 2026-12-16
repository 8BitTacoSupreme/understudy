package run

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/config"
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
			got := lagSamples(tc.l, []string{"g"})["g"]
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

func TestGroupLeftNote(t *testing.T) {
	got := groupLeftNote("understudy-r1", errors.New("GROUP_AUTHORIZATION_FAILED"))
	want := "consumer group understudy-r1 was not deleted (GROUP_AUTHORIZATION_FAILED): delete it with kafka-consumer-groups --bootstrap-server <bootstrap> --delete --group understudy-r1"
	if got != want {
		t.Errorf("groupLeftNote =\n %q\nwant\n %q", got, want)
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
	got := closeGroup(failing, []string{"earlier"})
	want := []string{"earlier", groupLeftNote("understudy-r1", failing.err)}
	if !slices.Equal(got, want) || failing.closed != 1 || !failing.hasDeadline {
		t.Errorf("failing close: notes %q, closed %d times, deadline %v; want %q, once, with a deadline", got, failing.closed, failing.hasDeadline, want)
	}
	ok := &fakeGroup{}
	if got := closeGroup(ok, []string{"earlier"}); !slices.Equal(got, []string{"earlier"}) || ok.closed != 1 {
		t.Errorf("succeeding close: notes %q, closed %d times; want only the earlier note, once", got, ok.closed)
	}
}
