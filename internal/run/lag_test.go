package run

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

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
