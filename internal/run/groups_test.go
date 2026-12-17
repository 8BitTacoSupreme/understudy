package run

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

func TestCheckOwnGroup(t *testing.T) {
	cfg := func(members, commitMs int) *config.Config {
		return &config.Config{Source: config.Source{Mode: "mirror"},
			Target: config.Target{Consumers: config.Consumers{Members: &members, CommitIntervalMs: &commitMs}}}
	}
	tests := []struct {
		name   string
		cfg    *config.Config
		detail string
	}{
		{"on, one member", cfg(1, 5000),
			"understudy-R1: 1 member will read bench-a, bench-b, committing every 5000 ms; its READ ACL is proven when the session opens, before any load; deleting it when the run ends needs DELETE on understudy- groups"},
		{"on, two members", cfg(2, 250),
			"understudy-R1: 2 members will read bench-a, bench-b, committing every 250 ms; its READ ACL is proven when the session opens, before any load; deleting it when the run ends needs DELETE on understudy- groups"},
		{"off", cfg(0, 5000), "off (target.consumers.members: 0): no group is made, and consumer lag isn't judged"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := &engine{r: &Result{RunID: "R1"}, cfg: tc.cfg, o: Options{Out: io.Discard}, topics: []string{"bench-a", "bench-b"}}
			e.checkOwnGroup()
			want := []Check{{Name: "consumer group", Status: "pass", Detail: tc.detail}}
			if got := e.r.Preflight.Checks; !slices.Equal(got, want) {
				t.Errorf("checks = %+v, want %+v", got, want)
			}
		})
	}
}

func TestCheckObservedGroups(t *testing.T) {
	described := func(g kadm.DescribedGroup) func(context.Context, ...string) (kadm.DescribedGroups, error) {
		return func(context.Context, ...string) (kadm.DescribedGroups, error) {
			return kadm.DescribedGroups{g.Group: g}, nil
		}
	}
	committed := func(parts ...int32) func(context.Context, string) (kadm.OffsetResponses, error) {
		return func(context.Context, string) (kadm.OffsetResponses, error) {
			out := kadm.OffsetResponses{}
			for _, p := range parts {
				out.Add(kadm.OffsetResponse{Offset: kadm.Offset{Topic: "orders", Partition: p, At: 7}})
			}
			return out, nil
		}
	}
	// fetched answers with these offsets, each with its own error or none.
	fetched := func(os ...kadm.OffsetResponse) func(context.Context, string) (kadm.OffsetResponses, error) {
		return func(context.Context, string) (kadm.OffsetResponses, error) {
			out := kadm.OffsetResponses{}
			for _, o := range os {
				out.Add(o)
			}
			return out, nil
		}
	}
	at := func(p int32, err error) kadm.OffsetResponse {
		return kadm.OffsetResponse{Offset: kadm.Offset{Topic: "orders", Partition: p, At: 7}, Err: err}
	}
	stable := kadm.DescribedGroup{Group: "app", State: "Stable", Members: make([]kadm.DescribedGroupMember, 3)}
	tests := []struct {
		name     string
		describe func(context.Context, ...string) (kadm.DescribedGroups, error)
		fetch    func(context.Context, string) (kadm.OffsetResponses, error)
		status   string
		detail   string
	}{
		{"describe call fails", func(context.Context, ...string) (kadm.DescribedGroups, error) { return nil, errors.New("broker down") },
			committed(0), "warn", "cannot describe it: broker down; its lag will read unknown"},
		// kadm fails the whole call with *AuthError; it never puts the denial in the group's Err.
		{"not authorized", func(context.Context, ...string) (kadm.DescribedGroups, error) {
			return nil, &kadm.AuthError{Err: kerr.GroupAuthorizationFailed}
		}, committed(0), "warn", "not authorized to describe it: Understudy needs DESCRIBE on group app; its lag will read unknown"},
		{"another group error", described(kadm.DescribedGroup{Group: "app", Err: kerr.CoordinatorNotAvailable}),
			committed(0), "warn", "cannot describe it: COORDINATOR_NOT_AVAILABLE: The coordinator is not available.; its lag will read unknown"},
		{"offsets fetch fails", described(stable),
			func(context.Context, string) (kadm.OffsetResponses, error) { return nil, errors.New("timed out") },
			"warn", "cannot read its committed offsets: timed out; its lag will read unknown"},
		{"dead", described(kadm.DescribedGroup{Group: "app", State: "Dead"}),
			committed(0), "warn", "doesn't exist on the target cluster; its lag will read unknown"},
		{"no committed offsets", described(stable), committed(),
			"warn", "has no committed offsets; its lag will read unknown"},
		{"stable, committing on two partitions", described(stable), committed(0, 1),
			"pass", "Stable, 3 members, commits on 2 partitions; reported, never judged"},
		{"one partition's offset has an error", described(stable), fetched(at(0, nil), at(1, nil), at(2, kerr.UnstableOffsetCommit)),
			"pass", "Stable, 3 members, commits on 2 partitions; reported, never judged"},
		{"every partition's offset has an error", described(stable), fetched(at(1, kerr.UnknownTopicOrPartition), at(0, kerr.UnstableOffsetCommit)),
			"warn", "cannot read its committed offsets: UNSTABLE_OFFSET_COMMIT: There are unstable offsets that need to be cleared.; its lag will read unknown"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := &engine{r: &Result{}, cfg: &config.Config{Target: config.Target{ObserveGroups: []string{"app"}}}, o: Options{Out: io.Discard}}
			e.checkObservedGroups(context.Background(), tc.describe, tc.fetch)
			want := []Check{{Name: "observed group app", Status: tc.status, Detail: tc.detail}}
			if got := e.r.Preflight.Checks; !slices.Equal(got, want) {
				t.Errorf("checks = %+v, want %+v", got, want)
			}
		})
	}
}

// kadm fails a whole DescribeGroups call when any group in it is denied, so each group is
// described alone: one denied group doesn't make the others warn.
func TestCheckObservedGroupsDescribesEachGroupAlone(t *testing.T) {
	describe := func(_ context.Context, groups ...string) (kadm.DescribedGroups, error) {
		if slices.Contains(groups, "denied") {
			return nil, &kadm.AuthError{Err: kerr.GroupAuthorizationFailed}
		}
		out := kadm.DescribedGroups{}
		for _, g := range groups {
			out[g] = kadm.DescribedGroup{Group: g, State: "Stable", Members: make([]kadm.DescribedGroupMember, 3)}
		}
		return out, nil
	}
	fetch := func(context.Context, string) (kadm.OffsetResponses, error) {
		out := kadm.OffsetResponses{}
		for p := range int32(2) {
			out.Add(kadm.OffsetResponse{Offset: kadm.Offset{Topic: "orders", Partition: p, At: 7}})
		}
		return out, nil
	}
	e := &engine{r: &Result{}, cfg: &config.Config{Target: config.Target{ObserveGroups: []string{"denied", "app"}}}, o: Options{Out: io.Discard}}
	e.checkObservedGroups(context.Background(), describe, fetch)
	want := []Check{
		{Name: "observed group denied", Status: "warn", Detail: "not authorized to describe it: Understudy needs DESCRIBE on group denied; its lag will read unknown"},
		{Name: "observed group app", Status: "pass", Detail: "Stable, 3 members, commits on 2 partitions; reported, never judged"},
	}
	if got := e.r.Preflight.Checks; !slices.Equal(got, want) {
		t.Errorf("checks = %+v, want %+v", got, want)
	}
}

func TestCheckObservedGroupsWithNoGroupsDoesNothing(t *testing.T) {
	e := &engine{r: &Result{}, cfg: &config.Config{}, o: Options{Out: io.Discard}}
	e.checkObservedGroups(context.Background(), nil, nil)
	if len(e.r.Preflight.Checks) != 0 {
		t.Errorf("checks = %+v, want none", e.r.Preflight.Checks)
	}
}
