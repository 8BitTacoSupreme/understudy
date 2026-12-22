//go:build integration

package run

// Reader skew's known answer on the all-in-one lab (make it-aio): a one-member group reads
// what the observer reads, on the same clock, so the two E2Es agree within the tolerance.

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

const groupE2ETolerance = 0.5 // ms (R6). A same-code failure widens it only with that run's numbers written here.

// groupSkew is a step's group and observer E2E side by side, with the group's minus the
// observer's at p50, p90, p95 and p99, so a near miss shows in the log.
func groupSkew(s Step) string {
	g, o := s.GroupE2E.E2E, s.E2E.E2E
	return fmt.Sprintf("group n %d p50 %.3f p90 %.3f p95 %.3f p99 %.3f max %.3f ms, missed %d, cap %v; "+
		"observer n %d p50 %.3f p90 %.3f p95 %.3f p99 %.3f max %.3f ms; "+
		"group - observer p50 %+.3f p90 %+.3f p95 %+.3f p99 %+.3f ms",
		g.N, g.P50, g.P90, g.P95, g.P99, g.Max, s.GroupE2E.Missed, s.GroupE2E.CapReached,
		o.N, o.P50, o.P90, o.P95, o.P99, o.Max,
		g.P50-o.P50, g.P90-o.P90, g.P95-o.P95, g.P99-o.P99)
}

// Known answer: a one-member group fetches the replayAs topics as the observer does, and the
// joiner times both against the same sends, so each step's group E2E is the observer's within
// groupE2ETolerance, with every acked record read: none missed and the cap never reached.
func TestLiveGroupE2EAgreesWithTheObserverAtOneMember(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, mirrorSetup{name: "it-reader-skew", members: 1, seed: seedWindow, multiples: "[1, 2]"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	var multiples []float64
	for _, s := range r.KeepUp.Steps {
		multiples = append(multiples, s.Multiple)
	}
	if !slices.Equal(multiples, []float64{1, 2}) {
		t.Fatalf("steps at %v, want 1x and 2x", multiples)
	}
	for _, s := range r.KeepUp.Steps {
		t.Logf("%gx: %s", s.Multiple, groupSkew(s))
		g, o := s.GroupE2E.E2E, s.E2E.E2E
		if s.GroupE2E.Members != 1 || !g.OK || !o.OK {
			t.Errorf("%gx: group members %d, group E2E measured %v (%s), observer E2E measured %v: want 1 member and both measured",
				s.Multiple, s.GroupE2E.Members, g.OK, s.GroupE2E.Why, o.OK)
			continue
		}
		// Written so a NaN fails.
		for _, q := range []struct {
			name string
			g, o float64
		}{{"p50", g.P50, o.P50}, {"p90", g.P90, o.P90}, {"p95", g.P95, o.P95}, {"p99", g.P99, o.P99}} {
			if d := q.g - q.o; !(math.Abs(d) <= groupE2ETolerance) {
				t.Errorf("%gx: group E2E %s %.3f ms is %+.3f ms from the observer's %.3f ms, want within %g ms",
					s.Multiple, q.name, q.g, d, q.o, groupE2ETolerance)
			}
		}
		if d := float64(g.N - o.N); !(math.Abs(d) <= 0.01*float64(o.N)) {
			t.Errorf("%gx: group E2E n %d is %+.0f from the observer's %d, want within 1%%", s.Multiple, g.N, d, o.N)
		}
		if s.GroupE2E.Missed != 0 || s.GroupE2E.CapReached {
			t.Errorf("%gx: group missed %d, cap reached %v, want 0 missed and the cap not reached",
				s.Multiple, s.GroupE2E.Missed, s.GroupE2E.CapReached)
		}
	}
	if n := strings.Count(out.String(), ", group E2E p99 "); n != 2 {
		t.Errorf("the output says \", group E2E p99 \" %d times, want 2: once per step's progress line", n)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}
