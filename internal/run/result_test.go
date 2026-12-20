package run

import (
	"slices"
	"testing"
	"time"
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

// Catch-up's line comes between keep-up's and no-loss's: the order the tests run in.
func TestVerdictsOrder(t *testing.T) {
	r := &Result{KeepUp: &KeepUp{Verdict: "keep-up"}, CatchUp: &CatchUp{Verdict: "catch-up"}, NoLoss: &NoLoss{Verdict: "no-loss"}}
	if v := r.Verdicts(); !slices.Equal(v, []string{"keep-up", "catch-up", "no-loss"}) {
		t.Errorf("Verdicts() = %q, want keep-up, catch-up, no-loss", v)
	}
}

// run.json version 7 adds catch_up.
func TestResultSchemaVersionIs7(t *testing.T) {
	if ResultSchemaVersion != 7 {
		t.Errorf("ResultSchemaVersion = %d, want 7 (catch_up)", ResultSchemaVersion)
	}
}

// The time series labels catch-up's ticks by phase, after keep-up's steps: baseline from its
// start to the stop, build from the stop to the rejoin, drain from the rejoin to the end.
func TestStepPhaseLabelsCatchUp(t *testing.T) {
	at := func(d time.Duration) float64 { return float64(t0.Add(d).UnixNano()) / 1e9 }
	steps := []Step{{Index: 0, Started: t0, WindowStart: t0.Add(5 * time.Second), WindowEnd: t0.Add(25 * time.Second)}}
	cu := &CatchUp{BaselineStarted: t0.Add(30 * time.Second), Stopped: t0.Add(55 * time.Second),
		Rejoined: t0.Add(115 * time.Second), Ready: t0.Add(118 * time.Second), Ended: t0.Add(200 * time.Second)}
	phase := stepPhase(steps, cu)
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
	phase = stepPhase(steps, cut)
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
	if got := stepPhase(steps, nil)(at(40 * time.Second)); got != "between steps" {
		t.Errorf("no catch-up, t0+40s: %q, want between steps", got)
	}
}
