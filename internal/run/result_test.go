package run

import (
	"slices"
	"testing"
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

// run.json version 5 adds a step's host (1-minute load average, Understudy's cores) and
// send.throttled_ms.
func TestResultSchemaVersionIs5(t *testing.T) {
	if ResultSchemaVersion != 5 {
		t.Errorf("ResultSchemaVersion = %d, want 5 (step host)", ResultSchemaVersion)
	}
}
