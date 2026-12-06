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
}
