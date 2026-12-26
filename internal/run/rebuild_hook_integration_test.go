//go:build integration

package run

import "testing"

// RebuildCheck is set by rebuild_integration_test.go's init (package run_test), which can
// import internal/report; this package's tests can't (R9).
var RebuildCheck func(t *testing.T, r *Result)

// rebuildCheck runs RebuildCheck, and fails the test when it is unset.
func rebuildCheck(t *testing.T, r *Result) {
	t.Helper()
	if RebuildCheck == nil {
		t.Fatal("run.RebuildCheck is unset: rebuild_integration_test.go's init (package run_test) sets it, so this run's outputs weren't rebuilt")
	}
	RebuildCheck(t, r)
}
