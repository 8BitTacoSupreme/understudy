//go:build integration

// An external test package: it rebuilds real runs with internal/report, which imports run.
package run_test

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// Real runs rebuild byte for byte (G2, G3): the live tests hand their results to
// checkRebuild, which writes them as run does, rebuilds a copy from run.json alone and
// compares every file.

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

func init() { run.RebuildCheck = checkRebuild }

// checkRebuild checks one real run's outputs (G2, G3).
func checkRebuild(t *testing.T, r *run.Result) {
	t.Helper()
	// The stored facts: what the outputs state, as the binary that ran held them.
	if r.SchemaVersion != 14 {
		t.Errorf("schema_version %d, want 14", r.SchemaVersion)
	}
	if id := r.Observer["client.id"]; id != consume.ClientID {
		t.Errorf("observer client.id %q, want %q", id, consume.ClientID)
	}
	// A run refused in preflight may hold a partial replay, so each map is checked when it is there.
	if rp := r.Replay; rp != nil {
		if p := rp.Producer; p != nil && (p["client.id"] != replay.ClientID || !strings.HasPrefix(p["retries"], "unlimited ")) {
			t.Errorf("replay.producer client.id %q, retries %q; want %q and unlimited", p["client.id"], p["retries"], replay.ClientID)
		}
		if rd := rp.Reader; rd != nil && rd["client.id"] != replay.ReaderClientID {
			t.Errorf("replay.reader client.id %q, want %q", rd["client.id"], replay.ReaderClientID)
		}
	}
	if c := r.Consumer; c != nil && c.Members > 0 && c.MaxHeld != replay.MaxGroupHeld {
		t.Errorf("consumer.max_held %d with %d members, want %d", c.MaxHeld, c.Members, replay.MaxGroupHeld)
	}

	// Written as run writes it, then rebuilt from run.json alone: a copy of the folder with
	// its derived files removed.
	a, b := filepath.Join(t.TempDir(), "written"), t.TempDir()
	if _, err := report.Write(a, r); err != nil {
		t.Fatal(err)
	}
	js, err := os.ReadFile(filepath.Join(a, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(b, "run.json"), js, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, states, err := report.Rebuild(b); err != nil || !allIn(states, report.Written) {
		t.Fatalf("Rebuild of the copy = %v, %v; want every derived file %s", states, err, report.Written)
	}
	equal := true
	for _, name := range report.Files {
		want, err := os.ReadFile(filepath.Join(a, name))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(b, name))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			equal = false
			continue
		}
		if !bytes.Equal(got, want) {
			n, w, g := firstDiff(want, got)
			t.Errorf("%s isn't byte-equal after the rebuild: line %d is\n  written %q\n  rebuilt %q", name, n, w, g)
			equal = false
		}
	}
	// In place, nothing changes.
	if _, states, err := report.Rebuild(a); err != nil || !allIn(states, report.Same) {
		t.Errorf("Rebuild in place = %v, %v; want every derived file %s", states, err, report.Same)
		equal = false
	}
	if !equal {
		return
	}
	steps := 0
	if r.KeepUp != nil {
		steps = len(r.KeepUp.Steps)
	}
	t.Logf("rebuild: %s %s/%s: %d derived files byte-equal; run.json %d bytes, %d series points, %d steps",
		r.RunID, r.Config.Source.Mode, r.Status, len(report.Derived()), len(js), len(r.Series), steps)
}

// allIn is whether states names every derived file, in Derived's order, each in state.
func allIn(states []report.FileState, state string) bool {
	d := report.Derived()
	if len(states) != len(d) {
		return false
	}
	for i, s := range states {
		if s.Name != d[i] || s.State != state {
			return false
		}
	}
	return true
}

// firstDiff is the first line (from 1) where a and b differ, and that line in each.
func firstDiff(a, b []byte) (int, string, string) {
	la, lb := bytes.Split(a, []byte("\n")), bytes.Split(b, []byte("\n"))
	at := func(ls [][]byte, i int) string {
		if i >= len(ls) {
			return "(past the end)"
		}
		return string(ls[i])
	}
	for i := 0; i < len(la) || i < len(lb); i++ {
		if i >= len(la) || i >= len(lb) || !bytes.Equal(la[i], lb[i]) {
			return i + 1, at(la, i), at(lb, i)
		}
	}
	return 0, "", ""
}
