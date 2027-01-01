package report

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/clock"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// derivedFiles is the list TestDerivedIsFilesWithoutRunJSON pins. The other tests check
// against it, not Derived(), so a broken Derived can't make their checks vacuous.
var derivedFiles = []string{"summary.csv", "steps.csv", "timeseries.csv", "hardware.csv", "tunings.csv", "report.md", "report.html"}

// goldenFixtures are results in every mode and status, built fresh on each call from the
// samples in report_test.go.
func goldenFixtures() []struct {
	name string
	r    *run.Result
} {
	d := consume.Latency{OK: true, N: 3990, P50: 5.1, P90: 6.2, P95: 6.9, P99: 7.6, P999: 10.2, Max: 12.4}
	group := func() *run.ConsumerInfo {
		return &run.ConsumerInfo{Group: "understudy-r1", Members: 1, CommitIntervalMs: 5000, MaxHeld: 1_000_000}
	}
	// What a run that failed during the ladder leaves of it.
	ladderOnly := func() *run.KeepUp { return &run.KeepUp{WarmupSeconds: 5, StepSeconds: 20} }

	observeAborted := sample()
	observeAborted.Status, observeAborted.Reason = "aborted", "signal during the window"
	observeAborted.WindowEnd = t0.Add(17 * time.Second)

	observeFailed := &run.Result{RunID: "f", Status: "failed", Reason: "kafka: cannot describe",
		Config: sample().Config, ConfigPath: "lab/u.yaml", Cluster: "g",
		Observer: maps.Clone(consume.Settings), GeneratorFile: "../lab/gen.json",
		Started: t0, Finished: t0.Add(2 * time.Second)}

	everyTest := keepUpSample()
	everyTest.Consumer = group()
	everyTest.KeepUp.Steps[0].GroupE2E = run.GroupE2E{Members: 1, E2E: d, CapReached: true}
	everyTest.CatchUp, everyTest.BrokerLoss = catchUpSample(), brokerLossSample()
	everyTest.NoLoss = &run.NoLoss{Status: "pass", Verdict: "✅ No loss: every record landed."}

	// TestKeepUpConditionsTable's four events, carrying a zone that is neither UTC nor Local.
	looped := conditionsSample(true)
	e0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	at := func(d time.Duration) time.Time { return e0.Add(d).In(time.FixedZone("EST", -5*3600)) }
	looped.KeepUp.Steps[0].Events = []replay.Realized{
		{Kind: "pause", Start: at(13 * time.Second), End: at(16 * time.Second), Records: 600},
		{Kind: "burst", Start: at(19 * time.Second), End: at(20 * time.Second), Records: 200}}
	looped.KeepUp.Steps[1].Events = []replay.Realized{
		{Kind: "pause", Start: at(63 * time.Second), End: at(66 * time.Second), Records: 1200},
		{Kind: "burst", Start: at(69500 * time.Millisecond), End: at(70500 * time.Millisecond), Records: 400}}

	mirrorAborted := keepUpSample()
	mirrorAborted.Status, mirrorAborted.Reason = "aborted", "signal during no-loss"
	mirrorAborted.NoLoss = &run.NoLoss{Status: "inconclusive", Verdict: "⚠️ No-loss: stopped by signal before the check finished."}

	mirrorFailed := keepUpSample()
	mirrorFailed.Status, mirrorFailed.Reason = "failed", "lag sampler: boom"
	mirrorFailed.KeepUp = ladderOnly()

	shadow := shadowSample()
	shadow.Consumer = group()
	shadow.Config.Source.Conditions = conditionsSample(false).Config.Source.Conditions

	shadowAborted := shadowSample()
	shadowAborted.Status, shadowAborted.Reason = "aborted", "signal during keep-up"
	shadowAborted.KeepUp.Steps = shadowAborted.KeepUp.Steps[:1]

	shadowFailed := shadowSample()
	shadowFailed.Status, shadowFailed.Reason = "failed", "tail: boom"
	shadowFailed.KeepUp = ladderOnly()

	// Strings JSON escapes, floats at the edges of their shortest form, a nanosecond time.
	odd := sample()
	odd.Notes = []string{`<b>&amp;</b> | "quoted"`, "line\u2028sep", "é 🙂"}
	unix := float64(t0.Unix())
	odd.Series = []run.Point{
		{Unix: unix + 0.25, Phase: "window", Source: "observer", Metric: "records", Value: 0.30000000000000004},
		{Unix: unix + 1.5, Phase: "window", Source: "broker:1", Metric: "rh_idle", Value: 1e-7},
		{Unix: unix + 2.125, Phase: "window", Source: "node:n1", Metric: "bytes", Value: 1e21},
		{Unix: unix + 3, Phase: "window", Source: "observer", Metric: "negatives", Value: math.Copysign(0, -1)},
	}
	odd.WindowStart = t0.Add(123456789 * time.Nanosecond)
	odd.Config.Target.ObserveGroups = []string{"orders-<eu>"}
	odd.ObservedGroups = []run.ObservedGroup{{Group: "orders-<eu>", LagGrowthPerMin: ok(12), LagLast: unknown("no samples")}}

	mirrorRerun := keepUpSample()
	mirrorRerun.RerunOf = &run.RerunOf{RunID: "20261226T101500Z-m2-keepup-laptop-docker", RunJSONSHA256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"}
	mirrorRerun.Replay.SourceTopicIDs = map[string]string{"users": "q7Lb3kKZTq2bWlvqVYcWYQ=="}
	mirrorRerun.Preflight.Checks = []run.Check{{Name: "rerun", Status: "warn", Detail: "the original read and wrote laptop-docker; this rerun reads laptop-docker and writes linode, so the read load is no longer on the target"}}

	// Broker-loss named alone: no keep-up, and the baseline minute is the measured window.
	alone := sample()
	ku := keepUpSample()
	alone.Config, alone.Replay = ku.Config, ku.Replay
	alone.Config.WithTests([]string{"broker-loss"})
	alone.Consumer, alone.BrokerLoss = group(), brokerLossSample()

	// Broker-loss and no-loss: no keep-up either, and no-loss says what little it checked.
	pair := sample()
	ku = keepUpSample()
	pair.Config, pair.Replay = ku.Config, ku.Replay
	off, on := false, true
	tests := &pair.Config.Tests
	tests.KeepUp.Enabled, tests.CatchUp.Enabled, tests.BrokerLoss.Enabled, tests.NoLoss.Enabled = &off, &off, &on, &on
	pair.Consumer, pair.BrokerLoss = group(), brokerLossSample()
	pair.NoLoss = &run.NoLoss{Status: "pass", Acked: 25000, Read: 25000, FailedSends: 4, Drained: true,
		Verdict: "✅ No records lost, duplicated or out of order within a partition (25000 checked at 1× traffic only, 990 of them after broker 2 left; 4 failed sends aren't counted)."}

	// Node metrics: two nodes, the second with one failed scrape. The "|" are in cells whose "|"
	// report.md escapes.
	nodes := func(windowStart time.Time) []run.EndpointNode {
		return []run.EndpointNode{
			{Endpoint: "http://n1/metrics", Coverage: run.Coverage{Attempted: 9, OK: 9},
				Window: window.Node{Nodename: "n1", Machine: "s390x", Release: "5.14.0", OS: "RHEL 9.4 | LPAR", CPUs: 4, MemTotalBytes: ok(17179869184),
					CPUBusy: ok(0.421), CPUSteal: ok(0.003), CPUIOWait: ok(0.012)}},
			{Endpoint: "http://n2/metrics", Coverage: run.Coverage{Attempted: 9, OK: 8, Gaps: []run.Gap{{At: windowStart.Add(15 * time.Second), Err: "timeout"}}},
				Window: window.Node{Nodename: "n2", Machine: "x86_64", Release: "6.8.0", OS: "Ubuntu 24.04", CPUs: 16, MemTotalBytes: ok(68719476736),
					CPUBusy: ok(0.187), CPUSteal: ok(0.021), CPUIOWait: ok(0.004)}},
		}
	}
	warmup := 3

	// A step that a refinement added, and nodes in every step.
	mirrorNodes := keepUpSample()
	mirrorNodes.Config.Tests.KeepUp.WarmupMinutes = &warmup
	refined := mirrorNodes.KeepUp.Steps[0]
	refined.Index, refined.Multiple, refined.Refine = 2, 1.5, true
	refined.WindowStart, refined.WindowEnd = t0.Add(100*time.Second), t0.Add(120*time.Second)
	mirrorNodes.KeepUp.Steps = append(mirrorNodes.KeepUp.Steps, refined)
	for i, s := range mirrorNodes.KeepUp.Steps {
		mirrorNodes.KeepUp.Steps[i].Nodes = nodes(s.WindowStart)
	}
	// In the first step all records have one size and a sender was behind. In the second nothing was sent:
	// what came back then was sent before it. The third has no counts of bytes.
	oneSize, stuck, all := &mirrorNodes.KeepUp.Steps[0], &mirrorNodes.KeepUp.Steps[1], replay.Count{Records: 4000, Bytes: 4_000_000}
	oneSize.Volume = &replay.Volume{Sent: all, Acked: all, Read: all, InTime: all, WithinP99: all, BusiestSecond: 210_000, Sizes: replay.Sizes{P50: 1000, Largest: 1000}}
	oneSize.Send.BehindMs, oneSize.Send.BehindTopic, oneSize.Send.OneSize = 1100, "users", true
	stuck.Volume, stuck.Send.Sent, stuck.Send.BytesPerSec, stuck.Send.Delay = &replay.Volume{}, 0, 0, consume.Latency{}
	stuck.Send.BehindMs, stuck.Send.BehindTopic = 22_500, "users"

	// Observe mode without an end-to-end latency, and with every broker's idle value read.
	observeNodes := sample()
	observeNodes.Config.Tests.KeepUp.WarmupMinutes = &warmup
	observeNodes.Nodes = nodes(t0)
	observeNodes.E2E.Window.E2E = consume.Latency{}
	observeNodes.E2E.Clock = clock.E2E{Status: "cross-clock", Detail: "generator host and observer host differ | NTP offset unknown"}
	observeNodes.Brokers[1].Window.RequestHandlerIdle, observeNodes.Brokers[1].Window.RequestHandlerIdleBound = ok(0.7), 0.002
	for i := range observeNodes.Brokers {
		observeNodes.Brokers[i].Window.RequestHandlerPool = "RequestHandlerAvgIdlePercent"
	}

	return []struct {
		name string
		r    *run.Result
	}{
		{"observe complete", sample()},
		{"observe aborted", observeAborted},
		{"observe failed", observeFailed},
		{"mirror, every test", everyTest},
		{"mirror conditions, looped, with events", looped},
		{"mirror conditions, once", conditionsSample(false)},
		{"mirror aborted", mirrorAborted},
		{"mirror failed", mirrorFailed},
		{"shadow complete", shadow},
		{"shadow aborted", shadowAborted},
		{"shadow failed", shadowFailed},
		{"observe odd values", odd},
		{"mirror rerun", mirrorRerun},
		{"mirror, broker-loss alone", alone},
		{"mirror, broker-loss and no-loss", pair},
		{"mirror with nodes", mirrorNodes},
		{"observe with nodes", observeNodes},
		{"mirror, every test, with a time series", timedSample()},
	}
}

// fixture is the golden fixture named name, built fresh.
func fixture(t *testing.T, name string) *run.Result {
	t.Helper()
	for _, fx := range goldenFixtures() {
		if fx.name == name {
			return fx.r
		}
	}
	t.Fatalf("no golden fixture %q", name)
	return nil
}

// writeFixture writes r as run does, stamped with this build's schema, into a fresh
// t.TempDir()/run, and returns that dir.
func writeFixture(t *testing.T, r *run.Result) string {
	t.Helper()
	r.SchemaVersion = run.ResultSchemaVersion
	dir := filepath.Join(t.TempDir(), "run")
	if _, err := Write(dir, r); err != nil {
		t.Fatal(err)
	}
	return dir
}

// copyDir copies src's regular files, flat, into a fresh dir and returns it.
func copyDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

// removeDerived deletes dir's derived files, leaving run.json.
func removeDerived(t *testing.T, dir string) {
	t.Helper()
	for _, name := range derivedFiles {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}

// editRunJSON loads dir/run.json, edits it and writes it back as Write would.
func editRunJSON(t *testing.T, dir string, edit func(*run.Result)) {
	t.Helper()
	r, err := reportReader.Load(dir)
	if err != nil || r == nil {
		t.Fatalf("load(%s) = %v, %v", dir, r, err)
	}
	edit(r)
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "run.json"), append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// tuningRows are the rows of dir/tunings.csv whose first cell is scope.
func tuningRows(t *testing.T, dir, scope string) [][]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "tunings.csv"))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(bytes.NewReader(b)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var out [][]string
	for _, row := range rows {
		if row[0] == scope {
			out = append(out, row)
		}
	}
	return out
}

// inZone sets time.Local to loc until the test ends. A test that uses it never calls
// t.Parallel.
func inZone(t *testing.T, loc *time.Location) {
	t.Helper()
	old := time.Local
	time.Local = loc
	t.Cleanup(func() { time.Local = old })
}

// statesOf is every derived file in state.
func statesOf(state string) []FileState {
	var out []FileState
	for _, name := range derivedFiles {
		out = append(out, FileState{name, state})
	}
	return out
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// firstDiff is the first line where a and b differ, numbered from 1.
func firstDiff(a, b []byte) string {
	al, bl := strings.Split(string(a), "\n"), strings.Split(string(b), "\n")
	line := func(ls []string, i int) string {
		if i < len(ls) {
			return fmt.Sprintf("%q", ls[i])
		}
		return "(no line)"
	}
	for i := range max(len(al), len(bl)) {
		if x, y := line(al, i), line(bl, i); x != y {
			return fmt.Sprintf("line %d:\n  want %s\n   got %s", i+1, x, y)
		}
	}
	return "no line differs"
}

// sameBytes checks that each named file in every dir equals want's.
func sameBytes(t *testing.T, names []string, want string, dirs ...string) {
	t.Helper()
	for _, name := range names {
		w := readFile(t, filepath.Join(want, name))
		for _, d := range dirs {
			g, err := os.ReadFile(filepath.Join(d, name))
			if err != nil {
				t.Errorf("%s: %v", name, err)
				continue
			}
			if !bytes.Equal(g, w) {
				t.Errorf("%s differs from %s's, at %s", filepath.Join(d, name), want, firstDiff(w, g))
			}
		}
	}
}

// noDerived checks that dir holds none of the derived files.
func noDerived(t *testing.T, dir string) {
	t.Helper()
	for _, name := range derivedFiles {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s exists (stat: %v); a refusal writes nothing", filepath.Join(dir, name), err)
		}
	}
}

func TestDerivedIsFilesWithoutRunJSON(t *testing.T) {
	if got := Derived(); !slices.Equal(got, derivedFiles) {
		t.Errorf("Derived() = %v, want %v", got, derivedFiles)
	}
	if want := append([]string{"run.json"}, derivedFiles...); !slices.Equal(Files, want) {
		t.Errorf("Files = %v, want %v", Files, want)
	}
}

// A derived file with no renderer, or a renderer with no derived file, is drift: writeDerived relies
// on safeRender covering Derived exactly.
func TestRenderCoversEveryDerivedFile(t *testing.T) {
	want := Derived()
	if len(want) == 0 {
		t.Fatal("Derived() is empty: nothing to compare")
	}
	slices.Sort(want)
	out, err := safeRender(sample())
	if got := slices.Sorted(maps.Keys(out)); err != nil || !slices.Equal(got, want) {
		t.Errorf("safeRender's files = %v (%v), want Derived's %v", got, err, want)
	}
}

func TestGoldenFixturesCoverEveryModeAndStatus(t *testing.T) {
	pairs, names := map[string]bool{}, map[string]bool{}
	for _, fx := range goldenFixtures() {
		if names[fx.name] {
			t.Errorf("two fixtures are named %q", fx.name)
		}
		names[fx.name] = true
		pairs[fx.r.Config.Source.Mode+"/"+fx.r.Status] = true
	}
	var want []string
	for _, mode := range []string{"observe", "mirror", "shadow"} {
		for _, status := range []string{"complete", "aborted", "failed"} {
			want = append(want, mode+"/"+status)
		}
	}
	slices.Sort(want)
	if got := slices.Sorted(maps.Keys(pairs)); !slices.Equal(got, want) {
		t.Errorf("the fixtures' mode/status pairs = %v, want %v", got, want)
	}
}

// G2: a rebuild of a folder the same build wrote, whole or with its derived files gone,
// reproduces every file byte for byte.
func TestRebuildIsByteForByte(t *testing.T) {
	for _, fx := range goldenFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			a := writeFixture(t, fx.r)
			for _, name := range Files {
				if st, err := os.Stat(filepath.Join(a, name)); err != nil || st.Size() == 0 {
					t.Errorf("Write left %s missing or empty: %v", name, err)
				}
			}

			b := copyDir(t, a)
			got, states, err := Rebuild(b)
			if err != nil || got == nil {
				t.Fatalf("Rebuild(a copy) = %v, %v", got, err)
			}
			if got.Status != fx.r.Status {
				t.Errorf("Rebuild's result has status %q, want %q", got.Status, fx.r.Status)
			}
			if want := statesOf(Same); !slices.Equal(states, want) {
				t.Errorf("Rebuild(a copy) states = %v, want %v", states, want)
			}

			c := copyDir(t, a)
			removeDerived(t, c)
			if _, states, err := Rebuild(c); err != nil || !slices.Equal(states, statesOf(Written)) {
				t.Errorf("Rebuild(run.json alone) = %v, %v; want every file written", states, err)
			}

			sameBytes(t, Files, a, b, c)
		})
	}
}

// slug is a fixture's name as a folder name: "mirror, every test" is "mirror-every-test".
func slug(name string) string {
	return strings.Trim(regexp.MustCompile(`[^a-z0-9]+`).ReplaceAllString(strings.ToLower(name), "-"), "-")
}

// 6.2 D2: testdata/schema-12 holds each fixture as 6.1's build (main 7588c38, schema 12)
// wrote it. This build must rebuild them byte for byte, so these bytes are never regenerated
// by a later build. Two exceptions. report.md and hardware.csv said things that were false (a pool
// "none", a window nobody measured, no broker rows after a ladder) or empty (a label with no
// value), and were written again once, with the corrected texts, by "understudy report". And the
// report.md of "mirror failed" and "shadow failed" lost the bare "****" of a keep-up without a
// verdict, and later said that nothing was replayed in place of what the run was to replay. No release
// has written schema 12 or 13, so no user's folder differs from these. Every run.json and every other CSV
// is still 6.1's. That build wrote no report.html: a rebuild adds it.
func TestRebuildsSchema12FoldersByteForByte(t *testing.T) {
	// Schema 12 has no rerun_of, 6.1's build couldn't run broker-loss without a ladder, and the two
	// with nodes and the one with a time series are younger than its folders.
	later := []string{"mirror rerun", "mirror, broker-loss alone", "mirror, broker-loss and no-loss", "mirror with nodes", "observe with nodes",
		"mirror, every test, with a time series"}
	var want []string
	for _, fx := range goldenFixtures() {
		if !slices.Contains(later, fx.name) {
			want = append(want, filepath.Join("testdata", "schema-12", slug(fx.name)))
		}
	}
	slices.Sort(want)
	dirs, err := filepath.Glob("testdata/schema-12/*")
	if err != nil {
		t.Fatal(err)
	}
	if len(dirs) != 12 || !slices.Equal(dirs, want) {
		t.Fatalf("schema-12 folders = %v, want %v", dirs, want)
	}
	last := len(derivedFiles) - 1 // report.html
	stored := append([]string{"run.json"}, derivedFiles[:last]...)
	for _, d := range dirs {
		t.Run(filepath.Base(d), func(t *testing.T) {
			c := copyDir(t, d)
			got, states, err := Rebuild(c)
			if err != nil || got == nil {
				t.Fatalf("Rebuild(a copy) = %v, %v", got, err)
			}
			if got.SchemaVersion != 12 {
				t.Errorf("schema_version = %d, want 12", got.SchemaVersion)
			}
			if want := append(statesOf(Same)[:last], FileState{"report.html", Written}); !slices.Equal(states, want) {
				t.Errorf("Rebuild(a copy) states = %v, want %v", states, want)
			}
			sameBytes(t, stored, d, c)

			c2 := t.TempDir()
			if err := os.WriteFile(filepath.Join(c2, "run.json"), readFile(t, filepath.Join(d, "run.json")), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, states, err := Rebuild(c2); err != nil || !slices.Equal(states, statesOf(Written)) {
				t.Errorf("Rebuild(run.json alone) = %v, %v; want every file written", states, err)
			}
			sameBytes(t, stored, d, c2)

			r, err := reportReader.Load(d)
			if err != nil {
				t.Fatal(err)
			}
			b, err := json.MarshalIndent(r, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if want := readFile(t, filepath.Join(d, "run.json")); !bytes.Equal(append(b, '\n'), want) {
				t.Errorf("run.json re-encoded differs, at %s", firstDiff(want, append(b, '\n')))
			}
		})
	}
}

// D5: decoding the written run.json and encoding it again gives its bytes, so the decode
// loses nothing that is in the file.
func TestRunJSONRoundTripsLosslessly(t *testing.T) {
	for _, fx := range goldenFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			a := writeFixture(t, fx.r)
			r, err := reportReader.Load(a)
			if err != nil || r == nil {
				t.Fatalf("load = %v, %v", r, err)
			}
			b, err := json.MarshalIndent(r, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if want := readFile(t, filepath.Join(a, "run.json")); !bytes.Equal(append(b, '\n'), want) {
				t.Errorf("run.json re-encoded differs, at %s", firstDiff(want, append(b, '\n')))
			}
		})
	}
}

// Review Focus 1: a folder written in one zone and rebuilt in another is the same.
func TestRebuildInAnotherTimeZone(t *testing.T) {
	for _, fx := range goldenFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			inZone(t, time.FixedZone("A", 5*3600+1800))
			a := writeFixture(t, fx.r)
			inZone(t, time.FixedZone("B", -7*3600))
			c := copyDir(t, a)
			removeDerived(t, c)
			if _, _, err := Rebuild(c); err != nil {
				t.Fatal(err)
			}
			sameBytes(t, derivedFiles, a, c)
		})
	}
}

// G3, D5: change a stored fact in a written run.json and the rebuild states the new value.
// A same-build golden comparison can't see a rebuild reading the binary; this can.
func TestRebuildReadsTheFactsFromTheFile(t *testing.T) {
	observer := maps.Clone(consume.Settings)
	observer["client.id"], observer["fetch.max.wait"], observer["fetch.max.bytes"] = "bench-observer-7", "250ms", "1048576"
	delete(observer, "check.crcs")
	if len(observer) != 8 {
		t.Fatalf("the edited observer settings have %d keys, want 8", len(observer))
	}
	var observerRows [][]string
	for _, k := range slices.Sorted(maps.Keys(observer)) {
		observerRows = append(observerRows, []string{"observer", "consumer", k, observer[k], "understudy", "", ""})
	}
	rows := func(scope string, want [][]string) func(*testing.T, string) {
		return func(t *testing.T, dir string) {
			if got := tuningRows(t, dir, scope); !slices.EqualFunc(got, want, slices.Equal[[]string]) {
				t.Errorf("%s rows = %q, want %q", scope, got, want)
			}
		}
	}
	resources := func(scope, resource string, n int) func(*testing.T, string) {
		return func(t *testing.T, dir string) {
			got := tuningRows(t, dir, scope)
			if len(got) != n {
				t.Errorf("%d %s rows, want %d: %q", len(got), scope, n, got)
			}
			for _, row := range got {
				if row[1] != resource {
					t.Errorf("%s row %q: resource %q, want %q", scope, row, row[1], resource)
				}
			}
		}
	}
	has := func(want ...string) func(*testing.T, string) {
		return func(t *testing.T, dir string) {
			md := string(readFile(t, filepath.Join(dir, "report.md")))
			for _, w := range want {
				if !strings.Contains(md, w) {
					t.Errorf("report.md lacks %q", w)
				}
			}
		}
	}
	for _, c := range []struct {
		name, fixture, file string
		edit                func(*run.Result)
		was                 string // in the file before the edit, and not after
		check               func(t *testing.T, dir string)
	}{
		{"observer", "observe complete", "tunings.csv",
			func(r *run.Result) { r.Observer = maps.Clone(observer) },
			"observer,consumer,check.crcs,", rows("observer", observerRows)},
		{"generator_file", "observe complete", "tunings.csv",
			func(r *run.Result) { r.GeneratorFile = "gens/peak-2026.json" },
			"generator,gen.json,", resources("generator", "peak-2026.json", 1)},
		{"producer client.id", "mirror, every test", "tunings.csv",
			func(r *run.Result) { r.Replay.Producer["client.id"] = "bench-producer-7" },
			"producer,understudy-replay,", resources("producer", "bench-producer-7", 6)},
		{"reader client.id, mirror", "mirror, every test", "tunings.csv",
			func(r *run.Result) { r.Replay.Reader["client.id"] = "bench-reader-7" },
			"replay-reader,understudy-replay-reader,", resources("replay-reader", "bench-reader-7", 2)},
		{"reader client.id, shadow's tail", "shadow complete", "tunings.csv",
			func(r *run.Result) { r.Replay.Reader["client.id"] = "bench-reader-7" },
			"replay-reader,understudy-replay-reader,", resources("replay-reader", "bench-reader-7", 6)},
		{"buffer", "mirror conditions, looped, with events", "report.md",
			func(r *run.Result) {
				r.Replay.Producer["max.buffered.records"] = "20000 (MaxBufferedRecords)"
				r.Replay.Producer["buffer.memory"] = "16777216 (MaxBufferedBytes)"
			},
			"(50,000 records or 32 MB)", has("(20,000 records or 16 MB)")},
		{"poll interval", "mirror, every test", "report.md",
			func(r *run.Result) { r.BrokerLoss.PollIntervalMs = 500 },
			"It reads cluster metadata every second, uncached,",
			has("It reads cluster metadata every 500 ms, uncached,", "| Metadata polls | every 500 ms;")},
		{"group cap", "mirror, every test", "report.md",
			func(r *run.Result) { r.Consumer.MaxHeld = 250000 },
			"Cap reached: 1,000,000 records", has("Cap reached: 250,000 records")},
		{"retries", "mirror, every test", "report.md",
			func(r *run.Result) { r.Replay.Producer["retries"] = "3 (RecordRetries)" },
			"without limit", has()},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := writeFixture(t, fixture(t, c.fixture))
			if !strings.Contains(string(readFile(t, filepath.Join(dir, c.file))), c.was) {
				t.Fatalf("the fixture's %s lacks %q before the edit", c.file, c.was)
			}
			editRunJSON(t, dir, c.edit)
			_, states, err := Rebuild(dir)
			if err != nil {
				t.Fatal(err)
			}
			if i := slices.IndexFunc(states, func(s FileState) bool { return s.Name == c.file }); i < 0 || states[i].State != Updated {
				t.Errorf("%s's state = %v, want %s", c.file, states, Updated)
			}
			if strings.Contains(string(readFile(t, filepath.Join(dir, c.file))), c.was) {
				t.Errorf("the rebuilt %s still says %q", c.file, c.was)
			}
			c.check(t, dir)
		})
	}
}

// Review Focus 2: missing files are written, an edited one updated, and files report
// doesn't own are left alone.
func TestRebuildStates(t *testing.T) {
	dir := writeFixture(t, fixture(t, "mirror, every test"))
	for _, name := range []string{"steps.csv", "timeseries.csv"} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	md := filepath.Join(dir, "report.md")
	if err := os.WriteFile(md, append(readFile(t, md), "edited\n"...), 0o644); err != nil {
		t.Fatal(err)
	}
	notes := filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(notes, []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, states, err := Rebuild(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := []FileState{{"summary.csv", Same}, {"steps.csv", Written}, {"timeseries.csv", Written},
		{"hardware.csv", Same}, {"tunings.csv", Same}, {"report.md", Updated}, {"report.html", Same}}
	if !slices.Equal(states, want) {
		t.Errorf("states = %v, want %v", states, want)
	}
	if got := string(readFile(t, notes)); got != "mine" {
		t.Errorf("notes.txt = %q, want it untouched", got)
	}
	sameBytes(t, derivedFiles, writeFixture(t, fixture(t, "mirror, every test")), dir)
}

// R5: a file whose bytes are already right isn't rewritten, so its mtime stays.
func TestRebuildLeavesSameFilesAlone(t *testing.T) {
	dir := writeFixture(t, fixture(t, "mirror, every test"))
	when := time.Date(2020, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, name := range Files {
		if err := os.Chtimes(filepath.Join(dir, name), when, when); err != nil {
			t.Fatal(err)
		}
	}
	_, states, err := Rebuild(dir)
	if err != nil || !slices.Equal(states, statesOf(Same)) {
		t.Errorf("Rebuild = %v, %v; want every file same", states, err)
	}
	for _, name := range Files {
		st, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if !st.ModTime().Equal(when) {
			t.Errorf("%s's mtime = %v, want %v: it was rewritten", name, st.ModTime().UTC(), when)
		}
	}
}

// D4, R7: a failed write or read of a derived file stops the rebuild and names it; run.json
// is untouched. A dangling link and a directory, not a read-only file, because
// make test-s390x runs as root.
func TestRebuildNamesTheFileItFailedOn(t *testing.T) {
	for _, c := range []struct {
		name  string
		block func(dir, bad string) error
	}{
		// The read follows the link to not-exist; the write then finds no parent folder.
		{"a write fails", func(dir, bad string) error { return os.Symlink(filepath.Join(dir, "missing", "tunings.csv"), bad) }},
		{"a read fails", func(_, bad string) error { return os.Mkdir(bad, 0o755) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := writeFixture(t, fixture(t, "mirror, every test"))
			before := readFile(t, filepath.Join(dir, "run.json"))
			removeDerived(t, dir)
			bad := filepath.Join(dir, "tunings.csv")
			if err := c.block(dir, bad); err != nil {
				t.Fatal(err)
			}

			got, states, err := Rebuild(dir)
			if err == nil || !strings.HasPrefix(err.Error(), bad+": ") {
				t.Fatalf("Rebuild's error = %v, want it to start %q", err, bad+": ")
			}
			if n := strings.Count(err.Error(), "tunings.csv"); n != 1 {
				t.Errorf("the error names tunings.csv %d times, want once: %v", n, err)
			}
			if got == nil || got.Status != "complete" {
				t.Errorf("Rebuild's result = %v, want the loaded run with the failure", got)
			}
			if want := statesOf(Written)[:4]; !slices.Equal(states, want) {
				t.Errorf("states = %v, want %v", states, want)
			}
			if _, err := os.Stat(filepath.Join(dir, "report.md")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("report.md: stat = %v, want it never written", err)
			}
			if !bytes.Equal(readFile(t, filepath.Join(dir, "run.json")), before) {
				t.Error("run.json changed")
			}
		})
	}
}

// D4, R2, R3: each refusal names the file, says why and writes nothing. A newer file is
// refused for its version, never for its first unknown field; a hand edit that can't be
// rendered is refused, never a panic.
func TestRebuildRefuses(t *testing.T) {
	file := func(body string) func(*testing.T) string {
		return func(t *testing.T) string {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "run.json"), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			return dir
		}
	}
	// written is fixture name's folder with its derived files gone, after edit.
	written := func(name string, edit func(t *testing.T, dir string)) func(*testing.T) string {
		return func(t *testing.T) string {
			dir := writeFixture(t, fixture(t, name))
			edit(t, dir)
			removeDerived(t, dir)
			return dir
		}
	}
	// withField adds a field to run.json through a map, as a newer build or a hand would.
	withField := func(add func(m map[string]any)) func(*testing.T, string) {
		return func(t *testing.T, dir string) {
			p := filepath.Join(dir, "run.json")
			var m map[string]any
			if err := json.Unmarshal(readFile(t, p), &m); err != nil {
				t.Fatal(err)
			}
			add(m)
			b, err := json.MarshalIndent(m, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	const undecodable = ": this build can't decode it faithfully, so it doesn't rebuild it"
	for _, c := range []struct {
		name  string
		setup func(*testing.T) string // the dir Rebuild is given
		// The message, with <dir> and <p> (dir/run.json) expanded: exact, or its prefix, the
		// parts it holds and its suffix.
		exact, prefix string
		has           []string
		suffix        string
	}{
		{name: "no folder", setup: func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing") },
			exact: "<dir>: no such folder"},
		{name: "a file for the folder", setup: func(t *testing.T) string {
			dir := writeFixture(t, fixture(t, "observe complete"))
			removeDerived(t, dir)
			return filepath.Join(dir, "run.json")
		}, exact: "<dir>: is a file, not a results folder: give report the folder that holds run.json"},
		{name: "no run.json", setup: func(t *testing.T) string { return t.TempDir() },
			exact: "<p>: not found: report rebuilds a results folder from the run.json in it"},
		{name: "not JSON", setup: file(`{"schema_version": 12,`), prefix: "<p>: not valid JSON: "},
		{name: "empty file", setup: file(""), prefix: "<p>: not valid JSON: "},
		{name: "null", setup: file("null"), exact: "<p>: not one JSON object"},
		{name: "array", setup: file(`[{"schema_version": 12}]`), exact: "<p>: not one JSON object"},
		{name: "two objects", setup: file(`{"schema_version": 12} {"schema_version": 12}`), exact: "<p>: not one JSON object"},
		{name: "no version", setup: file(`{"status": "complete"}`),
			exact: "<p>: has no schema_version: it isn't a run.json Understudy wrote"},
		{name: "version as a string", setup: file(`{"schema_version": "12"}`), prefix: "<p>: schema_version isn't a number: "},
		{name: "newer, with a new field", setup: file(`{"schema_version": 15, "observer_v2": {}}`),
			exact: "<p>: schema_version 15 was written by a newer Understudy: this build rebuilds schemas 12, 13 and 14 only"},
		{name: "older", setup: file(`{"schema_version": 11}`),
			exact: "<p>: schema_version 11 predates schema 12, which first holds every fact the outputs state; this build doesn't rebuild it, and its own outputs are still in the folder"},
		{name: "unknown top-level field", setup: written("observe complete", withField(func(m map[string]any) { m["observer_v2"] = map[string]any{} })),
			prefix: "<p>: ", has: []string{`json: unknown field "observer_v2"`}, suffix: undecodable},
		{name: "unknown nested field", setup: written("mirror, every test", withField(func(m map[string]any) { m["replay"].(map[string]any)["reader_v2"] = 1 })),
			prefix: "<p>: ", has: []string{`json: unknown field "reader_v2"`}, suffix: undecodable},
		{name: "wrong type", setup: file(`{"schema_version": 12, "status": 5}`),
			prefix: "<p>: ", has: []string{"cannot unmarshal number into Go struct field Result.status of type string"}, suffix: undecodable},
		{name: "can't render", setup: written("observe complete", func(t *testing.T, dir string) {
			editRunJSON(t, dir, func(r *run.Result) { r.Config = nil })
		}), prefix: "<p>: can't render it (", suffix: "): it was likely edited by hand"},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := c.setup(t)
			// A refusal writes nothing: in the folder, or beside what was given for it.
			watch := dir
			if st, err := os.Stat(dir); err != nil || !st.IsDir() {
				watch = filepath.Dir(dir)
			}
			_, statBefore := os.Stat(dir)
			expand := strings.NewReplacer("<dir>", dir, "<p>", filepath.Join(dir, "run.json")).Replace

			got, states, err := Rebuild(dir)
			if err == nil {
				t.Fatalf("Rebuild = %v, %v, nil; want a refusal", got, states)
			}
			msg := err.Error()
			if c.exact != "" && msg != expand(c.exact) {
				t.Errorf("message = %q\n want %q", msg, expand(c.exact))
			}
			if !strings.HasPrefix(msg, expand(c.prefix)) {
				t.Errorf("message = %q\n want it to start %q", msg, expand(c.prefix))
			}
			for _, h := range c.has {
				if !strings.Contains(msg, h) {
					t.Errorf("message = %q\n want it to hold %q", msg, h)
				}
			}
			if !strings.HasSuffix(msg, c.suffix) {
				t.Errorf("message = %q\n want it to end %q", msg, c.suffix)
			}
			if got != nil || states != nil {
				t.Errorf("a refusal returned %v, %v; want nil, nil", got, states)
			}
			noDerived(t, watch)
			if _, statAfter := os.Stat(dir); (statBefore == nil) != (statAfter == nil) {
				t.Errorf("%s: existed %v before the rebuild, %v after", dir, statBefore == nil, statAfter == nil)
			}
		})
	}
}

func TestSchemaList(t *testing.T) {
	for _, c := range []struct {
		vs   []int
		want string
	}{
		{[]int{13}, "schema 13"},
		{[]int{12, 13}, "schemas 12 and 13"},
		{[]int{11, 12, 13}, "schemas 11, 12 and 13"},
	} {
		if got := schemaList(c.vs); got != c.want {
			t.Errorf("schemaList(%v) = %q, want %q", c.vs, got, c.want)
		}
	}
}

// A Reader's refusals name its own command, verb and accepted schemas: rerun reads 13 and 14,
// report 12 too.
func TestReaderNamesItsCommandAndSchemas(t *testing.T) {
	rr := Reader{Cmd: "rerun", Verb: "rerun", Schemas: []int{13, 14}, Older: "which first records the source topic IDs a rerun checks"}
	loads := func(name string, rd Reader, dir string, version int) {
		t.Helper()
		if r, err := rd.Load(dir); err != nil || r == nil || r.SchemaVersion != version {
			t.Errorf("%s: Load = %v, %v; want schema %d", name, r, err, version)
		}
	}
	refuses := func(name, dir, want string) {
		t.Helper()
		if r, err := rr.Load(dir); r != nil || err == nil || err.Error() != want {
			t.Errorf("%s: Load = %v, %v\nwant the refusal %q", name, r, err, want)
		}
	}
	runJSON := func(dir string) string { return filepath.Join(dir, "run.json") }
	holding := func(body string) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(runJSON(dir), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	dir := writeFixture(t, fixture(t, "observe complete"))
	loads("rerun at 14", rr, dir, 14)
	loads("report at 14", reportReader, dir, 14)

	last := writeFixture(t, fixture(t, "observe complete"))
	editRunJSON(t, last, func(r *run.Result) { r.SchemaVersion = 13 })
	loads("rerun at 13", rr, last, 13)
	loads("report at 13", reportReader, last, 13)

	old := writeFixture(t, fixture(t, "observe complete"))
	editRunJSON(t, old, func(r *run.Result) { r.SchemaVersion = 12 })
	loads("report at 12", reportReader, old, 12)
	refuses("older", old, runJSON(old)+": schema_version 12 predates schema 13, which first records the source topic IDs a rerun checks")

	newer := holding(`{"schema_version": 15}`)
	refuses("newer", newer, runJSON(newer)+": schema_version 15 was written by a newer Understudy: this build reruns schemas 13 and 14 only")
	refuses("a file for the folder", runJSON(dir), runJSON(dir)+": is a file, not a results folder: give rerun the folder that holds run.json")
	empty := t.TempDir()
	refuses("no run.json", empty, runJSON(empty)+": not found: rerun reruns a results folder from the run.json in it")

	var m map[string]any
	if err := json.Unmarshal(readFile(t, runJSON(dir)), &m); err != nil {
		t.Fatal(err)
	}
	m["observer_v2"] = map[string]any{}
	edited, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	unknown := holding(string(edited))
	const suffix = ": this build can't decode it faithfully, so it doesn't rerun it"
	if r, err := rr.Load(unknown); r != nil || err == nil || !strings.HasSuffix(err.Error(), suffix) {
		t.Errorf("unknown field: Load = %v, %v; want a refusal ending %q", r, err, suffix)
	}
}

// Review Focus 3: the lab's reference folders are schema 11. Such a file decodes strictly
// into this build's Result, so its version is the only guard, and it is refused by it.
func TestLoadRefusesARealSchema11RunJSON(t *testing.T) {
	src := readFile(t, filepath.Join("testdata", "schema-11", "run.json"))
	dir := t.TempDir()
	p := filepath.Join(dir, "run.json")
	if err := os.WriteFile(p, src, 0o644); err != nil {
		t.Fatal(err)
	}

	var m map[string]any
	if err := json.Unmarshal(src, &m); err != nil {
		t.Fatal(err)
	}
	if m["schema_version"] != float64(11) {
		t.Errorf("schema_version = %v, want 11", m["schema_version"])
	}
	for _, k := range []string{"config", "keep_up", "replay"} {
		if m[k] == nil {
			t.Errorf("the fixture's %s is null: it isn't a whole run", k)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.DisallowUnknownFields()
	var r run.Result
	if err := dec.Decode(&r); err != nil {
		t.Errorf("a strict decode fails (%v), so the version isn't the only guard", err)
	}

	got, states, err := Rebuild(dir)
	want := p + ": schema_version 11 predates schema 12, which first holds every fact the outputs state; this build doesn't rebuild it, and its own outputs are still in the folder"
	if err == nil || err.Error() != want || got != nil || states != nil {
		t.Errorf("Rebuild = %v, %v, %v\nwant the refusal %q", got, states, err, want)
	}
	noDerived(t, dir)
}
