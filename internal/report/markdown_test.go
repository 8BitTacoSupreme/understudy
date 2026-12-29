package report

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/clock"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// goldenOut writes b as name into $UNDERSTUDY_GOLDEN_OUT, when that is set: a person reads it and
// copies it into testdata by name. The folder has to be outside the repo, which no test writes to.
func goldenOut(t *testing.T, name string, b []byte) {
	t.Helper()
	dir := os.Getenv("UNDERSTUDY_GOLDEN_OUT")
	if dir == "" {
		return
	}
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(dir) || strings.HasPrefix(filepath.Clean(dir)+"/", repo+"/") {
		t.Fatalf("UNDERSTUDY_GOLDEN_OUT=%s: want the absolute path of a folder outside %s", dir, repo)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// testdata/report-md holds every fixture's report.md as main 9916e13 wrote it, the last build whose
// markdown.go formatted its cells in place: moving them into shared functions moves no byte. Only
// "mirror failed" and "shadow failed" were written again, without the bare "****" of a keep-up that
// has no verdict.
func TestMarkdownKeepsItsBytes(t *testing.T) {
	dir := filepath.Join("testdata", "report-md")
	var names []string
	compared := 0
	for _, fx := range goldenFixtures() {
		name, got := slug(fx.name)+".md", []byte(Markdown(fx.r))
		names = append(names, name)
		goldenOut(t, name, got)
		want, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Errorf("%s: no stored copy: %v", fx.name, err)
			continue
		}
		compared++
		if string(got) != string(want) {
			t.Errorf("%s: report.md differs from %s, at %s", fx.name, name, firstDiff(want, got))
		}
	}
	if compared == 0 {
		t.Fatal("no report.md was compared")
	}
	t.Logf("compared %d of %d fixtures", compared, len(names))

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !slices.Contains(names, e.Name()) {
			t.Errorf("%s holds %s, which no fixture is named after", dir, e.Name())
		}
	}
}

// A keep-up that failed before its verdict has none to print: no empty bold line, which Markdown
// shows as four asterisks.
func TestMarkdownWithoutAKeepUpVerdict(t *testing.T) {
	want := map[string]string{"mirror failed": "Replayed ", "shadow failed": "Tailed "}
	found := 0
	for _, fx := range goldenFixtures() {
		lead, ok := want[fx.name]
		if !ok {
			continue
		}
		found++
		if fx.r.KeepUp == nil || fx.r.KeepUp.Verdict != "" {
			t.Fatalf("%s: the fixture has to have a keep-up without a verdict", fx.name)
		}
		md := Markdown(fx.r)
		if slices.Contains(strings.Split(md, "\n"), "****") {
			t.Errorf("%s: report.md has a line that is ****", fx.name)
		}
		if head := "\n## Keep-up\n\n" + lead; !strings.Contains(md, head) {
			t.Errorf("%s: report.md lacks %q", fx.name, head)
		}
	}
	if found != len(want) {
		t.Fatalf("found %d of the %d fixtures", found, len(want))
	}
}

// The shared functions return plain text: only report.md's renderer adds a mark or escapes a "|".
func TestSharedCellsArePlain(t *testing.T) {
	step := func(t *testing.T, r *run.Result, i int) stepRow {
		t.Helper()
		rows := stepRows(r)
		if len(rows) != len(r.KeepUp.Steps) {
			t.Fatalf("stepRows has %d rows, want the ladder's %d", len(rows), len(r.KeepUp.Steps))
		}
		return rows[i]
	}
	// cell is t's value in the row named name.
	cell := func(tb table, name string) string {
		for _, row := range tb.Rows {
			if row[0] == name {
				return row[1]
			}
		}
		return "(no row " + name + ")"
	}

	t.Run("a step", func(t *testing.T) {
		s := step(t, keepUpSample(), 1)
		if s.Step != "1" || s.Multiple != "2x" || s.Status != "fail" {
			t.Errorf("step %q, multiple %q, status %q; want 1, 2x, fail", s.Step, s.Multiple, s.Status)
		}
		if want := (spread{P50: "700.0", P90: "1200.0", P99: "1500.0", Max: "2400.0"}); s.Ack != want {
			t.Errorf("Ack = %+q, want %+q", s.Ack, want)
		}
		if got, want := s.Ack.String(), "700.0 / 1200.0 / 1500.0 / 2400.0 ms"; got != want {
			t.Errorf("Ack prints as %q, want %q", got, want)
		}
		if s.Acked != "5900" || s.Sent != "6000" || s.Scheduled != "8000" {
			t.Errorf("acked %q, sent %q, scheduled %q; want 5900, 6000, 8000", s.Acked, s.Sent, s.Scheduled)
		}
		if want := keepUpSample().KeepUp.Steps[1].Verdict.Reasons; len(want) != 2 || !slices.Equal(s.Reasons, want) {
			t.Errorf("Reasons = %q, want the sample's two: %q", s.Reasons, want)
		}
	})

	t.Run("the group", func(t *testing.T) {
		if got, want := step(t, keepUpSample(), 1).Group, (spread{Why: "n/a (group off)"}); got != want {
			t.Errorf("the group off: Group = %+q, want %+q", got, want)
		}
		r := keepUpSample()
		r.KeepUp.Steps[1].GroupE2E = run.GroupE2E{Members: 1, Missed: 3, CapReached: true,
			E2E: consume.Latency{OK: true, N: 3990, P50: 5.1, P90: 6.2, P99: 7.6, Max: 12.4}}
		want := spread{P50: "5.10", P90: "6.20", P99: "7.60", Max: "12.40", Note: "; 3 missed (cap reached)"}
		if got := step(t, r, 1).Group; got != want {
			t.Errorf("3 missed and the cap reached: Group = %+q, want %+q", got, want)
		}
	})

	t.Run("a check", func(t *testing.T) {
		r := sample()
		r.Preflight.Checks = []run.Check{{Name: "ntp", Status: "warn", Detail: "a|b"}}
		if got, want := preflightTable(r).Rows, [][]string{{"ntp", "warn", "a|b"}}; !slices.EqualFunc(got, want, slices.Equal[[]string]) {
			t.Errorf("preflightTable's rows = %q, want %q", got, want)
		}
		if md, want := Markdown(r), "\n| ntp | WARN | a\\|b |\n"; !strings.Contains(md, want) {
			t.Errorf("report.md lacks %q", want)
		}
	})

	t.Run("about the run", func(t *testing.T) {
		a := about(sample())
		if a.TestHash != "0123456789ab" {
			t.Errorf("TestHash = %q, want 0123456789ab", a.TestHash)
		}
		if s := fmt.Sprintf("%+v", a); strings.Contains(s, "`") || strings.Contains(s, "**") {
			t.Errorf("about has a Markdown mark: %s", s)
		}
	})

	t.Run("the clock", func(t *testing.T) {
		r := sample()
		r.E2E.Clock = clock.E2E{Status: "single-clock", Gateable: true, Detail: "a|b"}
		if got, want := cell(headlineTable(r), "E2E clock"), "single-clock (may gate): a|b"; got != want {
			t.Errorf("headlineTable's E2E clock = %q, want %q", got, want)
		}
		if md, want := Markdown(r), "\n| E2E clock | **single-clock** (may gate): a\\|b |\n"; !strings.Contains(md, want) {
			t.Errorf("report.md lacks %q", want)
		}
	})

	t.Run("a step's name", func(t *testing.T) {
		for _, c := range []struct{ step, multiple, want string }{{"0", "1x", "0 (1x)"}, {"", "catch-up drain", "catch-up drain"}} {
			if got := stepName(c.step, c.multiple); got != c.want {
				t.Errorf("stepName(%q, %q) = %q, want %q", c.step, c.multiple, got, c.want)
			}
		}
	})

	t.Run("every table of every fixture", func(t *testing.T) {
		for name, of := range map[string]func(*run.Result) table{
			"headline": headlineTable, "conditions": conditionsTable, "catch-up": catchUpTable, "timeline": timelineTable,
			"broker loss": brokerLossTable, "groups": groupsTable, "preflight": preflightTable, "brokers": brokersTable,
			"nodes": nodesTable, "hardware": hardwareTable, "tunings": tuningsTable,
		} {
			rows := 0
			for _, fx := range goldenFixtures() {
				tb := of(fx.r)
				if len(tb.Head) == 0 {
					t.Errorf("%s, %s: no Head", name, fx.name)
				}
				for i, row := range append([][]string{tb.Head}, tb.Rows...) {
					if len(row) != len(tb.Head) {
						t.Errorf("%s, %s: row %d has %d cells, Head has %d: %q", name, fx.name, i, len(row), len(tb.Head), row)
					}
					for _, c := range row {
						if strings.Contains(c, "**") || strings.Contains(c, "`") || strings.Contains(c, `\|`) {
							t.Errorf("%s, %s: row %d has a Markdown mark: %q", name, fx.name, i, c)
						}
					}
				}
				rows += len(tb.Rows)
			}
			if rows == 0 {
				t.Errorf("%s: no fixture has a row", name)
			}
		}
	})

	t.Run("every other text of every fixture", func(t *testing.T) {
		for name, of := range map[string]func(*run.Result) string{
			"about": func(r *run.Result) string { return fmt.Sprintf("%+v", about(r)) },
			"steps": func(r *run.Result) string { return joined(stepRows(r)) },
			"gaps":  func(r *run.Result) string { return joined(gapRows(r)) },
			"group": consumerProse, "replay": func(r *run.Result) string { return joined(replayProse(r)) },
			"group E2E": groupE2EProse, "conditions prose": conditionsProse, "broker loss prose": brokerLossProse,
			"pools prose": poolsProse, "gaps prose": gapsProse, "catch-up prose": func(*run.Result) string { return catchUpProse },
			"tunings prose": func(*run.Result) string { return tuningsProse },
		} {
			texts := 0
			for _, fx := range goldenFixtures() {
				s := of(fx.r)
				if strings.Contains(s, "**") || strings.Contains(s, "`") || strings.Contains(s, `\|`) {
					t.Errorf("%s, %s: a Markdown mark in %q", name, fx.name, s)
				}
				if s != "" {
					texts++
				}
			}
			if texts == 0 {
				t.Errorf("%s: no fixture has any", name)
			}
		}
	})
}

// joined is items' text, one to a line; "" for none.
func joined[T any](items []T) string {
	var b strings.Builder
	for _, it := range items {
		fmt.Fprintf(&b, "%+v\n", it)
	}
	return b.String()
}
