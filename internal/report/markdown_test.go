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
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// goldenOut writes b as name into $UNDERSTUDY_GOLDEN_OUT, when that is set: a person reads it and
// copies it into testdata by name.
func goldenOut(t *testing.T, name string, b []byte) {
	t.Helper()
	saveOut(t, "UNDERSTUDY_GOLDEN_OUT", name, b)
}

// saveOut writes b as name into the folder that the environment variable names, when it is set. The
// folder has to be outside the repo, which no test writes to.
func saveOut(t *testing.T, variable, name string, b []byte) {
	t.Helper()
	dir := os.Getenv(variable)
	if dir == "" {
		return
	}
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(dir) || strings.HasPrefix(filepath.Clean(dir)+"/", repo+"/") {
		t.Fatalf("%s=%s: want the absolute path of a folder outside %s", variable, dir, repo)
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

// The recorded window's records weren't all replayed when some were too large to send.
func TestReplayedLineWithRecordsTooLarge(t *testing.T) {
	r := keepUpSample()
	r.Replay.TooLarge = &replay.TooLarge{Records: 1, Needs: 866_904}
	const want = "\nReplayed a window of 2000 records from users (cluster g) into users.replay, without those too large to send, in steps of 5 s warmup + 20 s window.\n"
	if md := Markdown(r); !strings.Contains(md, want) || strings.Contains(md, "Replayed 2000") {
		t.Errorf("report.md lacks %q, or still says that it replayed all 2000", want)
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

// A value with a "|" adds no cell to its row: a broker's sasl.kerberos.principal.to.local.rules can be
// "RULE:[1:$1](app|batch)". Markdown names the cells to escape by column or by the row's label, away
// from where they are made, so here every one of them that holds text from outside has a "|".
func TestMarkdownEscapesBarsInTables(t *testing.T) {
	var planted []string
	bar := func(name string) string {
		planted = append(planted, name+"|x")
		return name + "|x"
	}
	why := func(name string) window.Value { return window.Value{Why: bar(name)} }
	group := func(name string) []run.ObservedGroup {
		return []run.ObservedGroup{{Group: bar(name), LagGrowthPerMin: ok(1), LagLast: ok(2)}}
	}

	one := sample()
	one.Reconcile.Detail, one.E2E.Clock.Detail = bar("cross-check"), bar("clock")
	one.Config.Target.ObserveGroups, one.ObservedGroups = []string{"g"}, group("the window's group")
	one.Preflight.Checks = []run.Check{{Name: bar("check"), Status: "pass", Detail: bar("check's detail")}}
	one.Brokers[0].Window.JVM = bar("JVM")
	one.Nodes = []run.EndpointNode{{Window: window.Node{OS: bar("OS")}}}
	one.Preflight.Isolation.Detail = bar("isolation") // a row of the hardware table
	one.Tunings = []kadmin.Tuning{{Scope: bar("scope"), Resource: bar("resource"), Key: bar("key"), Value: bar("value"), Source: bar("source")}}

	ladder := keepUpSample()
	ladder.KeepUp.Steps[1].Verdict.Reasons = []string{bar("reason")}
	ladder.Config.Target.ObserveGroups, ladder.KeepUp.Steps[0].ObservedGroups = []string{"g"}, group("a step's group")
	cu := catchUpSample()
	cu.Status, cu.ObservedGroups = bar("catch-up"), group("the drain's group")
	cu.BacklogRecords, cu.BaselineLag, cu.DrainSeconds = why("backlog"), why("baseline lag"), why("drain")
	cu.ThrottledMs, cu.Host.Load1 = why("throttled"), why("catch-up's host")
	bl := brokerLossSample()
	bl.ConfirmedBy, bl.Status, bl.Sends.FirstError = bar("confirmed by"), bar("broker loss"), bar("first error")
	bl.BaselineP99Ms, bl.PeakP99Ms, bl.Host.Load1 = why("baseline p99"), why("peak p99"), why("broker loss's host")
	ladder.CatchUp, ladder.BrokerLoss = cu, bl

	bars := func(line string) int { return strings.Count(strings.ReplaceAll(line, `\|`, ""), "|") }
	var rows strings.Builder
	for _, r := range []*run.Result{one, ladder} {
		head := ""
		for _, line := range strings.Split(Markdown(r), "\n") {
			if !strings.HasPrefix(line, "|") {
				head = ""
				continue
			}
			if head == "" {
				head = line
			}
			if got, want := bars(line), bars(head); got != want {
				t.Errorf("a row has %d bars, its header %d:\n%s\n%s", got, want, head, line)
			}
			rows.WriteString(line + "\n")
		}
	}
	for _, v := range planted {
		if want := strings.ReplaceAll(v, "|", `\|`); !strings.Contains(rows.String(), want) {
			t.Errorf("no row of report.md has %s", want)
		}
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

	// Three rules that report.md doesn't show, and report.html relies on.
	t.Run("only the page needs them", func(t *testing.T) {
		gaps := gapRows(fixture(t, "mirror with nodes"))
		if want := (gapRow{"21:01:10Z", "1", "2x", "http://b1/metrics", "timeout"}); len(gaps) == 0 || gaps[0] != want {
			t.Errorf("gapRows = %+v, want the first to be %+v", gaps, want)
		}
		ladders := 0
		for _, fx := range goldenFixtures() {
			if fx.r.KeepUp == nil {
				continue
			}
			ladders++
			if rows := headlineTable(fx.r).Rows; len(rows) != 0 {
				t.Errorf("%s has a ladder, and headlineTable has %d rows", fx.name, len(rows))
			}
		}
		if ladders == 0 {
			t.Error("no fixture has a ladder")
		}
		alone := fixture(t, "mirror, broker-loss alone")
		alone.Config.Source.Conditions = conditionsSample(true).Config.Source.Conditions
		if got := conditionsProse(alone); got != "" {
			t.Errorf("conditionsProse without a ladder = %q, want none: conditions shape keep-up's steps only", got)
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
