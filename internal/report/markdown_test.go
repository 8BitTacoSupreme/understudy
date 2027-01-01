package report

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/clock"
	"github.com/8BitTacoSupreme/understudy/internal/config"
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
// markdown.go formatted its cells in place: moving them into shared functions moves no byte. Four were
// written again: "mirror failed" and "shadow failed" without the bare "****" of a keep-up that has no
// verdict, and with the sentence that nothing was replayed, and "mirror with nodes" and the one with a time
// series with the table of record sizes.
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

// A run that failed or was stopped before its first send replayed nothing, and says so in place of what it
// was to replay. What it sent is in its steps' windows and, with the warmups and a step that a signal
// stopped, in the time series.
func TestReplayedLineWhenNothingWasSent(t *testing.T) {
	const nothing = "Nothing was replayed from users (cluster g) into users.replay: the run sent no record."
	sent := func(metric string, records float64) []run.Point {
		return []run.Point{{Unix: 1, Phase: "between steps", Source: "replay", Metric: "scheduled", Value: 7},
			{Unix: 1, Phase: "between steps", Source: "node:a", Metric: "sent", Value: 7},
			{Unix: 1, Phase: "between steps", Source: "replay", Metric: metric, Value: records}}
	}
	for _, c := range []struct {
		name string
		edit func(*run.Result)
		want string // how the lines begin; with nothing, that is all of them
	}{
		{"the session didn't open", func(r *run.Result) { r.KeepUp.Steps = nil }, nothing},
		{"stopped before the first send", func(r *run.Result) { r.KeepUp.Steps, r.Series = nil, sent("sent", 0) }, nothing},
		{"stopped in the first step", func(r *run.Result) { r.KeepUp.Steps, r.Series = nil, sent("sent", 1) }, "Replayed 2000 records "},
		{"the source couldn't be read", func(r *run.Result) { r.KeepUp.Steps[0].Send.Sent, r.KeepUp.Steps[1].Send.Sent = 0, 0 }, nothing},
		{"only a warmup sent", func(r *run.Result) {
			r.KeepUp.Steps[0].Send.Sent, r.KeepUp.Steps[1].Send.Sent, r.Series = 0, 0, sent("sent", 1)
		}, "Replayed 2000 records "},
		{"only the second step sent", func(r *run.Result) { r.KeepUp.Steps[0].Send.Sent, r.KeepUp.Steps[1].Send.Sent = 0, 1 }, "Replayed 2000 records "},
		{"every record was too large", func(r *run.Result) {
			r.KeepUp.Steps[0].Send.Sent, r.KeepUp.Steps[1].Send.Sent = 0, 0
			r.Replay.TooLarge = &replay.TooLarge{Records: 2000, Needs: 866_904}
		}, nothing},
	} {
		r := keepUpSample() // its source is on the target cluster
		r.Config.Source.Conditions = &config.Conditions{JitterMs: 20}
		c.edit(r)
		got := replayProse(r)
		if len(got) == 0 || !strings.HasPrefix(got[0], c.want) || (len(got) == 1) != (c.want == nothing) {
			t.Errorf("%s: it says %q, want %q", c.name, got, c.want)
		}
		if md := Markdown(r); c.want == nothing && (!strings.Contains(md, "\n\n"+nothing+"\n\n| Step |") || strings.Contains(md, "\n\n\n"+nothing)) {
			t.Errorf("%s: in report.md the sentence isn't a paragraph of its own", c.name)
		}
	}

	two, failed, quiet := keepUpSample(), shadowSample(), shadowSample()
	two.KeepUp.Steps, failed.KeepUp.Steps = nil, nil
	two.Replay.Routes = append(two.Replay.Routes, replay.Route{Source: "orders", Target: "orders.replay"})
	for i := range quiet.KeepUp.Steps {
		quiet.KeepUp.Steps[i].Send = run.SendSummary{}
	}
	const shadow = "Nothing was replayed from understudy.m1.datagen (cluster lab) into understudy-it-dst: the run sent no record."
	for _, c := range []struct {
		name string
		r    *run.Result
		want string
	}{
		{"two routes", two, "Nothing was replayed from users, orders (cluster g) into users.replay, orders.replay: the run sent no record."},
		{"shadow, the session didn't open", failed, shadow},
		{"shadow, every step ran and the source topics stayed quiet", quiet, shadow},
	} {
		if got, want := replayProse(c.r), []string{c.want}; !slices.Equal(got, want) {
			t.Errorf("%s: it says %q, want %q", c.name, got, want)
		}
	}
}

// A keep-up that failed before its verdict has none to print: no empty bold line, which Markdown
// shows as four asterisks.
func TestMarkdownWithoutAKeepUpVerdict(t *testing.T) {
	want := map[string]string{"mirror failed": "Nothing ", "shadow failed": "Nothing "}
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
	ladder.KeepUp.Steps[0].Volume, ladder.KeepUp.Steps[0].Send.BehindMs, ladder.KeepUp.Steps[0].Send.BehindTopic = &replay.Volume{}, 2500, bar("behind topic")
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
			"headline": headlineTable, "sizes": sizesTable, "conditions": conditionsTable, "catch-up": catchUpTable, "timeline": timelineTable,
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
			"group E2E": groupE2EProse, "sizes prose": sizesProse, "conditions prose": conditionsProse, "broker loss prose": brokerLossProse,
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

// specSizes is the two steps of the example in the spec's D4, over 20 minutes.
func specSizes() (first, second run.Step) {
	count := func(records, bytes, leftOut int64) replay.Count {
		return replay.Count{Records: records, Bytes: bytes, LeftOut: leftOut}
	}
	sizes := replay.Sizes{P50: 100, Largest: 100_000}
	first = run.Step{Index: 0, Multiple: 1, Send: run.SendSummary{Sent: 1_206_000, BytesPerSec: 600_000},
		Volume: &replay.Volume{Sent: count(1_206_000, 720_000_000, 0), InTime: count(1_206_000, 720_000_000, 0),
			WithinP99: count(1_205_100, 630_000_000, 100_000), BusiestSecond: 1_300_000, Sizes: sizes}}
	second = run.Step{Index: 1, Multiple: 2, Send: run.SendSummary{Sent: 2_412_000, BytesPerSec: 1_200_000, BehindMs: 15_200, BehindTopic: "payments-docs"},
		Volume: &replay.Volume{Sent: count(2_412_000, 1_440_000_000, 0), InTime: count(2_409_000, 1_140_000_000, 100_000),
			WithinP99: count(2_407_800, 1_020_000_000, 100_000), BusiestSecond: 2_500_000, Sizes: sizes}}
	return first, second
}

// The table of record sizes says how a step's bytes were judged: without the largest of the records
// that a column counts, so that one late record of 10 MB doesn't read 90% under a pass.
func TestSizesTable(t *testing.T) {
	const (
		over100ms, over1s, over2s = "Later than 100 ms or never, records / bytes", "Later than 1 s or never, records / bytes", "Later than 2 s or never, records / bytes"
		prose                     = "Sizes are of key and value, of the records sent in the window. Later or never: those of them that weren't read back within that time of their send; the largest of these is left out of the bytes. Records that Understudy sent late have no column: where they kept a step from passing, its reasons name them. Behind at the end: how far behind its schedule a partition was when the window ended, because the cluster hadn't acknowledged what was sent before, there or on another topic. What was due there since is in no count."
		notJudged                 = " With one record size it is shown and not judged."
	)
	head := func(later ...string) []string {
		return slices.Concat([]string{"Step", "Multiple", "Size, typical / largest", "MB/s, mean / busiest second"}, later, []string{"Behind at the end"})
	}
	ladder := func(p99Ms *float64, steps ...run.Step) *run.Result {
		r := keepUpSample()
		r.Config.Thresholds.P99Ms, r.KeepUp.Steps = p99Ms, steps
		return r
	}
	ms := func(x float64) *float64 { return &x }
	// step is one that sent those records at that many bytes a second.
	step := func(bytesPerSec float64, v replay.Volume) run.Step {
		return run.Step{Index: 3, Multiple: 5, Send: run.SendSummary{Sent: v.Sent.Records, BytesPerSec: bytesPerSec}, Volume: &v}
	}
	with := func(s run.Step, edit func(*run.Step)) run.Step {
		edit(&s)
		return s
	}
	behind := func(by float64) func(*run.Step) {
		return func(s *run.Step) { s.Send.BehindMs, s.Send.BehindTopic = by, "payments-docs" }
	}
	count := func(records, bytes, leftOut int64) replay.Count {
		return replay.Count{Records: records, Bytes: bytes, LeftOut: leftOut}
	}

	first, second := specSizes()
	same := count(4000, 4_000_000, 0)
	oneSize := step(200_000, replay.Volume{Sent: same, InTime: same, WithinP99: same, BusiestSecond: 200_000, Sizes: replay.Sizes{P50: 1000, Largest: 1000}})
	oneLate := count(9999, 999_900, 10_000_000)
	others := count(99_001, 34_900_000, 50_000) // 99,000 of 100 B, and one of 25 MB

	for _, c := range []struct {
		name  string
		p99Ms *float64
		steps []run.Step
		head  []string
		rows  []string
	}{
		{"the spec's example", ms(100), []run.Step{first, second}, head(over100ms, over1s), []string{
			"0|1x|100 B / 100 kB|0.60 / 1.3|0.07% / 12.49%|0.00% / 0.00%|under 1 s",
			"1|2x|100 B / 100 kB|1.2 / 2.5|0.17% / 29.16%|0.12% / 20.83%|15.2 s on payments-docs"}},
		// From 1 s on, both limits are the same.
		{"a p99Ms of 1 s", ms(1000), []run.Step{second}, head(over1s), []string{"1|2x|100 B / 100 kB|1.2 / 2.5|0.12% / 20.83%|15.2 s on payments-docs"}},
		{"a p99Ms of 1.5 s", ms(1500), []run.Step{second}, head("Later than 1.5 s or never, records / bytes"), []string{"1|2x|100 B / 100 kB|1.2 / 2.5|0.12% / 20.83%|15.2 s on payments-docs"}},
		{"a p99Ms of 2 s", ms(2000), []run.Step{second}, head(over2s), []string{"1|2x|100 B / 100 kB|1.2 / 2.5|0.12% / 20.83%|15.2 s on payments-docs"}},
		{"a p99Ms of 999.5 ms", ms(999.5), []run.Step{first}, head("Later than 999.5 ms or never, records / bytes", over1s),
			[]string{"0|1x|100 B / 100 kB|0.60 / 1.3|0.07% / 12.49%|0.00% / 0.00%|under 1 s"}},
		{"no p99Ms in run.json", nil, []run.Step{second}, head(over1s), []string{"1|2x|100 B / 100 kB|1.2 / 2.5|0.12% / 20.83%|15.2 s on payments-docs"}},
		{"one size", ms(100), []run.Step{oneSize}, head(over100ms, over1s), []string{"3|5x|1.0 kB / 1.0 kB|0.20 / 0.20|0.00% / 0.00%|0.00% / 0.00%|under 1 s"}},
		{"a refinement", ms(100), []run.Step{with(oneSize, func(s *run.Step) { s.Multiple, s.Refine = 7.5, true })}, head(over100ms, over1s),
			[]string{"3|7.5x|1.0 kB / 1.0 kB|0.20 / 0.20|0.00% / 0.00%|0.00% / 0.00%|under 1 s"}},
		{"nothing sent", ms(100), []run.Step{with(step(0, replay.Volume{}), behind(40_000))}, head(over100ms, over1s),
			[]string{"3|5x|n/a|n/a|n/a|n/a|40.0 s on payments-docs"}},
		// With a p99Ms longer than the step, no second is settled when the step is judged. The sizes are known.
		{"nothing settled", ms(60_000), []run.Step{with(step(200_000, replay.Volume{BusiestSecond: 200_000, Sizes: replay.Sizes{P50: 1000, Largest: 1000}}),
			func(s *run.Step) { s.Send.Sent = 4000 })}, head("Later than 60 s or never, records / bytes"), []string{"3|5x|1.0 kB / 1.0 kB|0.20 / 0.20|n/a|under 1 s"}},
		{"records of 0 bytes", ms(100), []run.Step{step(0, replay.Volume{Sent: count(4000, 0, 0), InTime: count(4000, 0, 0), WithinP99: count(4000, 0, 0)})}, head(over100ms, over1s),
			[]string{"3|5x|0 B / 0 B|0 / 0|0.00% / 0.00%|0.00% / 0.00%|under 1 s"}},
		{"one late record of 10 MB", ms(100), []run.Step{step(549_995, replay.Volume{Sent: count(10_000, 10_999_900, 0), InTime: oneLate, WithinP99: oneLate,
			BusiestSecond: 10_050_000, Sizes: replay.Sizes{P50: 100, Largest: 10_000_000}})}, head(over100ms, over1s),
			[]string{"3|5x|100 B / 10 MB|0.55 / 10|0.01% / 0.00%|0.01% / 0.00%|under 1 s"}},
		{"400 of 50 kB missing, beside one of 25 MB that arrived", ms(100), []run.Step{step(2_745_000, replay.Volume{Sent: count(99_401, 54_900_000, 0), InTime: others, WithinP99: others,
			BusiestSecond: 27_000_000, Sizes: replay.Sizes{P50: 100, Largest: 25_000_000}})}, head(over100ms, over1s),
			[]string{"3|5x|100 B / 25 MB|2.7 / 27|0.40% / 36.34%|0.40% / 36.34%|under 1 s"}},
		{"a step without the counts", ms(100), []run.Step{first, with(second, func(s *run.Step) { s.Volume = nil })}, head(over100ms, over1s),
			[]string{"0|1x|100 B / 100 kB|0.60 / 1.3|0.07% / 12.49%|0.00% / 0.00%|under 1 s"}},
	} {
		r := ladder(c.p99Ms, c.steps...)
		tb := sizesTable(r)
		var rows []string
		for _, row := range tb.Rows {
			rows = append(rows, strings.Join(row, "|"))
		}
		if !slices.Equal(tb.Head, c.head) {
			t.Errorf("%s: the head is\n%q, want\n%q", c.name, tb.Head, c.head)
		}
		if !slices.Equal(rows, c.rows) {
			t.Errorf("%s: the rows are\n%q, want\n%q", c.name, rows, c.rows)
		}
		if got := sizesProse(r); got != prose {
			t.Errorf("%s: the prose is\n%q, want\n%q", c.name, got, prose)
		}
	}
	unjudged := ladder(ms(100), first, with(oneSize, func(s *run.Step) { behind(1100)(s); s.Send.OneSize = true }))
	if got := sizesProse(unjudged); got != prose+notJudged {
		t.Errorf("a step with one_size: the prose is\n%q, want\n%q", got, prose+notJudged)
	}

	// Without a row there is neither, in both files: in a run without a ladder, and in a folder of schema 14
	// that a build without the counts wrote.
	older := keepUpSample()
	older.KeepUp.Steps[1].Send.TooLarge = &replay.TooLarge{Records: 3, Needs: 866_904}
	loaded, err := reportReader.Load(writeFixture(t, older))
	if err != nil || loaded.SchemaVersion != 14 || len(loaded.KeepUp.Steps) != 2 || loaded.KeepUp.Steps[1].Send.TooLarge == nil {
		t.Fatalf("the folder without the counts: %+v (%v), want schema 14 and two steps", loaded, err)
	}
	for name, r := range map[string]*run.Result{"no ladder": sample(), "schema 14 without the counts": loaded} {
		tb := sizesTable(r)
		if len(tb.Head) == 0 || len(tb.Rows) != 0 || sizesProse(r) != "" {
			t.Errorf("%s: the table is %q and the prose %q, want a head alone and none", name, tb, sizesProse(r))
		}
		for file, text := range map[string]string{"report.md": Markdown(r), "report.html": pageOf(t, r).text()} {
			if !strings.Contains(text, "Understudy") || strings.Contains(text, "Record sizes") || strings.Contains(text, "Sizes are of") {
				t.Errorf("%s: %s is empty, or has the table of sizes", name, file)
			}
		}
	}

	for perSecond, want := range map[float64]string{0: "0", 400: "under 0.001", 1000: "0.0010", 12_000: "0.012", 600_000: "0.60", 996_000: "1.0", 1_300_000: "1.3",
		9_940_000: "9.9", 9_960_000: "10", 12_400_000: "12"} {
		if got := megabytes(perSecond); got != want {
			t.Errorf("megabytes(%.0f) = %q, want %q", perSecond, got, want)
		}
	}
}

// joined is items' text, one to a line; "" for none.
func joined[T any](items []T) string {
	var b strings.Builder
	for _, it := range items {
		fmt.Fprintf(&b, "%+v\n", it)
	}
	return b.String()
}
