package report

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"fmt"
	"html/template"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

//go:embed page.css
var pageCSS string

//go:embed page.tmpl
var pageTmpl string

var pageTemplate = template.Must(template.New("page").Funcs(template.FuncMap{"runs": textRuns, "sign": sign}).Parse(pageTmpl))

// maxEmbed is the most bytes a file may have to be put into the page. WebKit saves a download of 47
// MiB and fails at 49 without an error.
var maxEmbed = 32 << 20

// pageView is what page.tmpl shows, as plain text. What is nil or empty isn't on the page.
type pageView struct {
	Policy                             template.HTMLAttr
	Style                              template.CSS
	Tab                                string
	Title, Cluster, Tag, When, RerunOf string
	Banner                             []string // its first line is the heading
	Verdicts                           []verdictView
	Links                              []link
	Rely                               []string
	KeepUp                             *keepUpView
	Measured                           *measuredView
	OverTime                           *chartView
	CatchUp, BrokerLoss                *eventView
	NoLoss, Groups                     *grid
	Brokers                            *brokersView
	Preflight                          *preflightView
	TuningsProse                       string
	Tunings, Hardware                  *grid
	GapsProse                          string
	Gaps                               []gapRow
	Notes                              []string
	About                              *grid
	Command, CommandNote               string
	Files                              []fileView
}

type link struct{ ID, Title string }

// page is report.html: what report.md says, by way of the same functions, and the facts that only
// this page has. files is what render returned: they are inside the page as downloads.
func page(r *run.Result, files map[string][]byte) ([]byte, error) {
	ab := about(r)
	// The policy lets the browser use this one style sheet and nothing else, no style="…" either.
	sum := sha256.Sum256([]byte(pageCSS))
	policy := fmt.Sprintf(`content="default-src 'none'; style-src 'sha256-%s'; base-uri 'none'; form-action 'none'"`, base64.StdEncoding.EncodeToString(sum[:]))
	view := pageView{
		Policy: template.HTMLAttr(policy), Style: template.CSS(pageCSS),
		Tab:   ab.Name + " on " + ab.Cluster + tabTime(r) + ": Understudy report",
		Title: ab.Name, Cluster: ab.Cluster, Tag: ab.Tag, When: testedAt(r),
		Banner: banner(r), Verdicts: verdictViews(r), Rely: rely(r),
		KeepUp: keepUpPart(r), Measured: measuredPart(r), OverTime: overTimePart(r), CatchUp: catchUpPart(r), BrokerLoss: brokerLossPart(r),
		NoLoss: noLossGrid(r), Groups: gridOf("Observed groups", openTable(groupsTable(r))),
		Brokers: brokersPart(r), Preflight: preflightPart(r),
		TuningsProse: fmt.Sprintf(tuningsProse, "tunings.csv"),
		Tunings:      gridOf("Tunings", tuningsTable(r)), Hardware: gridOf("Hardware", hardwareTable(r)),
		GapsProse: gapsProse(r), Gaps: gapRows(r), Notes: r.Notes,
		About: aboutGrid(r, ab), Command: ab.Command, CommandNote: ab.CommandNote,
		Files: fileViews(files),
	}
	if r.RerunOf != nil {
		view.RerunOf = r.RerunOf.RunID
	}
	for _, s := range []struct {
		link
		shown bool
	}{
		{link{"rely", "Before you rely on this run"}, len(view.Rely) > 0},
		{link{"keep-up", "Keep-up"}, view.KeepUp != nil},
		{link{"measured", "What was measured"}, view.Measured != nil},
		{link{"over-time", "The run over time"}, view.OverTime != nil},
		{link{"catch-up", "Catch-up"}, view.CatchUp != nil},
		{link{"broker-loss", "Broker loss"}, view.BrokerLoss != nil},
		{link{"no-loss", "No loss"}, view.NoLoss != nil},
		{link{"groups", "Observed groups (reported, not judged)"}, view.Groups != nil},
		{link{"brokers", "Brokers and nodes"}, view.Brokers != nil},
		{link{"preflight", "Preflight"}, view.Preflight != nil},
		{link{"settings", "Settings and hardware"}, true},
		{link{"gaps", "Gaps and notes"}, true},
		{link{"about", "About this run"}, true},
		{link{"files", "Files"}, true},
	} {
		if s.shown {
			view.Links = append(view.Links, s.link)
		}
	}
	var b bytes.Buffer
	if err := pageTemplate.Execute(&b, view); err != nil {
		return nil, err
	}
	return writeOutControls(b.Bytes()), nil
}

// writeOutControls writes the characters that are invisible, that turn the text around them, or that
// XML forbids as \u202e. It runs over the finished page, so that no field can be forgotten.
func writeOutControls(page []byte) []byte {
	var b bytes.Buffer
	for _, c := range string(page) {
		switch {
		case unicode.IsControl(c) && c != '\t' && c != '\n',
			c == 0x061c, c == 0x200e, c == 0x200f, 0x202a <= c && c <= 0x202e, 0x2066 <= c && c <= 0x2069, // direction
			c == 0xfffe, c == 0xffff:
			fmt.Fprintf(&b, `\u%04x`, c)
		default:
			b.WriteRune(c)
		}
	}
	return b.Bytes()
}

type textRun struct {
	RTL  bool
	Text string
}

// rtl is a run of right-to-left letters. Two words of one name are one run: apart, they would stand
// in the wrong order. U+061C, among the Arabic letters, is a mark that writeOutControls writes out.
var rtl = func() *regexp.Regexp {
	const letters = `[\x{0590}-\x{061b}\x{061d}-\x{08ff}\x{fb1d}-\x{fdff}\x{fe70}-\x{fefc}\x{10800}-\x{10fff}\x{1e800}-\x{1efff}]+`
	return regexp.MustCompile(letters + `(?:[ ._-]+` + letters + `)*`)
}()

// textRuns splits s where right-to-left letters start and end: the template keeps each such run
// apart, so that it can't move the numbers beside it.
func textRuns(s string) []textRun {
	var out []textRun
	at := 0
	for _, m := range rtl.FindAllStringIndex(s, -1) {
		if m[0] > at {
			out = append(out, textRun{Text: s[at:m[0]]})
		}
		out = append(out, textRun{RTL: true, Text: s[m[0]:m[1]]})
		at = m[1]
	}
	if at < len(s) {
		out = append(out, textRun{Text: s[at:]})
	}
	return out
}

// tabTime is ", 22 December 07:12" for the browser's tab, "" when run.json has no start.
func tabTime(r *run.Result) string {
	if r.Started.IsZero() {
		return ""
	}
	return r.Started.UTC().Format(", 2 January 15:04")
}

// testedAt is the run's start and end: "22 December 2026, 07:12 to 07:25 UTC". The end's date is
// there when it is another day, and its year when it is another year.
func testedAt(r *run.Result) string {
	if r.Started.IsZero() {
		return ""
	}
	from, to := r.Started.UTC(), r.Finished.UTC()
	text := from.Format("2 January 2006, 15:04")
	switch {
	case r.Finished.IsZero():
	case from.Format(time.DateOnly) == to.Format(time.DateOnly):
		text += to.Format(" to 15:04")
	case from.Year() == to.Year():
		text += to.Format(", to 2 January, 15:04")
	default:
		text += to.Format(", to 2 January 2006, 15:04")
	}
	return text + " UTC"
}

// banner says how a run ended that didn't complete.
func banner(r *run.Result) []string {
	lines := func(heading string, more ...string) []string {
		return append([]string{heading}, slices.DeleteFunc(more, func(s string) bool { return s == "" })...)
	}
	switch r.Status {
	case "complete":
		return nil
	case "aborted":
		return lines("This run stopped early.", r.Reason, ladderStopped(r))
	case "failed":
		var failed []string
		for _, c := range r.Preflight.Checks {
			if c.Status == "fail" {
				failed = append(failed, c.Name+": "+c.Detail)
			}
		}
		if len(failed) > 0 { // the reason names the same checks
			return lines("This run didn't start: a check failed.", failed...)
		}
		return lines("This run failed.", r.Reason)
	}
	return lines("This run ended with the status "+r.Status+".", r.Reason)
}

// ladderStopped says how many of the rates asked for a stopped run finished: "" when all of them
// ran, or when a step that didn't pass had already ended the ladder.
func ladderStopped(r *run.Result) string {
	if r.KeepUp == nil || slices.ContainsFunc(r.KeepUp.Steps, func(s run.Step) bool { return s.Verdict.Status != "pass" }) {
		return ""
	}
	asked, ran := r.Config.Tests.KeepUp.Multiples, 0
	for _, m := range asked {
		if slices.ContainsFunc(r.KeepUp.Steps, func(s run.Step) bool { return s.Multiple == m && !s.Refine }) {
			ran++
		}
	}
	if ran == len(asked) {
		return ""
	}
	return fmt.Sprintf("Keep-up finished %d of the %s it was asked to test.", ran, count(len(asked), "rate", "rates"))
}

// count is "1 rate" or "2 rates".
func count(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return run.Thousands(int64(n)) + " " + many
}

// stateWord is the page's word for a status in run.json, "" for one that this build doesn't know.
func stateWord(status string) string {
	return map[string]string{"pass": "Pass", "fail": "Fail", "degraded": "Degraded", "inconclusive": "Inconclusive",
		"not run": "Not run", "off": "Off", "warn": "Warning"}[status]
}

// sign is which sign and colour go with a state's word.
func sign(word string) string {
	switch word {
	case "Pass":
		return "pass"
	case "Fail":
		return "fail"
	case "Degraded", "Inconclusive", "Warning":
		return "warn"
	}
	return "none"
}

// readVerdict is a verdict without the mark that it starts with, and the mark's word. The page draws
// signs of its own, because not every machine has the marks. One without a known mark stays whole.
func readVerdict(verdict string) (word, sentence string) {
	for _, m := range []struct{ mark, word string }{{"✅ ", "Pass"}, {"❌ ", "Fail"}, {"⚠️ ", "Inconclusive"}} {
		if s, ok := strings.CutPrefix(verdict, m.mark); ok {
			return m.word, s
		}
	}
	return "", verdict
}

// verdictRow is one of the four tests: its state, its sentence and the question it answers.
type verdictRow struct{ Test, Word, Sentence, Question string }

// verdictRows is the four tests in the order of Verdicts, those that didn't run too. Observe mode has
// none: it judges nothing.
func verdictRows(r *run.Result) []verdictRow {
	if r.Config.Source.Mode == "observe" {
		return nil
	}
	missing := func(enabled *bool) (word, sentence string) {
		switch {
		case enabled == nil:
			return "Not recorded", ""
		case *enabled:
			return "Not run", "The run ended before this test."
		}
		return "Off", "Not part of this run."
	}
	judged := func(status, verdict string) (word, sentence string) {
		_, sentence = readVerdict(verdict)
		return stateWord(status), sentence
	}
	t := r.Config.Tests
	rows := []verdictRow{
		{Test: "Keep-up", Question: "Does the cluster keep up with your traffic, and with more?"},
		{Test: "Catch-up", Question: "After an outage, how fast can consumers catch up?"},
		{Test: "Broker loss", Question: "What do clients notice when a broker restarts?"},
		{Test: "No loss", Question: "Did every record arrive, once and in order?"},
	}
	rows[0].Word, rows[0].Sentence = missing(t.KeepUp.Enabled)
	if ku := r.KeepUp; ku != nil && ku.Verdict != "" {
		rows[0].Word, rows[0].Sentence = readVerdict(ku.Verdict)
		if len(ku.Steps) == 0 { // whatever the mark: no rate was tested
			rows[0].Word = "Not run"
		}
		if 0 < ku.CapacityLow && ku.CapacityLow < 1 { // a pass, and not one for all of the traffic
			rows[0].Question = "How much of your traffic does the cluster keep up with?"
		}
	}
	rows[1].Word, rows[1].Sentence = missing(t.CatchUp.Enabled)
	if cu := r.CatchUp; cu != nil {
		rows[1].Word, rows[1].Sentence = judged(cu.Status, cu.Verdict)
	}
	rows[2].Word, rows[2].Sentence = missing(t.BrokerLoss.Enabled)
	if bl := r.BrokerLoss; bl != nil {
		rows[2].Word, rows[2].Sentence = judged(bl.Status, bl.Verdict)
	}
	rows[3].Word, rows[3].Sentence = missing(t.NoLoss.Enabled)
	if nl := r.NoLoss; nl != nil {
		rows[3].Word, rows[3].Sentence = judged(nl.Status, nl.Verdict)
	}
	return rows
}

// verdictView is a verdictRow on the page. Keep-up's has the ladder and the line under it.
type verdictView struct {
	verdictRow
	Off    bool // nothing to say about it: one line on a phone
	Ladder []ladderRate
	Under  string
}

func verdictViews(r *run.Result) []verdictView {
	var out []verdictView
	for i, row := range verdictRows(r) {
		view := verdictView{verdictRow: row, Off: row.Word == "Off" || row.Word == "Not recorded"}
		if i == 0 && r.KeepUp != nil {
			view.Ladder, view.Under = ladder(r), oneX(r)
		}
		out = append(out, view)
	}
	return out
}

// rung is a finished step with its cells.
type rung struct {
	run.Step
	row stepRow
}

// rungs is the finished steps by rate, the lowest first, whatever the order they ran in.
func rungs(r *run.Result) []rung {
	var out []rung
	for i, row := range stepRows(r) {
		out = append(out, rung{r.KeepUp.Steps[i], row})
	}
	slices.SortStableFunc(out, func(a, b rung) int { return cmp.Compare(a.Multiple, b.Multiple) })
	return out
}

// rateName is "0.75x", as the shared tables write it, for a rate that never ran too.
func rateName(multiple float64) string { return stepCells(run.Step{Multiple: multiple})[1] }

// perSecond is the records a step's brokers acknowledged a second, "n/a" when its window has no length.
func (s rung) perSecond() string {
	seconds := s.WindowEnd.Sub(s.WindowStart).Seconds()
	if seconds <= 0 {
		return "n/a"
	}
	rate := float64(s.Send.Acked) / seconds
	if rate < 10 { // two digits: a slow step isn't one that did nothing
		rate, _ = strconv.ParseFloat(strconv.FormatFloat(rate, 'g', 2, 64), 64)
		return strconv.FormatFloat(rate, 'f', -1, 64)
	}
	return run.Thousands(int64(math.Round(rate)))
}

// ladderRate is one rate of the ladder. Share is its bar's length: of the highest rate, not of what
// was acknowledged, so that a rate that never ran has one too.
type ladderRate struct {
	Rate, Word, PerSecond, Share string
	Ran                          bool
}

// ladder is every rate in rising order: those that ran, and those that were asked for and never did.
func ladder(r *run.Result) []ladderRate {
	type rate struct {
		multiple float64
		step     *rung
	}
	var rates []rate
	for _, s := range rungs(r) {
		rates = append(rates, rate{s.Multiple, &s})
	}
	for _, m := range r.Config.Tests.KeepUp.Multiples {
		if !slices.ContainsFunc(rates, func(x rate) bool { return x.multiple == m }) {
			rates = append(rates, rate{multiple: m})
		}
	}
	slices.SortStableFunc(rates, func(a, b rate) int { return cmp.Compare(a.multiple, b.multiple) })
	var out []ladderRate
	for _, x := range rates {
		highest := rates[len(rates)-1].multiple
		// At least 0.5%: 1x of 1000x would be 0.4 px long, and its colour not to be seen.
		view := ladderRate{Rate: rateName(x.multiple), Word: "Not run", Share: share(max(x.multiple, 0.005*highest), highest)}
		if x.step != nil {
			view.Word, view.PerSecond, view.Ran = stateWord(x.step.Verdict.Status), x.step.perSecond()+" records/s", true
		}
		out = append(out, view)
	}
	return out
}

// share is part of whole as a bar's length, 0% to 100%.
func share(part, whole float64) string {
	return fmt.Sprintf("%.2f%%", 100*min(max(part/whole, 0), 1))
}

// oneX says what 1x is, "" when run.json doesn't.
func oneX(r *run.Result) string {
	switch src := r.Config.Source; {
	case src.Mode == "shadow":
		return "1x is the live traffic as it arrived. 2x sends each record twice."
	case src.Mode == "mirror" && src.Window != nil && r.Replay != nil:
		from, err := time.Parse(time.RFC3339, src.Window.From)
		to, err2 := time.Parse(time.RFC3339, src.Window.To)
		if err != nil || err2 != nil {
			return ""
		}
		from, to = from.UTC(), to.UTC()
		end := to.Format(time.TimeOnly)
		if from.Format(time.DateOnly) != to.Format(time.DateOnly) {
			end = to.Format(time.DateTime)
		}
		return fmt.Sprintf("1x is the recorded traffic: %s records in %s, from %s to %s UTC.",
			run.Thousands(r.Replay.WindowRecords), run.Span(to.Sub(from)), from.Format(time.DateTime), end)
	}
	return ""
}

// rely is what somebody has to know before they rely on the run, each only when it applies.
func rely(r *run.Result) []string {
	var out []string
	add := func(applies bool, text string) {
		if applies {
			out = append(out, text)
		}
	}
	warnings := 0
	for _, c := range r.Preflight.Checks {
		if c.Status == "warn" {
			warnings++
		}
	}
	failedReads, during := len(gapRows(r)), "while the traffic was measured"
	if r.KeepUp != nil {
		during = "while a step was measured"
	}
	stepRan := r.KeepUp != nil && len(r.KeepUp.Steps) > 0
	// Not run.ConditionsSet: loop: false counts there, and moves no send.
	cd := r.Config.KeepUpConditions()
	sendsMoved := cd != nil && (cd.JitterMs > 0 || len(cd.Events) > 0)
	clock := r.E2E.Clock
	var tooLarge int64
	if r.Replay != nil && r.Replay.TooLarge != nil {
		tooLarge = r.Replay.TooLarge.Records
	}

	add(r.Preflight.Isolation.Tag == "contended", "Understudy ran on the same machine as a broker. Don't compare these numbers with another platform's.")
	add(dirtyBuild(r), "Understudy was built from uncommitted code: no commit reproduces this result.")
	add(r.Replay != nil && r.Replay.SameCluster && !unmeasured(r), "The source topics are on the tested cluster, so reading them added load to it.")
	add(tooLarge == 1, "1 record was too large to send, so no test counts it.")
	add(tooLarge > 1, run.Thousands(tooLarge)+" records were too large to send, so no test counts them.")
	add(clock.Status != "" && !clock.Gateable, "End-to-end latency is reported only, not judged: "+clock.Detail)
	add(stepRan && sendsMoved, "The steps had planned pauses, bursts or late sends.")
	add(warnings > 0, "Preflight gave "+count(warnings, "warning", "warnings")+".")
	add(failedReads > 0 && !unmeasured(r), count(failedReads, "metric read", "metric reads")+" failed "+during+".")
	return out
}

// cell is one cell of a table on the page.
type cell struct {
	Text  string
	Note  string // follows Text, as a text of its own
	Class string // num: on a screen it never breaks over two lines; date: on paper Text doesn't either
	Span  int    // columns, when more than one
	State bool   // Text is a stateWord: the sign goes with it
}

// grid is a table on the page. Label names its box, which the keyboard can reach to scroll it.
type grid struct {
	Label string
	Head  []cell
	Rows  [][]cell
}

// "under 0.001" is megabytes' least number. "under 1 s" stands among texts, and is one.
var (
	digit  = regexp.MustCompile(`[0-9]`)
	number = regexp.MustCompile(`^(?:[-+±0-9.,:/%() ]|x|Z|ms|min|s|GiB|B/s|of|to|under 0\.001)+$`)
	// dated is a start or an end in the numbers behind a chart over midnight.
	dated = regexp.MustCompile(`^(\d{4}-\d\d-\d\d)( \d\d:\d\d:\d\d)$`)
)

func isNumber(s string) bool { return digit.MatchString(s) && number.MatchString(s) }

func textCell(s string) cell {
	if m := dated.FindStringSubmatch(s); m != nil {
		return cell{Text: m[1], Note: m[2], Class: "num date"}
	}
	if isNumber(s) {
		return cell{Text: s, Class: "num"}
	}
	return cell{Text: s}
}

// stateCell is a status with its sign. One that this build doesn't know stands as it is.
func stateCell(status string) cell {
	if w := stateWord(status); w != "" {
		return cell{Text: w, State: true}
	}
	return cell{Text: status}
}

// gridOf is t on the page, nil when it has no rows. A column of numbers stands at the right, unless
// they name the row.
func gridOf(label string, t table) *grid {
	if len(t.Rows) == 0 {
		return nil
	}
	g := &grid{Label: label}
	for _, h := range t.Head {
		g.Head = append(g.Head, cell{Text: h})
	}
	for _, row := range t.Rows {
		var cells []cell
		for _, c := range row {
			cells = append(cells, textCell(c))
		}
		g.Rows = append(g.Rows, cells)
	}
	for col := range t.Rows[0] {
		numbers := 0
		for _, row := range t.Rows {
			if isNumber(row[col]) {
				numbers++
			} else if row[col] != "" && !strings.HasPrefix(row[col], "n/a") {
				numbers = -len(t.Rows)
			}
		}
		names := t.Head != nil && slices.Contains([]string{"Multiple", "Step", "Broker"}, t.Head[col])
		if numbers <= 0 || names {
			continue
		}
		if t.Head != nil {
			g.Head[col].Class = "right"
		}
		for _, row := range g.Rows {
			row[col].Class = strings.TrimSpace(row[col].Class + " right")
		}
	}
	return g
}

// states shows a column's statuses as signs and words, and returns g.
func (g *grid) states(col int) *grid {
	if g != nil {
		for _, row := range g.Rows {
			row[col] = stateCell(row[col].Text)
		}
	}
	return g
}

// openTable is t as the page's open tables have it: by rate, and a step is named by its rate alone. Its
// number is for the CSVs, and stands in the folded tables. What isn't a step comes last.
func openTable(t table) table {
	if t.Head[0] != "Step" {
		return t
	}
	rate := func(row []string) float64 {
		x, err := strconv.ParseFloat(strings.TrimSuffix(row[1], "x"), 64)
		if err != nil {
			return math.Inf(1)
		}
		return x
	}
	rows := slices.Clone(t.Rows)
	slices.SortStableFunc(rows, func(a, b []string) int { return cmp.Compare(rate(a), rate(b)) })
	return pick(table{t.Head, rows}, t.Head[1:]...)
}

// pick is t's columns with those headings, without the ones it doesn't have.
func pick(t table, heads ...string) table {
	var out table
	var cols []int
	for _, h := range heads {
		if i := slices.Index(t.Head, h); i >= 0 {
			cols, out.Head = append(cols, i), append(out.Head, h)
		}
	}
	for _, row := range t.Rows {
		var cells []string
		for _, i := range cols {
			cells = append(cells, row[i])
		}
		out.add(cells...)
	}
	return out
}

// keepUpView is the section Keep-up. Without a finished step it has only what was replayed.
type keepUpView struct {
	Limits          *limitsView
	Steps           *grid
	Why             []whyView
	Sizes           *grid
	SizesProse      string
	Conditions      *grid
	ConditionsProse string
	Replay          []string
	Folds           []*grid
	GroupProse      string
}

// whyView is the reasons of a step that didn't pass.
type whyView struct {
	Title   string
	Reasons []string
}

func keepUpPart(r *run.Result) *keepUpView {
	steps, replay := rungs(r), replayProse(r)
	if len(steps) == 0 && len(replay) == 0 {
		return nil
	}
	view := &keepUpView{Limits: limits(r, steps), Sizes: gridOf("Record sizes", openTable(sizesTable(r))), SizesProse: sizesProse(r),
		Conditions: gridOf("Conditions", openTable(conditionsTable(r))), ConditionsProse: conditionsProse(r), Replay: replay, GroupProse: groupE2EProse(r)}
	if len(steps) == 0 {
		return view
	}
	open := table{Head: []string{"Multiple", "Result", "Records per second", "Acknowledged", "Sent", "Due", "End-to-end p99 ms", "Request handlers idle"}}
	load := table{Head: []string{"Multiple", "Step", "Bytes sent per second", "Host load", "Understudy's cores", "Throttled s"}}
	consumer := table{Head: []string{"Multiple", "Step", "Lag growth a minute, and lag at the end", "Throttled s"}}
	for _, s := range steps {
		row := s.row
		p99 := row.E2E.P99
		if row.E2E.Why != "" {
			p99 = row.E2E.Why
		}
		open.add(row.Multiple, row.Status, s.perSecond(), row.Acked, row.Sent, row.Scheduled, p99, row.Idle)
		load.add(row.Multiple, row.Step, row.BytesPerSec, row.Load, row.Cores, row.Throttled)
		consumer.add(row.Multiple, row.Step, row.Lag, row.LagThrottled)
		if len(row.Reasons) > 0 {
			ended := " failed"
			if row.Status == "inconclusive" {
				ended = " was inconclusive"
			}
			view.Why = append(view.Why, whyView{"Why " + rateName(s.Multiple) + ended, row.Reasons})
		}
	}
	view.Steps = gridOf("Steps", open).states(1)
	view.Folds = []*grid{latencies(steps), gridOf("Understudy's own load", load), gridOf("Understudy's consumer", consumer)}
	return view
}

// latencies is the steps' distributions, a row for each.
func latencies(steps []rung) *grid {
	const right = "num right"
	g := &grid{Label: "Latency in detail", Head: []cell{{Text: "Multiple"}, {Text: "Step"}, {Text: "Latency"},
		{Text: "p50 ms", Class: right}, {Text: "p90 ms", Class: right}, {Text: "p99 ms", Class: right}, {Text: "max ms", Class: right}}}
	for _, s := range steps {
		add := func(name, note string, values ...cell) {
			g.Rows = append(g.Rows, append([]cell{textCell(s.row.Multiple), textCell(s.row.Step), {Text: name, Note: note}}, values...))
		}
		for _, d := range []struct {
			name string
			spread
		}{{"Send delay", s.row.Delay}, {"Time to ack", s.row.Ack}, {"End-to-end", s.row.E2E}, {"Group end-to-end", s.row.Group}} {
			if d.Why != "" {
				add(d.name, d.Note, cell{Text: d.Why, Span: 4})
				continue
			}
			add(d.name, d.Note, cell{Text: d.P50, Class: right}, cell{Text: d.P90, Class: right}, cell{Text: d.P99, Class: right}, cell{Text: d.Max, Class: right})
		}
		mean := textCell(s.row.Produce)
		mean.Span = 4
		add("Produce request, mean of the slowest broker", "", mean)
	}
	return g
}

// limitsView is how far the highest rate that passed was from each limit.
type limitsView struct {
	Rate  string
	Rows  []limitRow
	Own   string // the checks on Understudy itself
	Bytes bool   // that rate has a row in Record sizes
	More  bool   // more was acknowledged than due
}

// limitRow is one limit. Used is the share of it that was used, "" when that isn't a share.
type limitRow struct{ Check, Measured, Limit, Used string }

func limits(r *run.Result, steps []rung) *limitsView {
	steps = slices.DeleteFunc(slices.Clone(steps), func(s rung) bool { return s.Verdict.Status != "pass" })
	if len(steps) == 0 {
		return nil
	}
	s, fixed, set := steps[len(steps)-1], run.FixedLimits(), r.Config.Thresholds
	view := &limitsView{Rate: rateName(s.Multiple), Bytes: s.Volume != nil, More: s.Send.Acked > s.Send.Scheduled}
	add := func(check, measured, limit, used string) {
		view.Rows = append(view.Rows, limitRow{check, measured, limit, used})
	}
	if set.P99Ms != nil {
		add("End-to-end latency, p99", s.row.E2E.P99+" ms", fmt.Sprintf("at most %g ms", *set.P99Ms), share(s.E2E.E2E.P99, *set.P99Ms))
	}
	idle, busy := worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.RequestHandlerIdle }, true), ""
	if idle.OK {
		busy = share(1-idle.V, 1-fixed.MinIdle)
	}
	add("Request handlers idle, lowest broker", s.row.Idle, fmt.Sprintf("at least %.0f%%", fixed.MinIdle*100), busy)
	add("Records acknowledged, of those due", s.row.Acked+" of "+s.row.Scheduled, fmt.Sprintf("at least %.0f%%", fixed.KeptSchedule*100), "")
	if sent := s.Volume; sent != nil {
		lateRecords, lateBytes := sent.Missing(sent.InTime)
		measured, limit, used := fmt.Sprintf("%.2f%%", 100*lateBytes), fmt.Sprintf("at most %.0f%%", fixed.MaxLateBytes*100), share(lateBytes, fixed.MaxLateBytes)
		switch {
		case sent.Sent.Records == 0: // no second was settled when the step was judged
			measured, used = "n/a", ""
		case lateBytes > fixed.MaxLateBytes: // it passed because an even larger share of its records came late
			limit, used = limit+fmt.Sprintf(", or the records' share (%.2f%%)", 100*lateRecords), ""
		}
		add("Bytes later "+orNever(byteLimit(r)), measured, limit, used)
	}
	add("Under-replicated partitions, highest broker", v(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.UnderReplicatedMax }, false), "", 1, 0), "none", "")
	add("ISR shrinks, highest broker", v(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.ISRShrinks }, false), "", 1, 0), "none", "")
	add("Produce errors", strconv.FormatInt(s.Send.Failed, 10), "none", "")
	groupOn := s.Consumer != nil && s.Consumer.LagGrowthPerMin.OK // with the group on, a step without it doesn't pass
	if groupOn && set.MaxLagGrowthPerMin != nil {
		add("Consumer lag growth a minute, and lag at the end", s.row.Lag,
			fmt.Sprintf("%g, or a lag that one commit interval explains (%.0f)", *set.MaxLagGrowthPerMin, s.Consumer.LagAllowance), "")
	}
	view.Own = fmt.Sprintf("The step also passed the checks on Understudy itself: %.0f%% of the records sent on time, with a p99 delay of at most %.0f ms, and %.0f%% of the acknowledged records read back.",
		fixed.KeptSchedule*100, fixed.MaxDelayMs, fixed.MinMatched*100)
	if len(s.Nodes) > 0 {
		view.Own += fmt.Sprintf(" No host lost more than %.0f%% of its CPU time to other machines.", fixed.MaxSteal*100)
	}
	if groupOn {
		view.Own += " Its consumer group didn't rebalance."
	}
	return view
}

// measuredView is the one window of a run without a ladder.
type measuredView struct {
	Lead  string
	Table *grid
}

func measuredPart(r *run.Result) *measuredView {
	g := gridOf("What was measured", headlineTable(r))
	if g == nil {
		return nil
	}
	lead := "The minute at 1x before the broker loss."
	switch {
	case r.Config.Source.Mode == "observe":
		lead = "This is what the cluster did under the traffic it got. It isn't its capacity."
	case r.BrokerLoss == nil || r.BrokerLoss.LeftBroker == nil:
		lead = "The minute at 1x. No broker left."
	}
	return &measuredView{lead, g}
}

// chartView is a chart with what stands under it: how to read it, and its numbers, folded.
type chartView struct {
	figure
	Caption string
	Numbers *grid
}

// chartPart is c on the page, nil when there is no chart.
func chartPart(c *chart, caption string) *chartView {
	if c == nil {
		return nil
	}
	return &chartView{draw(c), caption, gridOf("The numbers behind this chart", bandTable(c))}
}

func overTimePart(r *run.Result) *chartView {
	c := runChart(r)
	if c == nil {
		return nil
	}
	if r.Config.Source.Mode == "observe" {
		return chartPart(c, "Times are UTC. Where the latency line breaks, no record was read. Where another line breaks, nothing was measured. The first and last second are left out of the rates: they aren't whole.")
	}
	caption := "Times are UTC. Not shaded: a step's measured time. Shaded: warmup, and the other tests. Where the latency line breaks, no record was read. Where another line breaks, nothing was measured. The first and last second of each part are left out of the rates: they aren't whole. Sent: taken by Understudy's producer, acknowledged or not."
	if r.KeepUp != nil && len(r.KeepUp.Steps) > 0 {
		caption += " One second over the limit doesn't fail a step: a step is judged on all records of its measured time together."
	}
	if len(c.Events) > 0 {
		caption += " Thin gray bars on top: planned pauses and bursts."
	}
	return chartPart(c, caption)
}

// eventView is the section of catch-up, or of a broker loss, which has a chart and a timeline too.
type eventView struct {
	Chart              *chartView
	Timeline, Measures *grid
	Reasons            []string
	Prose              string
}

// statusFirst is a table of measures whose first row is the test's status.
func statusFirst(label string, t table) *grid {
	g := gridOf(label, t)
	if g != nil {
		g.Rows[0][1] = stateCell(t.Rows[0][1])
	}
	return g
}

func catchUpPart(r *run.Result) *eventView {
	g := statusFirst("Catch-up", catchUpTable(r))
	if g == nil {
		return nil
	}
	return &eventView{Measures: g, Reasons: r.CatchUp.Reasons, Prose: catchUpProse}
}

func brokerLossPart(r *run.Result) *eventView {
	g := statusFirst("Broker loss", brokerLossTable(r))
	if g == nil {
		return nil
	}
	view := &eventView{Measures: g, Reasons: r.BrokerLoss.Reasons, Prose: brokerLossProse(r)}
	if left := r.BrokerLoss.LeftBroker; left != nil { // without a leave there is no time to count from
		view.Timeline = gridOf("Timeline", timelineTable(r))
		view.Chart = chartPart(brokerLossChart(r), fmt.Sprintf("Seconds from when broker %d left. Where the latency line breaks, no record was read. Where a broker's line breaks, its metrics couldn't be read.", *left))
	}
	return view
}

// noLossGrid is no-loss's counts, nil when nothing was acknowledged and nothing found.
func noLossGrid(r *run.Result) *grid {
	nl := r.NoLoss
	if nl == nil || nl.Acked == 0 && nl.Foreign == 0 {
		return nil
	}
	var t table
	for _, c := range []struct {
		label string
		n     int64
	}{
		{"Acknowledged", nl.Acked}, {"Read back", nl.Read}, {"Lost", nl.Lost}, {"Not read back by the end", nl.Unread},
		{"Deleted by retention before the read", nl.Expired}, {"Duplicate, or another writer's", nl.Foreign},
		{"Out of order", nl.OutOfOrder}, {"Failed sends", nl.FailedSends}, {"Unsent when a step ended", nl.PastStepEnd},
	} {
		t.add(c.label, run.Thousands(c.n))
	}
	return gridOf("No loss", t)
}

// brokersView is the brokers' 14 columns as two tables, and the nodes.
type brokersView struct {
	Load, Health, Nodes *grid
	Pools               string
}

func brokersPart(r *run.Result) *brokersView {
	brokers, nodes := openTable(brokersTable(r)), openTable(nodesTable(r))
	if len(brokers.Rows) == 0 && len(nodes.Rows) == 0 {
		return nil
	}
	return &brokersView{
		Load:   gridOf("Load", pick(brokers, "Multiple", "Broker", "Bytes in/s", "Msgs in/s", "RH idle", "NP idle", "Produce ms", "FetchConsumer ms")),
		Health: gridOf("Health", pick(brokers, "Multiple", "Broker", "Scrapes ok", "URP max", "ISR shrinks", "Leader Δ", "GC s/s", "JVM")),
		Nodes:  gridOf("Nodes", nodes), Pools: poolsProse(r),
	}
}

// preflightView is the checks: those that passed are folded.
type preflightView struct{ Open, Passed *grid }

func preflightPart(r *run.Result) *preflightView {
	checks := preflightTable(r)
	if len(checks.Rows) == 0 {
		return nil
	}
	open, passed := table{Head: checks.Head}, table{Head: checks.Head}
	for _, row := range checks.Rows {
		if row[1] == "pass" {
			passed.add(row...)
		} else {
			open.add(row...)
		}
	}
	return &preflightView{gridOf("Preflight", open).states(1),
		gridOf(count(len(passed.Rows), "check passed", "checks passed"), passed).states(1)}
}

// aboutGrid is what was run, on what and when. What run.json doesn't have is left out.
func aboutGrid(r *run.Result, ab aboutRun) *grid {
	g := &grid{Label: "About this run"}
	for _, x := range []struct{ label, value, class string }{
		{"Run ID", r.RunID, "code"}, {"Test", ab.Name, ""}, {"Config file", ab.ConfigPath, ""}, {"Test hash", ab.TestHash, "code"},
		{"Cluster", ab.Cluster, ""}, {"Cluster hash", ab.ClusterHash, "code"}, {"Tag", ab.Tag, ""},
		{"Traffic", ab.Traffic, ""}, {"Generator config sha256", ab.GeneratorHash, "code"},
		{"Window", ab.Window, ""}, {"Length", ab.Length, ""}, {"Isolation", r.Preflight.Isolation.Tag, ""}, {"E2E clock", r.E2E.Clock.Status, ""},
		{"Understudy's consumer group", consumerProse(r), ""}, {"Tool", ab.Tool, ""},
	} {
		if x.value == "" {
			continue
		}
		value := textCell(x.value)
		value.Class = strings.TrimSpace(value.Class + " " + x.class)
		g.Rows = append(g.Rows, []cell{{Text: x.label, Class: "key"}, value})
	}
	return g
}

// fileView is one download, or the text in its place when the file is too large.
type fileView struct {
	Name, Data, Size, TooLarge string
	Markdown                   bool
}

func fileViews(files map[string][]byte) []fileView {
	var out []fileView
	for _, name := range []string{"report.md", "summary.csv", "steps.csv", "timeseries.csv", "hardware.csv", "tunings.csv"} {
		content := files[name]
		view := fileView{Name: name, Size: fileSize(len(content)), Markdown: name == "report.md"}
		if len(content) > maxEmbed {
			view.TooLarge = fmt.Sprintf("%s is %s, too large for this page. It is in the results folder. If it isn't, understudy report <folder> writes it.", name, view.Size)
		} else {
			view.Data = base64.StdEncoding.EncodeToString(content)
		}
		out = append(out, view)
	}
	return out
}

// fileSize is "640 B", "3.2 kB" or "12 MB".
func fileSize(n int) string {
	if n < 1000 {
		return fmt.Sprintf("%d B", n)
	}
	size, unit := float64(n)/1000, "kB"
	if size >= 999.5 {
		size, unit = size/1000, "MB"
	}
	if size < 9.95 {
		return fmt.Sprintf("%.1f %s", size, unit)
	}
	return fmt.Sprintf("%.0f %s", size, unit)
}
