package report

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// v formats a Value for the report: the number, or "n/a (why)".
func v(x window.Value, unit string, scale float64, prec int) string {
	if !x.OK {
		return "n/a (" + x.Why + ")"
	}
	return fmt.Sprintf("%.*f%s", prec, x.V*scale, unit)
}

func pct(x window.Value) string { return v(x, "%", 100, 1) }

// bound renders the ± poll-credit error of a request-handler idle value.
func bound(x window.Value, b float64) string {
	if !x.OK || b <= 0 {
		return ""
	}
	return fmt.Sprintf(" ± %.1f%%", b*100)
}

// rhBound is the largest RH idle bound over brokers (they share one window).
func rhBound(r *run.Result) string {
	b := 0.0
	for _, br := range r.Brokers {
		if br.Window.RequestHandlerIdle.OK && br.Window.RequestHandlerIdleBound > b {
			b = br.Window.RequestHandlerIdleBound
		}
	}
	return bound(window.Value{OK: b > 0}, b)
}

func esc(s string) string { return strings.ReplaceAll(s, "|", `\|`) }

// table is one table of the report. Every row is as wide as Head, and Head is set without rows too.
// The functions that return one, and those that return prose, return plain text: a renderer adds
// its own marks and escapes.
type table struct {
	Head []string
	Rows [][]string
}

func (t *table) add(cells ...string) { t.Rows = append(t.Rows, cells) }

// mdTable writes t as a Markdown table. escaped names the cells whose "|" is escaped; nil is none.
func mdTable(p func(string, ...any), t table, escaped func(row []string, col int) bool) {
	p("| %s |", strings.Join(t.Head, " | "))
	p("|%s", strings.Repeat("---|", len(t.Head)))
	for _, row := range t.Rows {
		cells := slices.Clone(row)
		for col := range cells {
			if escaped != nil && escaped(row, col) {
				cells[col] = esc(cells[col])
			}
		}
		p("| %s |", strings.Join(cells, " | "))
	}
}

// What mdTable escapes: every cell, each row's last, or the values of the rows named names.
func everyCell([]string, int) bool        { return true }
func lastCell(row []string, col int) bool { return col == len(row)-1 }
func valueOf(names ...string) func([]string, int) bool {
	return func(row []string, col int) bool { return col == 1 && slices.Contains(names, row[0]) }
}

// paragraph writes text and an empty line, or nothing when there is no text.
func paragraph(p func(string, ...any), text string) {
	if text != "" {
		p("%s", text)
		p("")
	}
}

// ladderHead is head, after the columns Step and Multiple when the run has a ladder.
func ladderHead(r *run.Result, head ...string) []string {
	if r.KeepUp == nil {
		return head
	}
	return append([]string{"Step", "Multiple"}, head...)
}

// stepCells are a step's cells in those two columns: "0" and "1x".
func stepCells(s run.Step) []string {
	return []string{strconv.Itoa(s.Index), fmt.Sprintf("%gx", s.Multiple)}
}

// stepName is a step's two cells as one, "0 (1x)"; without a step, multiple alone.
func stepName(step, multiple string) string {
	if step == "" {
		return multiple
	}
	return step + " (" + multiple + ")"
}

// joinStep is t with the columns Step and Multiple, when it has them, as the one report.md writes.
func joinStep(t table) table {
	if t.Head[0] != "Step" {
		return t
	}
	out := table{Head: slices.Concat(t.Head[:1], t.Head[2:])}
	for _, row := range t.Rows {
		out.add(slices.Concat([]string{stepName(row[0], row[1])}, row[2:])...)
	}
	return out
}

// Markdown renders report.md: the shared tables and prose, in its order and with its marks.
func Markdown(r *run.Result) string {
	var b strings.Builder
	p := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	ab := about(r)

	p("# Understudy run `%s`", r.RunID)
	p("")
	if o := r.RerunOf; o != nil {
		p("Rerun of `%s`.", o.RunID)
		p("")
	}
	status := fmt.Sprintf("**Status:** %s · **Window:** %s", r.Status, ab.Length)
	if tag := r.Preflight.Isolation.Tag; tag != "" {
		status += " · **Isolation:** " + tag
	}
	if clock := r.E2E.Clock.Status; clock != "" {
		status += " · **E2E clock:** " + clock
	}
	p("%s", status)
	if r.Reason != "" {
		p("")
		p("> %s", r.Reason)
	}
	if group := consumerProse(r); group != "" {
		p("")
		p("**Understudy's consumer group:** %s", group)
	}
	p("")
	p("| | |")
	p("|---|---|")
	p("| Test | %s (`%s`, test hash `%s`) |", ab.Name, ab.ConfigPath, ab.TestHash)
	p("| Cluster | %s (cluster hash `%s`, tag `%s`) |", ab.Cluster, ab.ClusterHash, ab.Tag)
	p("| Traffic | %s, generator config sha256 `%s` |", ab.Traffic, ab.GeneratorHash)
	p("| Window | %s |", ab.Window)
	dirty := ""
	if ab.Dirty {
		dirty = " · **built from uncommitted code: no commit reproduces this result**"
	}
	p("| Tool | %s%s |", ab.Tool, dirty)
	p("")
	p("Reproduce: `%s`. %s", ab.Command, ab.CommandNote)
	p("")

	if v := r.Verdicts(); len(v) > 0 {
		p("## Verdict")
		p("")
		p("```")
		p("%s", strings.Join(v, "\n"))
		p("```")
		p("")
	}
	if r.KeepUp != nil {
		keepUpMarkdown(p, r)
		catchUpMarkdown(p, r)
		brokerLossMarkdown(p, r)
	} else {
		headline(p, r)
		brokerLossMarkdown(p, r)
	}
	observedGroupsMarkdown(p, r)

	p("## Preflight")
	p("")
	checks := preflightTable(r)
	for _, row := range checks.Rows {
		row[1] = strings.ToUpper(row[1])
	}
	mdTable(p, checks, func(_ []string, col int) bool { return col != 1 })
	p("")

	p("## Brokers")
	p("")
	mdTable(p, joinStep(brokersTable(r)), lastCell)
	p("")
	paragraph(p, poolsProse(r))

	p("## Nodes")
	p("")
	mdTable(p, joinStep(nodesTable(r)), lastCell)
	p("")

	p("## Hardware")
	p("")
	mdTable(p, hardwareTable(r), everyCell)
	p("")

	p("## Tunings")
	p("")
	p(tuningsProse, "`tunings.csv`")
	p("")
	mdTable(p, tuningsTable(r), everyCell)
	p("")

	p("## Gaps")
	p("")
	paragraph(p, gapsProse(r))
	if gaps := gapRows(r); len(gaps) > 0 {
		for _, g := range gaps {
			step := ""
			if g.Step != "" {
				step = "step " + g.Step + " "
			}
			p("- %s %s%s: %s", g.At, step, g.Endpoint, g.Err)
		}
		p("")
	}
	p("## Notes")
	p("")
	for _, n := range r.Notes {
		p("- %s", n)
	}
	p("")
	if formats := r.Config.Output.Formats; len(formats) > 0 {
		p("Files the run wrote: %s.", strings.Join(asked(formats), ", "))
	} else { // a run whose run.json lists none is one from before report.html
		p("Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.")
	}
	return b.String()
}

// aboutRun is what was run, on what and when, and the command that repeats it.
type aboutRun struct {
	Name, ConfigPath, TestHash, Cluster, ClusterHash, Tag string
	Traffic, GeneratorHash, Window, Length, Tool          string // Length: "40 s" or "not measured"
	Dirty                                                 bool   // built from uncommitted code
	Command, CommandNote                                  string
}

func about(r *run.Result) aboutRun {
	short := func(h string) string {
		if len(h) > 12 {
			return h[:12]
		}
		return h
	}
	genSHA, warmup := "", 0
	if g := r.Config.Source.Generator; g != nil {
		genSHA = g.ConfigSHA256
	}
	if w := r.Config.Tests.KeepUp.WarmupMinutes; w != nil {
		warmup = *w
	}
	length := fmt.Sprintf("%.0f s", windowSeconds(r))
	win := fmt.Sprintf("%s → %s (warmup %d min)", r.WindowStart.Format("2006-01-02 15:04:05Z"), r.WindowEnd.Format("15:04:05Z"), warmup)
	if unmeasured(r) {
		length = "not measured"
		win = length
	}
	// A plain run names the tests that were on: the same flags, so the same test.
	how, note := strings.Join(append([]string{"run"}, r.Config.Tests.Names()...), " "), "Two runs ran the same test when their test hashes match."
	if r.RerunOf != nil { // `run -c` can read another source cluster under the same test hash
		how = fmt.Sprintf("rerun <results folder of %s>", r.RerunOf.RunID)
		note = "The test and its window come from that run's run.json, the clusters from the config file."
	}
	return aboutRun{
		Name: r.Config.Name, ConfigPath: r.ConfigPath, TestHash: short(r.TestHash),
		Cluster: r.Cluster, ClusterHash: short(r.ClusterHash), Tag: environmentTag(r),
		Traffic: trafficKind(r), GeneratorHash: short(genSHA), Window: win, Length: length,
		Tool: r.Tool.Version, Dirty: dirtyBuild(r),
		Command: fmt.Sprintf("understudy %s -c %s --cluster %s", how, r.ConfigPath, r.Cluster), CommandNote: note,
	}
}

// unmeasured is a run that measured no window, and the report describes none: its window is zero
// when it ended before one, its ladder has no finished step, or, in observe mode, it stopped before
// two scrapes of its window, which then ends where it starts.
func unmeasured(r *run.Result) bool {
	return !r.WindowEnd.After(r.WindowStart) || r.KeepUp != nil && len(r.KeepUp.Steps) == 0
}

// consumerProse is Understudy's own consumer group as the run set it up, "" when run.json has none.
func consumerProse(r *run.Result) string {
	c := r.Consumer
	if c == nil {
		return ""
	}
	switch {
	case c.Members == 0:
		return "off (target.consumers.members: 0)"
	case c.Members == 1:
		return fmt.Sprintf("%s, 1 member, commits every %d ms", c.Group, c.CommitIntervalMs)
	}
	return fmt.Sprintf("%s, %d members, commits every %d ms", c.Group, c.Members, c.CommitIntervalMs)
}

// preflightTable has each check's status as run.json has it: report.md writes it in capitals.
func preflightTable(r *run.Result) table {
	t := table{Head: []string{"Check", "Status", "Detail"}}
	for _, c := range r.Preflight.Checks {
		t.add(c.Name, c.Status, c.Detail)
	}
	return t
}

// stepWindow is the brokers and nodes of one measured window: a step's, with its stepCells, or the
// run's own, without any.
type stepWindow struct {
	step    []string
	brokers []run.EndpointBroker
	nodes   []run.EndpointNode
}

func stepWindows(r *run.Result) []stepWindow {
	if r.KeepUp == nil {
		return []stepWindow{{nil, r.Brokers, r.Nodes}}
	}
	var out []stepWindow
	for _, s := range r.KeepUp.Steps {
		out = append(out, stepWindow{stepCells(s), s.Brokers, s.Nodes})
	}
	return out
}

func brokersTable(r *run.Result) table {
	t := table{Head: ladderHead(r, "Broker", "Scrapes ok", "Bytes in/s", "Msgs in/s", "RH idle", "NP idle", "Produce ms", "FetchConsumer ms", "URP max", "ISR shrinks", "Leader Δ", "GC s/s", "JVM")}
	for _, sw := range stepWindows(r) {
		for _, br := range sw.brokers {
			w := br.Window
			t.add(slices.Concat(sw.step, []string{w.ID, scrapesOK(br.Coverage),
				v(w.BytesInPerSec, "", 1, 0), v(w.MessagesInPerSec, "", 1, 1), pct(w.RequestHandlerIdle) + bound(w.RequestHandlerIdle, w.RequestHandlerIdleBound), pct(w.NetworkProcessorIdle),
				v(w.ProduceTotalTimeMs, "", 1, 3), v(w.FetchConsumerTotalTimeMs, "", 1, 1), v(w.UnderReplicatedMax, "", 1, 0),
				v(w.ISRShrinks, "", 1, 0), v(w.LeaderCountChange, "", 1, 0), v(w.GCSecondsPerSec, "", 1, 4), strings.TrimSpace(w.JVM)})...)
		}
	}
	return t
}

func nodesTable(r *run.Result) table {
	t := table{Head: ladderHead(r, "Node", "Scrapes ok", "Machine", "CPUs", "Memory", "CPU busy", "Steal", "iowait", "Kernel", "OS")}
	for _, sw := range stepWindows(r) {
		for _, n := range sw.nodes {
			w := n.Window
			t.add(slices.Concat(sw.step, []string{w.Nodename, scrapesOK(n.Coverage), w.Machine, strconv.Itoa(w.CPUs),
				v(w.MemTotalBytes, " GiB", 1.0/(1<<30), 1), pct(w.CPUBusy), pct(w.CPUSteal), pct(w.CPUIOWait), w.Release, w.OS})...)
		}
	}
	return t
}

// scrapesOK is an endpoint's "8/9": the window's scrapes that succeeded, of those tried.
func scrapesOK(c run.Coverage) string { return fmt.Sprintf("%d/%d", c.OK, c.Attempted) }

func hardwareTable(r *run.Result) table {
	return table{Head: []string{"Entity", "Key", "Value", "Source"}, Rows: hardware(r)[1:]}
}

// tuningsProse goes with tuningsTable; its %s is the name tunings.csv.
const tuningsProse = "Values set away from their defaults, with where each came from. The full list, defaults included, is in %s."

// tuningsTable is the values set away from their defaults.
func tuningsTable(r *run.Result) table {
	t := table{Head: []string{"Scope", "Resource", "Key", "Value", "Source"}}
	for _, row := range tunings(r)[1:] {
		if row[5] == "true" { // is_default
			continue
		}
		t.add(row[:5]...)
	}
	return t
}

// gapRow is one failed scrape; Step and Multiple are "" without a ladder.
type gapRow struct{ At, Step, Multiple, Endpoint, Err string }

// gapRows is the measured windows' failed scrapes: the brokers', then the nodes'.
func gapRows(r *run.Result) []gapRow {
	var rows []gapRow
	add := func(step []string, endpoint string, gaps []run.Gap) {
		for _, g := range gaps {
			row := gapRow{At: g.At.UTC().Format("15:04:05Z"), Endpoint: endpoint, Err: g.Err}
			if len(step) > 0 {
				row.Step, row.Multiple = step[0], step[1]
			}
			rows = append(rows, row)
		}
	}
	windows := stepWindows(r)
	for _, sw := range windows {
		for _, br := range sw.brokers {
			add(sw.step, br.Endpoint, br.Coverage.Gaps)
		}
	}
	for _, sw := range windows {
		for _, n := range sw.nodes {
			add(sw.step, n.Endpoint, n.Coverage.Gaps)
		}
	}
	return rows
}

// gapsProse is the lead of gapRows, or the sentence in their place.
func gapsProse(r *run.Result) string {
	switch {
	case len(gapRows(r)) > 0:
		return "Failed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes."
	case unmeasured(r):
		return "No window was measured."
	}
	return "None: every window scrape succeeded."
}

// bufferLimits is the producer's buffer as the run set it, from replay.producer's
// max.buffered.records and buffer.memory: "50,000 records or 32 MB". Each number is its
// value's leading integer, before the option-name suffix; bytes are "N MB" when a whole
// number of MiB, else "N bytes" with separators. "" when either is missing, not a
// positive integer, or rp is nil.
func bufferLimits(rp *run.ReplayInfo) string {
	if rp == nil {
		return ""
	}
	leading := func(key string) (int64, bool) {
		digits, _, _ := strings.Cut(rp.Producer[key], " ")
		n, err := strconv.ParseInt(digits, 10, 64)
		return n, err == nil && n > 0
	}
	records, haveRecords := leading("max.buffered.records")
	memory, haveMemory := leading("buffer.memory")
	if !haveRecords || !haveMemory {
		return ""
	}
	size := run.Thousands(memory) + " bytes"
	if memory%(1<<20) == 0 {
		size = fmt.Sprintf("%d MB", memory>>20)
	}
	return run.Thousands(records) + " records or " + size
}

// pollEvery is broker-loss's metadata poll interval as prose: 1000 → "every second",
// another whole number of seconds → "every N s", else "every N ms"; "" when ms <= 0.
func pollEvery(ms int) string {
	switch {
	case ms <= 0:
		return ""
	case ms == 1000:
		return "every second"
	case ms%1000 == 0:
		return fmt.Sprintf("every %d s", ms/1000)
	}
	return fmt.Sprintf("every %d ms", ms)
}

// capSentence is the group note's sentence on the join's cap, with a leading space:
// " Cap reached: 1,000,000 records were already waiting for the group, so later ones
// weren't timed and count as missed." It explains the table's "(cap reached)", so it is ""
// when no step has that. MaxHeld is only the cap: it is set in every run whose group is on.
func capSentence(c *run.ConsumerInfo, steps []run.Step) string {
	if c == nil || c.MaxHeld == 0 || !slices.ContainsFunc(steps, func(s run.Step) bool { return s.GroupE2E.CapReached }) {
		return ""
	}
	return " Cap reached: " + run.Thousands(int64(c.MaxHeld)) + " records were already waiting for the group, so later ones weren't timed and count as missed."
}

// retriesClause is the broker-loss prose's clause on retries: ": the producer retries the
// rest without limit, so a broker going away delays sends rather than failing them" when
// replay.producer's retries starts with "unlimited ", else "".
func retriesClause(rp *run.ReplayInfo) string {
	if rp == nil || !strings.HasPrefix(rp.Producer["retries"], "unlimited ") {
		return ""
	}
	return ": the producer retries the rest without limit, so a broker going away delays sends rather than failing them"
}

// keepUpMarkdown is the keep-up section: the verdict, what was replayed, and one row per step.
func keepUpMarkdown(p func(string, ...any), r *run.Result) {
	p("## Keep-up")
	p("")
	if verdict := r.KeepUp.Verdict; verdict != "" { // a keep-up that failed before one has none
		p("**%s**", verdict)
		p("")
	}
	if lines := replayProse(r); len(lines) > 0 {
		for i, line := range lines {
			if r.Replay.SameCluster && i > 0 && i == len(lines)-1 { // that sentence is a paragraph of its own
				p("")
			}
			p("%s", line)
		}
		p("")
	}
	t := table{Head: []string{"Step", "Multiple", "Result", "Landed / sent / scheduled", "Sent B/s", "Send delay p50 / p90 / p99 / max", "Time to ack p50 / p90 / p99 / max", "E2E p50 / p90 / p99 / max", "Group E2E p50 / p90 / p99 / max", "RH idle (worst)", "Produce ms (worst)", "Host load / Understudy cores", "Throttled s", "Lag growth /min (end)", "Consumer throttled s", "Reasons"}}
	for _, s := range stepRows(r) {
		status := s.Status
		if status != "pass" {
			status = "**" + status + "**"
		}
		t.add(s.Step, s.Multiple, status, s.Acked+" / "+s.Sent+" / "+s.Scheduled, s.BytesPerSec,
			s.Delay.String(), s.Ack.String(), s.E2E.String(), s.Group.String(), s.Idle, s.Produce,
			s.Load+" / "+s.Cores, s.Throttled, s.Lag, s.LagThrottled, strings.Join(s.Reasons, "; "))
	}
	mdTable(p, t, lastCell)
	p("")
	paragraph(p, groupE2EProse(r))
	if t := sizesTable(r); len(t.Rows) > 0 {
		p("**Record sizes**")
		p("")
		mdTable(p, t, lastCell)
		p("")
		paragraph(p, sizesProse(r))
	}
	if t := conditionsTable(r); len(t.Rows) > 0 {
		p("**Conditions per step**")
		p("")
		mdTable(p, t, nil)
		p("")
	}
	paragraph(p, conditionsProse(r))
}

// sentAny is whether the run sent a record. A step counts those of its window. The time series has those of
// the warmups too, and of a step that a signal stopped, which isn't in Steps.
func sentAny(r *run.Result) bool {
	return slices.ContainsFunc(r.KeepUp.Steps, func(s run.Step) bool { return s.Send.Sent > 0 }) ||
		slices.ContainsFunc(r.Series, func(p run.Point) bool { return p.Source == "replay" && p.Metric == "sent" && p.Value > 0 })
}

// replayProse is what the ladder replayed or tailed, the conditions it ran under, the reader's
// connections and, last, what a source on the target cluster cost: a sentence each. Most of that isn't true
// of a run that failed or was stopped before it sent anything, so a run without a record sent gets one
// sentence that says so. A shadow run whose source topics stayed quiet gets it too, though there all was true.
func replayProse(r *run.Result) []string {
	ku, rp := r.KeepUp, r.Replay
	if ku == nil || rp == nil {
		return nil
	}
	var lines []string
	add := func(format string, a ...any) { lines = append(lines, fmt.Sprintf(format, a...)) }
	// Shadow has no window, and loop means nothing on a live tail (D8).
	cd := r.Config.KeepUpConditions()
	shadow := rp.Mode == "shadow"
	var src, dst []string
	for _, rt := range rp.Routes {
		src, dst = append(src, rt.Source), append(dst, rt.Target)
	}
	if !sentAny(r) {
		add("Nothing was replayed from %s (cluster %s) into %s: the run sent no record.", strings.Join(src, ", "), rp.SourceCluster, strings.Join(dst, ", "))
		return lines
	}
	// With loop: false a step's window is one pass of the source window, not step_seconds, and
	// a warmup is a call of its own, with its own reader client (final review I2).
	once := cd != nil && cd.Loop != nil && !*cd.Loop
	window, clients := fmt.Sprintf("%.0f s window", ku.StepSeconds), "one client per step"
	if once {
		window = "one pass of the window at the step's multiple"
	}
	if once && ku.WarmupSeconds > 0 {
		clients = "two clients per step, the warmup's and the window's pass"
	}
	if shadow {
		add("Tailed %s (cluster %s) into %s, in steps of %.0f s warmup + %.0f s window; the source topics received %.0f records/s when preflight sampled them.",
			strings.Join(src, ", "), rp.SourceCluster, strings.Join(dst, ", "), ku.WarmupSeconds, ku.StepSeconds, *rp.ArrivalPerSec)
	} else {
		windowOf, without := "", ""
		if rp.TooLarge != nil {
			windowOf, without = "a window of ", ", without those too large to send"
		}
		add("Replayed %s%d records from %s (cluster %s) into %s%s, in steps of %.0f s warmup + %s.",
			windowOf, rp.WindowRecords, strings.Join(src, ", "), rp.SourceCluster, strings.Join(dst, ", "), without, ku.WarmupSeconds, window)
	}
	if run.ConditionsSet(cd) {
		differ := ""
		if cd.Loop != nil && !*cd.Loop {
			differ = " Windows differ in length by multiple (steps.csv's window_seconds)."
		}
		add("Each keep-up step ran under source.conditions, timed from its window's start: %s. Catch-up and broker-loss replay without them.%s",
			strings.Join(run.ConditionParts(cd, ku.Seed), ", "), differ)
	}
	var connects int64
	for _, s := range ku.Steps {
		connects += s.ReaderConnections
	}
	add("The replay reader opened %d broker connections on cluster %s (%s; steps.csv has each step's count).", connects, rp.SourceCluster, clients)
	if rp.SameCluster {
		outbound := "reading them added outbound load equal to the replay rate"
		if shadow {
			outbound = "tailing them added outbound load equal to their arrival rate"
		}
		add("The source topics are on the target cluster, so %s (ADR-0004).", outbound)
	}
	return lines
}

// stepRow is one keep-up step. Acked is what the broker acknowledged; Sent only means Understudy's
// producer took it. Each spread is of every value in the step's window (steps.csv has p95 and p99.9).
type stepRow struct {
	Step, Multiple, Status                string // "2", "3x (refine)", "inconclusive"
	Acked, Sent, Scheduled, BytesPerSec   string
	Delay, Ack, E2E, Group                spread
	Idle, Produce, Load, Cores, Throttled string
	Lag, LagThrottled                     string
	Reasons                               []string
}

// stepRows is the ladder's steps in the order they ran.
func stepRows(r *run.Result) []stepRow {
	if r.KeepUp == nil {
		return nil
	}
	var rows []stepRow
	for _, s := range r.KeepUp.Steps {
		mult := fmt.Sprintf("%gx", s.Multiple)
		if s.Refine {
			mult += " (refine)"
		}
		lagCell, consumerThrottle := "n/a", "n/a"
		if c := s.Consumer; c != nil {
			lagCell, consumerThrottle = lagGrowthCell(c.LagGrowthPerMin, c.LagLast), v(c.ThrottledMs, "", 0.001, 1)
		}
		load, cores := hostCells(s.Host)
		rows = append(rows, stepRow{
			Step: strconv.Itoa(s.Index), Multiple: mult, Status: s.Verdict.Status,
			Acked: fmt.Sprint(s.Send.Acked), Sent: fmt.Sprint(s.Send.Sent), Scheduled: fmt.Sprint(s.Send.Scheduled),
			BytesPerSec: fmt.Sprintf("%.0f", s.Send.BytesPerSec),
			Delay:       dist(s.Send.Delay, 1), Ack: dist(s.Send.Ack, 1), E2E: dist(s.E2E.E2E, 2), Group: groupSpread(s.GroupE2E),
			Idle:    pct(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.RequestHandlerIdle }, true)),
			Produce: v(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.ProduceTotalTimeMs }, false), " ms", 1, 3),
			Load:    load, Cores: cores, Throttled: v(s.Send.ThrottledMs, "", 0.001, 1),
			Lag: lagCell, LagThrottled: consumerThrottle,
			Reasons: s.Verdict.Reasons,
		})
	}
	return rows
}

// groupE2EProse says what the steps' Group is, "" when the group was off.
func groupE2EProse(r *run.Result) string {
	if r.KeepUp == nil || !slices.ContainsFunc(r.KeepUp.Steps, func(s run.Step) bool { return s.GroupE2E.Members > 0 }) {
		return ""
	}
	oneMember := "the group fetches as the observer does, so the two should agree"
	// The group asks for franz-go's default, 1 MiB of a partition in a fetch. The observer's limit is the number that
	// run.json's text starts with (consume.PartitionLimit). An older build read 1 MiB and wrote none.
	limit, _, _ := strings.Cut(r.Observer["fetch.max.partition.bytes"], " ")
	if n, _ := strconv.ParseInt(limit, 10, 64); n > 1<<20 {
		oneMember = "the two can differ behind a burst of large records, because the group asks for at most 1,048,576 bytes of a partition in a fetch and the observer for at most " + run.Thousands(n)
	}
	return "Group E2E is Understudy's own consumer group's end-to-end latency, timed as the observer's is: each member takes a record's read time when its fetch is buffered, against the same send times, on the same clock, over the same window. With one member " + oneMember + "; with more, each member has its own fetch per broker. Missed counts records acked during the step that the group had not fetched by the step's end." + capSentence(r.Consumer, r.KeepUp.Steps) + " Reported, never judged."
}

// byteLimit is the ms after its send in which a record has to arrive, or its bytes count as late.
func byteLimit(r *run.Result) float64 {
	limit, p99 := run.FixedLimits().MaxLateMs, r.Config.Thresholds.P99Ms
	if p99 != nil {
		limit = max(limit, *p99)
	}
	return limit
}

// orNever is "than 100 ms or never", or "than 1.5 s or never".
func orNever(ms float64) string {
	within := fmt.Sprintf("%g ms", ms)
	if ms >= 1000 {
		within = fmt.Sprintf("%g s", ms/1000)
	}
	return "than " + within + " or never"
}

// sizesTable is how large each step's records were, how many came late, and how far behind a sender was.
// The bytes are shown as they are judged, without the largest of the records that a column counts. A step
// whose bytes run.json doesn't count has no row.
func sizesTable(r *run.Result) table {
	limit, p99 := byteLimit(r), r.Config.Thresholds.P99Ms
	both := p99 != nil && *p99 < limit // else the two would be the same, or run.json has no p99Ms
	later := func(ms float64) string { return "Later " + orNever(ms) + ", records / bytes" }
	t := table{Head: []string{"Step", "Multiple", "Size, typical / largest", "MB/s, mean / busiest second"}}
	if both {
		t.Head = append(t.Head, later(*p99))
	}
	t.Head = append(t.Head, later(limit), "Behind at the end")
	if r.KeepUp == nil {
		return t
	}
	for _, s := range r.KeepUp.Steps {
		v := s.Volume
		if v == nil {
			continue
		}
		size, rate, behind := "n/a", "n/a", "under 1 s"
		if s.Send.Sent > 0 {
			size = fileSize(int(v.Sizes.P50)) + " / " + fileSize(int(v.Sizes.Largest))
			rate = megabytes(s.Send.BytesPerSec) + " / " + megabytes(float64(v.BusiestSecond))
		}
		missing := func(made replay.Count) string {
			if v.Sent.Records == 0 { // or no second was settled when the step was judged
				return "n/a"
			}
			records, bytes := v.Missing(made)
			return fmt.Sprintf("%.2f%% / %.2f%%", 100*records, 100*bytes)
		}
		if s.Send.BehindMs > 0 { // run.json leaves out up to 1 s
			behind = fmt.Sprintf("%.1f s on %s", s.Send.BehindMs/1000, s.Send.BehindTopic)
		}
		row := append(stepCells(s), size, rate)
		if both {
			row = append(row, missing(v.WithinP99))
		}
		t.add(append(row, missing(v.InTime), behind)...)
	}
	return t
}

// megabytes is bytes a second in MB/s, with two digits below 10: "0.012", "1.3", "12".
func megabytes(perSecond float64) string {
	switch mb := perSecond / 1e6; {
	case mb == 0:
		return "0"
	case mb < 0.001:
		return "under 0.001"
	case mb < 9.95:
		return fmt.Sprintf("%#.2g", mb)
	default:
		return fmt.Sprintf("%.0f", mb)
	}
}

// sizesProse says what sizesTable's columns are, "" when it has no rows.
func sizesProse(r *run.Result) string {
	if len(sizesTable(r).Rows) == 0 {
		return ""
	}
	text := "Sizes are of key and value, of the records sent in the window. Later or never: those of them that weren't read back within that time of their send; the largest of these is left out of the bytes. Records that Understudy sent late have no column: where they kept a step from passing, its reasons name them. Behind at the end: how far behind its schedule a partition was when the window ended, because the cluster hadn't acknowledged what was sent before, there or on another topic. What was due there since is in no count."
	if slices.ContainsFunc(r.KeepUp.Steps, func(s run.Step) bool { return s.Send.OneSize }) {
		text += " With one record size it is shown and not judged."
	}
	return text
}

// conditionsTable is each step's events as it ran them, in config order: event i is config event i.
func conditionsTable(r *run.Result) table {
	t := table{Head: []string{"Step", "Multiple", "Event", "From", "To", "Records"}}
	if r.KeepUp == nil {
		return t
	}
	cd := r.Config.KeepUpConditions()
	for _, s := range r.KeepUp.Steps {
		for i, ev := range s.Events {
			what := ev.Kind // a config that doesn't list the event: its kind alone
			if cd != nil && i < len(cd.Events) {
				what = eventText(cd.Events[i])
			}
			t.add(append(stepCells(s), what,
				ev.Start.UTC().Format("15:04:05.000Z"), ev.End.UTC().Format("15:04:05.000Z"), fmt.Sprint(ev.Records))...)
		}
	}
	return t
}

// conditionsProse is what source.conditions does to a step, "" when it changes nothing.
func conditionsProse(r *run.Result) string {
	if r.KeepUp == nil || !run.ConditionsSet(r.Config.KeepUpConditions()) {
		return ""
	}
	if rp := r.Replay; rp != nil && rp.Mode == "shadow" {
		return "On a live tail every condition is a delay, timed from the start of each keep-up step's window: catch-up and broker-loss tail without them. A pause holds what arrives during it and sends it at its end; a burst holds what arrives during its compress and sends it within that compress's last into, so nothing after it moves. Jitter delays each record by up to jitterMs before either, and each partition still sends in log order. A held record is held once, whatever the multiple: its copies are made as it is sent. A hold that fills the tail's memory share pauses that partition's fetching, so the rest waits on the source and is caught up under source.quotaPercent."
	}
	// Its last sentence is C-F14's: R9's same draw holds for looped steps only.
	buffer := ""
	if limits := bufferLimits(r.Replay); limits != "" {
		buffer = " (" + limits + ")"
	}
	return "Conditions shape keep-up's steps only, timed from the start of each step's window: catch-up and broker-loss replay without them. A pause holds the records due during it and sends them at its end, in each partition's order; a burst sends compress of the step's traffic within into and brings the rest forward. Jitter delays each record by up to jitterMs before either, and since a partition never sends a record before the one ahead of it, jitter wider than a partition's gap between records clumps them. Send delay is measured against the shaped schedule. Time to ack and E2E start when a record is handed to Understudy's producer, so a pause's hold is in neither; a flush that fills the producer's buffer" + buffer + " shows as send delay and in the kept schedule, and what waits in the buffer is in time to ack and E2E too. Steps are judged as usual. A record gets the same jitter in every looped step; with loop: false, each window's draws continue from its warmup's passes, so a record's jitter can differ between steps."
}

// eventText is a config event as the conditions table names it: "pause 3s, then flush" or
// "burst 4s into 1s", its durations as Span parsed them.
func eventText(e config.Event) string {
	sp, _ := e.Span() // Load refused any that doesn't parse
	if e.Burst == nil {
		return fmt.Sprintf("pause %v, then flush", sp.Pause)
	}
	return fmt.Sprintf("burst %v into %v", sp.Compress, sp.Into)
}

// lagGrowthCell is "+120 (3400)": the lag's growth per minute and, in brackets, the lag
// at the end. Unknown growth reads "n/a (why)"; an unknown last lag with known growth
// reads "+120 (n/a (why))" so neither half is ever shown as 0. No thousands separators.
func lagGrowthCell(growth, last window.Value) string {
	if !growth.OK {
		return v(growth, "", 1, 0)
	}
	return fmt.Sprintf("%+.0f (%s)", growth.V, v(last, "", 1, 0))
}

// catchUpMarkdown is the catch-up section, after keep-up's: the verdict line, and unless the
// test didn't run, what was built and how the drain went.
func catchUpMarkdown(p func(string, ...any), r *run.Result) {
	cu := r.CatchUp
	if cu == nil {
		return
	}
	p("## Catch-up")
	p("")
	p("**%s**", cu.Verdict)
	p("")
	t := catchUpTable(r)
	if len(t.Rows) == 0 {
		return
	}
	mdTable(p, t, func(_ []string, col int) bool { return col == 1 })
	p("")
	for _, reason := range cu.Reasons {
		p("- %s", reason)
	}
	if len(cu.Reasons) > 0 {
		p("")
	}
	p(catchUpProse)
	p("")
}

// catchUpProse goes with catchUpTable.
const catchUpProse = "Understudy's consumer group drops what it reads, so the drain time is how fast the cluster hands a backlog to a consumer that does no work: a best case for a real application, which also processes what it reads."

// catchUpTable is what was built and how the drain went. It has no rows when the test didn't run.
func catchUpTable(r *run.Result) table {
	t := table{Head: []string{"Measure", "Value"}}
	cu := r.CatchUp
	if cu == nil || cu.Status == "not run" {
		return t
	}
	seconds := func(s float64) string { return run.Span(time.Duration(s * float64(time.Second))) }
	records := func(x window.Value) string {
		if !x.OK {
			return v(x, "", 1, 0)
		}
		return run.Thousands(int64(math.Round(x.V))) + " records"
	}
	// A catch-up that stopped early leaves what it never reached at zero, and zero isn't a
	// measure: those rows name the phase that didn't run. The rejoin's lag sample and the
	// measures over the drain phase exist once the group was called back (Rejoined); the
	// rejoin's time and the drain's end once it was back (Ready).
	na := func(why string) string { return "n/a (" + why + ")" }
	notSampled, notJoined := "", ""
	if cu.Rejoined.IsZero() {
		notSampled, notJoined = "the drain didn't start", "the drain didn't start"
	} else if cu.Ready.IsZero() {
		notJoined = "the rejoin didn't finish"
	}
	baselineLag := records(cu.BaselineLag)
	if !cu.BaselineLag.OK && cu.BaselineLag.Why == "" {
		baselineLag = na("the baseline didn't finish")
	}
	asked := fmt.Sprintf("%d min asked, built at %gx", cu.BacklogMinutes, cu.BuildMultiple)
	backlog := records(cu.BacklogRecords) + " (" + asked + ")"
	if cu.BacklogRecords.OK {
		backlog = fmt.Sprintf("%s (%s at the peak; %s)", records(cu.BacklogRecords), run.BacklogSpan(cu.BacklogRecords.V, cu.PeakRate), asked)
	}
	rejoin := fmt.Sprintf("%.1f s; %d rebalances after ready", cu.RejoinSeconds, cu.Rebalances)
	if notJoined != "" {
		rejoin = na(notJoined)
	}
	drain := v(cu.DrainSeconds, "", 1, 0)
	if cu.DrainSeconds.OK {
		drain = seconds(cu.DrainSeconds.V)
		// As the verdict line: never finer than the sampling can resolve.
		if cu.DrainSeconds.V <= cu.ResolutionSeconds {
			drain = "under " + seconds(cu.ResolutionSeconds)
		}
	} else if notJoined != "" {
		drain = na(notJoined)
	}
	readRate := fmt.Sprintf("%.0f records/s", cu.ReadPerSec)
	// Deletions show at the rejoin's sample (past it the members commit from the log start),
	// so without that sample a 0 isn't a measure; a drain tick that saw some still is.
	deleted := run.Thousands(cu.DeletedUnread) + " records"
	if !cu.BacklogRecords.OK && cu.DeletedUnread == 0 {
		deleted = v(cu.BacklogRecords, "", 1, 0)
	}
	host := hostCell(cu.Host)
	// The throttle is a share of the drain when it finished, else of the interval it was
	// measured over: the rejoin to the end.
	throttled := v(cu.ThrottledMs, "", 1, 0)
	if cu.ThrottledMs.OK {
		var over float64 // ms
		switch {
		case cu.DrainSeconds.OK:
			over = cu.DrainSeconds.V * 1000
		case !cu.Rejoined.IsZero() && !cu.Ended.IsZero():
			over = float64(cu.Ended.Sub(cu.Rejoined).Milliseconds())
		}
		throttled = "n/a (the drain interval is unknown)"
		if over > 0 {
			throttled = fmt.Sprintf("%.0f%% of the drain (busiest broker)", cu.ThrottledMs.V/over*100)
		}
	}
	if notSampled != "" {
		backlog = na(notSampled) + " (" + asked + ")"
		readRate, throttled, deleted, host = na(notSampled), na(notSampled), na(notSampled), na(notSampled)
	}
	t.add("Status", cu.Status)
	t.add("Backlog", backlog)
	t.add("Baseline lag", baselineLag)
	t.add("Rejoin", rejoin)
	t.add("Drain", fmt.Sprintf("%s (limit %s; resolution %s)", drain, seconds(cu.LimitSeconds), seconds(cu.ResolutionSeconds)))
	t.add("Read rate", readRate)
	t.add("Consumer throttled", throttled)
	t.add("Deleted unread", deleted)
	t.add("Host", host)
	return t
}

// brokerLossMarkdown is the broker-loss section, after catch-up's: the verdict line, and
// unless the test didn't run, the event's timeline from the clock start and what was measured.
func brokerLossMarkdown(p func(string, ...any), r *run.Result) {
	bl := r.BrokerLoss
	if bl == nil {
		return
	}
	p("## Broker loss")
	p("")
	p("**%s**", bl.Verdict)
	p("")
	measures := brokerLossTable(r)
	if len(measures.Rows) == 0 {
		return
	}
	mdTable(p, timelineTable(r), func(row []string, col int) bool { return col == 1 && strings.HasPrefix(row[1], "confirmed (") })
	p("")
	mdTable(p, measures, valueOf("Status", "E2E p99", "Sends in the event", "Host"))
	p("")
	for _, reason := range bl.Reasons {
		p("- %s", reason)
	}
	if len(bl.Reasons) > 0 {
		p("")
	}
	paragraph(p, brokerLossProse(r))
}

// brokerLossRan is the broker-loss test's result, nil when the test didn't run.
func brokerLossRan(r *run.Result) *run.BrokerLoss {
	if bl := r.BrokerLoss; bl != nil && bl.Status != "not run" {
		return bl
	}
	return nil
}

// timelineTable is the event in the order it happened; a row appears only when its time was set. t
// is from the clock start (LeftAt), so a confirmation before the leave is negative.
func timelineTable(r *run.Result) table {
	t := table{Head: []string{"t (s)", "Event", "Source"}}
	bl := brokerLossRan(r)
	if bl == nil {
		return t
	}
	id := "?"
	if bl.LeftBroker != nil {
		id = fmt.Sprint(*bl.LeftBroker)
	}
	row := func(at time.Time, event, source string) {
		if at.IsZero() {
			return
		}
		since := "n/a"
		if !bl.LeftAt.IsZero() {
			since = fmt.Sprintf("%+.1f", at.Sub(bl.LeftAt).Seconds())
		}
		t.add(since, event, source)
	}
	row(bl.ConfirmedAt, "confirmed ("+bl.ConfirmedBy+")", "operator")
	if bl.IsrDroppedAt != nil {
		row(*bl.IsrDroppedAt, "broker "+id+" out of every ISR it replicates", "metadata")
	}
	row(bl.DetectedAt, "broker "+id+" gone from the broker list", "metadata")
	row(bl.ReturnedAt, "broker "+id+" back in the broker list", "metadata")
	row(bl.IsrFullAt, "every replayAs partition has its full ISR", "metadata")
	row(bl.EndedAt, "measurement ended", "Understudy")
	return t
}

// brokerLossTable is what was measured over the event. It has no rows when the test didn't run.
func brokerLossTable(r *run.Result) table {
	t := table{Head: []string{"Row", "Value"}}
	bl := brokerLossRan(r)
	if bl == nil {
		return t
	}
	broker := "n/a (no broker left)"
	if bl.LeftBroker != nil {
		broker = fmt.Sprint(*bl.LeftBroker)
	}
	if bl.Broker != nil {
		broker += fmt.Sprintf(" (asked: %d)", *bl.Broker)
	} else {
		broker += " (asked: the first to leave)"
	}
	recovery := "n/a (not reached)"
	if bl.RecoverySeconds != nil {
		recovery = fmt.Sprintf("%.0f s", math.Ceil(*bl.RecoverySeconds))
	}
	recovery += fmt.Sprintf(" (threshold %g s; watched up to %g s)", bl.RecoveryThresholdSeconds, bl.LimitSeconds)
	out := "n/a (never returned)"
	if bl.OutSeconds != nil {
		out = fmt.Sprintf("%.1f s", *bl.OutSeconds)
	}
	sends := fmt.Sprintf("%d sent, %d acked, %d failed of %d scheduled", bl.Sends.Sent, bl.Sends.Acked, bl.Sends.Failed, bl.Sends.Scheduled)
	if bl.Sends.FirstError != "" {
		sends += "; first error " + bl.Sends.FirstError
	}
	urp := "n/a (no scrape)"
	if bl.UrpPeak != nil {
		urp = fmt.Sprintf("%.0f", *bl.UrpPeak)
	}
	others := "none"
	if len(bl.OtherBrokersLeft) > 0 {
		ids := make([]string, len(bl.OtherBrokersLeft))
		for i, b := range bl.OtherBrokersLeft {
			ids[i] = fmt.Sprint(b)
		}
		others = strings.Join(ids, ", ")
	}
	t.add("Status", bl.Status)
	t.add("Broker", broker)
	t.add("Recovery", recovery)
	t.add("Out of the broker list", out)
	t.add("E2E p99", fmt.Sprintf("baseline %s; peak %s; %d s over %g ms", v(bl.BaselineP99Ms, " ms", 1, 0), v(bl.PeakP99Ms, " ms", 1, 0), bl.SecondsOverP99, bl.P99ThresholdMs))
	t.add("No reads", fmt.Sprintf("longest run %d s", bl.LongestNoReadSeconds))
	t.add("Sends in the event", sends)
	t.add("Partitions short at the end", strconv.Itoa(bl.PartitionsShort))
	t.add("URP peak (scrape)", urp)
	t.add("Metadata polls", fmt.Sprintf("every %d ms; %d failed; longest gap %.1f s", bl.PollIntervalMs, bl.PollErrors, bl.LongestPollGapSeconds))
	t.add("Other brokers left", others)
	t.add("Host", hostCell(bl.Host))
	return t
}

// brokerLossProse is who restarted the broker and how the event was timed, "" when the test didn't run.
func brokerLossProse(r *run.Result) string {
	bl := brokerLossRan(r)
	if bl == nil {
		return ""
	}
	reads := "It reads cluster metadata"
	if every := pollEvery(bl.PollIntervalMs); every != "" {
		reads += " " + every
	}
	who := "Understudy restarted nothing: the operator did, and Understudy watched."
	leadership := " Leadership stays off the restarted broker until the cluster's preferred-leader election runs (leader.imbalance.check.interval.seconds, 300 s by default)."
	if bl.LeftBroker == nil {
		who, leadership = "Understudy restarts nothing; no broker left while it watched.", ""
	}
	return fmt.Sprintf("%s %s, uncached, and starts the clock at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Full ISR means every partition of the replayAs topics, not the cluster's other topics; the scraped under-replicated count is beside it. Failed sends count only non-retriable errors%s.%s", who, reads, retriesClause(r.Replay), leadership)
}

// observedGroupsMarkdown is the observed groups' lag, reported and never judged. It
// appears only when target.observeGroups names groups.
func observedGroupsMarkdown(p func(string, ...any), r *run.Result) {
	if len(r.Config.Target.ObserveGroups) == 0 {
		return
	}
	p("## Observed groups (reported, not judged)")
	p("")
	mdTable(p, joinStep(groupsTable(r)), func(row []string, col int) bool { return col == len(row)-3 }) // the group's name
	p("")
}

// groupsTable is the observed groups' lag, over each step and catch-up's drain or, without a ladder,
// over the run's own window.
func groupsTable(r *run.Result) table {
	signed := func(x window.Value) string {
		if !x.OK {
			return v(x, "", 1, 0)
		}
		return fmt.Sprintf("%+.0f", x.V)
	}
	t := table{Head: ladderHead(r, "Group", "Lag growth /min", "Lag at the end")}
	add := func(step []string, groups []run.ObservedGroup) {
		for _, g := range groups {
			t.add(slices.Concat(step, []string{g.Group, signed(g.LagGrowthPerMin), v(g.LagLast, "", 1, 0)})...)
		}
	}
	if r.KeepUp == nil {
		add(nil, r.ObservedGroups)
		return t
	}
	for _, s := range r.KeepUp.Steps {
		add(stepCells(s), s.ObservedGroups)
	}
	if cu := r.CatchUp; cu != nil && cu.Status != "not run" {
		add([]string{"", "catch-up drain"}, cu.ObservedGroups)
	}
	return t
}

// hostCells is a host's load and Understudy's cores. A half that wasn't measured reads
// "n/a (why)", like every other column, never 0 and never blank.
func hostCells(h window.HostWindow) (load, cores string) {
	return v(h.Load1, "", 1, 1), v(h.Cores, "", 1, 1)
}

// hostCell is hostCells as one, "load / cores".
func hostCell(h window.HostWindow) string {
	load, cores := hostCells(h)
	return load + " / " + cores
}

// spread is a distribution in ms, or Why there is none ("n/a (group off)"). Note follows either:
// "; 3 missed (cap reached)".
type spread struct{ P50, P90, P99, Max, Why, Note string }

// String is report.md's cell.
func (s spread) String() string {
	if s.Why != "" {
		return s.Why + s.Note
	}
	return s.P50 + " / " + s.P90 + " / " + s.P99 + " / " + s.Max + " ms" + s.Note
}

// dist is a step's distribution, with prec decimals.
func dist(l consume.Latency, prec int) spread {
	if !l.OK {
		return spread{Why: "n/a"}
	}
	ms := func(x float64) string { return fmt.Sprintf("%.*f", prec, x) }
	return spread{P50: ms(l.P50), P90: ms(l.P90), P99: ms(l.P99), Max: ms(l.Max)}
}

// headline is the section of headlineTable, when that has rows.
func headline(p func(string, ...any), r *run.Result) {
	t := headlineTable(r)
	if len(t.Rows) == 0 {
		return
	}
	for _, row := range t.Rows {
		if row[0] == "E2E clock" {
			status := r.E2E.Clock.Status
			row[1] = "**" + status + "**" + strings.TrimPrefix(row[1], status)
		}
	}
	p("## Headline")
	p("")
	mdTable(p, t, valueOf("E2E clock", "Cross-check: observer vs broker bytes"))
	p("")
}

// headlineTable is the one-window summary of a run without a keep-up ladder: observe mode's window,
// or broker-loss's baseline minute. It has no rows with a ladder, or when no window was measured.
func headlineTable(r *run.Result) table {
	t := table{Head: []string{"Measure", "Value"}}
	if r.KeepUp != nil || unmeasured(r) {
		return t
	}
	t.add("Observer throughput", fmt.Sprintf("%s records/s, %s", v(observerRate(r), "", 1, 1), v(r.Reconcile.ObserverBytesPerSec, " B/s", 1, 0)))
	if l := r.E2E.Window.E2E; l.OK {
		t.add(fmt.Sprintf("E2E latency (n=%d)", l.N), fmt.Sprintf("p50 %.2f · p90 %.2f · p95 %.2f · p99 %.2f · p99.9 %.2f · max %.2f ms (min %.2f)", l.P50, l.P90, l.P95, l.P99, l.P999, l.Max, l.Min))
	} else {
		t.add("E2E latency", "n/a: no CreateTime record was measured in the window")
	}
	gate := "may gate"
	if !r.E2E.Clock.Gateable {
		gate = "reported only, never gates"
	}
	t.add("E2E clock", fmt.Sprintf("%s (%s): %s", r.E2E.Clock.Status, gate, r.E2E.Clock.Detail))
	t.add("Broker bytes in, target topics", v(r.Reconcile.BrokerBytesPerSec, " B/s", 1, 0))
	t.add("Cross-check: observer vs broker bytes", r.Reconcile.Detail)
	rhw := worst(r, func(b window.Broker) window.Value { return b.RequestHandlerIdle }, true)
	rhb := ""
	if rhw.OK {
		rhb = rhBound(r)
	}
	t.add("Request handler idle (worst broker)", pct(rhw)+rhb)
	t.add("Network processor idle (worst broker)", pct(worst(r, func(b window.Broker) window.Value { return b.NetworkProcessorIdle }, true)))
	t.add("Produce / FetchConsumer TotalTimeMs (window mean, worst)", fmt.Sprintf("%s / %s",
		v(worst(r, func(b window.Broker) window.Value { return b.ProduceTotalTimeMs }, false), " ms", 1, 3),
		v(worst(r, func(b window.Broker) window.Value { return b.FetchConsumerTotalTimeMs }, false), " ms", 1, 1)))
	t.add("Node CPU busy / steal / iowait (worst node)", fmt.Sprintf("%s / %s / %s",
		pct(nodeWorst(r, func(n window.Node) window.Value { return n.CPUBusy })),
		pct(nodeWorst(r, func(n window.Node) window.Value { return n.CPUSteal })),
		pct(nodeWorst(r, func(n window.Node) window.Value { return n.CPUIOWait }))))
	t.add("RTT floor (min over brokers)", fmt.Sprintf("%.3f ms", r.E2E.MinRTTFloorMs))
	return t
}

// poolsProse names the request-handler pools, "" when none is known.
func poolsProse(r *run.Result) string {
	pools := poolNames(r)
	if pools == "" {
		return ""
	}
	return "Request-handler pool used: " + pools + "."
}

// poolNames is the request-handler pools the measured windows' idle values came from, "" when none
// is known. A broker with no idle value names none: its pool is only the last one looked for.
func poolNames(r *run.Result) string {
	seen := map[string]bool{}
	var out []string
	brokers, _ := measuredEndpoints(r)
	for _, b := range brokers {
		if n := b.Window.RequestHandlerPool; b.Window.RequestHandlerIdle.OK && n != "" && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return strings.Join(out, ", ")
}

// groupSpread is a step's group E2E in the keep-up table.
func groupSpread(g run.GroupE2E) spread {
	if g.Members == 0 {
		return spread{Why: "n/a (group off)"}
	}
	cell := dist(g.E2E, 2)
	if !g.E2E.OK {
		cell.Why = "n/a (read none of the window)"
	}
	if g.Missed > 0 {
		cell.Note += fmt.Sprintf("; %d missed", g.Missed)
	}
	if g.CapReached {
		cell.Note += " (cap reached)"
	}
	return cell
}
