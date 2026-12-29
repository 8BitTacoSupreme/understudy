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

// Markdown renders report.md.
func Markdown(r *run.Result) string {
	var b strings.Builder
	p := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	short := func(h string) string {
		if len(h) > 12 {
			return h[:12]
		}
		return h
	}

	p("# Understudy run `%s`", r.RunID)
	p("")
	if o := r.RerunOf; o != nil {
		p("Rerun of `%s`.", o.RunID)
		p("")
	}
	// A run that measured no window, and the report describes none: its window is zero when it ended
	// before one, its ladder has no finished step, or, in observe mode, it stopped before two
	// scrapes of its window, which then ends where it starts.
	unmeasured := !r.WindowEnd.After(r.WindowStart) || r.KeepUp != nil && len(r.KeepUp.Steps) == 0
	length := fmt.Sprintf("%.0f s", windowSeconds(r))
	if unmeasured {
		length = "not measured"
	}
	status := fmt.Sprintf("**Status:** %s · **Window:** %s", r.Status, length)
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
	if c := r.Consumer; c != nil {
		p("")
		switch {
		case c.Members == 0:
			p("**Understudy's consumer group:** off (target.consumers.members: 0)")
		case c.Members == 1:
			p("**Understudy's consumer group:** %s, 1 member, commits every %d ms", c.Group, c.CommitIntervalMs)
		default:
			p("**Understudy's consumer group:** %s, %d members, commits every %d ms", c.Group, c.Members, c.CommitIntervalMs)
		}
	}
	p("")
	p("| | |")
	p("|---|---|")
	genSHA, warmup := "", 0
	if g := r.Config.Source.Generator; g != nil {
		genSHA = g.ConfigSHA256
	}
	if w := r.Config.Tests.KeepUp.WarmupMinutes; w != nil {
		warmup = *w
	}
	p("| Test | %s (`%s`, test hash `%s`) |", r.Config.Name, r.ConfigPath, short(r.TestHash))
	p("| Cluster | %s (cluster hash `%s`, tag `%s`) |", r.Cluster, short(r.ClusterHash), environmentTag(r))
	p("| Traffic | %s, generator config sha256 `%s` |", trafficKind(r), short(genSHA))
	win := fmt.Sprintf("%s → %s (warmup %d min)", r.WindowStart.Format("2006-01-02 15:04:05Z"), r.WindowEnd.Format("15:04:05Z"), warmup)
	if unmeasured {
		win = length
	}
	p("| Window | %s |", win)
	dirty := ""
	if dirtyBuild(r) {
		dirty = " · **built from uncommitted code: no commit reproduces this result**"
	}
	p("| Tool | %s%s |", r.Tool.Version, dirty)
	p("")
	// A plain run names the tests that were on: the same flags, so the same test.
	how, note := strings.Join(append([]string{"run"}, r.Config.Tests.Names()...), " "), "Two runs ran the same test when their test hashes match."
	if r.RerunOf != nil { // `run -c` can read another source cluster under the same test hash
		how = fmt.Sprintf("rerun <results folder of %s>", r.RerunOf.RunID)
		note = "The test and its window come from that run's run.json, the clusters from the config file."
	}
	command := fmt.Sprintf("understudy %s -c %s --cluster %s", how, r.ConfigPath, r.Cluster)
	p("Reproduce: `%s`. %s", command, note)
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
		if !unmeasured {
			headline(p, r)
		}
		brokerLossMarkdown(p, r)
	}
	observedGroupsMarkdown(p, r)

	p("## Preflight")
	p("")
	p("| Check | Status | Detail |")
	p("|---|---|---|")
	for _, c := range r.Preflight.Checks {
		p("| %s | %s | %s |", esc(c.Name), strings.ToUpper(c.Status), esc(c.Detail))
	}
	p("")

	brokers, nodes := []labelled[run.EndpointBroker]{{"", r.Brokers}}, []labelled[run.EndpointNode]{{"", r.Nodes}}
	if r.KeepUp != nil {
		brokers, nodes = nil, nil
		for _, s := range r.KeepUp.Steps {
			l := fmt.Sprintf("%d (%gx)", s.Index, s.Multiple)
			brokers = append(brokers, labelled[run.EndpointBroker]{l, s.Brokers})
			nodes = append(nodes, labelled[run.EndpointNode]{l, s.Nodes})
		}
	}
	stepCol, stepSep := "", ""
	if r.KeepUp != nil {
		stepCol, stepSep = "Step | ", "---|"
	}
	cell := func(l string) string {
		if r.KeepUp == nil {
			return ""
		}
		return l + " | "
	}
	p("## Brokers")
	p("")
	p("| %sBroker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |", stepCol)
	p("|%s---|---|---|---|---|---|---|---|---|---|---|---|---|", stepSep)
	for _, lb := range brokers {
		for _, br := range lb.items {
			w := br.Window
			p("| %s%s | %d/%d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |", cell(lb.label), w.ID, br.Coverage.OK, br.Coverage.Attempted,
				v(w.BytesInPerSec, "", 1, 0), v(w.MessagesInPerSec, "", 1, 1), pct(w.RequestHandlerIdle)+bound(w.RequestHandlerIdle, w.RequestHandlerIdleBound), pct(w.NetworkProcessorIdle),
				v(w.ProduceTotalTimeMs, "", 1, 3), v(w.FetchConsumerTotalTimeMs, "", 1, 1), v(w.UnderReplicatedMax, "", 1, 0),
				v(w.ISRShrinks, "", 1, 0), v(w.LeaderCountChange, "", 1, 0), v(w.GCSecondsPerSec, "", 1, 4), esc(strings.TrimSpace(w.JVM)))
		}
	}
	p("")
	if pools := poolNames(r); pools != "" {
		p("Request-handler pool used: %s.", pools)
		p("")
	}

	p("## Nodes")
	p("")
	p("| %sNode | Scrapes ok | Machine | CPUs | Memory | CPU busy | Steal | iowait | Kernel | OS |", stepCol)
	p("|%s---|---|---|---|---|---|---|---|---|---|", stepSep)
	for _, ln := range nodes {
		for _, n := range ln.items {
			w := n.Window
			p("| %s%s | %d/%d | %s | %d | %s | %s | %s | %s | %s | %s |", cell(ln.label), w.Nodename, n.Coverage.OK, n.Coverage.Attempted, w.Machine, w.CPUs,
				v(w.MemTotalBytes, " GiB", 1.0/(1<<30), 1), pct(w.CPUBusy), pct(w.CPUSteal), pct(w.CPUIOWait), w.Release, esc(w.OS))
		}
	}
	p("")

	p("## Hardware")
	p("")
	p("| Entity | Key | Value | Source |")
	p("|---|---|---|---|")
	for _, row := range hardware(r)[1:] {
		p("| %s | %s | %s | %s |", esc(row[0]), esc(row[1]), esc(row[2]), esc(row[3]))
	}
	p("")

	p("## Tunings")
	p("")
	p("Values set away from their defaults, with where each came from. The full list, defaults included, is in `tunings.csv`.")
	p("")
	p("| Scope | Resource | Key | Value | Source |")
	p("|---|---|---|---|---|")
	for _, row := range tunings(r)[1:] {
		if row[5] == "true" { // is_default
			continue
		}
		p("| %s | %s | %s | %s | %s |", esc(row[0]), esc(row[1]), esc(row[2]), esc(row[3]), esc(row[4]))
	}
	p("")

	var gaps []string
	stepOf := func(l string) string {
		if l == "" {
			return ""
		}
		return "step " + strings.Fields(l)[0] + " "
	}
	for _, lb := range brokers {
		for _, br := range lb.items {
			for _, g := range br.Coverage.Gaps {
				gaps = append(gaps, fmt.Sprintf("- %s %s%s: %s", g.At.UTC().Format("15:04:05Z"), stepOf(lb.label), br.Endpoint, g.Err))
			}
		}
	}
	for _, ln := range nodes {
		for _, n := range ln.items {
			for _, g := range n.Coverage.Gaps {
				gaps = append(gaps, fmt.Sprintf("- %s %s%s: %s", g.At.UTC().Format("15:04:05Z"), stepOf(ln.label), n.Endpoint, g.Err))
			}
		}
	}
	p("## Gaps")
	p("")
	switch {
	case len(gaps) > 0:
		p("Failed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.")
		p("")
		for _, g := range gaps {
			p("%s", g)
		}
	case unmeasured:
		p("No window was measured.")
	default:
		p("None: every window scrape succeeded.")
	}
	p("")
	p("## Notes")
	p("")
	for _, n := range r.Notes {
		p("- %s", n)
	}
	p("")
	p("Files: %s.", strings.Join(Files, ", "))
	return b.String()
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

// labelled is a list of per-endpoint windows with the step they belong to ("" without a keep-up
// ladder: in observe mode, and in a mirror run without one).
type labelled[T any] struct {
	label string
	items []T
}

// keepUpMarkdown is the keep-up section: the verdict, what was replayed, and one row per step.
func keepUpMarkdown(p func(string, ...any), r *run.Result) {
	// Shadow has no window, and loop means nothing on a live tail (D8).
	cd := r.Config.KeepUpConditions()
	ku, rp := r.KeepUp, r.Replay
	shadow := rp != nil && rp.Mode == "shadow"
	p("## Keep-up")
	p("")
	p("**%s**", ku.Verdict)
	p("")
	if rp != nil {
		var src, dst []string
		for _, rt := range rp.Routes {
			src, dst = append(src, rt.Source), append(dst, rt.Target)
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
			p("Tailed %s (cluster %s) into %s, in steps of %.0f s warmup + %.0f s window; the source topics received %.0f records/s when preflight sampled them.",
				strings.Join(src, ", "), rp.SourceCluster, strings.Join(dst, ", "), ku.WarmupSeconds, ku.StepSeconds, *rp.ArrivalPerSec)
		} else {
			p("Replayed %d records from %s (cluster %s) into %s, in steps of %.0f s warmup + %s.",
				rp.WindowRecords, strings.Join(src, ", "), rp.SourceCluster, strings.Join(dst, ", "), ku.WarmupSeconds, window)
		}
		if run.ConditionsSet(cd) {
			differ := ""
			if cd.Loop != nil && !*cd.Loop {
				differ = " Windows differ in length by multiple (steps.csv's window_seconds)."
			}
			p("Each keep-up step ran under source.conditions, timed from its window's start: %s. Catch-up and broker-loss replay without them.%s",
				strings.Join(run.ConditionParts(cd, ku.Seed), ", "), differ)
		}
		var connects int64
		for _, s := range ku.Steps {
			connects += s.ReaderConnections
		}
		p("The replay reader opened %d broker connections on cluster %s (%s; steps.csv has each step's count).", connects, rp.SourceCluster, clients)
		if rp.SameCluster {
			p("")
			outbound := "reading them added outbound load equal to the replay rate"
			if shadow {
				outbound = "tailing them added outbound load equal to their arrival rate"
			}
			p("The source topics are on the target cluster, so %s (ADR-0004).", outbound)
		}
		p("")
	}
	// Landed is what the broker acknowledged; sent only means Understudy's producer took it.
	// Each distribution is of every value in the step's window (steps.csv has p95 and p99.9).
	p("| Step | Multiple | Result | Landed / sent / scheduled | Sent B/s | Send delay p50 / p90 / p99 / max | Time to ack p50 / p90 / p99 / max | E2E p50 / p90 / p99 / max | Group E2E p50 / p90 / p99 / max | RH idle (worst) | Produce ms (worst) | Host load / Understudy cores | Throttled s | Lag growth /min (end) | Consumer throttled s | Reasons |")
	p("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
	for _, s := range ku.Steps {
		status := s.Verdict.Status
		if status != "pass" {
			status = "**" + status + "**"
		}
		mult := fmt.Sprintf("%gx", s.Multiple)
		if s.Refine {
			mult += " (refine)"
		}
		lagCell, consumerThrottle := "n/a", "n/a"
		if c := s.Consumer; c != nil {
			lagCell, consumerThrottle = lagGrowthCell(c.LagGrowthPerMin, c.LagLast), v(c.ThrottledMs, "", 0.001, 1)
		}
		p("| %d | %s | %s | %d / %d / %d | %.0f | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |", s.Index, mult, status,
			s.Send.Acked, s.Send.Sent, s.Send.Scheduled,
			s.Send.BytesPerSec, dist(s.Send.Delay, 1), dist(s.Send.Ack, 1), dist(s.E2E.E2E, 2), groupE2ECell(s.GroupE2E),
			pct(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.RequestHandlerIdle }, true)),
			v(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.ProduceTotalTimeMs }, false), " ms", 1, 3),
			hostCell(s.Host), v(s.Send.ThrottledMs, "", 0.001, 1), lagCell, consumerThrottle,
			esc(strings.Join(s.Verdict.Reasons, "; ")))
	}
	p("")
	for _, s := range ku.Steps {
		if s.GroupE2E.Members > 0 {
			p("Group E2E is Understudy's own consumer group's end-to-end latency, timed as the observer's is: each member takes a record's read time when its fetch is buffered, against the same send times, on the same clock, over the same window. With one member the group fetches as the observer does, so the two should agree; with more, each member has its own fetch per broker. Missed counts records acked during the step that the group had not fetched by the step's end.%s Reported, never judged.", capSentence(r.Consumer, ku.Steps))
			p("")
			break
		}
	}
	// Each step's events as it ran them, in config order: event i is config event i.
	if slices.ContainsFunc(ku.Steps, func(s run.Step) bool { return len(s.Events) > 0 }) {
		p("**Conditions per step**")
		p("")
		p("| Step | Multiple | Event | From | To | Records |")
		p("|---|---|---|---|---|---|")
		for _, s := range ku.Steps {
			for i, ev := range s.Events {
				what := ev.Kind // a config that doesn't list the event: its kind alone
				if cd != nil && i < len(cd.Events) {
					what = eventText(cd.Events[i])
				}
				p("| %d | %gx | %s | %s | %s | %d |", s.Index, s.Multiple, what,
					ev.Start.UTC().Format("15:04:05.000Z"), ev.End.UTC().Format("15:04:05.000Z"), ev.Records)
			}
		}
		p("")
	}
	if run.ConditionsSet(cd) {
		// Its last sentence is C-F14's: R9's same draw holds for looped steps only.
		buffer := ""
		if limits := bufferLimits(r.Replay); limits != "" {
			buffer = " (" + limits + ")"
		}
		note := "Conditions shape keep-up's steps only, timed from the start of each step's window: catch-up and broker-loss replay without them. A pause holds the records due during it and sends them at its end, in each partition's order; a burst sends compress of the step's traffic within into and brings the rest forward. Jitter delays each record by up to jitterMs before either, and since a partition never sends a record before the one ahead of it, jitter wider than a partition's gap between records clumps them. Send delay is measured against the shaped schedule. Time to ack and E2E start when a record is handed to Understudy's producer, so a pause's hold is in neither; a flush that fills the producer's buffer" + buffer + " shows as send delay and in the kept schedule, and what waits in the buffer is in time to ack and E2E too. Steps are judged as usual. A record gets the same jitter in every looped step; with loop: false, each window's draws continue from its warmup's passes, so a record's jitter can differ between steps."
		if shadow {
			note = "On a live tail every condition is a delay, timed from the start of each keep-up step's window: catch-up and broker-loss tail without them. A pause holds what arrives during it and sends it at its end; a burst holds what arrives during its compress and sends it within that compress's last into, so nothing after it moves. Jitter delays each record by up to jitterMs before either, and each partition still sends in log order. A held record is held once, whatever the multiple: its copies are made as it is sent. A hold that fills the tail's memory share pauses that partition's fetching, so the rest waits on the source and is caught up under source.quotaPercent."
		}
		p("%s", note)
		p("")
	}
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
	if cu.Status == "not run" {
		return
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
	p("| Measure | Value |")
	p("|---|---|")
	p("| Status | %s |", esc(cu.Status))
	p("| Backlog | %s |", esc(backlog))
	p("| Baseline lag | %s |", esc(baselineLag))
	p("| Rejoin | %s |", esc(rejoin))
	p("| Drain | %s (limit %s; resolution %s) |", esc(drain), seconds(cu.LimitSeconds), seconds(cu.ResolutionSeconds))
	p("| Read rate | %s |", esc(readRate))
	p("| Consumer throttled | %s |", esc(throttled))
	p("| Deleted unread | %s |", esc(deleted))
	p("| Host | %s |", esc(host))
	p("")
	for _, reason := range cu.Reasons {
		p("- %s", reason)
	}
	if len(cu.Reasons) > 0 {
		p("")
	}
	p("Understudy's consumer group drops what it reads, so the drain time is how fast the cluster hands a backlog to a consumer that does no work: a best case for a real application, which also processes what it reads.")
	p("")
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
	if bl.Status == "not run" {
		return
	}

	// The timeline reads in event order; a row appears only when its time was set. t is from
	// the clock start (LeftAt), so a confirmation before the leave is negative.
	id := "?"
	if bl.LeftBroker != nil {
		id = fmt.Sprint(*bl.LeftBroker)
	}
	p("| t (s) | Event | Source |")
	p("|---|---|---|")
	row := func(at time.Time, event, source string) {
		if at.IsZero() {
			return
		}
		t := "n/a"
		if !bl.LeftAt.IsZero() {
			t = fmt.Sprintf("%+.1f", at.Sub(bl.LeftAt).Seconds())
		}
		p("| %s | %s | %s |", t, event, source)
	}
	row(bl.ConfirmedAt, "confirmed ("+esc(bl.ConfirmedBy)+")", "operator")
	if bl.IsrDroppedAt != nil {
		row(*bl.IsrDroppedAt, "broker "+id+" out of every ISR it replicates", "metadata")
	}
	row(bl.DetectedAt, "broker "+id+" gone from the broker list", "metadata")
	row(bl.ReturnedAt, "broker "+id+" back in the broker list", "metadata")
	row(bl.IsrFullAt, "every replayAs partition has its full ISR", "metadata")
	row(bl.EndedAt, "measurement ended", "Understudy")
	p("")

	broker := "n/a (no broker left)"
	if bl.LeftBroker != nil {
		broker = id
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
	p("| Row | Value |")
	p("|---|---|")
	p("| Status | %s |", esc(bl.Status))
	p("| Broker | %s |", broker)
	p("| Recovery | %s |", recovery)
	p("| Out of the broker list | %s |", out)
	p("| E2E p99 | baseline %s; peak %s; %d s over %g ms |", esc(v(bl.BaselineP99Ms, " ms", 1, 0)), esc(v(bl.PeakP99Ms, " ms", 1, 0)), bl.SecondsOverP99, bl.P99ThresholdMs)
	p("| No reads | longest run %d s |", bl.LongestNoReadSeconds)
	p("| Sends in the event | %s |", esc(sends))
	p("| Partitions short at the end | %d |", bl.PartitionsShort)
	p("| URP peak (scrape) | %s |", urp)
	p("| Metadata polls | every %d ms; %d failed; longest gap %.1f s |", bl.PollIntervalMs, bl.PollErrors, bl.LongestPollGapSeconds)
	p("| Other brokers left | %s |", others)
	p("| Host | %s |", esc(hostCell(bl.Host)))
	p("")
	for _, reason := range bl.Reasons {
		p("- %s", reason)
	}
	if len(bl.Reasons) > 0 {
		p("")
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
	p("%s %s, uncached, and starts the clock at the first sign of the leave: the broker dropping out of every ISR it replicates, or out of the broker list. Full ISR means every partition of the replayAs topics, not the cluster's other topics; the scraped under-replicated count is beside it. Failed sends count only non-retriable errors%s.%s", who, reads, retriesClause(r.Replay), leadership)
	p("")
}

// observedGroupsMarkdown is the observed groups' lag, reported and never judged. It
// appears only when target.observeGroups names groups.
func observedGroupsMarkdown(p func(string, ...any), r *run.Result) {
	if len(r.Config.Target.ObserveGroups) == 0 {
		return
	}
	signed := func(x window.Value) string {
		if !x.OK {
			return v(x, "", 1, 0)
		}
		return fmt.Sprintf("%+.0f", x.V)
	}
	p("## Observed groups (reported, not judged)")
	p("")
	if r.KeepUp != nil {
		p("| Step | Group | Lag growth /min | Lag at the end |")
		p("|---|---|---|---|")
		for _, s := range r.KeepUp.Steps {
			for _, g := range s.ObservedGroups {
				p("| %d (%gx) | %s | %s | %s |", s.Index, s.Multiple, esc(g.Group), signed(g.LagGrowthPerMin), v(g.LagLast, "", 1, 0))
			}
		}
		if cu := r.CatchUp; cu != nil && cu.Status != "not run" {
			for _, g := range cu.ObservedGroups {
				p("| catch-up drain | %s | %s | %s |", esc(g.Group), signed(g.LagGrowthPerMin), v(g.LagLast, "", 1, 0))
			}
		}
	} else {
		p("| Group | Lag growth /min | Lag at the end |")
		p("|---|---|---|")
		for _, g := range r.ObservedGroups {
			p("| %s | %s | %s |", esc(g.Group), signed(g.LagGrowthPerMin), v(g.LagLast, "", 1, 0))
		}
	}
	p("")
}

// hostCell is a step's "load / cores". A half that wasn't measured reads "n/a (why)", like
// every other column, never 0 and never blank.
func hostCell(h window.HostWindow) string {
	return v(h.Load1, "", 1, 1) + " / " + v(h.Cores, "", 1, 1)
}

// dist is a step's distribution in the keep-up table, with prec decimals.
func dist(l consume.Latency, prec int) string {
	if !l.OK {
		return "n/a"
	}
	return fmt.Sprintf("%.*f / %.*f / %.*f / %.*f ms", prec, l.P50, prec, l.P90, prec, l.P99, prec, l.Max)
}

// headline is the one-window summary of a run without a keep-up ladder: observe mode's window, or
// broker-loss's baseline minute.
func headline(p func(string, ...any), r *run.Result) {
	e := r.E2E.Window
	p("## Headline")
	p("")
	p("| Measure | Value |")
	p("|---|---|")
	p("| Observer throughput | %s records/s, %s |", v(observerRate(r), "", 1, 1), v(r.Reconcile.ObserverBytesPerSec, " B/s", 1, 0))
	if e.E2E.OK {
		l := e.E2E
		p("| E2E latency (n=%d) | p50 %.2f · p90 %.2f · p95 %.2f · p99 %.2f · p99.9 %.2f · max %.2f ms (min %.2f) |", l.N, l.P50, l.P90, l.P95, l.P99, l.P999, l.Max, l.Min)
	} else {
		p("| E2E latency | n/a: no CreateTime record was measured in the window |")
	}
	gate := "may gate"
	if !r.E2E.Clock.Gateable {
		gate = "reported only, never gates"
	}
	p("| E2E clock | **%s** (%s): %s |", r.E2E.Clock.Status, gate, esc(r.E2E.Clock.Detail))
	p("| Broker bytes in, target topics | %s |", v(r.Reconcile.BrokerBytesPerSec, " B/s", 1, 0))
	p("| Cross-check: observer vs broker bytes | %s |", esc(r.Reconcile.Detail))
	rhw := worst(r, func(b window.Broker) window.Value { return b.RequestHandlerIdle }, true)
	rhb := ""
	if rhw.OK {
		rhb = rhBound(r)
	}
	p("| Request handler idle (worst broker) | %s%s |", pct(rhw), rhb)
	p("| Network processor idle (worst broker) | %s |", pct(worst(r, func(b window.Broker) window.Value { return b.NetworkProcessorIdle }, true)))
	p("| Produce / FetchConsumer TotalTimeMs (window mean, worst) | %s / %s |",
		v(worst(r, func(b window.Broker) window.Value { return b.ProduceTotalTimeMs }, false), " ms", 1, 3),
		v(worst(r, func(b window.Broker) window.Value { return b.FetchConsumerTotalTimeMs }, false), " ms", 1, 1))
	p("| Node CPU busy / steal / iowait (worst node) | %s / %s / %s |",
		pct(nodeWorst(r, func(n window.Node) window.Value { return n.CPUBusy })),
		pct(nodeWorst(r, func(n window.Node) window.Value { return n.CPUSteal })),
		pct(nodeWorst(r, func(n window.Node) window.Value { return n.CPUIOWait })))
	p("| RTT floor (min over brokers) | %.3f ms |", r.E2E.MinRTTFloorMs)
	p("")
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

// groupE2ECell is a step's group E2E cell in the keep-up table.
func groupE2ECell(g run.GroupE2E) string {
	if g.Members == 0 {
		return "n/a (group off)"
	}
	cell := dist(g.E2E, 2)
	if !g.E2E.OK {
		cell = "n/a (read none of the window)"
	}
	if g.Missed > 0 {
		cell += fmt.Sprintf("; %d missed", g.Missed)
	}
	if g.CapReached {
		cell += " (cap reached)"
	}
	return cell
}
