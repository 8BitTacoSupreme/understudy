package report

import (
	"fmt"
	"strings"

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
	p("**Status:** %s · **Window:** %.0f s · **Isolation:** %s · **E2E clock:** %s", r.Status, windowSeconds(r), r.Preflight.Isolation.Tag, r.E2E.Clock.Status)
	if r.Reason != "" {
		p("")
		p("> %s", r.Reason)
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
	p("| Window | %s → %s (warmup %d min) |", r.WindowStart.Format("2006-01-02 15:04:05Z"), r.WindowEnd.Format("15:04:05Z"), warmup)
	p("| Tool | %s |", r.Tool.Version)
	p("")
	p("Reproduce: `understudy run -c %s --cluster %s`. Two runs ran the same test when their test hashes match.", r.ConfigPath, r.Cluster)
	p("")

	e := r.E2E.Window
	p("## Headline")
	p("")
	p("| Measure | Value |")
	p("|---|---|")
	p("| Observer throughput | %s records/s, %s |", v(observerRate(r), "", 1, 1), v(r.Reconcile.ObserverBytesPerSec, " B/s", 1, 0))
	if e.E2E.OK {
		l := e.E2E
		p("| E2E latency (n=%d) | p50 %.2f · p95 %.2f · p99 %.2f · p99.9 %.2f · max %.2f ms (min %.2f) |", l.N, l.P50, l.P95, l.P99, l.P999, l.Max, l.Min)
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

	p("## Preflight")
	p("")
	p("| Check | Status | Detail |")
	p("|---|---|---|")
	for _, c := range r.Preflight.Checks {
		p("| %s | %s | %s |", esc(c.Name), strings.ToUpper(c.Status), esc(c.Detail))
	}
	p("")

	p("## Brokers")
	p("")
	p("| Broker | Scrapes ok | Bytes in/s | Msgs in/s | RH idle | NP idle | Produce ms | FetchConsumer ms | URP max | ISR shrinks | Leader Δ | GC s/s | JVM |")
	p("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
	for _, br := range r.Brokers {
		w := br.Window
		p("| %s | %d/%d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |", w.ID, br.Coverage.OK, br.Coverage.Attempted,
			v(w.BytesInPerSec, "", 1, 0), v(w.MessagesInPerSec, "", 1, 1), pct(w.RequestHandlerIdle)+bound(w.RequestHandlerIdle, w.RequestHandlerIdleBound), pct(w.NetworkProcessorIdle),
			v(w.ProduceTotalTimeMs, "", 1, 3), v(w.FetchConsumerTotalTimeMs, "", 1, 1), v(w.UnderReplicatedMax, "", 1, 0),
			v(w.ISRShrinks, "", 1, 0), v(w.LeaderCountChange, "", 1, 0), v(w.GCSecondsPerSec, "", 1, 4), esc(strings.TrimSpace(w.JVM)))
	}
	p("")
	p("Request-handler pool used: %s.", poolNames(r))
	p("")

	p("## Nodes")
	p("")
	p("| Node | Scrapes ok | Machine | CPUs | Memory | CPU busy | Steal | iowait | Kernel | OS |")
	p("|---|---|---|---|---|---|---|---|---|---|")
	for _, n := range r.Nodes {
		w := n.Window
		p("| %s | %d/%d | %s | %d | %s | %s | %s | %s | %s | %s |", w.Nodename, n.Coverage.OK, n.Coverage.Attempted, w.Machine, w.CPUs,
			v(w.MemTotalBytes, " GiB", 1.0/(1<<30), 1), pct(w.CPUBusy), pct(w.CPUSteal), pct(w.CPUIOWait), w.Release, esc(w.OS))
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
	for _, br := range r.Brokers {
		for _, g := range br.Coverage.Gaps {
			gaps = append(gaps, fmt.Sprintf("- %s %s: %s", g.At.UTC().Format("15:04:05Z"), br.Endpoint, g.Err))
		}
	}
	for _, n := range r.Nodes {
		for _, g := range n.Coverage.Gaps {
			gaps = append(gaps, fmt.Sprintf("- %s %s: %s", g.At.UTC().Format("15:04:05Z"), n.Endpoint, g.Err))
		}
	}
	p("## Gaps")
	p("")
	if len(gaps) == 0 {
		p("None: every window scrape succeeded.")
	} else {
		p("Failed scrapes in the window. They are gaps, never zeros; window values span the successful scrapes.")
		p("")
		for _, g := range gaps {
			p("%s", g)
		}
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

func poolNames(r *run.Result) string {
	seen := map[string]bool{}
	var out []string
	for _, b := range r.Brokers {
		if n := b.Window.RequestHandlerPool; n != "" && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return "none"
	}
	return strings.Join(out, ", ")
}
