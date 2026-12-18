package run

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// CatchUp is the catch-up test: Understudy's own group stops, a backlog builds at keep-up's
// highest passing multiple, and the group rejoins and times its committed lag back to a baseline.
type CatchUp struct {
	Status  string   `json:"status"` // pass | fail | inconclusive | not run
	Verdict string   `json:"verdict"`
	Reasons []string `json:"reasons,omitempty"`

	BacklogMinutes       int     `json:"backlog_minutes"`
	BuildMultiple        float64 `json:"build_multiple"`
	PeakRate             float64 `json:"peak_records_per_sec"`
	BacklogTargetRecords int64   `json:"backlog_target_records"`

	BacklogRecords window.Value `json:"backlog_records"` // committed lag at the rejoin
	BaselineLag    window.Value `json:"baseline_lag"`

	BaselineStarted time.Time `json:"baseline_started,omitzero"`
	Stopped         time.Time `json:"stopped,omitzero"`
	Rejoined        time.Time `json:"rejoined,omitzero"` // the rejoin call: the drain clock's start
	Ready           time.Time `json:"ready,omitzero"`
	Ended           time.Time `json:"ended,omitzero"`

	RejoinSeconds     float64      `json:"rejoin_seconds"`
	DrainSeconds      window.Value `json:"drain_seconds"` // OK only when drained
	LimitSeconds      float64      `json:"limit_seconds"`
	ResolutionSeconds float64      `json:"resolution_seconds"`

	LagLeft        window.Value      `json:"lag_left"`
	LagSlopePerMin window.Value      `json:"lag_slope_per_min"`
	LagFalling     bool              `json:"lag_falling"`
	ReadPerSec     float64           `json:"read_per_sec"`
	ThrottledMs    window.Value      `json:"throttled_ms"` // busiest broker
	Rebalances     int               `json:"rebalances"`   // after ready
	DeletedUnread  int64             `json:"deleted_unread"`
	Host           window.HostWindow `json:"host"`
	ObservedGroups []ObservedGroup   `json:"observed_groups,omitempty"`
}

const (
	drainTrendWindow = 5 * time.Minute
	buildShortShare  = 0.9
	// failMultiple is the multiple at or above which an unfinished drain is a fail: the
	// consumer read at that multiple in keep-up, and a backlog of B minutes drains in
	// B/(M-1) minutes, within the 3×B limit from 4/3.
	failMultiple = 4.0 / 3
)

// topicRetention is a replayAs topic's retention.bytes. Bytes -1 is unlimited.
type topicRetention struct {
	Topic      string
	Bytes      int64
	Known      bool
	Partitions int
}

// topicRetentions reads retention.bytes for each of names from the topic tunings. Known is
// false when the topic has no such tuning or it doesn't parse.
func topicRetentions(tunings []kadmin.Tuning, topics []kadmin.Topic, names []string) []topicRetention {
	out := make([]topicRetention, 0, len(names))
	for _, n := range names {
		r := topicRetention{Topic: n}
		for _, t := range tunings {
			if t.Scope == "topic" && t.Resource == n && t.Key == "retention.bytes" {
				if b, err := strconv.ParseInt(strings.TrimSpace(t.Value), 10, 64); err == nil {
					r.Bytes, r.Known = b, true
				}
			}
		}
		for _, t := range topics {
			if t.Name == n {
				r.Partitions = len(t.Partitions)
			}
		}
		out = append(out, r)
	}
	return out
}

// catchUpGate is "" when catch-up runs, else why it doesn't.
func catchUpGate(capacityLow, backlogBytes float64, rs []topicRetention) string {
	if capacityLow < 1 {
		return "no keep-up step at 1× or above passed"
	}
	if len(rs) == 0 {
		return ""
	}
	var total float64
	for _, r := range rs {
		if !r.Known || r.Bytes < 0 {
			return ""
		}
		total += float64(r.Bytes) * float64(r.Partitions)
	}
	if total < backlogBytes {
		return fmt.Sprintf("the backlog's %.1f MB won't fit in the replayAs topics' retention.bytes (%.1f MB in all), so retention would delete it unread",
			backlogBytes/1e6, total/1e6)
	}
	return ""
}

// baselineLag is the highest present lag in points, and at least one commit interval's
// allowance: lag a healthy group shows between commits.
func baselineLag(points []lagPoint, commit time.Duration) window.Value {
	var highest float64
	found := false
	lastWhy := ""
	for _, p := range points {
		if !p.Lag.OK {
			lastWhy = p.Lag.Why
			continue
		}
		if !found || p.Lag.V > highest {
			highest = p.Lag.V
		}
		found = true
	}
	if !found {
		why := "no lag sample in the baseline minute"
		if lastWhy != "" {
			why += "; last: " + lastWhy
		}
		return window.Value{Why: why}
	}
	_, _, allowance := lagWindow(points, commit)
	return window.Value{V: math.Max(highest, allowance), OK: true}
}

// drainEnd is the first point whose lag is readable and at or below baseline.
func drainEnd(points []lagPoint, baseline float64) (lagPoint, bool) {
	for _, p := range points {
		if p.Lag.OK && p.Lag.V <= baseline {
			return p, true
		}
	}
	return lagPoint{}, false
}

// drainTrend is the lag's growth per minute over the drain's last 5 minutes.
func drainTrend(points []lagPoint) window.Value {
	if len(points) == 0 {
		return window.Value{Why: "no samples in the window"}
	}
	cut := points[len(points)-1].At.Add(-drainTrendWindow)
	var tail []lagPoint
	for _, p := range points {
		if !p.At.Before(cut) {
			tail = append(tail, p)
		}
	}
	growth, _, _ := lagWindow(tail, 0)
	return growth
}

// buildShortReason is "" when the backlog reached 90% of its target, else why it fell short.
func buildShortReason(backlog, target, rate float64, b int, sent, scheduled int64) string {
	if backlog >= buildShortShare*target {
		return ""
	}
	return fmt.Sprintf("the build fell short: %s of backlog against %d min asked (it sent %s of %s scheduled records)",
		BacklogSpan(backlog, rate), b, Thousands(sent), Thousands(scheduled))
}

// catchUpRetention checks that retention outlasts catch-up's backlog by 4 x backlogMinutes on
// every replayAs topic. known is whether the topic configs could be read at all; a topic with no
// readable retention.ms counts as unknown, which is a warn, never a pass.
func catchUpRetention(tunings []kadmin.Tuning, topics []string, backlogMinutes int, known bool) (status, detail string) {
	const unknown = "topic configs are unknown, so retention can't be checked against catch-up's backlog; the run says so if retention deletes it unread"
	if !known {
		return "warn", unknown
	}
	limit := 4 * time.Duration(backlogMinutes) * time.Minute
	var short []string
	for _, t := range topics {
		var ms int64
		haveRetention := false
		for _, tu := range tunings {
			if tu.Scope == "topic" && tu.Resource == t && tu.Key == "retention.ms" {
				v, err := strconv.ParseInt(tu.Value, 10, 64)
				if err != nil {
					return "warn", unknown
				}
				ms, haveRetention = v, true
				break
			}
		}
		if !haveRetention {
			return "warn", unknown
		}
		if ms != -1 && time.Duration(ms)*time.Millisecond < limit {
			short = append(short, fmt.Sprintf("%s keeps records %s (retention.ms), under 4 × tests.catchUp.backlogMinutes (%s): retention may delete the backlog before it is read; the run says so if it does",
				t, Span(time.Duration(ms)*time.Millisecond), Span(limit)))
		}
	}
	if len(short) > 0 {
		return "warn", strings.Join(short, "; ")
	}
	return "pass", fmt.Sprintf("retention.ms covers 4 × tests.catchUp.backlogMinutes (%s) on every replayAs topic", Span(limit))
}

// Span is d to the second: "3 h", "1 h 5 min", "6 min 10 s", "10 s".
func Span(d time.Duration) string {
	s := int64(d.Round(time.Second) / time.Second)
	switch {
	case s >= 3600:
		if m := s % 3600 / 60; m != 0 {
			return fmt.Sprintf("%d h %d min", s/3600, m)
		}
		return fmt.Sprintf("%d h", s/3600)
	case s >= 60:
		if sec := s % 60; sec != 0 {
			return fmt.Sprintf("%d min %d s", s/60, sec)
		}
		return fmt.Sprintf("%d min", s/60)
	}
	return fmt.Sprintf("%d s", s)
}

// BacklogSpan is how much traffic records are at rate per second: "1 hour", "2 hours",
// "45 min", "30 s".
func BacklogSpan(records, rate float64) string {
	secs := records / rate
	if secs < 60 {
		return fmt.Sprintf("%.0f s", secs)
	}
	m := int64(math.Round(secs / 60))
	if m%60 == 0 {
		if m == 60 {
			return "1 hour"
		}
		return fmt.Sprintf("%d hours", m/60)
	}
	return fmt.Sprintf("%d min", m)
}

// Thousands is n with commas: 1,234,567.
func Thousands(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

// catchUpFacts is what judgeCatchUp reads.
type catchUpFacts struct {
	Multiple                 float64 // M
	Rate                     float64 // R
	Baseline, Backlog        window.Value
	Drained                  bool
	Drain, Limit, Resolution time.Duration // Drain: rejoin call to the drainEnd point
	Last, Trend              window.Value  // the last drain sample (unknown when all were), drainTrend
	DeletedUnread            int64         // the most at the rejoin or any drain tick
	ThrottledMs              float64       // busiest broker over the drain
	Err                      string        // a stop, build, rejoin or drain-replay error
	Signal                   bool
}

// judgeCatchUp is the catch-up verdict; the first matching row wins.
func judgeCatchUp(f catchUpFacts) (status, verdict string) {
	const inconclusive = "inconclusive"
	switch {
	case f.Signal:
		return inconclusive, "⚠️ Catch-up: stopped by signal before the drain finished."
	case f.Err != "":
		return inconclusive, fmt.Sprintf("⚠️ Catch-up: %s.", f.Err)
	case !f.Baseline.OK:
		return inconclusive, fmt.Sprintf("⚠️ Catch-up: lag couldn't be read: no baseline (%s).", f.Baseline.Why)
	case !f.Backlog.OK:
		return inconclusive, fmt.Sprintf("⚠️ Catch-up: lag couldn't be read at the rejoin (%s).", f.Backlog.Why)
	case f.DeletedUnread > 0:
		return inconclusive, fmt.Sprintf("⚠️ Catch-up: retention deleted %s records of the backlog before Understudy's consumer read them.",
			Thousands(f.DeletedUnread))
	case f.Drained:
		took := Span(f.Drain)
		if f.Drain <= f.Resolution {
			took = "under " + Span(f.Resolution)
		}
		held := ""
		if f.Drain > 0 && f.ThrottledMs >= minThrottledShare*float64(f.Drain.Milliseconds()) {
			held = fmt.Sprintf(", while a broker throttled Understudy's consumer for %.0f%% of it",
				100*f.ThrottledMs/float64(f.Drain.Milliseconds()))
		}
		return "pass", fmt.Sprintf("✅ Clears %s of peak backlog in %s%s.", BacklogSpan(f.Backlog.V, f.Rate), took, held)
	case !f.Last.OK:
		return inconclusive, fmt.Sprintf("⚠️ Catch-up: lag couldn't be read during the drain (%s).", f.Last.Why)
	}
	limitMs := float64(f.Limit.Milliseconds())
	heldBack := f.ThrottledMs >= minThrottledShare*limitMs
	head := fmt.Sprintf("Catch-up: %s records still behind after %s", Thousands(int64(f.Last.V)), Span(f.Limit))
	if !heldBack && f.Multiple < failMultiple {
		return inconclusive, fmt.Sprintf("⚠️ %s; keep-up only showed Understudy's consumer reading at %g× the peak, so it may be the limit.",
			head, f.Multiple)
	}
	trend := "; its trend is unknown"
	switch {
	case f.Trend.OK && f.Trend.V < 0:
		left := (f.Last.V - f.Baseline.V) / -f.Trend.V
		trend = fmt.Sprintf("; lag was still falling (about %s more at the last rate)", Span(time.Duration(left*float64(time.Minute))))
	case f.Trend.OK:
		trend = "; lag had stopped falling"
	}
	v := "❌ " + head + trend + "."
	if heldBack {
		v += fmt.Sprintf(" A broker throttled Understudy's consumer for %.0f%% of the drain: a client quota or a cluster limit.",
			100*f.ThrottledMs/limitMs)
	}
	return "fail", v
}
