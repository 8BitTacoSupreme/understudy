package run

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// hostEvidence says what the host was doing in a step's window, for the reason a step
// is inconclusive because Understudy may be the limit.
func hostEvidence(h window.HostWindow) string {
	load := fmt.Sprintf("its host's 1-minute load averaged %.1f on %d CPUs", h.Load1.V, h.CPUs)
	if !h.Load1.OK {
		load = fmt.Sprintf("host load unknown (%s)", h.Load1.Why)
	}
	cores := fmt.Sprintf("Understudy used %.1f cores", h.Cores.V)
	if !h.Cores.OK {
		cores = fmt.Sprintf("Understudy's CPU unknown (%s)", h.Cores.Why)
	}
	return load + "; " + cores
}

// Step is one keep-up step: the window replayed at Multiple times its recorded rate for a
// warmup and then a measured window.
type Step struct {
	Index       int              `json:"index"`
	Multiple    float64          `json:"multiple"`
	Refine      bool             `json:"refine"` // added to narrow the capacity range
	Started     time.Time        `json:"started"`
	WindowStart time.Time        `json:"window_start"`
	WindowEnd   time.Time        `json:"window_end"`
	Send        SendSummary      `json:"send"`
	E2E         consume.Summary  `json:"e2e"`
	Brokers     []EndpointBroker `json:"brokers"`
	Nodes       []EndpointNode   `json:"nodes"`
	Reconcile   Reconciliation   `json:"reconciliation"`
	Verdict     StepVerdict      `json:"verdict"`
	// Host is the load on the machine running Understudy, and Understudy's share of it,
	// over the window: the evidence for whether Understudy was the limit.
	Host window.HostWindow `json:"host"`
	// ReaderConnections is how many broker connections the replay reader opened on the
	// source cluster for this step: replay overhead, load on the cluster under test when
	// the source topics are on it.
	ReaderConnections int64 `json:"reader_connections"`
	// Consumer is Understudy's own consumer group over the window; ObservedGroups are the
	// groups in target.observeGroups over it, reported, never judged.
	Consumer       *StepConsumer   `json:"consumer,omitempty"`
	ObservedGroups []ObservedGroup `json:"observed_groups,omitempty"`
	// GroupE2E is Understudy's own group's E2E beside E2E's: reported, never judged.
	GroupE2E GroupE2E `json:"group_e2e"`
	// Events is each source.conditions event as it ran in this step, in config order (R15).
	Events []replay.Realized `json:"events,omitempty"`
	// Tail is shadow's: the tail over the window (goal 5, S4). Nil in mirror.
	Tail *replay.TailWindow `json:"tail,omitempty"`
	// Volume is the window's records and their bytes, by how far they got. Nil only in an older run.json.
	Volume *replay.Volume `json:"volume,omitempty"`
}

// StepConsumer is Understudy's own consumer group in a step's window. Growth is the
// least-squares slope of its committed lag in records per minute, Last the window's last
// lag sample, and LagAllowance the records one commit interval explains (the landed rate
// times the interval). ThrottledMs is the most throttle time any one broker returned to its
// members in the window, and Rebalances how many rebalances they saw in it.
type StepConsumer struct {
	LagGrowthPerMin window.Value `json:"lag_growth_per_min"`
	LagLast         window.Value `json:"lag_last"`
	LagAllowance    float64      `json:"lag_allowance"`
	ThrottledMs     window.Value `json:"throttled_ms"`
	Rebalances      int          `json:"rebalances"`
}

// lagRule is how judge checks Understudy's consumer: On when its group reads (members >
// 0), and the lag growth a step may show (thresholds.maxLagGrowthPerMin).
type lagRule struct {
	On              bool
	MaxGrowthPerMin float64
}

// SendSummary is what Understudy's producer did in a step's window.
type SendSummary struct {
	// Scheduled counts records due in the window, without those too large to send; Sent, Acked and
	// Failed count by when they happened.
	Scheduled   int64   `json:"scheduled"`
	Sent        int64   `json:"sent"`
	Acked       int64   `json:"acked"`
	Failed      int64   `json:"failed"`
	BytesPerSec float64 `json:"bytes_per_sec"`
	// Delay is how far behind schedule the window's sends were, and Ack the time from send
	// to the broker's ack for its acks: percentiles of all of them, from one histogram.
	Delay     hdr.Latency `json:"delay"`
	Ack       hdr.Latency `json:"ack"`
	LastError string      `json:"last_error,omitempty"`
	// TooLarge is the records due in the window that target.producer.batchBytes can't hold (schema
	// 14). They were never sent and are in no other count. Nil when there were none.
	TooLarge *replay.TooLarge `json:"too_large,omitempty"`
	// BehindMs is how far behind its schedule waiting for acknowledgements had put a partition's sender at
	// the window's end: the furthest one, of source topic BehindTopic. What was due there since is in no
	// count. Left out up to 1 s. With OneSize, all records of the run so far had one size, and it isn't
	// judged.
	BehindMs    float64 `json:"behind_ms,omitempty"`
	BehindTopic string  `json:"behind_topic,omitempty"`
	OneSize     bool    `json:"one_size,omitempty"`
	// ThrottledMs is the most throttle time any one broker returned to Understudy's producer
	// in the window: a client quota or a cluster limit. Not a sum over brokers, which
	// throttle at the same time. Unknown under acks=0, where no produce response exists to
	// carry a throttle.
	ThrottledMs window.Value `json:"throttled_ms"`
}

// StepVerdict is pass, fail or inconclusive, with every reason.
type StepVerdict struct {
	Status  string   `json:"status"`
	Reasons []string `json:"reasons,omitempty"`
}

// Keep-up checks. They are fixed, so every run is judged the same way.
const (
	minRequestHandlerIdle = 0.20 // below this the handler pool is saturated
	maxSteal              = 0.05 // above this the host was contended: no verdict either way
	keptSchedule          = 0.99 // share of the window's scheduled records that must be sent in it
	maxSendDelayMs        = 1000 // a p99 send delay above this is falling behind
	minMatched            = 0.99 // share of acked records the observer must match
	minRefineGap          = 0.05 // a narrower capacity range isn't worth another step
	minThrottledShare     = 0.05 // throttle time, as a share of the window, that explains falling behind
	maxLateBytes          = 0.01 // share of the bytes that may be sent late, or arrive late or never
)

// maybeUnderstudy ends the reason for records that the cluster acknowledged and Understudy never read.
const maybeUnderstudy = ", so Understudy itself may be the limit"

// judge decides one step. A failure is the cluster not keeping up; inconclusive means the
// step can't say, because a measurement is missing or something other than the cluster
// (the host, the observer, Understudy itself) may be the limit. Every reason is kept.
func judge(s Step, p99Ms float64, lag lagRule) StepVerdict {
	var fails, unknown []string
	f := func(format string, a ...any) { fails = append(fails, fmt.Sprintf(format, a...)) }
	u := func(format string, a ...any) { unknown = append(unknown, fmt.Sprintf(format, a...)) }
	snd := s.Send
	// Before the other reasons that make a step inconclusive: it is the one that the user can fix.
	if t := snd.TooLarge; t != nil {
		u("%s", tooLargeReason(*t))
	}
	// All that was due was too large. That is why nothing was scheduled or measured, so neither is
	// a reason of its own. In shadow the tail's lag is in Scheduled too, and says nothing about that.
	fit := snd.Scheduled
	if s.Tail != nil {
		fit -= s.Tail.Scheduled(s.Multiple)
	}
	noneFit := snd.TooLarge != nil && fit == 0
	// But nobody knows the sizes of what the tail didn't fetch. Over 1% of what was due, that is falling
	// behind.
	tailBehind := noneFit && float64(snd.TooLarge.Records) < keptSchedule*float64(snd.Scheduled+snd.TooLarge.Records)
	if snd.Failed > 0 {
		f("%d produce errors (last: %s)", snd.Failed, snd.LastError)
	}
	if e := s.E2E.E2E; !e.OK {
		if !noneFit {
			u("no E2E was measured")
		}
	} else {
		if e.P99 > p99Ms {
			f("E2E p99 %.1f ms is over the %g ms threshold", e.P99, p99Ms)
		}
		if snd.Acked > 0 && float64(e.N) < minMatched*float64(snd.Acked) {
			u("the observer matched %d of %d acked records", e.N, snd.Acked)
		}
	}
	for _, b := range s.Brokers {
		w := b.Window
		switch v := w.RequestHandlerIdle; {
		case !v.OK:
			u("request-handler idle unknown on broker %s (%s)", w.ID, v.Why)
		case v.V < minRequestHandlerIdle:
			f("request handlers %.0f%% idle on broker %s (below %.0f%%)", v.V*100, w.ID, minRequestHandlerIdle*100)
		}
		switch v := w.UnderReplicatedMax; {
		case !v.OK:
			u("under-replicated partitions unknown on broker %s (%s)", w.ID, v.Why)
		case v.V > 0:
			f("%.0f under-replicated partitions on broker %s", v.V, w.ID)
		}
		switch v := w.ISRShrinks; {
		case !v.OK:
			u("ISR shrinks unknown on broker %s (%s)", w.ID, v.Why)
		case v.V > 0:
			f("%.0f ISR shrinks on broker %s", v.V, w.ID)
		}
	}
	for _, n := range s.Nodes {
		name := n.Window.Nodename
		if name == "" {
			name = n.Endpoint
		}
		switch v := n.Window.CPUSteal; {
		case !v.OK:
			u("host steal unknown on %s (%s)", name, v.Why)
		case v.V > maxSteal:
			u("host steal %.1f%% on %s: the host was contended, so this step says nothing about the platform", v.V*100, name)
		}
	}
	// What landed is what the broker acknowledged, not what reached Understudy's buffer.
	sentOK := float64(snd.Sent) >= keptSchedule*float64(snd.Scheduled) && snd.Delay.P99 <= maxSendDelayMs
	landed := float64(snd.Acked) >= keptSchedule*float64(snd.Scheduled)
	ackSlow := snd.Ack.P99 > p99Ms
	// Brokers throttling Understudy is the cluster's doing, or a quota's: a step that fell
	// behind while one broker throttled it for at least minThrottledShare of the window is a
	// failure, not Understudy's limit. Less than that (a request quota on a metadata
	// request) doesn't explain falling behind, so it is only named.
	note := ""
	if snd.ThrottledMs.OK && snd.ThrottledMs.V > 0 {
		note = fmt.Sprintf("a broker returned %s of throttle time in the window: a client quota or a cluster limit", throttleAmount(snd.ThrottledMs.V))
	}
	heldBack := note != "" && snd.ThrottledMs.V >= minThrottledShare*float64(s.WindowEnd.Sub(s.WindowStart).Milliseconds())
	// fellBehind judges records that went out late. suspects is what else can be the limit when nothing
	// speaks against the cluster. Then excuse is how the reason ends.
	excuse := ""
	fellBehind := func(msg, suspects string) {
		if heldBack {
			f("%s%s", msg, joinNote(note))
		} else if len(fails) > 0 || ackSlow {
			f("%s", msg)
		} else {
			excuse = fmt.Sprintf(": the cluster showed no sign of saturation, so %s may be the limit (%s)", suspects, hostEvidence(s.Host))
			u("%s%s", msg, excuse)
		}
	}
	switch {
	case noneFit && !tailBehind:
	case snd.Scheduled == 0:
		u("nothing was scheduled in the window")
	case !tailBehind && !landed && (sentOK || ackSlow):
		// Understudy sent on time, or the broker was slow to ack: the cluster didn't keep up.
		f("the cluster acknowledged %d of %d scheduled records (ack p99 %.0f ms)%s", snd.Acked, snd.Scheduled, snd.Ack.P99, joinNote(note))
	case tailBehind || !sentOK:
		fellBehind(fmt.Sprintf("fell behind schedule: sent %d of %d scheduled records, p99 send delay %.0f ms", snd.Sent, snd.Scheduled, snd.Delay.P99),
			"Understudy itself")
	}
	// The checks above count records, so they can't see a few large ones (ADR-0005). First what didn't
	// arrive in time, which needs a measured latency.
	okSoFar := len(fails) == 0
	if v := s.Volume; v != nil && s.E2E.E2E.OK && tooManyBytes(v, v.InTime) {
		// What was acknowledged and never read may be Understudy's reading. The step fails for what is
		// missing without it.
		neverRead := lacks(v.Acked, v.Read)
		made := v.InTime
		made.Records += neverRead.Records
		made.Bytes += neverRead.Bytes
		missing := fmt.Sprintf("%s, didn't arrive within %g s of their send (at most %g%% of the bytes may)", shareOf(v, lacks(v.Sent, v.InTime)), arriveWithin(p99Ms), maxLateBytes*100)
		if tooManyBytes(v, made) {
			if n := v.Sent.Records - v.Acked.Records; n > 0 {
				missing += fmt.Sprintf("; the cluster hadn't confirmed %s of them", Thousands(n))
			}
			f("%s", missing)
		} else {
			u("%s; the cluster acknowledged %s of them that Understudy never read%s", missing, Thousands(neverRead.Records), maybeUnderstudy)
		}
	}
	// Then what couldn't be sent, and is in no count. It isn't judged with one record size, nor where
	// something failed the step before the bytes did. The topic is where Understudy was furthest behind: all
	// senders share the buffer, so the records that filled it can be another topic's.
	if limitMs := float64(behindLimit(s.WindowEnd.Sub(s.WindowStart)).Milliseconds()); okSoFar && !snd.OneSize && snd.BehindMs > limitMs {
		f("the cluster acknowledged records too slowly: at the window's end Understudy was %.1f s behind on %s (at most %g s) because its buffer was full, and what it couldn't send is in no count",
			snd.BehindMs/1000, snd.BehindTopic, limitMs/1000)
	}
	// Last what was sent late, so that a cluster found too slow isn't excused here. tailReason looks for
	// how the reason starts.
	if v := s.Volume; v != nil {
		onTime := lacks(v.Sent, v.Late)
		onTime.LeftOut = v.Late.LeftOut
		if tooManyBytes(v, onTime) {
			fellBehind("fell behind schedule with the large records: "+shareOf(v, v.Late)+", were sent more than 1 s late",
				"a burst too large for the network or for Understudy's buffer, or Understudy itself,")
		}
	}
	// Where one of the checks above failed the step, the reasons for what went out late and for what was never
	// read don't excuse the cluster either. The consumer's lag, judged below, changes no reason before its own.
	if len(fails) > 0 {
		for i, reason := range unknown {
			unknown[i] = strings.TrimSuffix(strings.TrimSuffix(reason, excuse), maybeUnderstudy)
		}
	}
	// Understudy's consumer, after the producer's checks, so fails counts them. Its lag grew
	// when the slope is above the limit and the window ended further behind than one commit
	// interval explains; equal passes, and so does a draining step.
	cnote := ""
	if lag.On {
		c := s.Consumer
		if c.ThrottledMs.OK && c.ThrottledMs.V > 0 {
			cnote = fmt.Sprintf("a broker returned %s of throttle time to Understudy's consumer: a client quota or a cluster limit", throttleAmount(c.ThrottledMs.V))
		}
		span := s.WindowEnd.Sub(s.WindowStart)
		switch g := c.LagGrowthPerMin; {
		case c.Rebalances > 0:
			u("Understudy's consumer group rebalanced %d times in the window", c.Rebalances)
		case !g.OK:
			u("consumer lag unknown (%s)", g.Why)
		case g.V > lag.MaxGrowthPerMin && c.LagLast.V > c.LagAllowance:
			reason := fmt.Sprintf("consumer lag grew %.0f records/min (limit %g), %.0f behind at the window's end (one commit interval explains %.0f)",
				g.V, lag.MaxGrowthPerMin, c.LagLast.V, c.LagAllowance)
			if c.ThrottledMs.OK && c.ThrottledMs.V >= minThrottledShare*float64(span.Milliseconds()) {
				f("%s: %s", reason, cnote)
			} else if len(fails) > 0 {
				f("%s", reason)
			} else {
				u("%s: the cluster showed no sign of saturation, so Understudy's consumer may be the limit (%s)", reason, hostEvidence(s.Host))
			}
		}
	}
	v := StepVerdict{Status: "pass"}
	switch {
	case len(fails) > 0:
		v.Status = "fail"
	case len(unknown) > 0:
		v.Status = "inconclusive"
	}
	v.Reasons = append(fails, unknown...)
	// A throttled step names the throttle whatever else failed it, unless a reason already
	// does. This never changes the status.
	if v.Status != "pass" && note != "" && !slices.ContainsFunc(v.Reasons, func(r string) bool { return strings.Contains(r, note) }) {
		v.Reasons = append(v.Reasons, note)
	}
	// The consumer's throttle the same way, last.
	if v.Status != "pass" && cnote != "" && !slices.ContainsFunc(v.Reasons, func(r string) bool { return strings.Contains(r, cnote) }) {
		v.Reasons = append(v.Reasons, cnote)
	}
	return v
}

// tooManyBytes reports whether what made lacks of v.Sent is over maxLateBytes of the bytes, without the
// largest of the missing records, and a larger share of the bytes than of the records. So a single record
// never is, and with one record size nothing is: of n records, k missing give (k-1)/n of the bytes.
func tooManyBytes(v *replay.Volume, made replay.Count) bool {
	records, bytes := v.Missing(made)
	return bytes > maxLateBytes && bytes > records
}

// lacks is what made lacks of all.
func lacks(all, made replay.Count) replay.Count {
	return replay.Count{Records: all.Records - made.Records, Bytes: all.Bytes - made.Bytes}
}

// shareOf names n of the records that v sent in a reason. None is left out of their share of the bytes.
func shareOf(v *replay.Volume, n replay.Count) string {
	return fmt.Sprintf("%s of %s records, with %.1f%% of the bytes", Thousands(n.Records), Thousands(v.Sent.Records), 100*float64(n.Bytes)/float64(v.Sent.Bytes))
}

// arriveWithin is the seconds after its send in which a record counts as in time: replay.Stats counts
// Volume.InTime by the same.
func arriveWithin(p99Ms float64) float64 { return max(replay.LateAfter.Seconds(), p99Ms/1000) }

// behindLimit is how far behind its schedule a sender may be at the end of a window. In the middle of one,
// a step stops passing when over 1% of its records are sent more than 1 s late. A sender that is L behind
// at the end holds back what was due in the last L, and all of it but the last second's is that late.
func behindLimit(window time.Duration) time.Duration { return replay.LateAfter + window/100 }

// bytesNote is the run's note on how a step's bytes are judged, judgedAfter its window's end. A second whose
// records can still arrive in time then isn't in Volume's counts.
func bytesNote(p99Ms float64, judgedAfter time.Duration) string {
	within, leftOut := arriveWithin(p99Ms), ""
	if last := math.Ceil(within - judgedAfter.Seconds()); last > 0 {
		leftOut = fmt.Sprintf(" With a thresholds.p99Ms of %g they leave out what was sent in about the last %g s of a window: it can still arrive in time when the step is judged, %g s after the window.",
			p99Ms, last, judgedAfter.Seconds())
	}
	return fmt.Sprintf("Bytes are judged too, because a few large records can hold most of them. A step doesn't pass when over 1%% of its bytes were sent more than 1 s late, or didn't arrive within %g s of their send, and that is a larger share than of its records; the limits on records judge the rest. The largest of those records is left out of the bytes, so a single record never fails these two checks.%s A step also fails when, at the window's end, a partition is behind by more than 1 s plus 1%% of the window because the cluster hadn't acknowledged what was sent before; that isn't judged when all records have one size. A burst of large records can need more than %g s to arrive on a healthy cluster that is far away or behind a slow link: a thresholds.p99Ms above %g raises the limit on arriving, for every record. The one on sending stays at 1 s.",
		within, leftOut, within, max(float64(replay.LateAfter.Milliseconds()), p99Ms))
}

// tooLargeWords is what a step's reason and the run's note both say: how many records, and in over
// that the largest needs more than Understudy sends. Then no batchBytes lets it through.
func tooLargeWords(t replay.TooLarge) (records, over string) {
	records = Thousands(t.Records) + " " + agree(t.Records, "record was", "records were")
	if t.Needs > replay.MaxBufferedBytes {
		over = fmt.Sprintf("%s a batch of %d bytes, and Understudy sends at most %d",
			agree(t.Records, "it needs", "the largest needs"), t.Needs, replay.MaxBufferedBytes)
	}
	return records, over
}

// tooLargeReason names a step's records that were never sent, and the batchBytes that lets them
// through, if one does.
func tooLargeReason(t replay.TooLarge) string {
	records, over := tooLargeWords(t)
	if over != "" {
		return records + " too large to send, so this isn't your whole traffic: " + over
	}
	return fmt.Sprintf("%s too large for target.producer.batchBytes and never sent, so this isn't your whole traffic: set it to %d or more. If the cluster then refuses records, raise max.message.bytes on the replay topic",
		records, t.Needs)
}

// tooLargeNote is the run's note on them, whenever they were due.
func tooLargeNote(t replay.TooLarge) string {
	if records, over := tooLargeWords(t); over != "" {
		return fmt.Sprintf("%s too large to send (%s): no test counts %s.", records, over, agree(t.Records, "it", "them"))
	}
	if t.Records == 1 {
		return fmt.Sprintf("1 record was too large for target.producer.batchBytes (it needs %d) and was never sent: no test counts it.", t.Needs)
	}
	return fmt.Sprintf("%s records were too large for target.producer.batchBytes (the largest needs %d) and were never sent: no test counts them.", Thousands(t.Records), t.Needs)
}

// throttleAmount reads one broker's throttle total in ms under a second, in seconds above.
func throttleAmount(ms float64) string {
	if ms < 1000 {
		return fmt.Sprintf("%.0f ms", ms)
	}
	return fmt.Sprintf("%.1f s", ms/1000)
}

// joinNote joins the throttle note to the reason before it, or adds nothing.
func joinNote(note string) string {
	if note == "" {
		return ""
	}
	return "; " + note
}

// throttledAt names a throttled step at the end of a fail line, or says nothing.
func throttledAt(s Step) string {
	if s.Send.ThrottledMs.OK && s.Send.ThrottledMs.V > 0 {
		return fmt.Sprintf(" A broker returned throttle time at %gx: a client quota or a cluster limit.", s.Multiple)
	}
	return ""
}

// nextMultiple picks the next step: the configured multiples in order while they pass,
// then up to refine steps that halve the gap between the highest pass and the lowest
// fail. ok is false when the ladder is done. Nothing above a step that didn't pass is
// tried, and an inconclusive step can't be bisected.
func nextMultiple(multiples []float64, refine int, steps []Step) (m float64, isRefine, ok bool) {
	status := func(m float64) (string, bool) {
		for _, s := range steps {
			if s.Multiple == m && !s.Refine {
				return s.Verdict.Status, true
			}
		}
		return "", false
	}
	for _, m := range multiples {
		st, ran := status(m)
		if !ran {
			return m, false, true
		}
		if st != "pass" {
			break
		}
	}
	n := 0
	for _, s := range steps {
		if s.Refine {
			n++
			if s.Verdict.Status == "inconclusive" {
				return 0, false, false
			}
		}
	}
	lo, hi := capacity(steps)
	if lo == 0 || hi == 0 || n >= refine || hi-lo < minRefineGap+1e-9 {
		return 0, false, false
	}
	return math.Round((lo+hi)/2*100) / 100, true, true
}

// capacity is the highest multiple that passed and the lowest that failed (0 for none).
func capacity(steps []Step) (low, high float64) {
	for _, s := range steps {
		switch s.Verdict.Status {
		case "pass":
			low = max(low, s.Multiple)
		case "fail":
			if high == 0 || s.Multiple < high {
				high = s.Multiple
			}
		}
	}
	return low, high
}

// verdictLine is the keep-up result in one sentence.
func verdictLine(steps []Step) string {
	if len(steps) == 0 {
		return "⚠️ No keep-up step ran."
	}
	lo, hi := capacity(steps)
	at := func(m float64) Step {
		for _, s := range steps {
			if s.Multiple == m {
				return s
			}
		}
		return Step{}
	}
	reason := func(s Step) string {
		if len(s.Verdict.Reasons) == 0 {
			return "no reason recorded"
		}
		return s.Verdict.Reasons[0]
	}
	p99 := ""
	if l := at(lo).E2E.E2E; lo > 0 && l.OK {
		p99 = fmt.Sprintf(" p99 %.1f ms at %gx.", l.P99, lo)
	}
	var inconclusive *Step
	for i := range steps {
		if steps[i].Verdict.Status == "inconclusive" {
			inconclusive = &steps[i]
			break
		}
	}
	switch {
	case lo == 0 && hi > 0:
		return fmt.Sprintf("❌ Doesn't sustain %gx the recorded window's rate: %s.%s", hi, reason(at(hi)), throttledAt(at(hi)))
	case lo == 0:
		return fmt.Sprintf("⚠️ Inconclusive at %gx: %s.", steps[0].Multiple, reason(steps[0]))
	case hi > 0:
		return fmt.Sprintf("✅ Sustains %gx the recorded window's rate and fails at %gx.%s%s", lo, hi, p99, throttledAt(at(hi)))
	case inconclusive != nil:
		return fmt.Sprintf("✅ Sustains %gx the recorded window's rate; %gx was inconclusive (%s).%s", lo, inconclusive.Multiple, reason(*inconclusive), p99)
	}
	return fmt.Sprintf("✅ Sustains at least %gx the recorded window's rate: every step passed.%s", lo, p99)
}
