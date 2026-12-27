package run

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// shape is source.conditions as preflight approved them for keep-up's steps (R1). The zero
// shape is none: every call is plain.
type shape struct {
	once   bool          // loop: false (R10)
	jitter replay.Jitter // Seed and Max (jitterMs)
	events []config.Span // config order; At from the window's start (S1)
}

// newShape is cd's shape, jittered with seed. A nil cd is none.
func newShape(cd *config.Conditions, seed uint64) shape {
	if cd == nil {
		return shape{}
	}
	sh := shape{once: cd.Loop != nil && !*cd.Loop, jitter: replay.Jitter{Seed: seed, Max: time.Duration(cd.JitterMs) * time.Millisecond}}
	for _, e := range cd.Events {
		sp, _ := e.Span() // Load and CheckFit refuse an event whose durations don't parse
		sh.events = append(sh.events, sp)
	}
	return sh
}

// eventsFrom is the events in a call that starts off before the window: nil without events,
// so a shape with none hands the replayer the zero Conditions.
func (sh shape) eventsFrom(off time.Duration) []replay.Event {
	var out []replay.Event
	for _, sp := range sh.events {
		out = append(out, replay.Event{At: off + sp.At, Pause: sp.Pause, Compress: sp.Compress, Into: sp.Into})
	}
	return out
}

// looped is a looped step's one call, which starts with the warmup: its events are at warmup
// + At.
func (sh shape) looped(warmup time.Duration) replay.Conditions {
	return replay.Conditions{Events: sh.eventsFrom(warmup), Jitter: sh.jitter}
}

// warmup is a loop: false step's first call: jitter only.
func (sh shape) warmup() replay.Conditions { return replay.Conditions{Jitter: sh.jitter} }

// pass is a loop: false step's second call, the window: one pass with the events at At, its
// draws continuing from passBase, the passes the warmup call planned (S2).
func (sh shape) pass(passBase int) replay.Conditions {
	return replay.Conditions{Once: true, Events: sh.eventsFrom(0), Jitter: sh.jitter, PassBase: passBase}
}

// steps is keep-up's opening line's account of a step. With loop: false a step's window is
// one pass of the source window at its multiple, not tm.Step (final review I2).
func (sh shape) steps(tm Timing) string {
	if sh.once {
		return fmt.Sprintf("steps of %v warmup + one pass of the window at the step's multiple", tm.Warmup)
	}
	return fmt.Sprintf("steps of %v warmup + %v window", tm.Warmup, tm.Step)
}

// runSeed is keep_up.seed: nil without jitter (R8).
func (sh shape) runSeed() *uint64 {
	if sh.jitter.Max <= 0 {
		return nil
	}
	return &sh.jitter.Seed
}

// stepper is the replayer as keepUpStep uses it; *replay.Replayer satisfies it.
type stepper interface {
	StepWith(ctx context.Context, multiple float64, step time.Duration, c replay.Conditions) (replay.Ran, error)
	PassLength(multiple float64, c replay.Conditions) time.Duration
}

// keepUpStep replays one keep-up step at m under sh, and sets st's window and events (Rulings
// R1, R10, S1, S2). It is the only caller of StepWith.
func keepUpStep(ctx context.Context, rp stepper, sh shape, st *Step, m float64, tm Timing) error {
	st.WindowStart = st.Started.Add(tm.Warmup)
	st.WindowEnd = st.WindowStart.Add(tm.Step)
	if !sh.once {
		ran, err := rp.StepWith(ctx, m, tm.Warmup+tm.Step, sh.looped(tm.Warmup))
		st.Events = ran.Events
		return err
	}
	// loop: false: the warmup loops the window, jittered, with no events. Then the window replays
	// it once from its first record, timed from that call's own start, with its draws continuing
	// the warmup's pass count.
	base := 0
	if tm.Warmup > 0 {
		w, err := rp.StepWith(ctx, m, tm.Warmup, sh.warmup())
		if err != nil || ctx.Err() != nil {
			return err // stopped before the window: the default window, and no events
		}
		base = w.Passes
	}
	c := sh.pass(base)
	n := rp.PassLength(m, c)
	ran, err := rp.StepWith(ctx, m, n+sh.jitter.Max, c) // the jitter can carry the pass's last records past it
	if !ran.Started.IsZero() {
		st.WindowStart = ran.Started.UTC()
		st.WindowEnd = st.WindowStart.Add(n)
	}
	st.Events = ran.Events
	return err
}

// sessionWindow is the window the session's replayer holds: catch-up, broker-loss and
// no-loss's drain replay it plain and looped, whatever source.conditions.loop says (R1).
func sessionWindow(from, to time.Time) replay.Schedule {
	return replay.Schedule{From: from, Length: to.Sub(from), Loop: true}
}

// preflightConditions checks source.conditions against the run's own timing, whose answer
// wins over Load's (S5), and builds keep-up's shape: the seed, the readings in records, and
// S3's warnings. Without conditions, or without keep-up, it records and logs nothing.
func (e *engine) preflightConditions(windowRecords int64, windowLength time.Duration) (shape, error) {
	cd, ku, tm := e.cfg.KeepUpConditions(), e.cfg.Tests.KeepUp, e.timing()
	if !ConditionsSet(cd) {
		return shape{}, nil
	}
	if !e.cfg.KeepUpOn() { // they shape keep-up's steps only
		return shape{}, nil
	}
	fit := config.Fit{Step: tm.Step, Window: windowLength, Warmup: tm.Warmup, Multiples: ku.Multiples, Scrape: e.interval(),
		Live: e.cfg.Source.Mode == "shadow"}
	errs := cd.CheckFit(fit)
	if len(errs) > 0 {
		e.check("conditions", "fail", "%s", strings.Join(errs, "; "))
		return shape{}, errors.New(strings.Join(errs, "; ")) // each already names its field (C-F10)
	}
	// R8: a seed per run, only with jitter. 53 bits, so jq and JavaScript read run.json's exactly.
	seed := e.o.Seed
	if cd.JitterMs <= 0 {
		seed = 0 // no jitter, no seed, whatever Options.Seed says: a call with no events is then the zero Conditions (S6)
	}
	if seed == 0 && cd.JitterMs > 0 {
		seed = rand.Uint64() & (1<<53 - 1)
	}
	sh := newShape(cd, seed)
	e.check("conditions", "pass", "%s; keep-up steps only", strings.Join(ConditionParts(cd, sh.runSeed()), ", "))
	rate := float64(windowRecords) / windowLength.Seconds()
	// An idle shadow source has no rate to read events in; the arrival warning says why. Mirror's
	// rate is never 0: its preflight refuses an empty window.
	if rate > 0 {
		for _, line := range cd.Readings(ku.Multiples, rate) {
			e.logf("  %-4s %-22s %s", "", "", line)
		}
	}
	for _, w := range flushWarnings(cd, ku.Multiples, rate) {
		e.check("conditions", "warn", "%s", w)
	}
	return sh, nil
}

// flushWarnings is S3's warning before the run, for each pause whose held records at the
// highest multiple are more than the producer buffers. Preflight reads no records, so it has
// no size for them: the warning names the 32 MB limit without a bytes estimate (planner ruling).
func flushWarnings(cd *config.Conditions, multiples []float64, recsPerSec float64) []string {
	top := slices.Max(multiples)
	var out []string
	for i, e := range cd.Events {
		sp, _ := e.Span()
		if held := recsPerSec * top * sp.Pause.Seconds(); held > replay.MaxBufferedRecords {
			out = append(out, fmt.Sprintf("events[%d]: the pause holds about %.0f records at %vx, more than Understudy's producer buffers (%d records, or 32 MB): its flush will queue in Understudy's own producer and show up as send delay",
				i, held, top, replay.MaxBufferedRecords))
		}
	}
	return out
}

// ConditionParts names each condition once, for the preflight check, the terminal line and
// report.md: the jitter (with seed, when not nil), each event in config order, then loop: false.
func ConditionParts(cd *config.Conditions, seed *uint64) []string {
	var parts []string
	if cd.JitterMs > 0 {
		p := fmt.Sprintf("jitter up to %d ms", cd.JitterMs)
		if seed != nil {
			p += fmt.Sprintf(" (seed %d)", *seed)
		}
		parts = append(parts, p)
	}
	for _, e := range cd.Events {
		sp, _ := e.Span()
		if e.Burst == nil {
			parts = append(parts, fmt.Sprintf("pause at %v (%v)", sp.At, sp.Pause))
		} else {
			parts = append(parts, fmt.Sprintf("burst at %v (%v into %v)", sp.At, sp.Compress, sp.Into))
		}
	}
	if cd.Loop != nil && !*cd.Loop {
		parts = append(parts, "each step's window replays the window once")
	}
	return parts
}

// ConditionsSet is whether source.conditions changes keep-up: jitterMs > 0, any event, or
// loop: false. conditions: {} and loop: true alone don't (Review Focus 5).
func ConditionsSet(cd *config.Conditions) bool {
	return cd != nil && (cd.JitterMs > 0 || len(cd.Events) > 0 || (cd.Loop != nil && !*cd.Loop))
}

// flushReason appends to a step that didn't pass one reason per pause that held records (S3):
// attribution, never a status change. A burst holds nothing back, so it gets none. spans are
// the step's events in config order, as events are, so each reason names its pause by at and
// says what it did. Only a hold past the producer's buffer adds that the flush queued in
// Understudy's own producer: a small flush, a replay error or a cluster's failure must not
// read as Understudy's queueing (final review I1).
func flushReason(v StepVerdict, spans []config.Span, events []replay.Realized, delay hdr.Latency) StepVerdict {
	if v.Status == "pass" {
		return v
	}
	p99 := "n/a"
	if delay.OK {
		p99 = fmt.Sprintf("%.0f ms", delay.P99)
	}
	for i, ev := range events {
		if ev.Kind == "pause" && ev.Records > 0 {
			why := fmt.Sprintf("the pause at %v held about %d records and flushed them at its end", spans[i].At, ev.Records)
			if ev.Records > replay.MaxBufferedRecords {
				why += fmt.Sprintf(", more than Understudy's producer buffers (%d records), so the flush queued in Understudy's own producer", replay.MaxBufferedRecords)
			}
			v.Reasons = append(v.Reasons, why+": send delay p99 "+p99)
		}
	}
	return v
}

// conditionsSentence is R16's verdict suffix, its parts joined as "a, b and c"; "" without
// conditions (Review Focus 5).
func conditionsSentence(cd *config.Conditions) string {
	if ConditionsSet(cd) {
		parts := sentenceParts(cd)
		list := strings.Join(parts, ", ")
		if n := len(parts); n > 1 {
			list = strings.Join(parts[:n-1], ", ") + " and " + parts[n-1]
		}
		return " Steps ran under source.conditions: " + list + "."
	}
	return ""
}

// sentenceParts are the verdict suffix's parts, in order: the jitter without its seed, the
// bursts and the pauses counted, then loop: false.
func sentenceParts(cd *config.Conditions) []string {
	out := ConditionParts(&config.Conditions{JitterMs: cd.JitterMs}, nil) // the jitter alone
	var bursts, pauses int
	for _, e := range cd.Events {
		if e.Burst != nil {
			bursts++
		} else {
			pauses++
		}
	}
	for _, k := range []struct {
		n         int
		one, many string
	}{{bursts, "a burst", "bursts"}, {pauses, "a pause", "pauses"}} {
		switch {
		case k.n == 1:
			out = append(out, k.one)
		case k.n > 1:
			out = append(out, fmt.Sprintf("%d %s", k.n, k.many))
		}
	}
	if cd.Loop != nil && !*cd.Loop {
		out = append(out, "the window replayed once per step")
	}
	return out
}

// keepUpVerdict is verdictLine(steps), plus the suffix when a step ran (R16). Without
// conditions it is verdictLine's, byte for byte.
func keepUpVerdict(steps []Step, cd *config.Conditions) string {
	if len(steps) == 0 {
		return verdictLine(steps)
	}
	return verdictLine(steps) + conditionsSentence(cd)
}

// conditionsLine is R16's terminal line, after keep-up's opening line: "" without conditions.
func conditionsLine(cd *config.Conditions, seed *uint64) string {
	if ConditionsSet(cd) {
		return "keep-up: conditions on every step, timed from each window's start: " + strings.Join(ConditionParts(cd, seed), ", ") + "; catch-up and broker-loss replay without them"
	}
	return ""
}
