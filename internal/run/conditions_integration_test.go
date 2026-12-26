//go:build integration

package run

// Live known answers for source.conditions at the engine level (make it-aio): every keep-up
// step runs under the same conditions, timed from its measured window's start (L5); a pause
// that holds more than the producer buffers is named before the run and in the step's verdict
// (S4); and loop: false replays the window once per step, after a looped warmup (C-F8).

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// replaySeconds is the series' replay/metric value by unix second. A second with no point
// counts as 0.
func replaySeconds(r *Result, metric string) map[int64]float64 {
	out := map[int64]float64{}
	for _, p := range r.Series {
		if p.Source == "replay" && p.Metric == metric {
			out[int64(p.Unix)] = p.Value
		}
	}
	return out
}

// L5. Two steps (1x, 2x) with 20 ms of jitter, a 3 s pause at 8 s and a 4 s burst into 1 s at
// 14 s. Each step realizes both events, timed from its own window's start, with the 2x pause
// holding twice the 1x one's records; nothing is sent while a pause holds; nothing is lost;
// and the verdict, the terminal and run.json say the steps ran under conditions, with the
// seed. The pause's quiet seconds come from its realized [Start, End) (Ruling C-F6).
func TestLiveConditionsShapeEveryStep(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, mirrorSetup{name: "it-conditions", members: 1, seed: seedWindow, multiples: "[1, 2]", noLoss: true,
		conditions: "    jitterMs: 20\n    events:\n      - at: 8s\n        pause: 3s\n      - at: 14s\n        burst: {compress: 4s, into: 1s}\n"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}, Seed: 424242})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if r.SchemaVersion != 12 {
		t.Errorf("schema_version %d, want 12", r.SchemaVersion)
	}
	switch s := r.KeepUp.Seed; {
	case s == nil:
		t.Error("keep_up.seed is unset; want 424242 (Options.Seed)")
	case *s != 424242:
		t.Errorf("keep_up.seed = %d; want 424242 (Options.Seed)", *s)
	}
	line := "keep-up: conditions on every step, timed from each window's start: jitter up to 20 ms (seed 424242), pause at 8s (3s), burst at 14s (4s into 1s); catch-up and broker-loss replay without them\n"
	if !strings.Contains(out.String(), line) {
		t.Errorf("the run's output has no line %q", line)
	}
	steps := r.KeepUp.Steps
	if len(steps) != 2 || steps[0].Multiple != 1 || steps[1].Multiple != 2 {
		var got []float64
		for _, s := range steps {
			got = append(got, s.Multiple)
		}
		t.Fatalf("steps at %v, want 1x then 2x", got)
	}
	sent, scheduled := replaySeconds(r, "sent"), replaySeconds(r, "scheduled")
	at := []time.Duration{8 * time.Second, 14 * time.Second}
	for _, st := range steps {
		if len(st.Events) != 2 || st.Events[0].Kind != "pause" || st.Events[1].Kind != "burst" {
			t.Errorf("%gx: events %+v, want a pause then a burst", st.Multiple, st.Events)
			continue
		}
		for i, ev := range st.Events {
			off := ev.Start.Sub(st.WindowStart.Add(at[i]))
			t.Logf("%gx %s: start %s, window start + %v %s (%+v); end %s; %d records", st.Multiple, ev.Kind,
				ev.Start.Format(time.RFC3339Nano), at[i], st.WindowStart.Add(at[i]).Format(time.RFC3339Nano), off, ev.End.Format(time.RFC3339Nano), ev.Records)
			if off < -100*time.Millisecond || off > 100*time.Millisecond {
				t.Errorf("%gx %s starts %v from the window's start + %v; want within 100 ms", st.Multiple, ev.Kind, off, at[i])
			}
			if ev.Records <= 0 {
				t.Errorf("%gx %s: %d records, want more than 0", st.Multiple, ev.Kind, ev.Records)
			}
		}
		pause := st.Events[0]
		// The first whole second inside can start within a send latency of the pause's start,
		// so a record due just before the pause can land in it: it is skipped.
		a, z := fullSeconds(pause.Start, pause.End)
		a++
		var inside []string
		for u := a; u < z; u++ {
			inside = append(inside, fmt.Sprintf("%d %.0f/%.0f", u, sent[u], scheduled[u]))
			if sent[u] != 0 {
				t.Errorf("%gx: second %d, inside the pause, sent %.0f; want 0", st.Multiple, u, sent[u])
			}
		}
		t.Logf("%gx: whole seconds inside the pause after the first, sent/scheduled: %s; reconciliation %q", st.Multiple, strings.Join(inside, ", "), st.Reconcile.Detail)
		if z-a < 1 {
			t.Errorf("%gx: %d whole seconds inside the 3 s pause after the first; want at least 1", st.Multiple, z-a)
		}
		busy := false
		for u, wz := fullSeconds(st.WindowStart, st.WindowEnd); u < wz; u++ {
			busy = busy || sent[u] > 0
		}
		if !busy {
			t.Errorf("%gx: no whole second of the window sent anything: the pause's zeros prove nothing", st.Multiple)
		}
		// The scrape grid starts on a whole second, so the observer's whole seconds and the
		// brokers' scrapes span the same time, uneven traffic and all (RS-T8a).
		if !st.Reconcile.OK {
			t.Errorf("%gx: reconciliation %q; want within ±2%%", st.Multiple, st.Reconcile.Detail)
		}
	}
	if len(steps[0].Events) == 2 && len(steps[1].Events) == 2 {
		one, two := steps[0].Events[0].Records, steps[1].Events[0].Records
		ratio := float64(two) / float64(one)
		t.Logf("pause records: 1x %d, 2x %d (ratio %.3f)", one, two, ratio)
		if !(ratio >= 1.8 && ratio <= 2.2) {
			t.Errorf("the 2x pause held %d records and the 1x %d (ratio %.3f); want 1.8 to 2.2", two, one, ratio)
		}
	}
	if nl := r.NoLoss; nl == nil || nl.Status != "pass" || nl.Lost != 0 {
		t.Errorf("no-loss = %+v, want a pass with nothing lost", nl)
	}
	if suffix := " Steps ran under source.conditions: jitter up to 20 ms, a burst and a pause."; !strings.HasSuffix(r.KeepUp.Verdict, suffix) {
		t.Errorf("keep-up verdict %q, want it to end with %q", r.KeepUp.Verdict, suffix)
	}
}

// S4. A pause holding more than Understudy's producer buffers: 200 records a second × 30x ×
// 10 s = 60,000, over the 50,000-record buffer. Preflight warns of it, and the step's verdict
// names the flush. thresholds.p99Ms is 1, so the step fails whatever the lab does (the 5 ms
// linger alone is over it): the reason can't flake on a fast flush.
func TestLiveFlushPastTheBufferIsNamed(t *testing.T) {
	cfg, p, _, _ := lagMirrorWith(t, mirrorSetup{name: "it-flush", members: 0, seed: 30 * time.Second, multiples: "[30]", p99Ms: 1,
		conditions: "    events:\n      - at: 4s\n        pause: 10s\n"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if !slices.ContainsFunc(r.Preflight.Checks, func(c Check) bool {
		return c.Name == "conditions" && c.Status == "warn" && strings.Contains(c.Detail, "more than Understudy's producer buffers")
	}) {
		t.Errorf("preflight checks %+v: want a conditions warn saying the pause holds more than Understudy's producer buffers", r.Preflight.Checks)
	}
	if len(r.KeepUp.Steps) != 1 {
		t.Fatalf("%d steps, want 1", len(r.KeepUp.Steps))
	}
	st := r.KeepUp.Steps[0]
	t.Logf("30x: %s %q; events %+v; send delay p99 %.1f ms, time to ack p99 %.1f ms, E2E p99 %s",
		st.Verdict.Status, st.Verdict.Reasons, st.Events, st.Send.Delay.P99, st.Send.Ack.P99, p99String(st.E2E.E2E))
	if len(st.Events) != 1 || st.Events[0].Kind != "pause" || st.Events[0].Records <= 50000 {
		t.Errorf("events %+v, want one pause holding more than 50,000 records", st.Events)
	}
	if st.Verdict.Status == "pass" {
		t.Errorf("the step passed; want it not to (p99Ms is 1)")
	}
	// Past the buffer, the reason says the flush queued in Understudy's own producer (I1).
	const named, queued = "the pause at 4s held about ", ", so the flush queued in Understudy's own producer: send delay p99 "
	if !slices.ContainsFunc(st.Verdict.Reasons, func(why string) bool { return strings.HasPrefix(why, named) && strings.Contains(why, queued) }) {
		t.Errorf("reasons %q: want one starting %q and saying %q", st.Verdict.Reasons, named, queued)
	}
}

// C-F8. loop: false at the engine: the warmup loops the window (12 s at 1x over a 10 s window,
// so it replays it 1.2 times), then the measured window is one pass, timed from that call's
// own start (Ruling S2). The pass is 10 s, exactly the two scrape intervals CheckFit asks of
// it, and the window holds two scrapes. The pause at 3 s for 2 s holds its 400 records, and
// the run schedules the warmup's 2,400 and the pass's 2,000.
func TestLiveLoopFalseStepIsOnePass(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, mirrorSetup{name: "it-once", members: 1, seed: seedWindow, multiples: "[1]",
		conditions: "    loop: false\n    events:\n      - at: 3s\n        pause: 2s\n"})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var out strings.Builder
	warmup := 12 * time.Second
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: warmup, Step: 20 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	// The opening line says what a step replays: one pass, not the 20 s step (final review I2).
	if line := "; steps of 12s warmup + one pass of the window at the step's multiple; scrape every "; !strings.Contains(out.String(), line) {
		t.Errorf("the run's output has no keep-up line with %q", line)
	}
	if len(r.KeepUp.Steps) != 1 {
		t.Fatalf("%d steps, want 1", len(r.KeepUp.Steps))
	}
	st := r.KeepUp.Steps[0]
	var total float64
	for _, v := range replaySeconds(r, "scheduled") {
		total += v
	}
	t.Logf("1x: %s %q; started %s, window %s to %s (%v after the start, %v long); events %+v; scheduled %.0f in the run; reader connections %d; reconcile %q; group E2E %+v",
		st.Verdict.Status, st.Verdict.Reasons, st.Started.Format(time.RFC3339Nano), st.WindowStart.Format(time.RFC3339Nano), st.WindowEnd.Format(time.RFC3339Nano),
		st.WindowStart.Sub(st.Started), st.WindowEnd.Sub(st.WindowStart), st.Events, total, st.ReaderConnections, st.Reconcile.Detail, st.GroupE2E)
	for _, why := range st.Verdict.Reasons {
		if strings.HasPrefix(why, "replay error") {
			t.Errorf("step reason %q: the warmup or the pass failed", why)
		}
	}
	// The pass's call starts when the warmup's returns: once its senders have sent every record
	// due before its end, which can be a record gap (15 ms a partition at 1x) before it.
	if d := st.WindowStart.Sub(st.Started.Add(warmup)); d == 0 || d < -100*time.Millisecond || d > 100*time.Millisecond {
		t.Errorf("the window starts %v from the step's start + the %v warmup; want within 100 ms, and not exactly there (the default): the pass's own call, after the warmup's", d, warmup)
	}
	if d := st.WindowEnd.Sub(st.WindowStart); d != seedWindow {
		t.Errorf("the window lasts %v; want %v, one pass at 1x", d, seedWindow)
	}
	if len(st.Events) != 1 || st.Events[0].Kind != "pause" {
		t.Fatalf("events %+v, want the one pause", st.Events)
	}
	ev := st.Events[0]
	if !ev.Start.Equal(st.WindowStart.Add(3*time.Second)) || !ev.End.Equal(st.WindowStart.Add(5*time.Second)) {
		t.Errorf("the pause ran %s to %s; want the window's start + 3 s to + 5 s (%s to %s)", ev.Start.Format(time.RFC3339Nano), ev.End.Format(time.RFC3339Nano),
			st.WindowStart.Add(3*time.Second).Format(time.RFC3339Nano), st.WindowStart.Add(5*time.Second).Format(time.RFC3339Nano))
	}
	if ev.Records < 397 || ev.Records > 403 {
		t.Errorf("the pause held %d records; want 397 to 403 (400: its 2 s at 200 a second)", ev.Records)
	}
	if total < 4397 || total > 4403 {
		t.Errorf("the run scheduled %.0f records; want 4397 to 4403 (2,400 in the looped 12 s warmup, then the 2,000 of one pass)", total)
	}
	if st.Reconcile.Detail == "fewer than two scrapes in the window" {
		t.Errorf("reconciliation %q: a pass of two scrape intervals should hold two scrapes", st.Reconcile.Detail)
	}
	// The scrape grid starts on a whole second (RS-T8a): every tick is on one, and so is every
	// group lag point, which is a tick's time. The observer's whole seconds then span what the
	// brokers' scrapes do, so the pause's flush can't skew the cross-check.
	var lagPoints, offGrid int
	for _, pt := range r.Series {
		if strings.HasPrefix(pt.Source, "group:") && pt.Metric == "lag_records" {
			lagPoints++
			if pt.Unix != math.Trunc(pt.Unix) {
				offGrid++
			}
		}
	}
	if lagPoints == 0 || offGrid > 0 {
		t.Errorf("%d of %d group lag points fall off a whole second; want some, and none off: each is a scrape tick's time", offGrid, lagPoints)
	}
	if !st.Reconcile.OK {
		t.Errorf("reconciliation %q; want within ±2%%", st.Reconcile.Detail)
	}
}
