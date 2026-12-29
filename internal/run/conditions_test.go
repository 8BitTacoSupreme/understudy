package run

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// conditionsConfig is a mirror config with that source.conditions body (the text after
// "conditions:"; "" leaves the block out), loaded as a run gets it. Its own step is 20
// minutes, so Load accepts events that a 20 s step at preflight refuses (S5).
func conditionsConfig(t *testing.T, conditions, multiples string) *config.Config {
	t.Helper()
	block := ""
	if conditions != "" {
		block = "  conditions:" + conditions + "\n"
	}
	body := `version: 1
name: conditions
source:
  mode: mirror
  topics:
    - name: payments
      replayAs: bench.payments
  window:
    from: "2026-10-31T21:00:00Z"
    to: "2026-10-31T21:10:00Z"
` + block + `clusters:
  lab:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
target:
  cluster: lab
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
tests:
  keepUp:
    multiples: ` + multiples + `
    stepMinutes: 20
  catchUp:
    enabled: false
  noLoss:
    enabled: false
`
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatalf("Load must accept every config these tests use: %v", err)
	}
	return cfg
}

// shapeConditions is jitter, a pause and a burst.
const shapeConditions = `
    jitterMs: 20
    events:
      - at: 8s
        pause: 3s
      - at: 14s
        burst:
          compress: 4s
          into: 1s`

// pauseAt is a conditions body with one pause.
func pauseAt(at, pause string) string {
	return "\n    events:\n      - at: " + at + "\n        pause: " + pause
}

// burstAt is a conditions body with one burst.
func burstAt(at, compress, into string) string {
	return "\n    events:\n      - at: " + at + "\n        burst:\n          compress: " + compress + "\n          into: " + into
}

func TestShapeCalls(t *testing.T) {
	sh := newShape(conditionsConfig(t, shapeConditions, "[1, 2]").Source.Conditions, 7)
	jit := replay.Jitter{Seed: 7, Max: 20 * time.Millisecond}
	pause := func(at time.Duration) replay.Event { return replay.Event{At: at, Pause: 3 * time.Second} }
	burst := func(at time.Duration) replay.Event {
		return replay.Event{At: at, Compress: 4 * time.Second, Into: time.Second}
	}
	for _, c := range []struct {
		name      string
		got, want replay.Conditions
	}{
		// A looped step's one call starts with its warmup, so the events move by it (S1).
		{"looped(5s)", sh.looped(5 * time.Second),
			replay.Conditions{Events: []replay.Event{pause(13 * time.Second), burst(19 * time.Second)}, Jitter: jit}},
		// loop: false's first call is the warmup: jittered, with no events.
		{"warmup()", sh.warmup(), replay.Conditions{Jitter: jit}},
		// Its second is the window: one pass from its start, the draws continuing the step's
		// pass count (S2).
		{"pass(3)", sh.pass(3),
			replay.Conditions{Once: true, Events: []replay.Event{pause(8 * time.Second), burst(14 * time.Second)}, Jitter: jit, PassBase: 3}},
		// No conditions: the zero Conditions, so the call is plain (S6).
		{"newShape(nil, 0).looped(5s)", newShape(nil, 0).looped(5 * time.Second), replay.Conditions{}},
	} {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s = %+v (Events nil: %t), want %+v (Events nil: %t)", c.name, c.got, c.got.Events == nil, c.want, c.want.Events == nil)
		}
	}
	if s := sh.runSeed(); s == nil || *s != 7 {
		t.Errorf("runSeed() with jitter = %v, want a pointer to 7", s)
	}
	// keep_up.seed is written only with jitter, whatever seed the shape was given.
	if s := newShape(conditionsConfig(t, pauseAt("8s", "3s"), "[1, 2]").Source.Conditions, 7).runSeed(); s != nil {
		t.Errorf("runSeed() without jitter = %d, want nil", *s)
	}
	if sh.once {
		t.Error("a looped config's shape is once")
	}
	if !newShape(conditionsConfig(t, "\n    loop: false", "[1, 2]").Source.Conditions, 0).once {
		t.Error("loop: false's shape isn't once")
	}
}

// stepCall is one call a fakeStepper took.
type stepCall struct {
	m    float64
	step time.Duration
	c    replay.Conditions
}

// fakeStepper is the replayer as keepUpStep sees it. It records each call and returns the
// scripted Rans and errors in order; cancel, when set, runs during the first call (a signal
// in it). One pass lasts 100s, whatever it is asked.
type fakeStepper struct {
	rans   []replay.Ran
	errs   []error
	cancel func()
	calls  []stepCall
	passes []stepCall // PassLength's arguments, step unused
}

func (f *fakeStepper) StepWith(_ context.Context, m float64, step time.Duration, c replay.Conditions) (replay.Ran, error) {
	i := len(f.calls)
	f.calls = append(f.calls, stepCall{m, step, c})
	if i == 0 && f.cancel != nil {
		f.cancel()
	}
	var ran replay.Ran
	var err error
	if i < len(f.rans) {
		ran = f.rans[i]
	}
	if i < len(f.errs) {
		err = f.errs[i]
	}
	return ran, err
}

func (f *fakeStepper) PassLength(m float64, c replay.Conditions) time.Duration {
	f.passes = append(f.passes, stepCall{m: m, c: c})
	return 100 * time.Second
}

// keepUpStep's calls (R1, R10, S1, S2, S6; Review Focus 2 and 3). The step starts at T0, with a
// 5 s warmup and a 20 s window; the shape has jitter {7, 20ms} and a pause at 8s for 3s. The
// fake's starts are in another zone, as time.Now's are: the window is in UTC.
func TestKeepUpStepCalls(t *testing.T) {
	T0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	zone := time.FixedZone("EST", -5*3600)
	tm := Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}
	jit := replay.Jitter{Seed: 7, Max: 20 * time.Millisecond}
	pause := []config.Span{{At: 8 * time.Second, Pause: 3 * time.Second}}
	looped, once := shape{jitter: jit, events: pause}, shape{once: true, jitter: jit, events: pause}
	at := func(d time.Duration) []replay.Event { return []replay.Event{{At: d, Pause: 3 * time.Second}} }
	held := []replay.Realized{{Kind: "pause", Start: T0.Add(13 * time.Second), End: T0.Add(16 * time.Second), Records: 600}}
	boom := errors.New("the reader failed")
	// The window's call: one pass at its own start, its draws after the warmup's passes (S2),
	// and the jitter allowance past the pass.
	pass := func(base int) stepCall {
		return stepCall{2, 100*time.Second + 20*time.Millisecond, replay.Conditions{Once: true, Events: at(8 * time.Second), Jitter: jit, PassBase: base}}
	}
	warmup := stepCall{2, 5 * time.Second, replay.Conditions{Jitter: jit}}
	for _, c := range []struct {
		name       string
		sh         shape
		tm         Timing
		rans       []replay.Ran
		errs       []error
		stop       bool // a signal during the first call
		calls      []stepCall
		start, end time.Time
		events     []replay.Realized
		err        error
	}{
		{name: "looped: one call, the events after the warmup", sh: looped, tm: tm,
			rans:  []replay.Ran{{Started: T0.Add(3 * time.Millisecond).In(zone), Passes: 1, Events: held}},
			calls: []stepCall{{2, 25 * time.Second, replay.Conditions{Events: at(13 * time.Second), Jitter: jit}}},
			start: T0.Add(5 * time.Second), end: T0.Add(25 * time.Second), events: held},
		{name: "once, warmup 5s: the window is the second call's pass", sh: once, tm: tm,
			rans: []replay.Ran{{Started: T0.Add(2 * time.Millisecond).In(zone), Passes: 3},
				{Started: T0.Add(5200 * time.Millisecond).In(zone), Passes: 1, Events: held}},
			calls: []stepCall{warmup, pass(3)},
			start: T0.Add(5200 * time.Millisecond), end: T0.Add(105200 * time.Millisecond), events: held},
		{name: "once, no warmup: one call, its draws from pass 0", sh: once, tm: Timing{Step: 20 * time.Second},
			rans:  []replay.Ran{{Started: T0.Add(3 * time.Millisecond).In(zone), Passes: 1, Events: held}},
			calls: []stepCall{pass(0)},
			start: T0.Add(3 * time.Millisecond), end: T0.Add(100003 * time.Millisecond), events: held},
		{name: "once, stopped in the warmup: no second call, the default window, no events", sh: once, tm: tm, stop: true,
			rans:  []replay.Ran{{Started: T0.Add(2 * time.Millisecond).In(zone), Passes: 3}, {Started: T0.Add(5200 * time.Millisecond).In(zone), Events: held}},
			calls: []stepCall{warmup},
			start: T0.Add(5 * time.Second), end: T0.Add(25 * time.Second)},
		{name: "once, the warmup fails: no second call", sh: once, tm: tm,
			rans:  []replay.Ran{{Started: T0.Add(2 * time.Millisecond).In(zone), Passes: 3}, {Started: T0.Add(5200 * time.Millisecond).In(zone), Events: held}},
			errs:  []error{boom},
			calls: []stepCall{warmup},
			start: T0.Add(5 * time.Second), end: T0.Add(25 * time.Second), err: boom},
		{name: "once, the window's call fails before it starts: the default window", sh: once, tm: tm,
			rans:  []replay.Ran{{Started: T0.Add(2 * time.Millisecond).In(zone), Passes: 3}, {}},
			errs:  []error{nil, boom},
			calls: []stepCall{warmup, pass(3)},
			start: T0.Add(5 * time.Second), end: T0.Add(25 * time.Second), err: boom},
		{name: "no conditions: the plain call (S6)", sh: shape{}, tm: tm,
			rans:  []replay.Ran{{Started: T0.Add(3 * time.Millisecond).In(zone), Passes: 2}},
			calls: []stepCall{{2, 25 * time.Second, replay.Conditions{}}},
			start: T0.Add(5 * time.Second), end: T0.Add(25 * time.Second)},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		f := &fakeStepper{rans: c.rans, errs: c.errs}
		if c.stop {
			f.cancel = cancel
		}
		st := Step{Started: T0}
		err := keepUpStep(ctx, f, c.sh, &st, 2, c.tm)
		cancel()
		if !reflect.DeepEqual(f.calls, c.calls) {
			t.Errorf("%s: calls =\n  %+v\nwant\n  %+v", c.name, f.calls, c.calls)
		}
		// == compares the location too: the window is UTC.
		if st.WindowStart != c.start || st.WindowEnd != c.end {
			t.Errorf("%s: window = [%v, %v], want [%v, %v]", c.name, st.WindowStart, st.WindowEnd, c.start, c.end)
		}
		if !reflect.DeepEqual(st.Events, c.events) {
			t.Errorf("%s: events = %+v, want %+v", c.name, st.Events, c.events)
		}
		// S2: steps[].started keeps call 1's start, whichever call the window follows.
		if st.Started != T0 {
			t.Errorf("%s: started = %v, want %v, the step's own start", c.name, st.Started, T0)
		}
		if err != c.err {
			t.Errorf("%s: error = %v, want %v", c.name, err, c.err)
		}
		// The pass's length is asked at the step's multiple, under the window's own conditions.
		if len(c.calls) > 0 && c.calls[len(c.calls)-1].c.Once {
			if want := []stepCall{{m: 2, c: c.calls[len(c.calls)-1].c}}; !reflect.DeepEqual(f.passes, want) {
				t.Errorf("%s: PassLength asked %+v, want %+v", c.name, f.passes, want)
			}
		}
	}
}

// U14: keep-up's steps are the only shaped calls. Every StepWith call is in keepUpStep, and
// keepUpStep is called once, from keepUp: catch-up and broker-loss call Step or StepUntil, which
// take no conditions.
func TestConditionsReachOnlyKeepUpSteps(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var stepWith, keepUpSteps []string // the FuncDecl each call is in
	fset := token.NewFileSet()
	parsed := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		parsed++
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fd, func(n ast.Node) bool {
				c, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch fun := c.Fun.(type) {
				case *ast.SelectorExpr:
					if fun.Sel.Name == "StepWith" {
						stepWith = append(stepWith, fd.Name.Name)
					}
				case *ast.Ident:
					if fun.Name == "keepUpStep" {
						keepUpSteps = append(keepUpSteps, fd.Name.Name)
					}
				}
				return true
			})
		}
	}
	if parsed == 0 {
		t.Fatal("no non-test .go files parsed")
	}
	if len(stepWith) == 0 || slices.ContainsFunc(stepWith, func(fn string) bool { return fn != "keepUpStep" }) {
		t.Errorf("StepWith is called in %q, want at least once, and only in keepUpStep", stepWith)
	}
	if !slices.Equal(keepUpSteps, []string{"keepUp"}) {
		t.Errorf("keepUpStep is called in %q, want exactly once, in keepUp", keepUpSteps)
	}
}

// U14: catch-up and broker-loss replay the session's window, which loops and carries no
// conditions. sessionWindow takes no config, so a config's loop: false can't
// reach it: the window below is one's.
func TestSessionWindowAlwaysLoops(t *testing.T) {
	cfg := conditionsConfig(t, "\n    loop: false", "[1, 2]")
	from, ferr := time.Parse(time.RFC3339Nano, cfg.Source.Window.From)
	to, terr := time.Parse(time.RFC3339Nano, cfg.Source.Window.To)
	if ferr != nil || terr != nil {
		t.Fatal(ferr, terr)
	}
	want := replay.Schedule{From: from, Length: 10 * time.Minute, Loop: true}
	if got := sessionWindow(from, to); !reflect.DeepEqual(got, want) {
		t.Errorf("sessionWindow = %+v, want %+v", got, want)
	}
}

// The example's window passes preflight's "window length" check at the example's own step and lowest
// multiple. Load can't say so: it takes a longer window.
func TestExampleWindowFitsItsStep(t *testing.T) {
	cfg, err := config.Load("../../examples/understudy.yaml", nil)
	if err != nil {
		t.Fatal(err)
	}
	from, _ := time.Parse(time.RFC3339Nano, cfg.Source.Window.From) // Load checked both
	to, _ := time.Parse(time.RFC3339Nano, cfg.Source.Window.To)
	step := (&engine{cfg: cfg}).timing().Step
	if err := sessionWindow(from, to).CheckSameTraffic(step, slices.Min(cfg.Tests.KeepUp.Multiples)); err != nil {
		t.Errorf("examples/understudy.yaml: preflight refuses source.window: %v", err)
	}
}

func TestConditionParts(t *testing.T) {
	seed := uint64(99)
	for _, c := range []struct {
		name, conditions string
		seed             *uint64
		want             []string
	}{
		{"jitter with its seed, then each event in config order", shapeConditions, &seed,
			[]string{"jitter up to 20 ms (seed 99)", "pause at 8s (3s)", "burst at 14s (4s into 1s)"}},
		{"no seed", shapeConditions, nil, []string{"jitter up to 20 ms", "pause at 8s (3s)", "burst at 14s (4s into 1s)"}},
		{"loop: false alone", "\n    loop: false", nil, []string{"each step's window replays the window once"}},
		// Durations print as Span parsed them, not as the file wrote them.
		{"minutes", `
    events:
      - at: 10m
        burst:
          compress: 1m
          into: 5s
      - at: 15m
        pause: 3m`, nil, []string{"burst at 10m0s (1m0s into 5s)", "pause at 15m0s (3m0s)"}},
	} {
		cd := conditionsConfig(t, c.conditions, "[1, 2]").Source.Conditions
		if got := ConditionParts(cd, c.seed); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: ConditionParts = %q, want %q", c.name, got, c.want)
		}
	}
}

// S3, as the planner amended it: a pause whose held records at the highest multiple are
// more than the producer's buffer gets a warning, never a refusal.
func TestFlushWarnings(t *testing.T) {
	const line = "events[0]: the pause holds about 60000 records at 2x, more than Understudy's producer buffers (50000 records, or 32 MB): its flush will queue in Understudy's own producer and show up as send delay"
	pauseAndBurst := conditionsConfig(t, shapeConditions, "[1, 2]").Source.Conditions
	for _, c := range []struct {
		name string
		cd   *config.Conditions
		rate float64
		want []string
	}{
		// 10,000/s × 2x × 3 s. The burst beside it holds nothing.
		{"a 3s pause", pauseAndBurst, 10000, []string{line}},
		{"49,998 records", pauseAndBurst, 8333, nil},
		// The buffer holds 50,000 records: only more than that waits outside it.
		{"exactly 50,000 records", conditionsConfig(t, pauseAt("8s", "5s"), "[1, 2]").Source.Conditions, 5000, nil},
		// A burst holds nothing back, though 10,000/s × 2x × 4 s of compress is 80,000.
		{"a burst", conditionsConfig(t, burstAt("14s", "4s", "1s"), "[1, 2]").Source.Conditions, 10000, nil},
	} {
		if got := flushWarnings(c.cd, []float64{1, 2}, c.rate); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: flushWarnings = %q, want %q", c.name, got, c.want)
		}
	}
}

// preflightConditions on a 5 s warmup and a 20 s step, with multiples [1, 2]. Load accepted
// each config on its own 20-minute step: preflight's timing wins (S5).
func runPreflightConditions(t *testing.T, conditions string, seed uint64, records int64, length time.Duration) (shape, []Check, string, error) {
	t.Helper()
	return runPreflightConditionsOn(t, conditionsConfig(t, conditions, "[1, 2]"), seed, records, length)
}

// runPreflightConditionsOn is runPreflightConditions on a config, mirror's or shadow's.
func runPreflightConditionsOn(t *testing.T, cfg *config.Config, seed uint64, records int64, length time.Duration) (shape, []Check, string, error) {
	t.Helper()
	var out strings.Builder
	e := &engine{o: Options{Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}, Out: &out, Seed: seed},
		r: &Result{}, cfg: cfg}
	sh, err := e.preflightConditions(records, length)
	return sh, e.r.Preflight.Checks, out.String(), err
}

// overWarmup is CheckFit's refusal of a jitter longer than the run's 5 s warmup (FM5-1).
func overWarmup(jitterMs int64) string {
	return fmt.Sprintf("source.conditions.jitterMs: %d ms is longer than the 5s warmup before each step's window: "+
		"a send is up to jitterMs late, so the window's first sends are records from up to jitterMs before it, which a shorter warmup never sends: "+
		"raise tests.keepUp.warmupMinutes to at least 1 or lower jitterMs to at most 5000", jitterMs)
}

// U11, S3, S8, RS-T3c and Review Focus 5.
func TestPreflightConditions(t *testing.T) {
	const tail = "source.conditions.events[0]: ends at %v, in the last tenth of the 20s window (after 18s): its flush or burst would land as the window closes: end it by 18s or lengthen tests.keepUp.stepMinutes"
	const pass201 = "source.conditions.jitterMs: 201 ms is more than a hundredth of the shortest window (one pass at 2x: 20s): " +
		"a pass's last sends, up to jitterMs late, would land after its window, and nothing after the pass stands in for them: " +
		"lower jitterMs to at most 200, lengthen source.window, lower the highest multiple, or set loop: true"
	pause8s := shape{events: []config.Span{{At: 8 * time.Second, Pause: 3 * time.Second}}}
	for _, c := range []struct {
		name, conditions string
		seed             uint64
		records          int64
		length           time.Duration
		checks           []Check
		failed           bool  // the error is the fail check's detail, and the shape is none
		shape            shape // when not failed
		reading          string
		shadow           bool   // a shadow config (Live, no loop), with these multiples ("" is [1, 2])
		multiples        string // shadow only
		noReading        bool   // the output holds no events[0] reading
	}{
		// 1000 records in 10 s is 100/s: S8's reading is in records at each multiple. No
		// jitter, so no seed is drawn.
		{name: "pause at 8s for 3s", conditions: pauseAt("8s", "3s"), records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 8s (3s); keep-up steps only"}}, shape: pause8s,
			reading: "events[0]: pause at 8s for 3s of step time: holds about 300 records at 1x, 600 at 2x"},
		{name: "pause at 15s for 3s ends at 18s, the boundary", conditions: pauseAt("15s", "3s"), records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 15s (3s); keep-up steps only"}},
			shape:  shape{events: []config.Span{{At: 15 * time.Second, Pause: 3 * time.Second}}}},
		{name: "pause at 17s for 2s, which Load accepted", conditions: pauseAt("17s", "2s"), records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "fail", fmt.Sprintf(tail, "19s")}}, failed: true},
		{name: "jitter with Options.Seed", conditions: "\n    jitterMs: 20", seed: 99, records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "jitter up to 20 ms (seed 99); keep-up steps only"}},
			shape:  shape{jitter: replay.Jitter{Seed: 99, Max: 20 * time.Millisecond}}},
		// Options.Seed without jitter is no jitter: the shape's Jitter is zero, seed and all, so
		// loop: false's warmup call, with no events, is the zero Conditions (S6).
		{name: "a pause with Options.Seed and no jitter", conditions: pauseAt("8s", "3s"), seed: 99, records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 8s (3s); keep-up steps only"}}, shape: pause8s},
		{name: "loop: false with Options.Seed and no jitter", conditions: "\n    loop: false", seed: 99, records: 1000, length: 40 * time.Second,
			checks: []Check{{"conditions", "pass", "each step's window replays the window once; keep-up steps only"}},
			shape:  shape{once: true}},
		// 100,000 records in 10 s: the pause holds 60,000 at 2x.
		{name: "a pause past the producer's buffer", conditions: pauseAt("8s", "3s"), records: 100000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 8s (3s); keep-up steps only"},
				{"conditions", "warn", "events[0]: the pause holds about 60000 records at 2x, more than Understudy's producer buffers (50000 records, or 32 MB): its flush will queue in Understudy's own producer and show up as send delay"}},
			shape: pause8s},
		// One pass of a 40 s window at 2x is 20 s: two scrapes fit.
		{name: "loop: false alone", conditions: "\n    loop: false", records: 1000, length: 40 * time.Second,
			checks: []Check{{"conditions", "pass", "each step's window replays the window once; keep-up steps only"}},
			shape:  shape{once: true}},
		// RS-T3c, RS-T4a: CheckFit bounds a burst's compress by the rest of its step, which Load
		// checked against the file's 20-minute step and preflight checks against the run's 20 s.
		{name: "a burst whose compress runs past the step", conditions: burstAt("2s", "19s", "5s"), records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "fail", "source.conditions.events[0].burst: compress (19s) is longer than the 18s left in the 20s window after at (2s): a burst compresses traffic from the rest of its step"}},
			failed: true},
		{name: "a burst whose compress ends with the step", conditions: burstAt("14s", "6s", "1s"), records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "burst at 14s (6s into 1s); keep-up steps only"}},
			shape:  shape{events: []config.Span{{At: 14 * time.Second, Compress: 6 * time.Second, Into: time.Second}}}},
		// A pause has no compress: one past the step gets only the tail's refusal.
		{name: "a pause past the step", conditions: pauseAt("25s", "1s"), records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "fail", fmt.Sprintf(tail, "26s")}}, failed: true},
		// Review Focus 5: no conditions, or loop only, is no check, no line and the zero shape.
		{name: "conditions: {}", conditions: " {}", records: 1000, length: 10 * time.Second},
		{name: "loop: true only", conditions: "\n    loop: true", records: 1000, length: 10 * time.Second},
		{name: "no conditions block", records: 1000, length: 10 * time.Second},
		// Shadow (S3, D8): the step window is the one window, a burst ends when its hold does,
		// and loop means nothing. Records are the sample's over the 20 s step: 800/s. The same
		// burst passes in mirror, where it ends when its sending does.
		{name: "mirror: a burst at 12s, 7s into 1s", conditions: burstAt("12s", "7s", "1s"), records: 16000, length: 20 * time.Second,
			checks: []Check{{"conditions", "pass", "burst at 12s (7s into 1s); keep-up steps only"}},
			shape:  shape{events: []config.Span{{At: 12 * time.Second, Compress: 7 * time.Second, Into: time.Second}}}},
		{name: "shadow: a burst at 12s, 7s into 1s, holds until 19s", shadow: true, conditions: burstAt("12s", "7s", "1s"), records: 16000, length: 20 * time.Second,
			checks: []Check{{"conditions", "fail", fmt.Sprintf(tail, "19s")}}, failed: true},
		{name: "shadow: a pause at 8s for 3s", shadow: true, conditions: pauseAt("8s", "3s"), records: 16000, length: 20 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 8s (3s); keep-up steps only"}}, shape: pause8s,
			reading: "events[0]: pause at 8s for 3s of step time: holds about 2400 records at 1x, 4800 at 2x"},
		// An idle source reads no events: its rate is 0, and the arrival warning says why.
		{name: "shadow: the same pause, nothing arrived", shadow: true, conditions: pauseAt("8s", "3s"), records: 0, length: 20 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 8s (3s); keep-up steps only"}}, shape: pause8s, noReading: true},
		{name: "shadow: the pause's flush is D8's warning, in copies", shadow: true, multiples: "[1, 5]", conditions: pauseAt("1s", "15s"), records: 16000, length: 20 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 1s (15s); keep-up steps only"},
				{"conditions", "warn", "events[0]: the pause holds about 60000 records at 5x, more than Understudy's producer buffers (50000 records, or 32 MB): its flush will queue in Understudy's own producer and show up as send delay"}},
			shape: shape{events: []config.Span{{At: time.Second, Pause: 15 * time.Second}}}},
		// FM5-1: the jitter is checked against the run's 5 s warmup, which wins over the file's
		// 3 minutes that Load accepted it on, in mirror and in shadow.
		{name: "mirror: a jitter of the run's warmup", conditions: "\n    jitterMs: 5000", seed: 99, records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "jitter up to 5000 ms (seed 99); keep-up steps only"}},
			shape:  shape{jitter: replay.Jitter{Seed: 99, Max: 5 * time.Second}}},
		{name: "mirror: a jitter 1 ms past the run's warmup, which Load accepted", conditions: "\n    jitterMs: 5001", seed: 99, records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "fail", overWarmup(5001)}}, failed: true},
		{name: "shadow: a jitter of the run's warmup", shadow: true, conditions: "\n    jitterMs: 5000", seed: 99, records: 16000, length: 20 * time.Second,
			checks: []Check{{"conditions", "pass", "jitter up to 5000 ms (seed 99); keep-up steps only"}},
			shape:  shape{jitter: replay.Jitter{Seed: 99, Max: 5 * time.Second}}},
		{name: "shadow: a jitter 1 ms past the run's warmup, which Load accepted", shadow: true, conditions: "\n    jitterMs: 5001", seed: 99, records: 16000, length: 20 * time.Second,
			checks: []Check{{"conditions", "fail", overWarmup(5001)}}, failed: true},
		// loop: false: one pass of the 40 s window at 2x is 20 s, so the jitter is held to 200 ms,
		// where Load allowed the file's 10-minute window 3 s.
		{name: "loop: false with a hundredth of the pass's jitter", conditions: "\n    jitterMs: 200\n    loop: false", seed: 99, records: 1000, length: 40 * time.Second,
			checks: []Check{{"conditions", "pass", "jitter up to 200 ms (seed 99), each step's window replays the window once; keep-up steps only"}},
			shape:  shape{jitter: replay.Jitter{Seed: 99, Max: 200 * time.Millisecond}, once: true}},
		{name: "loop: false with 1 ms past a hundredth of the pass, which Load accepted", conditions: "\n    jitterMs: 201\n    loop: false", seed: 99, records: 1000, length: 40 * time.Second,
			checks: []Check{{"conditions", "fail", pass201}}, failed: true},
	} {
		cfg := conditionsConfig(t, c.conditions, "[1, 2]")
		if c.shadow {
			cfg = shadowConditionsConfig(t, c.conditions, cmp.Or(c.multiples, "[1, 2]"))
		}
		sh, checks, out, err := runPreflightConditionsOn(t, cfg, c.seed, c.records, c.length)
		if !reflect.DeepEqual(checks, c.checks) {
			t.Errorf("%s: checks = %q, want %q", c.name, checks, c.checks)
		}
		switch {
		case c.failed && (err == nil || err.Error() != c.checks[0].Detail):
			t.Errorf("%s: error = %v, want the fail check's detail, once", c.name, err)
		case !c.failed && err != nil:
			t.Errorf("%s: error = %v", c.name, err)
		}
		if !reflect.DeepEqual(sh, c.shape) {
			t.Errorf("%s: shape = %+v, want %+v", c.name, sh, c.shape)
		}
		if c.reading != "" && !strings.Contains(out, c.reading) {
			t.Errorf("%s: output lacks %q:\n%s", c.name, c.reading, out)
		}
		if c.noReading && strings.Contains(out, "events[0]") {
			t.Errorf("%s: output has an events[0] reading, want none:\n%s", c.name, out)
		}
		if len(c.checks) == 0 && out != "" {
			t.Errorf("%s: output = %q, want none", c.name, out)
		}
	}

	// R8: with jitter and no Options.Seed, a seed is drawn per run and masked to 53 bits. It is
	// 0 with a chance of 2^-53, which would fail this test.
	sh, checks, _, err := runPreflightConditions(t, "\n    jitterMs: 20", 0, 1000, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if s := sh.jitter.Seed; s == 0 || s >= 1<<53 {
		t.Errorf("drawn seed = %d, want one in [1, 2^53)", s)
	}
	want := []Check{{"conditions", "pass", fmt.Sprintf("jitter up to 20 ms (seed %d); keep-up steps only", sh.jitter.Seed)}}
	if !reflect.DeepEqual(checks, want) {
		t.Errorf("checks = %q, want %q", checks, want)
	}

	// FM5-2: a jitter that wraps a duration never reaches a step, or the conditions line. Load
	// refuses these; preflight, handed one anyway, refuses it against the run's warmup in
	// milliseconds, before any duration is made.
	for _, j := range []int{9223372036855, 18446744073710} {
		for _, cfg := range []*config.Config{conditionsConfig(t, "\n    jitterMs: 1", "[1, 2]"), shadowConditionsConfig(t, "\n    jitterMs: 1", "[1, 2]")} {
			cfg.Source.Conditions.JitterMs = j
			sh, checks, out, err := runPreflightConditionsOn(t, cfg, 99, 1000, 10*time.Second)
			detail := fmt.Sprintf("source.conditions.jitterMs: %d ms is longer than the 5s warmup before each step's window: "+
				"a send is up to jitterMs late, so the window's first sends are records from up to jitterMs before it, which a shorter warmup never sends: "+
				"lower jitterMs to at most 5000: no warmup is that long (warmupMinutes' maximum is 153722867)", j)
			if want := []Check{{"conditions", "fail", detail}}; !reflect.DeepEqual(checks, want) || err == nil || err.Error() != detail {
				t.Errorf("%s, jitterMs %d: checks = %q, error %v; want %q", cfg.Source.Mode, j, checks, err, want)
			}
			if !reflect.DeepEqual(sh, shape{}) || strings.Contains(out, "jitter up to") {
				t.Errorf("%s, jitterMs %d: shape %+v, output %q; want no shape and no jitter claimed", cfg.Source.Mode, j, sh, out)
			}
		}
	}
}

// S3: a step that didn't pass names each pause's flush, after the judge's reasons. The judge
// is unchanged: the status never moves, and a pass gets nothing. The reason says what the
// pause did, named by its at; only a hold past the producer's 50,000-record buffer says the
// flush queued in Understudy's own producer, so a small flush, a replay error or a cluster's
// failure never reads as Understudy's queueing (final review I1).
func TestFlushReason(t *testing.T) {
	const big = "the pause at 4s held about 60000 records and flushed them at its end, more than Understudy's producer buffers (50000 records), so the flush queued in Understudy's own producer: send delay p99 1840 ms"
	delay, small := hdr.Latency{OK: true, P99: 1840}, hdr.Latency{OK: true, P99: 12.6}
	pause := func(n int64) replay.Realized { return replay.Realized{Kind: "pause", Records: n} }
	burst := replay.Realized{Kind: "burst", Records: 80000} // a burst holds nothing back, whatever it sent
	at := func(d time.Duration) config.Span { return config.Span{At: d, Pause: 10 * time.Second} }
	burstAt := config.Span{At: 30 * time.Second, Compress: 4 * time.Second, Into: time.Second}
	judged := []string{"E2E p99 900.0 ms is over the 100 ms threshold", "request handlers 10% idle on broker 1 (below 20%)"}
	for _, c := range []struct {
		name    string
		v       StepVerdict
		spans   []config.Span
		events  []replay.Realized
		delay   hdr.Latency
		reasons []string
	}{
		{"fail: the flush last, the judge's reasons kept", StepVerdict{Status: "fail", Reasons: judged},
			[]config.Span{at(4 * time.Second), burstAt}, []replay.Realized{pause(60000), burst}, delay, append(slices.Clone(judged), big)},
		{"a small flush on a failed step: what the pause did, not the producer", StepVerdict{Status: "fail", Reasons: judged},
			[]config.Span{at(15 * time.Minute)}, []replay.Realized{pause(300)}, small,
			append(slices.Clone(judged), "the pause at 15m0s held about 300 records and flushed them at its end: send delay p99 13 ms")},
		{"inconclusive from a replay error: factual only", StepVerdict{Status: "inconclusive", Reasons: []string{"replay error: read: EOF"}},
			[]config.Span{at(8 * time.Second)}, []replay.Realized{pause(1200)}, small,
			[]string{"replay error: read: EOF", "the pause at 8s held about 1200 records and flushed them at its end: send delay p99 13 ms"}},
		{"failed on under-replicated partitions: factual only", StepVerdict{Status: "fail", Reasons: []string{"2 under-replicated partitions on broker 1"}},
			[]config.Span{at(8 * time.Second)}, []replay.Realized{pause(1200)}, small,
			[]string{"2 under-replicated partitions on broker 1", "the pause at 8s held about 1200 records and flushed them at its end: send delay p99 13 ms"}},
		{"inconclusive past the buffer", StepVerdict{Status: "inconclusive", Reasons: []string{"no E2E was measured"}},
			[]config.Span{at(4 * time.Second)}, []replay.Realized{pause(60000)}, delay, []string{"no E2E was measured", big}},
		// The buffer's edge: 50,000 fit in it, 50,001 don't.
		{"50000 held: the buffer holds them", StepVerdict{Status: "fail"}, []config.Span{at(4 * time.Second)}, []replay.Realized{pause(50000)}, delay,
			[]string{"the pause at 4s held about 50000 records and flushed them at its end: send delay p99 1840 ms"}},
		{"50001 held: one past the buffer", StepVerdict{Status: "fail"}, []config.Span{at(4 * time.Second)}, []replay.Realized{pause(50001)}, delay,
			[]string{"the pause at 4s held about 50001 records and flushed them at its end, more than Understudy's producer buffers (50000 records), so the flush queued in Understudy's own producer: send delay p99 1840 ms"}},
		{"pass: unchanged", StepVerdict{Status: "pass"}, []config.Span{at(4 * time.Second)}, []replay.Realized{pause(60000)}, delay, nil},
		{"a pause that held nothing", StepVerdict{Status: "fail", Reasons: judged}, []config.Span{at(4 * time.Second)}, []replay.Realized{pause(0)}, delay, judged},
		{"only a burst", StepVerdict{Status: "fail", Reasons: judged}, []config.Span{burstAt}, []replay.Realized{burst}, delay, judged},
		{"no send delay measured", StepVerdict{Status: "fail"}, []config.Span{at(4 * time.Second)}, []replay.Realized{pause(60000)}, hdr.Latency{P99: 1840},
			[]string{"the pause at 4s held about 60000 records and flushed them at its end, more than Understudy's producer buffers (50000 records), so the flush queued in Understudy's own producer: send delay p99 n/a"}},
		// One reason per pause that held records, in config order, each named by its at: two
		// pauses that held the same count still read apart. The delay to whole ms.
		{"two pauses, the same count", StepVerdict{Status: "inconclusive"}, []config.Span{at(8 * time.Second), burstAt, at(40 * time.Second)},
			[]replay.Realized{pause(300), burst, pause(300)}, small, []string{
				"the pause at 8s held about 300 records and flushed them at its end: send delay p99 13 ms",
				"the pause at 40s held about 300 records and flushed them at its end: send delay p99 13 ms"}},
	} {
		got := flushReason(c.v, c.spans, c.events, c.delay)
		if got.Status != c.v.Status {
			t.Errorf("%s: status = %q, want %q: attribution never changes it", c.name, got.Status, c.v.Status)
		}
		if !reflect.DeepEqual(got.Reasons, c.reasons) {
			t.Errorf("%s: reasons =\n  %q\nwant\n  %q", c.name, got.Reasons, c.reasons)
		}
	}
}

// U15, R16 and Review Focus 5: the verdict line names the conditions last. Without them it is
// verdictLine's own, byte for byte; with no step, it is "No keep-up step ran." alone.
func TestKeepUpVerdictSuffix(t *testing.T) {
	p99 := func(s Step, ms float64) Step { s.E2E.E2E = consume.Latency{OK: true, P99: ms}; return s }
	ladders := [][]Step{ // TestCapacityAndVerdict's: every branch of verdictLine but the throttle
		{p99(stepWith(1, "pass", false), 8), p99(stepWith(5, "pass", false), 31.5)},
		{p99(stepWith(3, "pass", false), 12), p99(stepWith(5, "fail", false), 400), p99(stepWith(4, "pass", true), 19.25), p99(stepWith(4.5, "fail", true), 300)},
		{{Multiple: 1, Verdict: StepVerdict{Status: "fail", Reasons: []string{"E2E p99 150.0 ms is over the 100 ms threshold"}}}},
		{{Multiple: 1, Verdict: StepVerdict{Status: "inconclusive", Reasons: []string{"no E2E was measured"}}}},
		{p99(stepWith(1, "pass", false), 8), {Multiple: 2, Verdict: StepVerdict{Status: "inconclusive", Reasons: []string{"host steal 8.0% on n: the host was contended"}}}},
	}
	looped := true
	unset := []struct {
		name string
		cd   *config.Conditions
	}{
		{"conditions: {}, loop defaulted by Load", conditionsConfig(t, " {}", "[1, 2]").Source.Conditions},
		{"loop: true", &config.Conditions{Loop: &looped}},
		{"no conditions block", nil},
	}
	set := []struct{ name, conditions, suffix string }{
		{"jitter, a burst and a pause", shapeConditions, " Steps ran under source.conditions: jitter up to 20 ms, a burst and a pause."},
		{"loop: false alone", "\n    loop: false", " Steps ran under source.conditions: the window replayed once per step."},
		{"two pauses", pauseAt("8s", "3s") + "\n      - at: 12s\n        pause: 1s", " Steps ran under source.conditions: 2 pauses."},
		{"two parts", "\n    jitterMs: 5\n    loop: false", " Steps ran under source.conditions: jitter up to 5 ms and the window replayed once per step."},
		{"every kind, counted", `
    jitterMs: 20
    loop: false
    events:
      - at: 10s
        burst:
          compress: 4s
          into: 1s
      - at: 20s
        burst:
          compress: 4s
          into: 1s
      - at: 30s
        pause: 2s
      - at: 40s
        pause: 2s
      - at: 50s
        pause: 2s`, " Steps ran under source.conditions: jitter up to 20 ms, 2 bursts, 3 pauses and the window replayed once per step."},
	}
	for i, steps := range ladders {
		want := verdictLine(steps)
		for _, c := range unset {
			if got := keepUpVerdict(steps, c.cd); got != want {
				t.Errorf("ladder %d, %s:\n got %q\nwant %q", i, c.name, got, want)
			}
		}
		for _, c := range set {
			if got := keepUpVerdict(steps, conditionsConfig(t, c.conditions, "[1, 2]").Source.Conditions); got != want+c.suffix {
				t.Errorf("ladder %d, %s:\n got %q\nwant %q", i, c.name, got, want+c.suffix)
			}
		}
	}
	for _, c := range set {
		if got := keepUpVerdict(nil, conditionsConfig(t, c.conditions, "[1, 2]").Source.Conditions); got != "⚠️ No keep-up step ran." {
			t.Errorf("no step, %s: %q, want no suffix", c.name, got)
		}
	}
}

// R16: the terminal line after keep-up's opening line, or none without conditions.
// Final review I2: keep-up's opening terminal line says what a step replays. Looped, a step's
// window is stepMinutes; with loop: false it is one pass of the source window at the step's
// multiple, so the line never names a window length loop: false doesn't run.
func TestKeepUpStepsText(t *testing.T) {
	tm := Timing{Warmup: 12 * time.Second, Step: 20 * time.Second}
	once := false
	for _, c := range []struct {
		name string
		sh   shape
		want string
	}{
		{"no conditions", shape{}, "steps of 12s warmup + 20s window"},
		{"looped, with events", newShape(conditionsConfig(t, shapeConditions, "[1, 2]").Source.Conditions, 1), "steps of 12s warmup + 20s window"},
		{"loop: false", newShape(&config.Conditions{Loop: &once}, 0), "steps of 12s warmup + one pass of the window at the step's multiple"},
	} {
		if got := c.sh.steps(tm); got != c.want {
			t.Errorf("%s: steps = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestConditionsLine(t *testing.T) {
	seed := uint64(99)
	const want = "keep-up: conditions on every step, timed from each window's start: jitter up to 20 ms (seed 99), pause at 8s (3s), burst at 14s (4s into 1s); catch-up and broker-loss replay without them"
	if got := conditionsLine(conditionsConfig(t, shapeConditions, "[1, 2]").Source.Conditions, &seed); got != want {
		t.Errorf("conditionsLine =\n  %q\nwant\n  %q", got, want)
	}
	looped := true
	for _, c := range []struct {
		name string
		cd   *config.Conditions
	}{
		{"conditions: {}", conditionsConfig(t, " {}", "[1, 2]").Source.Conditions},
		{"loop: true", &config.Conditions{Loop: &looped}},
		{"no conditions block", nil},
	} {
		if got := conditionsLine(c.cd, &seed); got != "" {
			t.Errorf("%s: conditionsLine = %q, want none", c.name, got)
		}
	}
}
