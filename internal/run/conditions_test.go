package run

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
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

// U14: catch-up, broker-loss and no-loss's drain replay the session's window, which loops
// and carries no conditions. sessionWindow takes no config, so a config's loop: false can't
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
	var out strings.Builder
	e := &engine{o: Options{Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}, Out: &out, Seed: seed},
		r: &Result{}, cfg: conditionsConfig(t, conditions, "[1, 2]")}
	sh, err := e.preflightConditions(records, length)
	return sh, e.r.Preflight.Checks, out.String(), err
}

// U11, S3, S8, RS-T3c and Review Focus 5.
func TestPreflightConditions(t *testing.T) {
	const tail = "source.conditions.events[0]: ends at %v, in the last tenth of the 20s window (after 18s): its flush or burst would land as the window closes"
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
		// 100,000 records in 10 s: the pause holds 60,000 at 2x.
		{name: "a pause past the producer's buffer", conditions: pauseAt("8s", "3s"), records: 100000, length: 10 * time.Second,
			checks: []Check{{"conditions", "pass", "pause at 8s (3s); keep-up steps only"},
				{"conditions", "warn", "events[0]: the pause holds about 60000 records at 2x, more than Understudy's producer buffers (50000 records, or 32 MB): its flush will queue in Understudy's own producer and show up as send delay"}},
			shape: pause8s},
		// One pass of a 40 s window at 2x is 20 s: two scrapes fit.
		{name: "loop: false alone", conditions: "\n    loop: false", records: 1000, length: 40 * time.Second,
			checks: []Check{{"conditions", "pass", "each step's window replays the window once; keep-up steps only"}},
			shape:  shape{once: true}},
		// RS-T3c: Load bounds a burst's end, not its compress.
		{name: "a burst whose compress runs past the step", conditions: burstAt("2s", "2562047h", "5s"), records: 1000, length: 10 * time.Second,
			checks: []Check{{"conditions", "fail", "source.conditions.events[0].burst: compress (2562047h0m0s) is longer than the 18s left in the 20s window after at (2s): a burst compresses traffic from the rest of its step"}},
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
	} {
		sh, checks, out, err := runPreflightConditions(t, c.conditions, c.seed, c.records, c.length)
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
}
