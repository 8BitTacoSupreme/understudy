package replay

import (
	"strings"
	"testing"
	"time"
)

// ex is the spec's hand-worked example: a burst at 60 s (60 s of traffic into 10 s), then a
// pause at 120 s for 30 s. The burst brings 50 s forward, so the pause's schedule span is
// [170 s, 200 s).
var ex = []Event{
	{At: 60 * time.Second, Compress: 60 * time.Second, Into: 10 * time.Second},
	{At: 120 * time.Second, Pause: 30 * time.Second},
}

// U1: the spec's table, in seconds.
func TestTimelineT(t *testing.T) {
	tl := NewTimeline(ex)
	cases := []struct {
		y, want time.Duration
		event   int
	}{
		{0, 0, -1}, {59, 59, -1}, // before every event
		{60, 60, 0}, {66, 61, 0}, {90, 65, 0}, {114, 69, 0}, // the burst: 60 + (y − 60) × 10/60
		{120, 70, -1}, {150, 100, -1}, {169, 119, -1}, // 50 s earlier
		{170, 150, 1}, {185, 150, 1}, {199, 150, 1}, // held to the pause's end
		{200, 150, -1}, {230, 180, -1}, // continuous after it
	}
	for _, c := range cases {
		got, ev := tl.T(c.y * time.Second)
		if got != c.want*time.Second || ev != c.event {
			t.Errorf("T(%v) = %v, event %d; want %v, event %d", c.y*time.Second, got, ev, c.want*time.Second, c.event)
		}
	}
}

// U2: events are step time, after the multiple: a record's schedule time is At's, and T maps
// it with the events where they are, whatever the multiple.
func TestTimelineIsStepTime(t *testing.T) {
	cases := []struct {
		name     string
		in       time.Duration // into the recorded window
		multiple float64
		pass     int
		want     time.Duration
	}{
		{"180 s in at 2x, pass 0: x is 90 s, in the burst", 180 * time.Second, 2, 0, 65 * time.Second},
		{"180 s in at 1x: x is 180 s, held by the pause", 180 * time.Second, 1, 0, 150 * time.Second},
		{"60 s in at 2x, pass 1: x is 330 s, past both", 60 * time.Second, 2, 1, 280 * time.Second},
	}
	for _, c := range cases {
		s := sched(c.multiple, true)
		s.Timeline = NewTimeline(ex)
		if got, _ := s.Timeline.T(s.At(from.Add(c.in), c.pass)); got != c.want {
			t.Errorf("%s: sent at %v, want %v", c.name, got, c.want)
		}
	}
}

// U3: In is T's inverse on its rising parts. In a pause's step span it is the pause's
// schedule start: the records held there are due later.
func TestTimelineIn(t *testing.T) {
	tl := NewTimeline(ex)
	for _, c := range []struct{ t, want time.Duration }{
		{30, 30}, {65, 90}, {70, 120}, {100, 150}, {130, 170}, {150, 200}, {200, 250},
	} {
		if got := tl.In(c.t * time.Second); got != c.want*time.Second {
			t.Errorf("In(%v) = %v, want %v", c.t*time.Second, got, c.want*time.Second)
		}
	}
}

// U3: a looped call needs the passes its step uses in schedule time, In(step); a call that
// doesn't loop makes one pass.
func TestPassesFollowTheTimeline(t *testing.T) {
	plain := sched(5, true) // a 10-minute window at 5x: a 2m0s period
	burst := sched(5, true)
	burst.Timeline = NewTimeline(ex[:1])
	cases := []struct {
		name string
		s    Schedule
		step time.Duration
		want int
	}{
		{"4m0s, looped, no events", plain, 4 * time.Minute, 2},
		{"4m0s, looped, the burst (In 4m50s)", burst, 4 * time.Minute, 3},
		{"23m0s, looped, no events", plain, 23 * time.Minute, 12},
		{"23m0s, looped, the burst (In 23m50s)", burst, 23 * time.Minute, 12},
		{"2m0.02s, not looped (2 if Loop is ignored)", sched(5, false), 2*time.Minute + 20*time.Millisecond, 1},
	}
	for _, c := range cases {
		if got := c.s.Passes(c.step); got != c.want {
			t.Errorf("%s: Passes = %d, want %d", c.name, got, c.want)
		}
	}
}

// U4: a call that doesn't loop lasts one pass in step time, T(Period), plus its jitter.
func TestOncePassLengthAndCheck(t *testing.T) {
	s := sched(5, false)
	s.Timeline = NewTimeline([]Event{{At: 30 * time.Second, Compress: 30 * time.Second, Into: 10 * time.Second}})
	s.JitterMax = 20 * time.Millisecond
	if got := s.PassLength(); got != 100*time.Second {
		t.Errorf("PassLength = %v, want 1m40s (2m0s less the 20 s the burst brings forward)", got)
	}
	if err := s.Check(100*time.Second + 20*time.Millisecond); err != nil {
		t.Errorf("one pass plus the jitter must fit: %v", err)
	}
	err := s.Check(100*time.Second + 21*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "at 5x the 10m0s window lasts 1m40.02s, but the step needs 1m40.021s") {
		t.Errorf("Check(1m40.021s) = %v", err)
	}
	s.Loop = true
	if err := s.Check(time.Hour); err != nil {
		t.Errorf("a looping window covers any step: %v", err)
	}
}

// Review Focus 1: an event at the very start, two events that touch, and no events.
func TestTimelineBoundaries(t *testing.T) {
	type row struct {
		y, want time.Duration
		event   int
	}
	check := func(name string, tl Timeline, rows []row) {
		t.Helper()
		for _, r := range rows {
			if got, ev := tl.T(r.y); got != r.want || ev != r.event {
				t.Errorf("%s: T(%v) = %v, event %d; want %v, event %d", name, r.y, got, ev, r.want, r.event)
			}
		}
	}
	s := time.Second
	pause := NewTimeline([]Event{{At: 0, Pause: 2 * s}})
	check("a pause at 0 holds from the first record", pause, []row{
		{0, 2 * s, 0}, {ms(1999), 2 * s, 0}, {2 * s, 2 * s, -1}, {3 * s, 3 * s, -1},
	})
	for _, c := range []struct{ t, want time.Duration }{{s, 0}, {2 * s, 2 * s}} {
		if got := pause.In(c.t); got != c.want {
			t.Errorf("a pause at 0: In(%v) = %v, want %v", c.t, got, c.want)
		}
	}
	check("a burst at 0 compresses at once", NewTimeline([]Event{{At: 0, Compress: 6 * s, Into: 2 * s}}), []row{
		{0, 0, 0}, {3 * s, s, 0}, {6 * s, 2 * s, -1}, {7 * s, 3 * s, -1},
	})
	check("a pause, then a burst at its end", NewTimeline([]Event{{At: 5 * s, Pause: 2 * s}, {At: 7 * s, Compress: 4 * s, Into: s}}), []row{
		{ms(6900), 7 * s, 0}, {7 * s, 7 * s, 1}, {9 * s, ms(7500), 1}, {11 * s, 8 * s, -1}, {12 * s, 9 * s, -1},
	})
	var zero Timeline
	for _, y := range []time.Duration{0, time.Nanosecond, time.Hour} {
		if got, ev := zero.T(y); got != y || ev != -1 {
			t.Errorf("the zero Timeline: T(%v) = %v, event %d; want %v, event -1", y, got, ev, y)
		}
		if got := zero.In(y); got != y {
			t.Errorf("the zero Timeline: In(%v) = %v, want %v", y, got, y)
		}
	}
}

// S6, U9: with no conditions a due time is today's, byte for byte, across a pass boundary.
// want was taken from 124c8db's start.Add(clock.Next(s.At(rec.Timestamp, pass))), with one
// clock throughout.
func TestPlainSendTimeIsTodays(t *testing.T) {
	s := Schedule{From: from, Length: 10 * time.Minute, Multiple: 3, Loop: true}
	start := time.Date(2026, 12, 22, 12, 0, 0, 123456789, time.UTC)
	clock := &PartitionClock{}
	k := []shaper{{s: s, pass: 0}, {s: s, pass: 1}}
	for i, c := range []struct {
		in   time.Duration // ts − From
		pass int
		want time.Duration
	}{
		{-1000000000, 0, 0}, // stamped before From: goes first
		{1, 0, 0},
		{7000001, 0, 2333333},
		{299999999999, 0, 99999999999},
		{200000000000, 0, 99999999999}, // stamped earlier than the record ahead: held behind it
		{599999999999, 0, 199999999999},
		{0, 1, 200000000000}, // the pass boundary
		{1, 1, 200000000000},
		{333333333333, 1, 311111111111},
	} {
		due, ev := k[c.pass].sendTime(start, clock, from.Add(c.in), int64(i))
		if got := due.Sub(start); got != c.want || ev != -1 {
			t.Errorf("row %d (ts − From %d ns, pass %d): due start + %d ns, event %d; want start + %d ns, event -1",
				i+1, int64(c.in), c.pass, int64(got), ev, int64(c.want))
		}
	}
}

// U8, golden: computed once and frozen. The mix is ours (FNV-1a and splitmix64), so these
// are the same on every GOARCH, s390x's big-endian included (make test-s390x).
func TestJitterDrawIsFrozen(t *testing.T) {
	th := topicHash("t")
	if th != 0xaf63e94c860202a3 {
		t.Errorf(`topicHash("t") = %#x, want 0xaf63e94c860202a3`, th)
	}
	j := Jitter{Seed: 1, Max: 20 * time.Millisecond}
	for off, want := range []time.Duration{5460, 18944, 17111, 3513, 5171} {
		if got := j.draw(th, 0, int64(off), 0); got != want*time.Microsecond {
			t.Errorf("seed 1, t/0/%d, pass 0: draw = %v, want %v", off, got, want*time.Microsecond)
		}
	}
	if got := j.draw(th, 0, 0, 1); got != 3255*time.Microsecond {
		t.Errorf("seed 1, t/0/0, pass 1: draw = %v, want 3.255ms", got)
	}
}

// U8: the draw is uniform over [0, Max] in whole microseconds, both ends included, and a
// function of (seed, topic, partition, offset, pass) only.
func TestJitterDraw(t *testing.T) {
	th := topicHash("t")
	j := Jitter{Seed: 42, Max: 20 * time.Millisecond}
	zeros, tops := 0, 0
	for i := range 100_000 {
		d := j.draw(th, int32(i%6), int64(i), i%3)
		if d < 0 || d > j.Max || d%time.Microsecond != 0 {
			t.Fatalf("draw %d = %v: want a whole µs in [0, %v]", i, d, j.Max)
		}
		switch d {
		case 0:
			zeros++
		case j.Max:
			tops++
		}
	}
	if zeros == 0 || tops == 0 {
		t.Errorf("100,000 draws: %d were 0 and %d were %v; the range is inclusive, so both must occur", zeros, tops, j.Max)
	}
	if got := (Jitter{Seed: 42}).draw(th, 1, 2, 0); got != 0 {
		t.Errorf("Max 0: draw = %v, want 0", got)
	}
	if a, b := j.draw(th, 3, 77, 2), j.draw(th, 3, 77, 2); a != b {
		t.Errorf("the same record drew %v, then %v", a, b)
	}
	seven := Jitter{Seed: 7, Max: 20 * time.Millisecond}.draw(th, 0, 0, 0)
	eight := Jitter{Seed: 8, Max: 20 * time.Millisecond}.draw(th, 0, 0, 0)
	if seven != 17536*time.Microsecond || eight != 11426*time.Microsecond {
		t.Errorf("t/0/0, pass 0: seed 7 drew %v and seed 8 drew %v; want 17.536ms and 11.426ms", seven, eight)
	}
}
