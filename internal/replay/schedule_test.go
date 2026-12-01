package replay

import (
	"strings"
	"testing"
	"time"
)

var from = time.Date(2026, 10, 31, 21, 0, 0, 0, time.UTC)

func sched(multiple float64, loop bool) Schedule {
	return Schedule{From: from, Length: 10 * time.Minute, Multiple: multiple, Loop: loop}
}

// Hand-worked: a record recorded 60 s into a 10-minute window.
func TestScheduleCompressesTimeByTheMultiple(t *testing.T) {
	at := from.Add(60 * time.Second)
	cases := []struct {
		multiple float64
		pass     int
		want     time.Duration
	}{
		{1, 0, 60 * time.Second},   // 1x: the original timing
		{2, 0, 30 * time.Second},   // 60 s / 2
		{5, 0, 12 * time.Second},   // 60 s / 5
		{2, 1, 330 * time.Second},  // second pass: (600 s + 60 s) / 2
		{3, 0, 20 * time.Second},   // 60 s / 3
		{1.5, 0, 40 * time.Second}, // 60 s / 1.5
		{5, 2, 252 * time.Second},  // (1200 s + 60 s) / 5
	}
	for _, c := range cases {
		if got := sched(c.multiple, true).At(at, c.pass); got != c.want {
			t.Errorf("%gx pass %d: At = %v, want %v", c.multiple, c.pass, got, c.want)
		}
	}
	// A record stamped before the window start (producers' clocks disagree) goes first.
	if got := sched(2, false).At(from.Add(-time.Second), 0); got != 0 {
		t.Errorf("record before the window: At = %v, want 0", got)
	}
}

func TestSchedulePeriodAndCoverage(t *testing.T) {
	s := sched(5, false)
	if s.Period() != 2*time.Minute {
		t.Errorf("10-minute window at 5x: period = %v, want 2m", s.Period())
	}
	// A 2-minute step fits in one pass; a 3-minute one doesn't, unless the window loops.
	if err := s.Check(2 * time.Minute); err != nil {
		t.Errorf("a step as long as the period must fit: %v", err)
	}
	err := s.Check(3 * time.Minute)
	if err == nil || !strings.Contains(err.Error(), "at 5x the 10m0s window lasts 2m0s, but the step needs 3m0s: lengthen source.window or set source.conditions.loop") {
		t.Errorf("Check(3m) = %v", err)
	}
	if err := sched(5, true).Check(time.Hour); err != nil {
		t.Errorf("a looping window covers any step: %v", err)
	}
	if got := sched(5, true).Passes(5 * time.Minute); got != 3 {
		t.Errorf("passes for a 5m step at a 2m period = %d, want 3", got)
	}
	if got := sched(5, true).Passes(4 * time.Minute); got != 2 {
		t.Errorf("passes for a 4m step at a 2m period = %d, want 2 (exact fit)", got)
	}
}

// Every step replays the same traffic: its measured window must hold at least one whole
// pass of the window, even at the lowest multiple. A longer window would leave the low
// steps replaying only its beginning.
func TestEveryStepCoversTheWholeWindow(t *testing.T) {
	s := sched(1, true) // a 10-minute window
	if err := s.CheckSameTraffic(10*time.Minute, 1); err != nil {
		t.Errorf("a 10-minute step covers a 10-minute window at 1x: %v", err)
	}
	if err := s.CheckSameTraffic(5*time.Minute, 2); err != nil {
		t.Errorf("at a lowest multiple of 2x, 5 minutes is a whole pass: %v", err)
	}
	err := s.CheckSameTraffic(5*time.Minute, 1)
	if err == nil || !strings.Contains(err.Error(), "at 1x one pass of the 10m0s window takes 10m0s, longer than the 5m0s step: steps would replay different parts of it. Make source.window just the peak") {
		t.Errorf("CheckSameTraffic(5m, 1x) = %v", err)
	}
}

// Within a partition, records go out in their log order even when their timestamps
// don't increase: a later offset is never sent before an earlier one.
func TestPartitionOrderWinsOverTimestamps(t *testing.T) {
	var p PartitionClock
	got := []time.Duration{p.Next(10 * time.Second), p.Next(4 * time.Second), p.Next(12 * time.Second), p.Next(12 * time.Second)}
	want := []time.Duration{10 * time.Second, 10 * time.Second, 12 * time.Second, 12 * time.Second}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("send times = %v, want %v", got, want)
		}
	}
}
