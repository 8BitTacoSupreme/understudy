package replay

import (
	"fmt"
	"time"
)

// Schedule maps recorded timestamps to send times for one keep-up step (ADR-0004): a
// record recorded at t is sent at step start + (t − From) / Multiple. Replaying the same
// window at the same multiple is the same absolute load on every platform.
type Schedule struct {
	From     time.Time     // source.window.from
	Length   time.Duration // source.window.to − From
	Multiple float64
	Loop     bool // source.conditions.loop: replay the window again when it runs out
}

// At is how long after the step starts a record recorded at ts is sent, in pass pass
// (0 is the first time through the window). A record stamped before From goes first.
func (s Schedule) At(ts time.Time, pass int) time.Duration {
	off := max(ts.Sub(s.From), 0)
	return time.Duration(float64(off+time.Duration(pass)*s.Length) / s.Multiple)
}

// Period is how long one pass through the window takes at this multiple.
func (s Schedule) Period() time.Duration {
	return time.Duration(float64(s.Length) / s.Multiple)
}

// Passes is how many passes a step of length step needs. Config guarantees a window of
// positive length and a positive multiple, so the period is never zero.
func (s Schedule) Passes(step time.Duration) int {
	p := s.Period()
	n := int(step / p)
	if step%p != 0 {
		n++
	}
	return n
}

// Check refuses a step longer than the window can cover, unless the window loops.
func (s Schedule) Check(step time.Duration) error {
	if s.Loop || step <= s.Period() {
		return nil
	}
	return fmt.Errorf("at %gx the %v window lasts %v, but the step needs %v: lengthen source.window or set source.conditions.loop",
		s.Multiple, s.Length, s.Period(), step)
}

// CheckSameTraffic refuses a window whose single pass at the lowest multiple is longer than
// a step's measured window: the steps would then replay different parts of the window, and
// "sustains 3x" would compare different traffic. Keep-up replays the same window at every
// step, looping it to fill the step.
func (s Schedule) CheckSameTraffic(step time.Duration, lowest float64) error {
	s.Multiple = lowest
	if s.Period() <= step {
		return nil
	}
	return fmt.Errorf("at %gx one pass of the %v window takes %v, longer than the %v step: steps would replay different parts of it. Make source.window just the peak",
		lowest, s.Length, s.Period(), step)
}

// PartitionClock keeps one partition's records in log order: a record is never sent
// before the record ahead of it, even when its timestamp is earlier.
type PartitionClock struct{ last time.Duration }

// Next is the send time for the partition's next record, scheduled at at.
func (p *PartitionClock) Next(at time.Duration) time.Duration {
	at = max(at, p.last)
	p.last = at
	return at
}
