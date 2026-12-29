package replay

import (
	"hash/fnv"
	"sync"
	"time"
)

// Event is one burst or pause in a replayer call's step time (Rulings R3, R6): At counts
// from the call's start. A pause has Pause > 0; a burst has Compress > Into > 0. Events are
// sorted by At and don't overlap: config checks it.
type Event struct{ At, Pause, Compress, Into time.Duration }

// Timeline is the spec's T. The zero Timeline is the identity.
type Timeline struct{ ev []Event }

// NewTimeline copies events.
func NewTimeline(events []Event) Timeline {
	return Timeline{ev: append([]Event(nil), events...)}
}

// T is when a record at schedule time y is sent, in step time, and the index of the event
// whose schedule span holds y (-1: none).
//
// g is the schedule time the bursts so far brought forward. Event i covers the schedule
// span from its At + g. A burst maps its span linearly onto [At, At+Into); a pause maps
// its span to the single instant At+Pause, where the records it held are flushed. The
// products are in float64: (y−s) × Into in nanoseconds overflows int64.
func (tl Timeline) T(y time.Duration) (time.Duration, int) {
	var g time.Duration
	for i, e := range tl.ev {
		s := e.At + g // the event's schedule span starts here
		if y < s {
			return y - g, -1
		}
		if e.Pause > 0 {
			if y < s+e.Pause {
				return e.At + e.Pause, i
			}
			continue
		}
		if y < s+e.Compress {
			return e.At + time.Duration(float64(y-s)*float64(e.Into)/float64(e.Compress)), i
		}
		g += e.Compress - e.Into
	}
	return y - g, -1
}

// In is the schedule time a call has used by step time t: T's inverse on its rising parts.
// In a pause's step span it is the pause's schedule start: the records held there are due
// at its end.
func (tl Timeline) In(t time.Duration) time.Duration {
	var g time.Duration
	for _, e := range tl.ev {
		if t < e.At {
			return t + g
		}
		if e.Pause > 0 {
			if t < e.At+e.Pause {
				return e.At + g
			}
			continue
		}
		if t < e.At+e.Into {
			return e.At + g + time.Duration(float64(t-e.At)*float64(e.Compress)/float64(e.Into))
		}
		g += e.Compress - e.Into
	}
	return t + g
}

// Jitter is each record's delay (Rulings R7, R9): uniform over [0, Max] at 1 µs.
type Jitter struct {
	Seed uint64
	Max  time.Duration // jitterMs; 0 is no jitter
}

// topicHash is FNV-1a 64 of the topic's name: the first input of every draw for it.
func topicHash(topic string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(topic))
	return h.Sum64()
}

// splitmix64 is the standard SplitMix64 step: add the golden-ratio increment, then mix.
func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// draw is the record's jitter (Ruling R9): a function of (seed, topic, partition, offset,
// pass) only, so goroutine timing and read-ahead can't change it, and a record gets the same
// draw in every looped step. The mix is ours, so the bits are the same on every GOARCH and Go
// release. The modulo bias, about the modulus over 2^64, stays under 10^-9 below 5 hours.
func (j Jitter) draw(topic uint64, partition int32, offset int64, pass int) time.Duration {
	if j.Max <= 0 {
		return 0
	}
	h := topic
	for _, v := range [...]uint64{j.Seed, uint64(partition), uint64(offset), uint64(pass)} {
		h = splitmix64(h ^ v)
	}
	return time.Duration(h%(uint64(j.Max/time.Microsecond)+1)) * time.Microsecond
}

// Conditions are what keep-up hands one replayer call (Ruling R1). The zero value is a plain
// looped replay: today's due times exactly (S6).
type Conditions struct {
	Once     bool    // loop: false's pass: the window once, from its first record (R10)
	Events   []Event // in this call's step time
	Jitter   Jitter
	PassBase int // this step's passes before this call: the draws continue the count (S2)
}

// Realized is one event as it ran in a call (R15): run.json's steps[].events.
type Realized struct {
	Kind    string    `json:"kind"`    // pause or burst
	Start   time.Time `json:"start"`   // the call's start + At, UTC
	End     time.Time `json:"end"`     // the flush (Start + Pause) or the burst's end (Start + Into)
	Records int64     `json:"records"` // held by the pause, or sent within the burst; none too large to send
}

// Ran is what one StepWith call did.
type Ran struct {
	Started time.Time  // its start: with loop: false, the pass's start is the window's (S2)
	Passes  int        // the passes it planned: the next call's PassBase
	Events  []Realized // nil without events, or when the call never started
}

// shaper is one sender's send-time line (Rulings R7, R19).
type shaper struct {
	s        Schedule // the call's: multiple, Timeline, JitterMax, Loop
	plain    bool     // no events, no jitter, not Once (S6)
	jit      Jitter
	topic    uint64 // topicHash of the source topic
	part     int32
	pass     int // the call's pass, for At
	drawPass int // c.PassBase + pass, for the draw
}

// newShaper is the line for one sender: a partition of topic, in pass pass of a call made
// with c on schedule s.
func newShaper(s Schedule, c Conditions, topic string, partition int32, pass int) shaper {
	return shaper{
		s:        s,
		plain:    len(c.Events) == 0 && c.Jitter.Max <= 0 && !c.Once,
		jit:      c.Jitter,
		topic:    topicHash(topic),
		part:     partition,
		pass:     pass,
		drawPass: c.PassBase + pass,
	}
}

// sendTime is when a record is due, and the index of the event whose span holds it (-1:
// none). Without conditions it is today's line, with no allocation, lock or atomic per record
// (S6, R19). The receiver is a pointer so that a call doesn't copy the shaper.
func (k *shaper) sendTime(start time.Time, clock *PartitionClock, ts time.Time, offset int64) (time.Time, int) {
	if k.plain {
		return start.Add(clock.Next(k.s.At(ts, k.pass))), -1
	}
	at, ev := shapedAt(clock, k.s.Timeline, k.s.At(ts, k.pass), k.jit.draw(k.topic, k.part, offset, k.drawPass))
	return start.Add(at), ev
}

// shapedAt is R7's order: the jitter before the events, and the clock last, so a partition is
// never reordered and a record jittered into a pause is held with the rest.
func shapedAt(clock *PartitionClock, tl Timeline, x, draw time.Duration) (time.Duration, int) {
	t, ev := tl.T(x + draw)
	return clock.Next(t), ev
}

// tally sums the senders' event counts: each sender adds its own once, when it is done (R19).
type tally struct {
	mu sync.Mutex
	n  []int64
}

func (t *tally) add(counts []int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, c := range counts {
		t.n[i] += c
	}
}

// realized is each event as it ran in a call that started at start, with the records counted
// for it: nil when the call never started or has no events.
func realized(start time.Time, events []Event, counts []int64) []Realized {
	if start.IsZero() || len(events) == 0 {
		return nil
	}
	out := make([]Realized, len(events))
	for i, e := range events {
		at := start.Add(e.At).UTC()
		if e.Pause > 0 {
			out[i] = Realized{Kind: "pause", Start: at, End: at.Add(e.Pause), Records: counts[i]}
		} else {
			out[i] = Realized{Kind: "burst", Start: at, End: at.Add(e.Into), Records: counts[i]}
		}
	}
	return out
}
