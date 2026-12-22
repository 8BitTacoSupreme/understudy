package replay

import (
	"hash/fnv"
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

// shaper is one sender's send-time line (Rulings R7, R19).
type shaper struct {
	s    Schedule // the call's: multiple, Timeline, JitterMax, Loop
	pass int      // the call's pass, for At
}

// sendTime is when a record is due, and the index of the event whose span holds it (-1:
// none).
func (k shaper) sendTime(start time.Time, clock *PartitionClock, ts time.Time, offset int64) (time.Time, int) {
	return start.Add(clock.Next(k.s.At(ts, k.pass))), -1
}
