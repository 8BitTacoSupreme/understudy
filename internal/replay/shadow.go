package replay

import (
	"context"
	"math"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// copyKey is D2's fixed key, the ASCII bytes of "shadow52": copy selection never depends
// on the jitter seed, so a rerun selects the same records.
const copyKey uint64 = 0x736861646f773532

// copyDraw is a record's copy draw: Jitter.draw's mix of (topic, partition, offset), with
// copyKey in the seed's place and no pass, so the bits are the same on every GOARCH.
func copyDraw(topic uint64, partition int32, offset int64) uint64 {
	h := topic
	for _, v := range [...]uint64{copyKey, uint64(partition), uint64(offset)} {
		h = splitmix64(h ^ v)
	}
	return h
}

// copies is how many copies a record gets at multiple m (D2): the whole part of m, and one
// more for the share of records the fractional part asks for, chosen by copyDraw's top 53
// bits as a uniform fraction in [0, 1).
func copies(m float64, topic uint64, partition int32, offset int64) int {
	whole := math.Floor(m)
	n := int(whole)
	if frac := m - whole; float64(copyDraw(topic, partition, offset)>>11)/(1<<53) < frac {
		n++
	}
	return n
}

// liveAt is D8's live timeline. x is when the call received the record (plus its jitter),
// as step time from the call's start. It returns when the record is sent, never before x,
// and the index of the event that held it (-1: none). A pause holds what arrives in
// [At, At+Pause) to its end. A burst holds what arrives in [At, At+Compress) and releases
// it over the burst's last Into, so its records are sent faster than they arrived. The
// products are in float64, as T's are.
func liveAt(events []Event, x time.Duration) (time.Duration, int) {
	for i, e := range events {
		if x < e.At {
			break // events are sorted and don't overlap
		}
		if e.Pause > 0 {
			if x < e.At+e.Pause {
				return e.At + e.Pause, i
			}
			continue
		}
		if x < e.At+e.Compress {
			return e.At + e.Compress - e.Into + time.Duration(float64(x-e.At)*float64(e.Into)/float64(e.Compress)), i
		}
	}
	return x, -1
}

// liveRealized is realized for a live tail: a burst's records are held to At + Compress,
// so its realized end is there, not at At + Into.
func liveRealized(start time.Time, events []Event, counts []int64) []Realized {
	out := realized(start, events, counts)
	for i := range out {
		if e := events[i]; e.Pause <= 0 {
			out[i].End = out[i].Start.Add(e.Compress)
		}
	}
	return out
}

// allowance is S2's cap for one partition: what it may fetch over the trailing 10 s.
// arrived is what arrived on it in the trailing 10 s (since the call started, if sooner).
// sinceStart is what arrived since the call started, and elapsed is the time since then.
// The surplus is q percent of the mean arrival rate since the start, over the trailing
// 10 s or the time since the start if shorter (a call starts caught up, so it has no
// backlog to drain before then). It is floored, and the allowance is at least one record,
// so an idle partition is never held.
func allowance(arrived, sinceStart int64, elapsed time.Duration, q float64) int64 {
	if elapsed <= 0 {
		return max(1, arrived)
	}
	rate := float64(sinceStart) / elapsed.Seconds() // records a second since the call started
	surplus := q / 100 * rate * min(elapsed, 10*time.Second).Seconds()
	return max(1, arrived+int64(math.Floor(surplus)))
}

// adjustment is S1's per-tick addition to Scheduled. prev and now are the tail's lag at the
// last tick and at this one, counted from the call's start, where the lag is 0 by
// construction. It rounds the running total, not the tick's growth, so a window's ticks sum
// to m times the lag's growth, rounded, exactly.
func adjustment(m float64, prev, now int64) int64 {
	return int64(math.Round(m*float64(now))) - int64(math.Round(m*float64(prev)))
}

// sendCopiesAt is sendAt for a tail's record: it waits for due as sendAt does, then sends n
// copies through Send, numbered base to base+n-1. It never calls scheduled: the tail
// scheduled them at fetch (S1). A record due at or past end, or still waiting when step
// ends, adds all n to PastStepEnd.
//
// The gate and the wait repeat sendAt's. sendAt can't share them: it schedules its record
// between the two, and mirror's send path stays byte-identical (step.go doesn't change).
func (p *Producer) sendCopiesAt(ctx, step context.Context, end time.Time, rec *kgo.Record, rt Route, due time.Time, base int64, n int) {
	if !due.Before(end) || step.Err() != nil {
		p.pastEnd.Add(int64(n))
		return
	}
	if wait := time.Until(due); wait > sendEarly {
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-step.Done():
			t.Stop()
			p.pastEnd.Add(int64(n))
			return
		}
	}
	for i := range int64(n) {
		p.Send(ctx, rec, rt, due, base+i)
	}
}
