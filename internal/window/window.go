// Package window turns scrapes into window values: counter deltas and rates, exact window
// means of Yammer histograms, and the Kafka broker and node signals built from them.
//
// Every result is a Value. A missing series, a counter reset or an empty window gives
// OK=false and a reason, never zero, so a gap in the data can't pass for a measurement.
package window

import (
	"fmt"
	"math"

	"github.com/8BitTacoSupreme/understudy/internal/hostload"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
)

// Value is a measured number, or the reason there isn't one.
type Value struct {
	V   float64 `json:"v"`
	OK  bool    `json:"ok"`
	Why string  `json:"why,omitempty"`
}

func val(v float64) Value               { return Value{V: v, OK: true} }
func missing(why string) Value          { return Value{Why: why} }
func missingf(f string, a ...any) Value { return Value{Why: fmt.Sprintf(f, a...)} }

// String formats v, or "n/a (reason)".
func (v Value) String() string {
	if !v.OK {
		return "n/a (" + v.Why + ")"
	}
	return fmt.Sprintf("%g", v.V)
}

// Pair is the first and last successful scrape of an endpoint in a window.
type Pair struct{ First, Last *scrape.Snapshot }

// Seconds is the time between the two scrapes' midpoints.
func (p Pair) Seconds() float64 { return p.Last.Mid().Sub(p.First.Mid()).Seconds() }

// Delta is the increase of a monotonic counter between the two scrapes.
func (p Pair) Delta(name string, labels ...string) Value {
	a, okA := p.First.Get(name, labels...)
	if !okA {
		return missing("not in the first scrape")
	}
	b, okB := p.Last.Get(name, labels...)
	if !okB {
		return missing("not in the last scrape")
	}
	if b < a {
		return missingf("counter reset between scrapes (%g -> %g): broker restart?", a, b)
	}
	return val(b - a)
}

// Rate is Delta per second.
func (p Pair) Rate(name string, labels ...string) Value {
	return p.perSecond(p.Delta(name, labels...))
}

func (p Pair) perSecond(d Value) Value {
	if !d.OK {
		return d
	}
	s := p.Seconds()
	if s <= 0 {
		return missing("window has no duration")
	}
	return val(d.V / s)
}

// HistMean is the exact mean of a Yammer histogram over the window. Yammer's Mean is
// all-time (sum/count), so Mean×Count recovers the sum and the window mean is
// Δsum/Δcount.
func (p Pair) HistMean(meanName, countName string, labels ...string) Value {
	n := p.Delta(countName, labels...)
	if !n.OK {
		return n
	}
	if n.V == 0 {
		return missing("no requests in the window")
	}
	ma, okA := p.First.Get(meanName, labels...)
	mb, okB := p.Last.Get(meanName, labels...)
	if !okA || !okB {
		return missing("mean series missing")
	}
	ca, _ := p.First.Get(countName, labels...)
	cb, _ := p.Last.Get(countName, labels...)
	return val((mb*cb - ma*ca) / n.V)
}

// gaugeMean averages a gauge over every scrape in the window.
func gaugeMean(snaps []*scrape.Snapshot, name string, labels ...string) Value {
	var sum float64
	n := 0
	for _, s := range snaps {
		if v, ok := s.Get(name, labels...); ok {
			sum += v
			n++
		}
	}
	if n == 0 {
		return missing("not in any scrape")
	}
	return val(sum / float64(n))
}

// gaugeMax is the largest value of a gauge over the window.
func gaugeMax(snaps []*scrape.Snapshot, name string, labels ...string) Value {
	best := math.Inf(-1)
	for _, s := range snaps {
		if v, ok := s.Get(name, labels...); ok && v > best {
			best = v
		}
	}
	if math.IsInf(best, -1) {
		return missing("not in any scrape")
	}
	return val(best)
}

// sumDelta is the increase of the sum of every series of name (e.g. all GC collectors).
func (p Pair) sumDelta(name string) Value {
	a, okA := p.First.SumWhere(name)
	b, okB := p.Last.SumWhere(name)
	if !okA || !okB {
		return missing("not in both scrapes")
	}
	if b < a {
		return missingf("counter reset between scrapes (%g -> %g)", a, b)
	}
	return val(b - a)
}

// HostWindow is what the machine running Understudy was doing in a window, so a step that
// fell behind can be read against it.
type HostWindow struct {
	Load1 Value `json:"load1"`            // mean 1-minute load average over the window's samples
	Cores Value `json:"understudy_cores"` // Understudy's CPU time / wall time, first to last sample
	CPUs  int   `json:"cpus"`             // runtime.NumCPU()
}

// Host is the window's host evidence from its samples. Load1 is the mean over the samples
// whose load read worked; Cores needs two samples to have a duration.
func Host(samples []hostload.Sample, cpus int) HostWindow {
	h := HostWindow{CPUs: cpus}
	var sum float64
	n := 0
	for _, s := range samples {
		if s.LoadErr == "" {
			sum += s.Load1
			n++
		}
	}
	switch {
	case n > 0:
		h.Load1 = val(sum / float64(n))
	case len(samples) > 0:
		h.Load1 = missing(samples[0].LoadErr)
	default:
		h.Load1 = missing("no samples in the window")
	}
	if len(samples) < 2 {
		h.Cores = missing("fewer than two samples in the window")
		return h
	}
	first, last := samples[0], samples[len(samples)-1]
	wall := last.At.Sub(first.At).Seconds()
	if wall <= 0 {
		h.Cores = missing("window has no duration")
		return h
	}
	h.Cores = val((last.CPU - first.CPU).Seconds() / wall)
	return h
}

// pair picks the first and last scrape, or explains why there's no window.
func pair(snaps []*scrape.Snapshot) (Pair, string) {
	if len(snaps) < 2 {
		return Pair{}, fmt.Sprintf("fewer than 2 successful scrapes in the window (%d)", len(snaps))
	}
	return Pair{snaps[0], snaps[len(snaps)-1]}, ""
}
