// Package hdr holds one second's latency histogram, packed once the second is over.
//
// A run keeps a histogram per second until it ends, to merge any window of them later. Live,
// each takes 188 KB however few values it holds: three per second held 171 MB per 6-minute
// keep-up step on the lab. Packed (hdrhistogram's lossless V2 encoding) one takes a few
// hundred bytes to a few KB, and decodes to exactly the same counts.
package hdr

import (
	"fmt"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

// maxMicros is the largest value tracked: an hour, in µs.
const maxMicros = int64(time.Hour / time.Microsecond)

// PackAfter is how many seconds a second's histograms stay live once a later second has
// values. Values for a second keep arriving briefly after it (an ack, a read matched to
// its ack); one that comes after Pack unpacks the second, costing time, never data.
const PackAfter = 10

// Hist is a histogram of µs values, 1 µs to an hour at 3 significant figures (0.1%
// resolution), or of record sizes in bytes, up to 3.6 GB. The zero value is empty.
type Hist struct {
	live   *hdrhistogram.Histogram
	packed []byte // never modified once set, so copies may share it
}

// Record adds v. A packed Hist is unpacked first.
func (h *Hist) Record(v int64) error {
	if h.live == nil {
		if h.packed != nil {
			h.live, h.packed = h.unpack(), nil
		} else {
			h.live = hdrhistogram.New(1, maxMicros, 3)
		}
	}
	return h.live.RecordValue(v)
}

// Pack encodes the histogram and drops the live one.
func (h *Hist) Pack() {
	if h.live == nil {
		return
	}
	b, err := h.live.EncodeV2()
	if err != nil {
		return // stays live: costs memory, loses nothing
	}
	h.packed, h.live = b, nil
}

// Read returns the histogram, or nil if nothing was recorded. A packed one is decoded
// into a new histogram on every call. Don't record into it.
func (h *Hist) Read() *hdrhistogram.Histogram {
	if h.packed != nil {
		return h.unpack()
	}
	return h.live
}

// Copy returns a Hist that later Records into h don't change.
func (h *Hist) Copy() Hist {
	switch {
	case h.packed != nil:
		return Hist{packed: h.packed}
	case h.live != nil:
		return Hist{live: hdrhistogram.Import(h.live.Export())}
	}
	return Hist{}
}

// Size is how many bytes h holds.
func (h *Hist) Size() int {
	if h.live != nil {
		return h.live.ByteSize()
	}
	return len(h.packed)
}

// Latency is a distribution of µs values, in ms, read from one histogram. Percentiles and
// Max are the top of their HDR bucket (3 significant figures): at most 0.1% above the
// recorded value. A window's percentiles come from one histogram of all its values
// (MergedLatency): percentiles can't be combined, so the seconds' own p99s, averaged or
// the worst of them, are not the window's p99.
type Latency struct {
	OK   bool    `json:"ok"`
	N    int64   `json:"n"`
	Min  float64 `json:"min_ms"`
	P50  float64 `json:"p50_ms"`
	P90  float64 `json:"p90_ms"`
	P95  float64 `json:"p95_ms"`
	P99  float64 `json:"p99_ms"`
	P999 float64 `json:"p999_ms"`
	Max  float64 `json:"max_ms"`
}

// LatencyOf reads h's distribution. A nil or empty h is not OK.
func LatencyOf(h *hdrhistogram.Histogram) Latency {
	if h == nil || h.TotalCount() == 0 {
		return Latency{}
	}
	ms := func(us int64) float64 { return float64(us) / 1000 }
	return Latency{
		OK:   true,
		N:    h.TotalCount(),
		Min:  ms(h.Min()),
		P50:  ms(h.ValueAtQuantile(50)),
		P90:  ms(h.ValueAtQuantile(90)),
		P95:  ms(h.ValueAtQuantile(95)),
		P99:  ms(h.ValueAtQuantile(99)),
		P999: ms(h.ValueAtQuantile(99.9)),
		Max:  ms(h.Max()),
	}
}

// MergedLatency is the distribution of every value in hs: one histogram of all of them.
func MergedLatency(hs []*Hist) Latency { return LatencyOf(merged(hs)) }

// merged is one histogram of every value in hs, nil without a value.
func merged(hs []*Hist) *hdrhistogram.Histogram {
	var m *hdrhistogram.Histogram
	for _, h := range hs {
		if r := h.Read(); r != nil {
			if m == nil {
				m = hdrhistogram.New(1, maxMicros, 3)
			}
			m.Merge(r)
		}
	}
	return m
}

// Median is the p50 of every value in hs, 0 without a value: the top of its bucket, as Latency's are.
func Median(hs []*Hist) int64 {
	m := merged(hs)
	if m == nil {
		return 0
	}
	return m.ValueAtQuantile(50)
}

// LargestMissing is the largest value that all has more often than some, whose values are all in
// all: the top of its bucket, so at most 0.1% too high and never too low. 0 when none is missing.
func LargestMissing(all, some *Hist) int64 {
	a, s := all.Read(), some.Read()
	if a == nil {
		return 0
	}
	// Bars are a histogram's buckets from 0 up to its last value, empty ones too, so the same index is
	// the same bucket in both.
	bars := a.Distribution()
	var had []hdrhistogram.Bar
	if s != nil {
		had = s.Distribution()
	}
	for i := len(bars) - 1; i >= 0; i-- {
		n := bars[i].Count
		if i < len(had) {
			n -= had[i].Count
		}
		if n > 0 {
			return bars[i].To
		}
	}
	return 0
}

func (h *Hist) unpack() *hdrhistogram.Histogram {
	d, err := hdrhistogram.Decode(h.packed)
	if err != nil {
		panic(fmt.Sprintf("hdr: decoding a histogram that Pack encoded: %v", err))
	}
	return d
}
