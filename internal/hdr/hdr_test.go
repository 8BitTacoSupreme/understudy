package hdr

import (
	"math/rand"
	"testing"

	"github.com/HdrHistogram/hdrhistogram-go"
)

// same fails unless got holds exactly the counts of want.
func same(t *testing.T, what string, got, want *hdrhistogram.Histogram) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s: nil histogram", what)
	}
	if got.TotalCount() != want.TotalCount() || got.Min() != want.Min() || got.Max() != want.Max() {
		t.Errorf("%s: count %d min %d max %d, want %d %d %d", what, got.TotalCount(), got.Min(), got.Max(), want.TotalCount(), want.Min(), want.Max())
	}
	for _, q := range []float64{50, 95, 99, 99.9} {
		if g, w := got.ValueAtQuantile(q), want.ValueAtQuantile(q); g != w {
			t.Errorf("%s: p%g = %d, want %d", what, q, g, w)
		}
	}
	gc, wc := got.Export().Counts, want.Export().Counts
	for i := range wc {
		if gc[i] != wc[i] {
			t.Fatalf("%s: bucket %d holds %d, want %d", what, i, gc[i], wc[i])
		}
	}
}

func TestPackIsLosslessAndSmall(t *testing.T) {
	var h Hist
	want := hdrhistogram.New(1, maxMicros, 3)
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 5000; i++ {
		v := 1000 + int64(r.ExpFloat64()*4000) // 1 ms and up, like E2E and acks on the lab
		if i%997 == 0 {
			v = 2_500_000 // a few slow ones
		}
		if err := h.Record(v); err != nil {
			t.Fatal(err)
		}
		_ = want.RecordValue(v)
	}
	live := h.Size()
	h.Pack()
	if h.live != nil || h.Size() == 0 || h.Size() > 8<<10 {
		t.Fatalf("after Pack: live histogram kept = %v, %d bytes held (%d before); want only a few KB packed", h.live != nil, h.Size(), live)
	}
	same(t, "packed", h.Read(), want)
	h.Pack() // packing twice changes nothing
	same(t, "packed twice", h.Read(), want)
}

func TestRecordAfterPackKeepsEarlierValues(t *testing.T) {
	var h Hist
	want := hdrhistogram.New(1, maxMicros, 3)
	for _, v := range []int64{10, 2000} {
		_ = h.Record(v)
		_ = want.RecordValue(v)
	}
	h.Pack()
	_ = h.Record(30) // a late value for a second already packed
	_ = want.RecordValue(30)
	same(t, "recorded after Pack", h.Read(), want)
}

func TestCopyIsUnchangedByLaterRecords(t *testing.T) {
	for _, packed := range []bool{false, true} {
		var h Hist
		_ = h.Record(10)
		if packed {
			h.Pack()
		}
		c := h.Copy()
		_ = h.Record(20)
		if n := c.Read().TotalCount(); n != 1 {
			t.Errorf("packed=%v: the copy holds %d values after a Record into the original, want 1", packed, n)
		}
		if n := h.Read().TotalCount(); n != 2 {
			t.Errorf("packed=%v: the original holds %d values, want 2", packed, n)
		}
	}
}

func TestEmptyHistHoldsNothing(t *testing.T) {
	var h Hist
	h.Pack()
	c := h.Copy()
	if h.Read() != nil || c.Read() != nil || h.Size() != 0 {
		t.Errorf("empty Hist: Read %v, copy %v, %d bytes; want nil, nil, 0", h.Read(), c.Read(), h.Size())
	}
}

// histOf is a Hist of values, packed or live.
func histOf(packed bool, values ...int64) *Hist {
	h := &Hist{}
	for _, v := range values {
		_ = h.Record(v)
	}
	if packed {
		h.Pack()
	}
	return h
}

// The median is of all the histograms' values: here neither one's own.
func TestMedian(t *testing.T) {
	for _, packed := range []bool{false, true} {
		hs := []*Hist{histOf(packed, 100, 100, 50_000), {}, histOf(packed, 50_000, 120_000, 120_000, 120_000)}
		if got := Median(hs); got < 50_000 || got > 50_050 {
			t.Errorf("packed %v: median %d, want 50000 or up to 0.1%% more", packed, got)
		}
	}
	for name, hs := range map[string][]*Hist{"no histogram": nil, "an empty one": {{}}, "values of 0": {histOf(false, 0, 0)}} {
		if got := Median(hs); got != 0 {
			t.Errorf("%s: median %d, want 0", name, got)
		}
	}
}

func TestLargestMissing(t *testing.T) {
	for _, c := range []struct {
		name      string
		all, some []int64
		want      int64
	}{
		{"nothing at all", nil, nil, 0},
		{"none missing", []int64{100, 50_000}, []int64{100, 50_000}, 0},
		{"every one missing", []int64{100, 50_000}, nil, 50_000},
		{"a larger one is there", []int64{100, 50_000, 25_000_000}, []int64{100, 25_000_000}, 50_000},
		{"one of two alike", []int64{100, 50_000, 50_000}, []int64{100, 50_000}, 50_000},
		{"smaller ones too", []int64{100, 700, 700, 50_000, 120_000}, []int64{100, 700, 120_000}, 50_000},
		{"only one of 0", []int64{0, 100}, []int64{100}, 0},
	} {
		for _, packed := range []bool{false, true} {
			got := LargestMissing(histOf(packed, c.all...), histOf(packed, c.some...))
			if got < c.want || got > c.want+c.want/1000 {
				t.Errorf("%s, packed %v: %d, want %d or up to 0.1%% more", c.name, packed, got, c.want)
			}
		}
	}
}

func TestOverflowIsAnError(t *testing.T) {
	var h Hist
	if err := h.Record(maxMicros * 2); err == nil {
		t.Error("a value over an hour was recorded without error")
	}
}
