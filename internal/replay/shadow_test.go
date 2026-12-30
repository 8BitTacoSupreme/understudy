package replay

import (
	"context"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// D2, golden: computed once with copyDraw's mix and frozen. A whole multiple copies every
// record that many times; a fractional one adds a copy to the share of records its
// fraction asks for, chosen by the draw alone.
func TestCopies(t *testing.T) {
	th := topicHash("t")
	for _, c := range []struct {
		m    float64
		p    int32
		want []int
	}{
		{1, 0, []int{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{2, 0, []int{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2}},
		{0.5, 0, []int{0, 1, 0, 1, 1, 0, 1, 0, 1, 1, 1, 0}},
		{1.5, 0, []int{1, 2, 1, 2, 2, 1, 2, 1, 2, 2, 2, 1}},
		{0.5, 1, []int{1, 1, 1, 0, 1, 1, 0, 0, 1, 1, 0, 0}},
	} {
		got := make([]int, len(c.want))
		for off := range got {
			got[off] = copies(c.m, th, c.p, int64(off))
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%vx, t/%d, offsets 0-11: copies %v, want %v", c.m, c.p, got, c.want)
		}
	}
	for _, c := range []struct {
		m    float64
		want int
	}{{0.5, 5012}, {1.5, 15012}, {0.25, 2477}, {2.75, 27506}} {
		sum := 0
		for off := range 10000 {
			sum += copies(c.m, th, 0, int64(off))
		}
		if sum != c.want {
			t.Errorf("%vx, t/0, offsets 0-9999: %d copies, want %d", c.m, sum, c.want)
		}
	}
}

// D2, golden: the draw is ours (FNV-1a and splitmix64), so it is the same on every GOARCH,
// s390x's big-endian included (make test-s390x). Changing the key or the mix changes
// which records a fractional step copies.
func TestCopyDrawIsFrozen(t *testing.T) {
	th := topicHash("t")
	if got := copyDraw(th, 0, 0); got != 0xdebeef89e5cf406f {
		t.Errorf("copyDraw(t, 0, 0) = %#x, want 0xdebeef89e5cf406f", got)
	}
	if got := copyDraw(th, 0, 1); got != 0x260e380fcf5b0640 {
		t.Errorf("copyDraw(t, 0, 1) = %#x, want 0x260e380fcf5b0640", got)
	}
}

// liveEvents is a pause at 8 s for 3 s and a burst at 14 s (4 s into 1 s).
var liveEvents = []Event{
	{At: 8 * time.Second, Pause: 3 * time.Second},
	{At: 14 * time.Second, Compress: 4 * time.Second, Into: time.Second},
}

// D8: a pause holds what arrives in it to its end; a burst holds what arrives in it and
// releases it over its last Into. Each event's edges, and a pause at 0. (Mirror's
// TestTimelineBoundaries is T's.)
func TestTimelineLiveBoundaries(t *testing.T) {
	for _, c := range []struct {
		x, y time.Duration
		ev   int
	}{
		{ms(7999), ms(7999), -1},
		{8 * time.Second, 11 * time.Second, 0},
		{ms(10999), 11 * time.Second, 0},
		{11 * time.Second, 11 * time.Second, -1},
		{ms(13999), ms(13999), -1},
		{14 * time.Second, 17 * time.Second, 1},
		{16 * time.Second, ms(17500), 1},
		{ms(17999), 17999750 * time.Microsecond, 1},
		{18 * time.Second, 18 * time.Second, -1},
	} {
		if y, ev := liveAt(liveEvents, c.x); y != c.y || ev != c.ev {
			t.Errorf("liveAt(%v) = %v, event %d; want %v, event %d", c.x, y, ev, c.y, c.ev)
		}
	}
	if y, ev := liveAt([]Event{{At: 0, Pause: 2 * time.Second}}, 0); y != 2*time.Second || ev != 0 {
		t.Errorf("a pause at 0 for 2s: liveAt(0) = %v, event %d; want 2s, event 0", y, ev)
	}
}

// D8: a live tail can't send a record before it arrived, and never reorders the arrivals.
func TestTimelineNeverSendsEarly(t *testing.T) {
	prev := time.Duration(-1)
	for x := time.Duration(0); x <= 20*time.Second; x += time.Millisecond {
		y, _ := liveAt(liveEvents, x)
		if y < x {
			t.Fatalf("liveAt(%v) = %v: sent before it arrived", x, y)
		}
		if y < prev {
			t.Fatalf("liveAt(%v) = %v, before the %v of the record ahead of it", x, y, prev)
		}
		prev = y
	}
}

// D8, R15: a live burst ends when its hold does, at At + Compress.
func TestTimelineRealized(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	want := []Realized{
		{Kind: "pause", Start: t0.Add(8 * time.Second), End: t0.Add(11 * time.Second), Records: 600},
		{Kind: "burst", Start: t0.Add(14 * time.Second), End: t0.Add(18 * time.Second), Records: 200},
	}
	if got := liveRealized(t0, liveEvents, []int64{600, 200}); !reflect.DeepEqual(got, want) {
		t.Errorf("liveRealized = %+v\nwant %+v", got, want)
	}
	if got := liveRealized(t0, nil, nil); got != nil {
		t.Errorf("no events: liveRealized = %+v, want nil", got)
	}
	if got := liveRealized(time.Time{}, liveEvents, []int64{600, 200}); got != nil {
		t.Errorf("a call that never started: liveRealized = %+v, want nil", got)
	}
}

// S2: a partition may fetch what arrived on it over the trailing 10 s, plus q% of its mean
// rate since the call started over min(elapsed, 10 s), floored, and always one record.
func TestAllowance(t *testing.T) {
	for _, c := range []struct {
		name                string
		arrived, sinceStart int64
		elapsed             time.Duration
		q                   float64
		want                int64
	}{
		{"steady traffic", 1000, 6000, time.Minute, 20, 1200},
		{"traffic stopped: the backlog still drains", 0, 6000, time.Minute, 20, 200},
		{"an idle partition", 0, 0, time.Minute, 20, 1},
		{"at the call's start", 0, 0, 0, 20, 1},
		// elapsed <= 0 has no rate: without the guard, a negative elapsed gives a surplus,
		// and 0/0 is NaN, whose int64 depends on GOARCH (0 on arm64, MinInt64 on amd64).
		{"a tick before the start", 5, 5, -time.Second, 20, 5},
		{"arrived at the start", 5, 5, 0, 20, 5},
		{"5 s in: 5 s of surplus", 500, 500, 5 * time.Second, 20, 600},
		{"q 100", 1000, 1000, 10 * time.Second, 100, 2000},
		{"the surplus is floored", 10, 7, 10 * time.Second, 20, 11},
	} {
		if got := allowance(c.arrived, c.sinceStart, c.elapsed, c.q); got != c.want {
			t.Errorf("%s: allowance(%d, %d, %v, %v) = %d, want %d", c.name, c.arrived, c.sinceStart, c.elapsed, c.q, got, c.want)
		}
	}
}

// S1: each tick adds m times the lag's growth, rounded on the running total, so the ticks
// of a window sum to round(m x the lag's growth) whatever the steps between.
func TestAdjustmentTelescopes(t *testing.T) {
	ticks := func(m float64, lags []int64) []int64 {
		out := make([]int64, 0, len(lags)-1)
		for i := 1; i < len(lags); i++ {
			out = append(out, adjustment(m, lags[i-1], lags[i]))
		}
		return out
	}
	if got := ticks(1, []int64{0, 5, 3, 3, 10}); !slices.Equal(got, []int64{5, -2, 0, 7}) {
		t.Errorf("1x, lags 0 5 3 3 10: adjustments %v, want [5 -2 0 7]", got)
	}
	if got := ticks(0.5, []int64{0, 1, 2, 3}); !slices.Equal(got, []int64{1, 0, 1}) {
		t.Errorf("0.5x, lags 0 1 2 3: adjustments %v, want [1 0 1] (sum 2 = round(1.5))", got)
	}
	r := rand.New(rand.NewPCG(1, 2))
	lags := []int64{0} // the call starts caught up
	for range 50 {
		lags = append(lags, r.Int64N(1001))
	}
	var sum int64
	for _, a := range ticks(1.5, lags) {
		sum += a
	}
	last := lags[len(lags)-1]
	if want := int64(math.Round(1.5 * float64(last))); sum != want {
		t.Errorf("1.5x, 50 random lags ending at %d: adjustments sum to %d, want %d", last, sum, want)
	}
}

// S1: the adjustment enters the per-second buckets, and can take a second below zero.
func TestStatsAddScheduled(t *testing.T) {
	s := NewStats()
	s.addScheduled(100, 3)
	s.addScheduled(100, -1)
	s.addScheduled(101, 2)
	if got := s.Window(100, 102).Scheduled; got != 4 {
		t.Errorf("seconds 100-101: Scheduled %d, want 4", got)
	}
	if got := s.Window(100, 101).Scheduled; got != 2 {
		t.Errorf("second 100: Scheduled %d, want 2", got)
	}
	s.addScheduled(103, -2)
	if got := s.Window(103, 104).Scheduled; got != -2 {
		t.Errorf("second 103: Scheduled %d, want -2", got)
	}
}

// P-F19, S1: the tail schedules a record's copies at fetch with one addScheduled in due's
// second. Every second's Scheduled must be what mirror's per-copy count, one scheduled call
// per copy, gives. take skips a record with no copies, so every record here has one to three.
func TestStatsAddScheduledEqualsPerCopyCounting(t *testing.T) {
	perCopy, batched := NewStats(), NewStats()
	t0 := time.Unix(1_800_000_000, 0)
	for i := range 500 {
		due := t0.Add(time.Duration(i) * 37 * time.Millisecond) // 18.5 s, 27 records a second
		n := 1 + i%3
		for range n {
			perCopy.scheduled(due)
		}
		batched.addScheduled(due.Unix(), int64(n))
	}
	type sec struct{ unix, scheduled int64 }
	bySecond := func(s *Stats) []sec {
		var out []sec
		for _, b := range s.Seconds() {
			out = append(out, sec{b.Unix, b.Scheduled})
		}
		return out
	}
	want, got := bySecond(perCopy), bySecond(batched)
	if len(want) != 19 {
		t.Fatalf("per-copy counting filled %d seconds, want 19", len(want))
	}
	if !slices.Equal(got, want) {
		t.Errorf("addScheduled by second: %v\nper-copy scheduled by second: %v", got, want)
	}
}

// S1: a record the step ended on counts all its copies past the step's end, and none of
// them scheduled or sent: the tail scheduled them at fetch.
func TestSendCopiesAtCountsEveryCopyPastTheEnd(t *testing.T) {
	p := &Producer{stats: NewStats()}
	now := time.Now()
	rec, rt := &kgo.Record{Topic: "src"}, Route{Source: "src", Target: "dst"}
	p.sendCopiesAt(context.Background(), context.Background(), now, rec, rt, now.Add(time.Second), 0, 3)
	w := p.stats.Window(0, 1<<62)
	if w.Scheduled != 0 || w.Sent != 0 || p.PastStepEnd() != 3 {
		t.Errorf("3 copies due after the step's end: %d scheduled, %d sent, %d past the step end; want 0, 0, 3",
			w.Scheduled, w.Sent, p.PastStepEnd())
	}
	step, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	p.sendCopiesAt(context.Background(), step, now.Add(time.Hour), rec, rt, now.Add(time.Second), 3, 3)
	w = p.stats.Window(0, 1<<62)
	if w.Scheduled != 0 || w.Sent != 0 || p.PastStepEnd() != 6 {
		t.Errorf("3 more copies waiting when the step ended: %d scheduled, %d sent, %d past the step end; want 0, 0, 6",
			w.Scheduled, w.Sent, p.PastStepEnd())
	}
}

// sendCopiesAt hands every copy to the producer once due. The seed is a closed port, so
// nothing reaches a broker: each copy is counted sent, then fails when its context ends.
func TestSendCopiesAtSendsEveryCopyWhenDue(t *testing.T) {
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	p := &Producer{cl: cl, stats: NewStats(), batchBytes: 1 << 20}
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Now()
	rec := &kgo.Record{Topic: "src", Key: make([]byte, 20), Value: make([]byte, 300)}
	p.sendCopiesAt(ctx, context.Background(), now.Add(time.Hour), rec, Route{Source: "src", Target: "dst"}, now, 0, 3)
	cancel()
	if w := p.stats.Window(0, 1<<62); w.Sent != 3 || w.Bytes != 3*320 || w.Scheduled != 0 || p.PastStepEnd() != 0 {
		t.Errorf("3 copies due now, of 320 bytes each: %d sent, %d bytes, %d scheduled, %d past the step end; want 3, 960, 0, 0",
			w.Sent, w.Bytes, w.Scheduled, p.PastStepEnd())
	}
}
