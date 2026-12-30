package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The tail's partitions without a broker, as reader_test.go's: pausing and resuming only
// change the client's own fetch state. records(...) are partition 0 of "t", recordOverhead
// bytes each.

// tailT0 is a whole second: the calls below start there.
var tailT0 = time.Unix(1_800_000_000, 0)

// newTailCall is a call at multiple m from tailT0, a minute long, with no conditions.
func newTailCall(m float64) *tailCall {
	return &tailCall{start: tailT0, end: tailT0.Add(time.Minute), m: m, stats: NewStats(), batchBytes: 1 << 20}
}

// tailOffsets is offsets 0 through n-1.
func tailOffsets(n int) []int64 {
	offs := make([]int64, n)
	for i := range offs {
		offs[i] = int64(i)
	}
	return offs
}

// tailQueue is a copy of the partition's queue.
func tailQueue(pt *tailPart) []held {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	return slices.Clone(pt.queue)
}

// scheduledIn is c's Scheduled in at's second.
func scheduledIn(c *tailCall, at time.Time) int64 {
	return c.stats.Window(at.Unix(), at.Unix()+1).Scheduled
}

// D2, S1: a fetch queues each record with its copies, due when it arrived, and schedules
// the copies at once. 1.5x and 0.5x give TestCopies' golden copies of offsets 0-11.
func TestTailPartQueuesCopies(t *testing.T) {
	cl := offlineClient(t)
	at := tailT0.Add(time.Second)
	c, pt := newTailCall(1.5), newTailPart("t", 0, 1<<20, 0, 0)
	pt.take(cl, c, records(tailOffsets(12)...), at)
	var ns []int
	for _, h := range tailQueue(pt) {
		ns = append(ns, h.n)
		if !h.due.Equal(at) {
			t.Errorf("1.5x: offset %d due %v, want %v: when it arrived", h.rec.Offset, h.due, at)
		}
	}
	if want := []int{1, 2, 1, 2, 2, 1, 2, 1, 2, 2, 2, 1}; !slices.Equal(ns, want) {
		t.Errorf("1.5x: queued copies %v, want %v", ns, want)
	}
	if got := scheduledIn(c, at); got != 19 {
		t.Errorf("1.5x: Scheduled %d in the second they're due, want 19", got)
	}
	if pt.next != 12 {
		t.Errorf("1.5x: next offset %d, want 12", pt.next)
	}

	c, pt = newTailCall(0.5), newTailPart("t", 0, 1<<20, 0, 0)
	pt.take(cl, c, records(tailOffsets(12)...), at)
	var offs []int64
	for _, h := range tailQueue(pt) {
		offs = append(offs, h.rec.Offset)
	}
	if want := []int64{1, 3, 4, 6, 8, 9, 10}; !slices.Equal(offs, want) {
		t.Errorf("0.5x: queued offsets %v, want %v: a record with no copies isn't held", offs, want)
	}
	if got := scheduledIn(c, at); got != 7 {
		t.Errorf("0.5x: Scheduled %d, want 7", got)
	}
	if pt.next != 12 || pt.fetched[at.Unix()] != 12 {
		t.Errorf("0.5x: next offset %d, %d fetched in the second; want 12 and 12: a record with no copies is still fetched",
			pt.next, pt.fetched[at.Unix()])
	}
	// A later, smaller fetch. The live tests bound the cap's overshoot by the most one fetch brought.
	pt.take(cl, c, records(12, 13), at.Add(time.Second))
	if pt.fetched[at.Unix()+1] != 2 || pt.maxTake != 12 {
		t.Errorf("a later fetch of 2: %d fetched in its second, the most one fetch brought %d; want 2 and 12",
			pt.fetched[at.Unix()+1], pt.maxTake)
	}
}

// D8: a record is due when it arrived, moved by the live timeline and its jitter, and never
// before the record ahead of it (PartitionClock, applied last).
func TestTailPartDueFollowsTheLiveTimeline(t *testing.T) {
	cl := offlineClient(t)
	c := newTailCall(2)
	c.events = []Event{{At: 2 * time.Second, Pause: 3 * time.Second}}
	pt := newTailPart("t", 0, 1<<20, 0, 1)
	pt.take(cl, c, records(0), tailT0.Add(3*time.Second))
	if q := tailQueue(pt); len(q) != 1 || !q[0].due.Equal(tailT0.Add(5*time.Second)) {
		t.Fatalf("taken at T0+3s, in the pause: queue %+v; want one record due at the pause's end, T0+5s", q)
	}
	if got := scheduledIn(c, tailT0.Add(5*time.Second)); !slices.Equal(pt.counts, []int64{2}) || got != 2 {
		t.Errorf("taken in the pause: the pause's count %v, %d scheduled in T0+5s; want [2] and 2: its copies, in the second they're due",
			pt.counts, got)
	}
	pt.take(cl, c, records(1), tailT0.Add(6*time.Second))
	if q := tailQueue(pt); len(q) != 2 || !q[1].due.Equal(tailT0.Add(6*time.Second)) {
		t.Fatalf("taken at T0+6s, after the pause: queue %+v; want the second record due at T0+6s", q)
	}
	if !slices.Equal(pt.counts, []int64{2}) {
		t.Errorf("taken after the pause: the pause's count %v, want [2]", pt.counts)
	}

	c = newTailCall(1)
	c.jitter = Jitter{Seed: 1, Max: 50 * time.Millisecond}
	pt = newTailPart("t", 0, 1<<20, 0, 0)
	at := tailT0.Add(time.Second)
	pt.take(cl, c, records(tailOffsets(20)...), at)
	q := tailQueue(pt)
	if len(q) != 20 {
		t.Fatalf("20 records taken: %d queued", len(q))
	}
	prev, jittered := at, false
	for _, h := range q {
		if h.due.Before(at) || h.due.After(at.Add(50*time.Millisecond)) {
			t.Errorf("offset %d due %v, outside [T0+1s, T0+1.05s]", h.rec.Offset, h.due.Sub(tailT0))
		}
		if h.due.Before(prev) {
			t.Errorf("offset %d due %v, before the %v of the record ahead of it", h.rec.Offset, h.due.Sub(tailT0), prev.Sub(tailT0))
		}
		jittered = jittered || h.due.After(at)
		prev = h.due
	}
	if !jittered {
		t.Error("every record due at T0+1s: the jitter wasn't applied")
	}
}

// S1: copies due at or past the call's end aren't scheduled, as mirror's sendAt doesn't
// schedule them, and an event doesn't count them. The record stays queued: its sender
// counts its copies past the step's end.
func TestTailPartSchedulesOnlyBeforeTheEnd(t *testing.T) {
	cl := offlineClient(t)
	c := newTailCall(1)
	c.end = tailT0.Add(time.Second)
	pt := newTailPart("t", 0, 1<<20, 0, 0)
	pt.take(cl, c, records(0), tailT0.Add(time.Second))
	if got, q := c.stats.Window(0, 1<<62).Scheduled, tailQueue(pt); got != 0 || len(q) != 1 {
		t.Errorf("due at the call's end: Scheduled %d, %d queued; want 0 and 1", got, len(q))
	}
	c.events = []Event{{At: 0, Pause: 2 * time.Second}}
	pt = newTailPart("t", 0, 1<<20, 0, 1)
	pt.take(cl, c, records(0), tailT0)
	if got, q := c.stats.Window(0, 1<<62).Scheduled, tailQueue(pt); got != 0 || len(q) != 1 || !slices.Equal(pt.counts, []int64{0}) {
		t.Errorf("held by a pause past the call's end: Scheduled %d, %d queued, the pause's count %v; want 0, 1 and [0]", got, len(q), pt.counts)
	}
}

// Goal 9: a partition holding its share stops being fetched until half of it is sent, as
// mirror's reader does.
func TestTailPartPausesAtItsShare(t *testing.T) {
	cl := offlineClient(t)
	c, pt := newTailCall(1), newTailPart("t", 0, 3*recordOverhead, 0, 0)
	for o := range int64(3) {
		if p := pausedInClient(cl); len(p) != 0 {
			t.Fatalf("after %d takes: the client pauses %v, want none: its share isn't full", o, p)
		}
		pt.take(cl, c, records(o), tailT0)
	}
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Fatalf("3 records held, its share: the client pauses %v, want %v", p, pausedT0)
	}
	ctx := context.Background()
	h, _ := pt.pop(ctx)
	pt.sent(cl, h)
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Errorf("one sent, 2 of 3 still held: the client pauses %v, want %v", p, pausedT0)
	}
	h, _ = pt.pop(ctx)
	pt.sent(cl, h)
	if p := pausedInClient(cl); len(p) != 0 {
		t.Errorf("two sent, 1 of 3 held: the client pauses %v, want none", p)
	}
}

// tailBehind is an end offset sampled far past every offset taken below: the partition has
// backlog, so the cap applies (RS-T3a).
const tailBehind = 100

// S2: a partition with backlog whose fetches over the trailing 10 s reach its allowance stops
// being fetched until they're under it: once its fetches leave the window, or a tick raises it.
func TestTailPartCapPausesUntilTheWindowSlides(t *testing.T) {
	cl := offlineClient(t)
	s0 := tailT0.Unix()
	c, pt := newTailCall(1), newTailPart("t", 0, 1<<20, 0, 0)
	pt.tick(cl, s0, tailBehind, 5)
	pt.take(cl, c, records(0, 1, 2, 3), tailT0)
	if p := pausedInClient(cl); len(p) != 0 {
		t.Fatalf("4 of 5 fetched: the client pauses %v, want none", p)
	}
	pt.take(cl, c, records(4), tailT0)
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Fatalf("5 of 5 fetched in s0: the client pauses %v, want %v", p, pausedT0)
	}
	for _, s := range []int64{s0 + 1, s0 + 9} {
		pt.tick(cl, s, tailBehind, 5)
		if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
			t.Errorf("tick at s0+%d, s0's 5 fetches still in the trailing 10 s: the client pauses %v, want %v", s-s0, p, pausedT0)
		}
	}
	pt.tick(cl, s0+10, tailBehind, 5)
	if p := pausedInClient(cl); len(p) != 0 {
		t.Errorf("tick at s0+10, s0 out of the trailing 10 s: the client pauses %v, want none", p)
	}

	cl, pt = offlineClient(t), newTailPart("t", 0, 1<<20, 0, 0)
	pt.tick(cl, s0, tailBehind, 5)
	pt.take(cl, c, records(0, 1, 2, 3, 4), tailT0)
	pt.tick(cl, s0+1, tailBehind, 6)
	if p := pausedInClient(cl); len(p) != 0 {
		t.Errorf("5 fetched, then a tick raises the allowance to 6: the client pauses %v, want none", p)
	}
}

// RS-T3a, goal 6: a caught-up tail never meets the cap. What it fetches past the end offset
// sampled at the last tick arrived after the sample: live traffic, not surplus. A partition
// at or past that end fetches far over its allowance with no pause and no cap second.
func TestTailPartCaughtUpNeverMeetsTheCap(t *testing.T) {
	cl, s0 := offlineClient(t), tailT0.Unix()
	c, pt := newTailCall(1), newTailPart("t", 0, 1<<20, 0, 0)
	var next int64
	for i := range int64(20) {
		end := next // s0 to s0+9: each second's 3 records arrive past the sampled end
		if i >= 10 {
			end = next + 3 // then each second's fetch reaches the sampled end exactly
		}
		if _, _, capped := pt.tick(cl, s0+i, end, 1); capped {
			t.Fatalf("tick at s0+%d: a cap second for a caught-up partition", i)
		}
		pt.take(cl, c, records(next, next+1, next+2), tailT0.Add(time.Duration(i)*time.Second))
		next += 3
		if p := pausedInClient(cl); len(p) != 0 {
			t.Fatalf("s0+%d: next %d, the sampled end %d, 3 fetched a second against an allowance of 1: the client pauses %v, want none",
				i, next, end, p)
		}
	}
	if _, _, capped := pt.tick(cl, s0+20, next, 1); capped {
		t.Error("tick at s0+20: a cap second for a caught-up partition")
	}
}

// RS-T3a, S2: a partition with backlog (next below the end offset sampled at the last tick)
// still meets the cap at its allowance. The cap holds it until a tick finds it caught up,
// even with its fetches over the trailing 10 s still at the allowance.
func TestTailPartWithBacklogMeetsTheCap(t *testing.T) {
	cl, s0 := offlineClient(t), tailT0.Unix()
	c, pt := newTailCall(1), newTailPart("t", 0, 1<<20, 0, 0)
	pt.tick(cl, s0, 10, 5) // 10 records behind
	pt.take(cl, c, records(0, 1, 2, 3, 4), tailT0)
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Fatalf("5 of 5 fetched, next 5 below the sampled end 10: the client pauses %v, want %v", p, pausedT0)
	}
	pt.take(cl, c, records(5, 6, 7, 8, 9), tailT0) // a fetch in flight at the pause reaches the end
	if _, _, capped := pt.tick(cl, s0+1, 10, 5); !capped {
		t.Error("capped during s0: tick at s0+1 says no cap second")
	}
	if p := pausedInClient(cl); len(p) != 0 {
		t.Errorf("tick at s0+1, next 10 at the sampled end 10, 10 fetched against 5: the client pauses %v, want none: no backlog", p)
	}
	if _, _, capped := pt.tick(cl, s0+2, 12, 5); capped {
		t.Error("resumed at s0+1: tick at s0+2 says a cap second")
	}
}

// A partition held at its share and by the cap is fetched again only once neither holds
// it, whichever frees first.
func TestTailPartBothReasonsHold(t *testing.T) {
	s0 := tailT0.Unix()
	both := func() (*kgo.Client, *tailPart) {
		cl, pt := offlineClient(t), newTailPart("t", 0, 2*recordOverhead, 0, 0)
		pt.tick(cl, s0, tailBehind, 2)
		pt.take(cl, newTailCall(1), records(0, 1), tailT0)
		if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
			t.Fatalf("2 records, its share and its allowance: the client pauses %v, want %v", p, pausedT0)
		}
		return cl, pt
	}
	cl, pt := both()
	h, _ := pt.pop(context.Background())
	pt.sent(cl, h)
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Errorf("half the share sent, the cap still holding it: the client pauses %v, want %v", p, pausedT0)
	}
	pt.tick(cl, s0+10, tailBehind, 2)
	if p := pausedInClient(cl); len(p) != 0 {
		t.Errorf("then a tick frees the cap: the client pauses %v, want none", p)
	}

	cl, pt = both()
	pt.tick(cl, s0+10, tailBehind, 2)
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Errorf("a tick frees the cap, the share still full: the client pauses %v, want %v", p, pausedT0)
	}
	h, _ = pt.pop(context.Background())
	pt.sent(cl, h)
	if p := pausedInClient(cl); len(p) != 0 {
		t.Errorf("then half the share is sent: the client pauses %v, want none", p)
	}
}

// S4: each tick says whether the partition was paused at its share, and by the cap, at any
// moment of the second that just ended.
func TestTailPartCountsPausedSeconds(t *testing.T) {
	s := tailT0.Unix()
	cl, pt := offlineClient(t), newTailPart("t", 0, 2*recordOverhead, 0, 0)
	flags := func(sec, end, allow int64) [2]bool {
		_, budget, capped := pt.tick(cl, sec, end, allow)
		return [2]bool{budget, capped}
	}
	pt.take(cl, newTailCall(1), records(0, 1), tailT0) // paused at its share during s, caught up
	if got := flags(s+1, 2, 100); got != [2]bool{true, false} {
		t.Errorf("paused at its share during s: tick at s+1 says (share, cap) %v, want [true false]", got)
	}
	h, _ := pt.pop(context.Background())
	pt.sent(cl, h) // resumed during s+1
	if got := flags(s+2, 2, 100); got != [2]bool{true, false} {
		t.Errorf("resumed during s+1: tick at s+2 says %v, want [true false]", got)
	}
	if got := flags(s+3, 2, 100); got != [2]bool{false, false} {
		t.Errorf("fetched all of s+2: tick at s+3 says %v, want [false false]", got)
	}

	cl, pt = offlineClient(t), newTailPart("t", 0, 1<<20, 0, 0)
	flags(s, tailBehind, 1)
	pt.take(cl, newTailCall(1), records(0), tailT0) // capped during s, with backlog
	if got := flags(s+1, tailBehind, 1); got != [2]bool{false, true} {
		t.Errorf("capped during s: tick at s+1 says %v, want [false true]", got)
	}
	if got := flags(s+10, tailBehind, 1); got != [2]bool{false, true} {
		t.Errorf("capped until the tick at s+10 freed it: that tick says %v, want [false true]", got)
	}
	if got := flags(s+11, tailBehind, 1); got != [2]bool{false, false} {
		t.Errorf("fetched all of s+10: tick at s+11 says %v, want [false false]", got)
	}
}

// Review Focus 2: an idle partition is never held. Nothing fetched, and its allowance at
// the floor of one record: 40 ticks never pause it or report it paused, and its next
// offset stays where the call started.
func TestTailPartIdleNeverPauses(t *testing.T) {
	cl, pt := offlineClient(t), newTailPart("t", 0, 1<<20, 42, 0)
	for i := range int64(40) {
		next, budget, capped := pt.tick(cl, tailT0.Unix()+i, 42, 1)
		if next != 42 || budget || capped {
			t.Fatalf("tick %d: next offset %d, paused at its share %v, by the cap %v; want 42, false, false", i, next, budget, capped)
		}
		if p := pausedInClient(cl); len(p) != 0 {
			t.Fatalf("tick %d: the client pauses %v, want none", i, p)
		}
	}
}

// The copies still queued when a call ends were scheduled at fetch: rest counts them, for
// PastStepEnd. A record the sender popped is its own to count.
func TestTailPartRestCountsQueuedCopies(t *testing.T) {
	cl, pt := offlineClient(t), newTailPart("t", 0, 1<<20, 0, 0)
	pt.take(cl, newTailCall(2), records(0, 1, 2), tailT0)
	if got := pt.rest(); got != 6 {
		t.Errorf("3 queued at 2x: rest %d, want 6", got)
	}
	pt.pop(context.Background())
	if got := pt.rest(); got != 4 {
		t.Errorf("one popped: rest %d, want 4", got)
	}
}

// The sender takes its partition's records in log order, waits for the next fetch, and
// stops once the call ends, even with records queued: rest counts those.
func TestTailPartPopsInLogOrderUntilTheCallEnds(t *testing.T) {
	cl, c, pt := offlineClient(t), newTailCall(1), newTailPart("t", 0, 1<<20, 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pt.take(cl, c, records(0, 1), tailT0)
	for want := int64(0); want < 2; want++ {
		if h, ok := pt.pop(ctx); !ok || h.rec.Offset != want {
			t.Fatalf("pop %d: ok %v, %+v; want offset %d (log order)", want, ok, h, want)
		}
	}
	popped := make(chan int64, 1)
	go func() {
		h, ok := pt.pop(ctx)
		if !ok {
			popped <- -1
			return
		}
		popped <- h.rec.Offset
	}()
	time.Sleep(20 * time.Millisecond) // the pop above waits on an empty queue
	pt.take(cl, c, records(2), tailT0)
	select {
	case o := <-popped:
		if o != 2 {
			t.Errorf("a pop waiting on an empty queue got offset %d, want the next fetch's 2", o)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a pop waiting on an empty queue still waits after a fetch queued offset 2")
	}
	pt.take(cl, c, records(3, 4), tailT0)
	cancel()
	if h, ok := pt.pop(ctx); ok {
		t.Errorf("pop after the call ended: offset %d; want none", h.rec.Offset)
	}
	if got := pt.rest(); got != 2 {
		t.Errorf("2 queued when the call ended: rest %d, want 2", got)
	}
}

// Goal 9: the tail's budget is one share per partition, not mirror's two. A fetch is a
// 32nd of a share, at most 1 MiB.
func TestTailShares(t *testing.T) {
	for _, c := range []struct {
		budget       int64
		n            int
		share, fetch int64
	}{
		{256 << 20, 6, 44739242, 1048576},
		{96 << 10, 6, 16384, 512},
		{1 << 20, 0, 1048576, 32768},
	} {
		if share, fetch := tailShares(c.budget, c.n); share != c.share || fetch != c.fetch {
			t.Errorf("tailShares(%d, %d) = (%d, %d), want (%d, %d)", c.budget, c.n, share, fetch, c.share, c.fetch)
		}
	}
}

// offsetsOf is a one-topic end-offset map: topic "t", partition i at offs[i].
func offsetsOf(offs ...int64) map[string]map[int32]int64 {
	ps := map[int32]int64{}
	for i, o := range offs {
		ps[int32(i)] = o
	}
	return map[string]map[int32]int64{"t": ps}
}

// offlineTail is a tail with fetch cap q and an offline client for tick's resumes.
func offlineTail(t *testing.T, q float64) *Tail {
	tl := NewTail(nil, "", nil, nil, q, nil, 0)
	tl.cl = offlineClient(t)
	return tl
}

// allowOf is the partition's allowance, as the last tick set it.
func allowOf(pt *tailPart) int64 {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	return pt.allow
}

// S1, goal 5: each tick adds m × the lag's growth since the last tick to the second just
// ended, so a tail that fell behind has the records it never read scheduled. A tick whose
// lag didn't move adds nothing, not even an empty second (an all-zero timeseries.csv row).
func TestTailTickSchedulesTheLagsGrowth(t *testing.T) {
	tl, c := offlineTail(t, 20), newTailCall(2)
	pt := newTailPart("t", 0, 1<<20, 100, 0)
	parts := []*tailPart{pt}
	s := &tailSamples{start: tailT0, startEnds: offsetsOf(100)}
	s1 := tailT0.Add(time.Second)
	tl.tick(c, parts, s, s1, offsetsOf(150))
	if len(s.ticks) != 1 || s.ticks[0].lag != 50 {
		t.Fatalf("tick at s1, end 150, next 100: ticks %+v; want one, with lag 50", s.ticks)
	}
	if got := scheduledIn(c, tailT0); got != 100 {
		t.Errorf("tick at s1, the lag 0 then 50, at 2x: Scheduled %d in s1-1, want 100", got)
	}
	pt.next = 160 // the tail read what it was behind, and what arrived since
	tl.tick(c, parts, s, s1.Add(time.Second), offsetsOf(160))
	if len(s.ticks) != 2 || s.ticks[1].lag != 0 {
		t.Fatalf("tick at s2, end 160, next 160: ticks %+v; want two, the second with lag 0", s.ticks)
	}
	if got := scheduledIn(c, s1); got != -100 {
		t.Errorf("tick at s2, the lag 50 then 0, at 2x: Scheduled %d in s2-1, want -100", got)
	}
	tl.tick(c, parts, s, s1.Add(2*time.Second), offsetsOf(160))
	if secs := c.stats.Seconds(); len(secs) != 2 {
		t.Errorf("tick at s3, the lag still 0: Stats holds %d seconds, want 2: an adjustment of 0 adds no second", len(secs))
	}
}

// A window's TailWindow.Scheduled is what its ticks added, as they rounded it: at 1.5x the lags 1, 4
// and 2 are 2, 6 and 3 records, so the lag's growth of 3 is 4 records and not 4.5.
func TestTailWindowScheduledIsWhatItsTicksAdded(t *testing.T) {
	tl, c := offlineTail(t, 20), newTailCall(1.5)
	pt := newTailPart("t", 0, 1<<20, 0, 0)
	tl.last = &tailSamples{start: tailT0, startEnds: offsetsOf(0)}
	for i, lag := range []int64{1, 4, 2} {
		pt.next = 100 - lag
		tl.tick(c, []*tailPart{pt}, tl.last, tailT0.Add(time.Duration(i+1)*time.Second), offsetsOf(100))
	}
	t0 := tailT0.Unix()
	for _, w := range []struct{ from, to, want int64 }{{t0, t0 + 3, 3}, {t0 + 1, t0 + 2, 4}, {t0 + 2, t0 + 3, -3}} {
		added := c.stats.Window(w.from, w.to).Scheduled
		if got := tl.Window(w.from, w.to).Scheduled(1.5); got != w.want || added != w.want {
			t.Errorf("seconds %d to %d: Scheduled(1.5) = %d, and the ticks added %d; want %d", w.from-t0, w.to-t0, got, added, w.want)
		}
	}
}

// Review Focus 3: an end offset read below the tail's next offset (a record arrived after
// ListOffsets answered, or the log was truncated) is a lag of 0, never negative, and adds
// nothing to Scheduled.
func TestTailTickClampsALagBelowZero(t *testing.T) {
	tl, c := offlineTail(t, 20), newTailCall(2)
	pt := newTailPart("t", 0, 1<<20, 170, 0)
	s := &tailSamples{start: tailT0, startEnds: offsetsOf(160)}
	tl.tick(c, []*tailPart{pt}, s, tailT0.Add(time.Second), offsetsOf(160))
	if len(s.ticks) != 1 || s.ticks[0].lag != 0 {
		t.Fatalf("end 160 below next 170: ticks %+v; want one, with lag 0", s.ticks)
	}
	if secs := c.stats.Seconds(); len(secs) != 0 {
		t.Errorf("end 160 below next 170: Stats holds %+v; want nothing: no phantom adjustment, and no empty second", secs)
	}
}

// S2: each tick sets each partition's allowance from its own arrivals: what arrived on it
// over the trailing 10 s (since the start, if sooner), plus q% of its mean arrival rate since
// the start over that span. An idle partition's is the floor, one record.
func TestTailTickSetsEachPartitionsAllowance(t *testing.T) {
	tl, c := offlineTail(t, 20), newTailCall(1)
	p0, p1 := newTailPart("t", 0, 1<<20, 1000, 0), newTailPart("t", 1, 1<<20, 7, 0)
	s := &tailSamples{start: tailT0, startEnds: offsetsOf(1000, 7)}
	for k := int64(1); k <= 20; k++ {
		tl.tick(c, []*tailPart{p0, p1}, s, tailT0.Add(time.Duration(k)*time.Second), offsetsOf(1000+100*k, 7))
		switch k {
		case 5:
			if got := allowOf(p0); got != 600 {
				t.Errorf("tick 5: p0's allowance %d, want 600: the 500 that arrived since the start, plus 20%% of 100/s over 5 s", got)
			}
		case 20:
			if got := allowOf(p0); got != 1200 {
				t.Errorf("tick 20: p0's allowance %d, want 1200: the 1000 that arrived over the trailing 10 s, plus 20%% of 100/s over 10 s", got)
			}
			if got := allowOf(p1); got != 1 {
				t.Errorf("tick 20: idle p1's allowance %d, want 1", got)
			}
		}
	}
}

// S1: the sampler ticks on the grid of whole multiples of every since the epoch (the
// scraper's gridStart grid, for a second): from the first multiple after start through the
// last at or before end.
func TestSampleLoopTicksOnTheGrid(t *testing.T) {
	const every = 20 * time.Millisecond
	start := time.Now()
	end := start.Add(70 * time.Millisecond)
	var ats []int64
	ends := func(context.Context) (map[string]map[int32]int64, error) { return offsetsOf(1), nil }
	err := sampleLoop(context.Background(), start, end, every, ends,
		func(at time.Time, _ map[string]map[int32]int64) { ats = append(ats, at.UnixNano()) })
	if err != nil {
		t.Fatalf("sampleLoop: %v", err)
	}
	first := (start.UnixNano()/int64(every) + 1) * int64(every)
	last := end.UnixNano() / int64(every) * int64(every)
	if len(ats) == 0 || ats[0] != first || ats[len(ats)-1] != last {
		t.Fatalf("start %d, end %d: ticks at %v (ns); want every %v from %d through %d", start.UnixNano(), end.UnixNano(), ats, every, first, last)
	}
	for i, at := range ats {
		if at%int64(every) != 0 || i > 0 && at-ats[i-1] != int64(every) {
			t.Errorf("ticks at %v (ns): tick %d is off the %v grid", ats, i, every)
		}
	}
}

// The planner's failed-sample rule: a failed read skips its tick, and 10 in a row end the
// loop. A success in between starts the count again, and reaches tick.
func TestSampleLoopFailsAfterTenMisses(t *testing.T) {
	const every = 20 * time.Millisecond
	boom := errors.New("boom")
	calls := 0
	failing := func(context.Context) (map[string]map[int32]int64, error) { calls++; return nil, boom }
	start := time.Now()
	err := sampleLoop(context.Background(), start, start.Add(10*time.Second), every, failing,
		func(time.Time, map[string]map[int32]int64) {})
	if took := time.Since(start); err == nil || took > 300*time.Millisecond {
		t.Fatalf("every read fails: sampleLoop returned %v after %v; want the 10-misses error within 300 ms", err, took)
	}
	if want := "replay tail: reading the source's end offsets failed 10 times in a row: boom"; err.Error() != want || !errors.Is(err, boom) {
		t.Errorf("every read fails: error %q (wraps boom: %v); want %q, wrapping boom", err, errors.Is(err, boom), want)
	}
	if calls != 10 {
		t.Errorf("every read fails: %d reads before the error, want 10", calls)
	}

	calls = 0
	flaky := func(context.Context) (map[string]map[int32]int64, error) {
		switch calls++; {
		case calls == 10:
			return offsetsOf(10), nil
		case calls >= 20:
			return offsetsOf(20), nil
		}
		return nil, boom
	}
	var ticked []map[string]map[int32]int64
	start = time.Now()
	err = sampleLoop(context.Background(), start, start.Add(500*time.Millisecond), every, flaky,
		func(_ time.Time, ends map[string]map[int32]int64) { ticked = append(ticked, ends) })
	if err != nil {
		t.Fatalf("9 reads fail, the 10th succeeds, 9 more fail: %v; want no error: a success starts the count again", err)
	}
	if len(ticked) == 0 || !reflect.DeepEqual(ticked[0], offsetsOf(10)) {
		t.Errorf("9 reads fail, then one succeeds: the ticks got %v; want the 10th read's %v first", ticked, offsetsOf(10))
	}
}

// Review Focus 4: the sampler doesn't wait out a blocked read. A step that ends mid-read ends
// the loop at once and with no error, even when that read would have been the 10th failure
// in a row: the step cut it short, the source didn't fail it.
func TestSampleLoopStopsWhenTheStepDoes(t *testing.T) {
	// A read has until the next tick (RS-F1): a tick of 100 ms leaves the cancel below that
	// long to land before the blocked read would time out on its own and count as a miss.
	const every = 100 * time.Millisecond
	// loop runs sampleLoop with a read that fails fails times, then blocks until its ctx is
	// done. blocked receives once a read blocks.
	loop := func(fails int) (cancel context.CancelFunc, blocked <-chan struct{}, done <-chan error) {
		step, cancel := context.WithCancel(context.Background())
		b, d := make(chan struct{}, 1), make(chan error, 1)
		calls := 0
		ends := func(ctx context.Context) (map[string]map[int32]int64, error) {
			if calls++; calls <= fails {
				return nil, errors.New("boom")
			}
			select {
			case b <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		start := time.Now()
		go func() {
			d <- sampleLoop(step, start, start.Add(10*time.Second), every, ends, func(time.Time, map[string]map[int32]int64) {})
		}()
		return cancel, b, d
	}
	stopped := func(what string, done <-chan error, cancelled time.Time) {
		t.Helper()
		select {
		case err := <-done:
			if took := time.Since(cancelled); err != nil || took > 100*time.Millisecond {
				t.Errorf("%s: sampleLoop returned %v, %v after the step ended; want nil within 100 ms", what, err, took)
			}
		case <-time.After(time.Second):
			t.Errorf("%s: still sampling 1 s after the step ended", what)
		}
	}

	start := time.Now()
	cancel, blocked, done := loop(0)
	defer cancel()
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("no read blocked within 1 s: the loop never read the end offsets")
	}
	time.Sleep(time.Until(start.Add(50 * time.Millisecond)))
	cancel()
	stopped("a read blocked, the step ended at 50 ms", done, time.Now())

	cancel, blocked, done = loop(9)
	defer cancel()
	select {
	case <-blocked:
	case <-time.After(3 * time.Second):
		t.Fatal("no 10th read blocked within 3 s")
	}
	cancel()
	stopped("9 reads failed, the step ended during the 10th", done, time.Now())
}

// RS-F1 (1), final review I1: each read has until the next tick. A read that hangs, as one on
// a hung source broker does for about 30 s under kgo's retries, is cut there and is a miss,
// so 10 of them end the loop, not minutes later or at the step's end. Each read checks its own
// bound as it begins, so the test holds on a host 10-50x slower (make test-s390x, under qemu):
// a read that begins late has less time left, never more. A read without that bound returns
// at once, so a loop that doesn't bound its reads fails here at once too, and doesn't hang.
func TestSampleLoopBoundsEachRead(t *testing.T) {
	const every = 20 * time.Millisecond
	call, cancel := context.WithCancel(context.Background())
	defer cancel()
	var deadlines []time.Time
	var unbounded []string
	hung := func(ctx context.Context) (map[string]map[int32]int64, error) {
		// The deadline is the next multiple of every, so it is on the grid, and at most every
		// away. every/2 of slack covers the wall clock's drift from the timer's monotonic one.
		dl, ok := ctx.Deadline()
		if left := time.Until(dl); !ok || !dl.Equal(dl.Truncate(every)) || left > every+every/2 {
			unbounded = append(unbounded, fmt.Sprintf("read %d: deadline set %t, %v away, on the grid %t",
				len(deadlines)+len(unbounded), ok, left.Round(time.Millisecond), dl.Equal(dl.Truncate(every))))
			return nil, errors.New("an unbounded read")
		}
		deadlines = append(deadlines, dl)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	start := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- sampleLoop(call, start, start.Add(10*time.Second), every, hung, func(time.Time, map[string]map[int32]int64) {})
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(30 * time.Second):
		cancel()
		<-done
		t.Fatal("every read hangs: still sampling 30 s after the start; want the 10-misses error after 10 reads, each cut at its next tick")
	}
	if len(unbounded) > 0 {
		t.Errorf("reads not bounded by the next tick: %s", strings.Join(unbounded, "; "))
	}
	if want := "replay tail: reading the source's end offsets failed 10 times in a row: context deadline exceeded"; err == nil || err.Error() != want || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("every read hangs: error %v; want %q, wrapping context.DeadlineExceeded", err, want)
	}
	if len(deadlines) != 10 {
		t.Errorf("every read hangs: %d reads cut at their next tick before the error, want 10", len(deadlines))
	}
	for i := 1; i < len(deadlines); i++ {
		if !deadlines[i].After(deadlines[i-1]) {
			t.Errorf("read %d's deadline %v isn't after read %d's, %v: each read has its own tick", i, deadlines[i].Sub(start), i-1, deadlines[i-1].Sub(start))
		}
	}
}

// RS-F1 (2), final review I1: a tick whose interval has passed by the time the last read
// returns is skipped, not read late. After a read that overran 3.5 ticks, the next tick is the
// one the clock is in, so no tick carries a past second's label with later offsets.
func TestSampleLoopSkipsTicksAlreadyPast(t *testing.T) {
	const every = 50 * time.Millisecond
	type read struct{ at, began time.Time }
	var reads []read
	var began, slowEnded time.Time
	calls, repeats := 0, 0
	tick := func(at time.Time, _ map[string]map[int32]int64) {
		if n := len(reads); n > 0 && !at.After(reads[n-1].at) {
			repeats++ // counted, not kept: a loop that re-fires one tick spins, and mustn't flood the log
			return
		}
		reads = append(reads, read{at, began})
	}
	ends := func(context.Context) (map[string]map[int32]int64, error) {
		began = time.Now()
		if calls++; calls == 1 {
			time.Sleep(3*every + every/2) // a stall its bound can't cut short: the host's, or a read that ignores its ctx
			slowEnded = time.Now()
			return nil, errors.New("boom")
		}
		return offsetsOf(1), nil
	}
	start := time.Now()
	err := sampleLoop(context.Background(), start, start.Add(10*every), every, ends, tick)
	if err != nil {
		t.Fatalf("sampleLoop: %v", err)
	}
	if len(reads) == 0 {
		t.Fatal("no tick after the slow read")
	}
	// The tick the clock was in when the slow read returned: the ones before it are past.
	if in := slowEnded.Truncate(every); reads[0].at.Before(in) {
		t.Errorf("the first read overran to %v: the next tick is at %v; want %v or later: the ticks it overran are skipped",
			slowEnded.Sub(start), reads[0].at.Sub(start), in.Sub(start))
	}
	if repeats > 0 {
		t.Errorf("%d ticks fired under a label already used, or an earlier one; want each label once, in order", repeats)
	}
	for i, r := range reads {
		if late := r.began.Sub(r.at); late < 0 || late >= every+every/2 {
			t.Errorf("tick %d at %v: its read began %v after its label; want within one interval of it", i, r.at.Sub(start), late)
			break // the first is enough
		}
	}
}

// RS-F1 (3), final review FFR (a): the call's last tick isn't cut short at the step's end.
// Its read has until the next multiple of every, past end and no further: a slow answer
// there still makes the tick, and a hung one is a miss by then.
func TestSampleLoopLastReadOutlivesTheEnd(t *testing.T) {
	const every = 100 * time.Millisecond
	loop := func(answer bool) (ticks map[int64]map[string]map[int32]int64, last, end time.Time, deadline time.Time, returned time.Time, err error) {
		start := time.Now()
		last = start.Truncate(every).Add(3 * every) // the call's last tick
		end = last.Add(every / 4)
		ticks = map[int64]map[string]map[int32]int64{}
		ends := func(ctx context.Context) (map[string]map[int32]int64, error) {
			if time.Now().Before(last) {
				return offsetsOf(1), nil
			}
			deadline, _ = ctx.Deadline()
			if answer {
				select {
				case <-time.After(time.Until(last.Add(every / 2))): // past end, before the next tick
					return offsetsOf(2), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		call, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- sampleLoop(call, start, end, every, ends,
				func(at time.Time, e map[string]map[int32]int64) { ticks[at.UnixNano()] = e })
		}()
		select {
		case err = <-done:
		case <-time.After(2 * time.Second):
			cancel()
			<-done
			t.Fatalf("answer %t: still sampling 2 s after the start; the last read was never cut", answer)
		}
		return ticks, last, end, deadline, time.Now(), err
	}

	ticks, last, end, deadline, _, err := loop(true)
	if err != nil {
		t.Fatalf("the last read answers late: %v", err)
	}
	if want := last.Add(every); !deadline.Equal(want) {
		t.Errorf("the last tick's read had until %v after end; want %v, the next multiple", deadline.Sub(end), want.Sub(end))
	}
	if got := ticks[last.UnixNano()]; !reflect.DeepEqual(got, offsetsOf(2)) {
		t.Errorf("the last tick's read answered %v after end: the tick got %v; want its answer %v, not cut short at end",
			last.Add(every/2).Sub(end), got, offsetsOf(2))
	}

	_, last, end, deadline, returned, err := loop(false)
	if err != nil {
		t.Errorf("the last read hangs: %v; want no error: one miss", err)
	}
	if want := last.Add(every); !deadline.Equal(want) {
		t.Errorf("the last tick's hung read had until %v after end; want %v, the next multiple", deadline.Sub(end), want.Sub(end))
	}
	if limit := last.Add(every + 50*time.Millisecond); returned.After(limit) {
		t.Errorf("the last read hangs: the loop returned %v after end; want by %v: no later than the next multiple", returned.Sub(end), limit.Sub(end))
	}
}

// S4, goal 5: the window keep-up reads. The lag and the end offsets are the ticks' at from
// and at to, or the nearest earlier one's: before the first tick, the call's start, with its
// start offsets and a lag of 0. The paused seconds are the ticks in (from, to], each of
// which reports the second before it. The throttle is the most any one source broker
// returned over [from, to). A to with no tick, or a from past the call's start second with
// none, is named as missing (RS-F1, RS-F4): the call started at 99.5, so 99 isn't missing.
func TestTailWindow(t *testing.T) {
	tl := NewTail(nil, "", nil, nil, 20, nil, 0)
	if tl.source == nil {
		t.Fatal("NewTail left the throttle record nil: the throttle hook's first report, or Window, would dereference it")
	}
	s := &tailSamples{start: time.Unix(99, 500_000_000), startEnds: offsetsOf(990, 497)}
	budget, capped := map[int64]bool{102: true, 104: true}, map[int64]bool{105: true, 106: true, 109: true, 110: true}
	for k := int64(100); k <= 110; k++ {
		if k == 108 {
			continue // a failed read: no tick
		}
		s.ticks = append(s.ticks, tailTick{at: k, ends: offsetsOf(1000+10*(k-100), 500+3*(k-100)), lag: k - 100,
			budget: budget[k], capped: capped[k]})
	}
	tl.last = s
	tl.source.throttled(time.Unix(103, 0), 1, 450*time.Millisecond)
	tl.source.throttled(time.Unix(104, 0), 2, 300*time.Millisecond)
	for _, c := range []struct {
		why      string
		from, to int64
		want     TailWindow
	}{
		{"both ticks there", 102, 109, TailWindow{LagStart: 2, LagEnd: 9, Arrived: 70 + 21,
			BudgetPausedSeconds: 1, CapPausedSeconds: 3, SourceThrottledMs: 450}},
		{"no tick at to: 107's, and to named as missing (RS-F1)", 103, 108, TailWindow{LagStart: 3, LagEnd: 7, Arrived: 40 + 12,
			BudgetPausedSeconds: 1, CapPausedSeconds: 2, SourceThrottledMs: 450, MissingTo: 108}},
		{"no tick at from: 107's, and from named as missing (RS-F4)", 108, 109, TailWindow{LagStart: 7, LagEnd: 9, Arrived: 20 + 6,
			CapPausedSeconds: 1, MissingFrom: 108}},
		{"from before the first tick: the call's start", 95, 101, TailWindow{LagEnd: 1, Arrived: 20 + 6}},
		{"from in the call's start second, before its first tick: the call's start", 99, 101, TailWindow{LagEnd: 1, Arrived: 20 + 6}},
	} {
		if got := tl.Window(c.from, c.to); got != c.want {
			t.Errorf("%s: Window(%d, %d) = %+v, want %+v", c.why, c.from, c.to, got, c.want)
		}
	}
	b, err := json.Marshal(tl.Window(102, 109))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"lag_start":2,"lag_end":9,"arrived":91,"budget_paused_seconds":1,"cap_paused_seconds":3,"source_throttled_ms":450}`; string(b) != want {
		t.Errorf("Window(102, 109) marshals to %s, want %s", b, want)
	}
}

// tunings.csv's rows for the tail, through ReplayInfo.Reader.
func TestTailSettings(t *testing.T) {
	for _, c := range []struct {
		rack string
		q    float64
		want map[string]string
	}{
		{"rack-12", 20, map[string]string{
			"read.ahead.bytes":          "268435456 (the whole call: one even share per partition)",
			"fetch.max.partition.bytes": "a 32nd of the share, at most 1048576 (FetchMaxPartitionBytes)",
			"connections.max.idle.ms":   "540000 (ConnIdleTimeout)",
			"client.rack":               "rack-12 (Rack)",
			"client.id":                 "understudy-replay-reader",
			"fetch.cap":                 "20% over each partition's arrival rate, over a trailing 10 s (source.quotaPercent: Understudy's own cap, not a broker quota)",
		}},
		{"", 50, map[string]string{
			"read.ahead.bytes":          "268435456 (the whole call: one even share per partition)",
			"fetch.max.partition.bytes": "a 32nd of the share, at most 1048576 (FetchMaxPartitionBytes)",
			"connections.max.idle.ms":   "540000 (ConnIdleTimeout)",
			"client.rack":               "none (Rack unset: each partition's leader serves the tail)",
			"client.id":                 "understudy-replay-reader",
			"fetch.cap":                 "50% over each partition's arrival rate, over a trailing 10 s (source.quotaPercent: Understudy's own cap, not a broker quota)",
		}},
	} {
		if got := TailSettings(c.rack, c.q); !maps.Equal(got, c.want) {
			t.Errorf("TailSettings(%q, %g) = %v, want %v", c.rack, c.q, got, c.want)
		}
	}
}

// Review Focus 5: copy numbers never repeat across calls, so no-loss never sees a reused
// (offset, copy). 2.5x uses copies 0-2, and the next call starts at 3.
func TestTailCopyNumbersContinueAcrossCalls(t *testing.T) {
	tl := NewTail(nil, "", nil, nil, 20, nil, 0)
	var got []int64
	for _, m := range []float64{2.5, 1, 0.5, 1} {
		got = append(got, tl.nextCopies(m))
	}
	if want := []int64{0, 3, 4, 5}; !slices.Equal(got, want) {
		t.Errorf("calls at 2.5x, 1x, 0.5x and 1x: copy bases %v, want %v", got, want)
	}
}

// A live tail has no pass: keep-up's loop: false branch never sizes a call from it.
func TestTailPassLengthIsZero(t *testing.T) {
	c := Conditions{Events: []Event{{At: time.Second, Pause: 2 * time.Second}}}
	if got := NewTail(nil, "", nil, nil, 20, nil, 0).PassLength(2, c); got != 0 {
		t.Errorf("PassLength(2, a pause) = %v, want 0", got)
	}
}

// Review Focus 4: a source that can't be reached fails the call, within about a second of
// its context ending, with nothing started, and Close then returns.
func TestTailCallFailsWithoutASource(t *testing.T) {
	tl := NewTail([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, "", map[string][]int32{"t": {0}},
		[]Route{{Source: "t", Target: "t-copy"}}, 20, &Producer{stats: NewStats()}, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	begin := time.Now()
	ran, err := tl.StepWith(ctx, 1, time.Minute, Conditions{})
	if took := time.Since(begin); err == nil || took > 3*time.Second {
		t.Errorf("no source, a 2 s context: StepWith returned %v after %v; want an error within 3 s", err, took)
	}
	if !ran.Started.IsZero() || ran.Events != nil {
		t.Errorf("no source: Ran %+v; want a zero start and no events", ran)
	}
	closed := make(chan struct{})
	go func() { tl.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close still waits after 5 s")
	}
}

// clientOpts records, for each client the tail makes, its client ID and whether it reads
// partitions (the reader) or not (the admin client).
type clientOpts struct {
	mu   sync.Mutex
	seen []tailClient
}

type tailClient struct {
	id    string
	reads bool
}

func (c *clientOpts) OnNewClient(cl *kgo.Client) {
	id, _ := cl.OptValue(kgo.ClientID).(string)
	ps, _ := cl.OptValue(kgo.ConsumePartitions).(map[string]map[int32]kgo.Offset)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, tailClient{id: id, reads: len(ps) > 0})
}

func (c *clientOpts) clients() []tailClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.seen)
}

// F4 (falsify M5): the tail's admin client, which reads the source's end offsets, is made
// before any broker answers, with the client ID the README tells operators to quota
// (understudy-replay-reader). The reader client needs the source's offsets, so its ID is
// TestLiveTailReplaysAbortedRecords'.
func TestTailAdminClientID(t *testing.T) {
	tl := NewTail([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, "", map[string][]int32{"t": {0}},
		[]Route{{Source: "t", Target: "t-copy"}}, 20, &Producer{stats: NewStats()}, 0)
	defer tl.Close()
	opts := &clientOpts{}
	tl.hooks = []kgo.Hook{opts}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := tl.StepWith(ctx, 1, time.Minute, Conditions{}); err == nil {
		t.Fatal("no source: StepWith returned no error")
	}
	if got, want := opts.clients(), []tailClient{{id: "understudy-replay-reader"}}; !slices.Equal(got, want) {
		t.Errorf("clients made before the source answered: %+v, want only the admin client, %+v", got, want)
	}
}

// Task 6 review: a call that fails before its first sample leaves no window. Window never
// answers from an earlier call's samples, which keep-up would record as this step's tail.
func TestTailCallThatFailsLeavesNoWindow(t *testing.T) {
	tl := NewTail([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, "", map[string][]int32{"t": {0}},
		[]Route{{Source: "t", Target: "t-copy"}}, 20, &Producer{stats: NewStats()}, 0)
	defer tl.Close()
	// The last call's samples: its last tick, at 1005, had a lag of 5.
	tl.last = &tailSamples{start: time.Unix(999, 0), startEnds: offsetsOf(100),
		ticks: []tailTick{{at: 1005, ends: offsetsOf(160), lag: 5}}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := tl.StepWith(ctx, 1, time.Minute, Conditions{}); err == nil {
		t.Fatal("no source: StepWith returned no error")
	}
	if got := tl.Window(1010, 1070); got != (TailWindow{MissingFrom: 1010, MissingTo: 1070}) {
		t.Errorf("after a call that failed at its start, Window(1010, 1070) = %+v; want the zero window, not the last call's, with both its ticks missing (RS-F1, RS-F4)", got)
	}
}
