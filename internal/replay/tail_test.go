package replay

import (
	"context"
	"reflect"
	"slices"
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
	return &tailCall{start: tailT0, end: tailT0.Add(time.Minute), m: m, stats: NewStats()}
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
