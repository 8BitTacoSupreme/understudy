package replay

import (
	"context"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// tailCall is what one call's partitions share.
type tailCall struct {
	start, end time.Time
	m          float64
	events     []Event // At from start (keep-up's shape.looped adds the warmup)
	jitter     Jitter
	stats      *Stats // the producer's: copies are scheduled at fetch (S1)
}

// held is a fetched record waiting for its sender: its due time and copies.
type held struct {
	rec *kgo.Record
	due time.Time
	n   int
}

// capSeconds is the cap's trailing window (S2): a tick at second sec counts the fetches of
// seconds sec-9 through sec.
const capSeconds = 10

// tailPart is one source partition during a call: its queue (one share, goal 9), its
// fetches by second for the cap (S2), the reasons it is paused, and its event counts.
type tailPart struct {
	topic string
	th    uint64 // topicHash(topic), for the copy and jitter draws
	p     int32
	share int64         // bytes the queue may hold
	more  chan struct{} // wakes pop

	mu     sync.Mutex
	queue  []held
	queued int64 // bytes taken and not yet sent (size): popped records count until sent
	next   int64 // one past the last offset taken: the tail's lag is the end offset minus it
	// end is the end offset sampled at the last tick (the call's start offset before one).
	// The partition has backlog while next is below it, and the cap applies only then
	// (RS-T3a): records past it arrived after the sample, live traffic and not surplus.
	end    int64
	allow  int64 // records it may fetch over the trailing 10 s, set by each tick (before the first, end is next: no cap)
	budget bool  // paused at its share, until half of it is sent
	capped bool  // paused by the cap, until a tick finds it caught up or its trailing fetches under allow
	// wasBudget and wasCapped: so paused at any moment since the last tick.
	wasBudget, wasCapped bool
	fetched              map[int64]int64 // records fetched by unix second, copies or not
	maxTake              int64           // the most records one fetch brought: the cap's overshoot (S2)
	clock                PartitionClock
	counts               []int64 // each event's copies scheduled before the call's end
}

func newTailPart(topic string, p int32, share, next int64, events int) *tailPart {
	return &tailPart{topic: topic, th: topicHash(topic), p: p, share: share, more: make(chan struct{}, 1),
		next: next, end: next, fetched: map[int64]int64{}, counts: make([]int64, events)}
}

// take queues one fetch's records, each with copies(c.m, …) and due = c.start +
// clock.Next(liveAt(c.events, now - c.start + its jitter draw)). One now serves the whole
// fetch: its records arrived together. It skips a record with no copies but still counts it
// fetched. It schedules a record's copies in due's second when due is before c.end, and adds
// them to the event's count. It pauses the partition once its queue holds its share, or, while
// it has backlog, once its fetches over the trailing 10 s reach its allowance: a caught-up
// tail never meets the cap (goal 6, S2). Franz-go calls are made under the lock, as mirror's
// partition.take makes them, so pauses and resumes keep their order.
func (pt *tailPart) take(cl *kgo.Client, c *tailCall, recs []*kgo.Record, now time.Time) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	sec, x := now.Unix(), now.Sub(c.start)
	for _, rec := range recs {
		pt.next = rec.Offset + 1
		n := copies(c.m, pt.th, pt.p, rec.Offset)
		if n == 0 {
			continue // a fractional multiple's unselected record (D2)
		}
		at, ev := liveAt(c.events, x+c.jitter.draw(pt.th, pt.p, rec.Offset, 0))
		due := c.start.Add(pt.clock.Next(at))
		if due.Before(c.end) {
			c.stats.addScheduled(due.Unix(), int64(n))
			if ev >= 0 {
				pt.counts[ev] += int64(n)
			}
		}
		pt.queue = append(pt.queue, held{rec: rec, due: due, n: n})
		pt.queued += size(rec)
	}
	pt.fetched[sec] += int64(len(recs))
	pt.maxTake = max(pt.maxTake, int64(len(recs)))
	fetching := !pt.budget && !pt.capped
	if pt.queued >= pt.share {
		pt.budget, pt.wasBudget = true, true
	}
	if pt.next < pt.end && pt.recent(sec) >= pt.allow {
		pt.capped, pt.wasCapped = true, true
	}
	if fetching && (pt.budget || pt.capped) {
		cl.PauseFetchPartitions(map[string][]int32{pt.topic: {pt.p}})
	}
	if len(pt.queue) > 0 {
		select {
		case pt.more <- struct{}{}:
		default:
		}
	}
}

// recent is what the partition fetched over the trailing 10 s at second sec.
func (pt *tailPart) recent(sec int64) int64 {
	var n int64
	for s := sec - capSeconds + 1; s <= sec; s++ {
		n += pt.fetched[s]
	}
	return n
}

// pop is the sender's next record, in log order. It waits for one, and returns false once
// ctx is done, even with records queued: rest counts those.
func (pt *tailPart) pop(ctx context.Context) (held, bool) {
	for {
		pt.mu.Lock()
		if ctx.Err() == nil && len(pt.queue) > 0 {
			h := pt.queue[0]
			pt.queue[0] = held{}
			pt.queue = pt.queue[1:]
			pt.mu.Unlock()
			return h, true
		}
		pt.mu.Unlock()
		select {
		case <-pt.more:
		case <-ctx.Done():
			return held{}, false
		}
	}
}

// sent frees h's bytes. A partition paused at its share resumes at half of it, unless the
// cap holds it.
func (pt *tailPart) sent(cl *kgo.Client, h held) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	pt.queued -= size(h.rec)
	if pt.budget && pt.queued <= pt.share/2 {
		// Half the share is still held to cover the next fetch.
		pt.budget = false
		if !pt.capped {
			cl.ResumeFetchPartitions(map[string][]int32{pt.topic: {pt.p}})
		}
	}
}

// tick is the grid's call at whole second sec, with end the partition's end offset sampled
// there. It keeps end and sets the allowance to allow. It resumes a partition the cap held
// once it has no backlog (next at or past end), or once its fetches over the trailing 10 s
// are under allow, unless its share holds it. It returns the next offset and whether the
// partition was paused at its share, and by the cap, at any moment of second sec-1.
func (pt *tailPart) tick(cl *kgo.Client, sec, end, allow int64) (next int64, budget, capped bool) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	next, budget, capped = pt.next, pt.wasBudget, pt.wasCapped
	pt.end = end
	pt.allow = allow
	if pt.capped && (pt.next >= end || pt.recent(sec) < allow) {
		pt.capped = false
		if !pt.budget {
			cl.ResumeFetchPartitions(map[string][]int32{pt.topic: {pt.p}})
		}
	}
	// Second sec starts with whatever holds the partition now.
	pt.wasBudget = pt.budget
	pt.wasCapped = pt.capped
	return next, budget, capped
}

// rest is the copies still queued: past the step's end when the call ends. They were
// scheduled at fetch, so every scheduled copy is sent or counted.
func (pt *tailPart) rest() int64 {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	var n int64
	for _, h := range pt.queue {
		n += int64(h.n)
	}
	return n
}

// tailShares is the tail's memory split: one share per partition (goal 9, not mirror's
// two), and a fetch of a 32nd of it, at most 1 MiB. It is shares with no second pass to
// hold: shares halves its budget for two.
func tailShares(budget int64, n int) (share, fetch int64) {
	return shares(2*budget, n)
}
