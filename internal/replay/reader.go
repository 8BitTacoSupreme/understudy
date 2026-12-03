package replay

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// readAhead is how many records each partition holds in memory ahead of its schedule, per
// pass. Payloads never touch disk (ADR-0004), so this bounds memory: the next pass is read
// while the current one is sent, so partitions × 2 × readAhead × record size.
const readAhead = 4096

// stuckAfter fails a pass whose reader makes no progress for this long: a window that
// ends on a transaction marker, or a source that became unreachable.
const stuckAfter = 30 * time.Second

// Range is one partition's part of the window: offsets [Start, End).
type Range struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// Ranges is the window per topic and partition.
type Ranges map[string]map[int32]Range

// Offsets is the number of offsets in the window: the record count, unless compaction
// or transaction markers left gaps.
func (rs Ranges) Offsets() int64 {
	var n int64
	for _, ps := range rs {
		for _, r := range ps {
			n += r.End - r.Start
		}
	}
	return n
}

// WindowOffsets finds the offsets that hold [from, to) in each topic: from the first
// record at or after from, up to but not including the first at or after to. The notes
// say where retention may have deleted the start of the window.
func WindowOffsets(ctx context.Context, adm *kadm.Client, topics []string, from, to time.Time) (Ranges, []string, error) {
	start, err := adm.ListOffsetsAfterMilli(ctx, from.UnixMilli(), topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("offsets at window start: %w", err)
	}
	end, err := adm.ListOffsetsAfterMilli(ctx, to.UnixMilli(), topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("offsets at window end: %w", err)
	}
	logStart, err := adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("log start offsets: %w", err)
	}
	rs, notes := Ranges{}, []string(nil)
	for _, t := range topics {
		ps, ok := start[t]
		if !ok {
			return nil, nil, fmt.Errorf("topic %s: not found", t)
		}
		rs[t] = map[int32]Range{}
		for p, s := range ps {
			e := end[t][p]
			if s.Err != nil || e.Err != nil {
				return nil, nil, fmt.Errorf("topic %s partition %d: %v", t, p, errors.Join(s.Err, e.Err))
			}
			r := Range{Start: s.Offset, End: max(e.Offset, s.Offset)}
			rs[t][p] = r
			if ls := logStart[t][p]; ls.Offset > 0 && r.Start == ls.Offset && r.End > r.Start {
				notes = append(notes, fmt.Sprintf("%s[%d]: the window starts at the oldest record still kept (offset %d): retention may have deleted its beginning", t, p, ls.Offset))
			}
		}
	}
	sort.Strings(notes)
	return rs, notes, nil
}

// pollEvery bounds each wait for a fetch, so a stuck partition is noticed while others
// are still being read.
const pollEvery = time.Second

// fetchMaxWait is how long a broker holds a fetch that has no new data, as when a
// window ends at the log end. A resumed partition waits behind such a fetch, and a seek
// or close that cancels one also drops its connection (franz-go), so it is kept short.
// Fetches with data, the usual case, return at once either way.
const fetchMaxWait = 100 * time.Millisecond

// reader reads the window through one client for a whole step, so the source cluster
// (often the cluster under test) sees one consumer's connections however many partitions
// and passes there are.
//
// A single poll loop queues each partition's records for that partition's forwarder,
// which feeds the partition's sender. A partition whose queue won't fit in its sender's
// channel stops being fetched until the queue drains, so a partition whose sender waits
// for the schedule never holds up another: one reader blocked like that starved the rest.
type reader struct {
	cl *kgo.Client
	rs Ranges // each partition has records in the window
	// idle is when the last pass had read every partition to the window's end, so every
	// partition was paused.
	idle time.Time
}

func newReader(brokers []string, rs Ranges, connects *atomic.Int64) (*reader, error) {
	start := map[string]map[int32]kgo.Offset{}
	for t, ps := range rs {
		start[t] = map[int32]kgo.Offset{}
		for p, rg := range ps {
			start[t][p] = kgo.NewOffset().At(rg.Start)
		}
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("understudy-replay-reader"),
		kgo.ConsumePartitions(start), kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.FetchMaxWait(fetchMaxWait), kgo.WithHooks(countConnects{connects}))
	if err != nil {
		return nil, err
	}
	return &reader{cl: cl, rs: rs}, nil
}

func (r *reader) close() { r.cl.Close() }

// partition is one partition's state during a pass.
type partition struct {
	topic string
	p     int32
	rg    Range
	ch    chan *kgo.Record
	more  chan struct{} // wakes the forwarder

	mu       sync.Mutex
	queue    []*kgo.Record
	next     int64     // the next offset this pass needs
	finished bool      // read to the window's end, and no longer fetched
	paused   bool      // not fetched until the queue drains
	progress time.Time // the last record, or when fetching resumed
}

// take queues the records this pass still needs and stops fetching the partition if it
// reached the window's end, or if its queue won't fit in its sender's channel.
// Franz-go calls are made under the lock, so pauses and resumes keep their order.
func (pt *partition) take(cl *kgo.Client, recs []*kgo.Record) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	for _, rec := range recs {
		if pt.finished {
			break
		}
		if rec.Offset < pt.next {
			continue // read already: fetched before this pass's seek
		}
		if rec.Offset >= pt.rg.End {
			pt.finished = true // fetched past the window
			break
		}
		pt.queue = append(pt.queue, rec)
		pt.next = rec.Offset + 1
		pt.progress = time.Now()
		if rec.Offset >= pt.rg.End-1 {
			pt.finished = true
		}
	}
	stop := !pt.paused && (pt.finished || len(pt.queue) > cap(pt.ch)-len(pt.ch))
	if stop {
		pt.paused = !pt.finished
		cl.PauseFetchPartitions(map[string][]int32{pt.topic: {pt.p}})
	}
	if len(pt.queue) > 0 || pt.finished {
		select {
		case pt.more <- struct{}{}:
		default:
		}
	}
}

// state reports whether the partition is done or being fetched, and if fetched, how long
// since it made progress.
func (pt *partition) state() (finished, fetching bool, idle time.Duration) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.finished || pt.paused {
		return pt.finished, false, 0
	}
	return false, true, time.Since(pt.progress)
}

// forward sends the partition's queued records to its sender in log order, resumes
// fetching once the queue is empty, and closes the channel when the pass is done.
func (pt *partition) forward(ctx context.Context, cl *kgo.Client, wake chan<- struct{}) {
	defer close(pt.ch)
	for {
		pt.mu.Lock()
		if len(pt.queue) == 0 {
			if pt.paused && !pt.finished {
				// The sender's channel is still full: resuming now leaves it all of its
				// read-ahead to cover the next fetch.
				pt.paused = false
				pt.progress = time.Now()
				cl.ResumeFetchPartitions(map[string][]int32{pt.topic: {pt.p}})
				select {
				case wake <- struct{}{}:
				default:
				}
			}
			done := pt.finished
			pt.mu.Unlock()
			if done {
				return
			}
			select {
			case <-pt.more:
				continue
			case <-ctx.Done():
				return
			}
		}
		rec := pt.queue[0]
		pt.queue[0] = nil
		pt.queue = pt.queue[1:]
		pt.mu.Unlock()
		select {
		case pt.ch <- rec:
		case <-ctx.Done():
			return
		}
	}
}

// pass reads one pass of the window, from each partition's start, and sends each record
// to its partition's channel in log order. It closes every channel before it returns.
func (r *reader) pass(ctx context.Context, out map[string]map[int32]chan *kgo.Record) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }() // on an error, forwarders stop and close their channels
	wake := make(chan struct{}, 1)
	var parts []*partition
	byTP := map[string]map[int32]*partition{}
	seek, all := map[string]map[int32]kgo.EpochOffset{}, map[string][]int32{}
	for t, ps := range out {
		byTP[t], seek[t] = map[int32]*partition{}, map[int32]kgo.EpochOffset{}
		for p, ch := range ps {
			rg := r.rs[t][p]
			pt := &partition{topic: t, p: p, rg: rg, ch: ch, more: make(chan struct{}, 1), next: rg.Start, progress: time.Now()}
			parts = append(parts, pt)
			byTP[t][p] = pt
			seek[t][p] = kgo.EpochOffset{Epoch: -1, Offset: rg.Start}
			all[t] = append(all[t], p)
		}
	}
	// A fetch sent before the last pass paused its partitions returns within fetchMaxWait.
	// Seeking while it is in flight cancels it, and franz-go drops the connection of a
	// cancelled request: one reconnect per pass, since each pass is read as soon as the one
	// before it has been. Wait it out; once every partition is paused, nothing new is sent.
	time.Sleep(time.Until(r.idle.Add(2 * fetchMaxWait)))
	// Back to the window's start; the seek drops anything the client already buffered.
	r.cl.SetOffsets(seek)
	r.cl.ResumeFetchPartitions(all)
	for _, pt := range parts {
		wg.Add(1)
		go func() { defer wg.Done(); pt.forward(ctx, r.cl, wake) }()
	}
	for {
		fetching, finished := 0, 0
		for _, pt := range parts {
			done, ok, idle := pt.state()
			switch {
			case done:
				finished++
			case ok && idle > stuckAfter:
				return fmt.Errorf("replay reader: %s[%d] made no progress for %v, short of the window's end at offset %d", pt.topic, pt.p, stuckAfter, pt.rg.End)
			case ok:
				fetching++
			}
		}
		if finished == len(parts) {
			r.idle = time.Now()
			wg.Wait() // the forwarders send what is queued, then close
			return nil
		}
		if fetching == 0 { // every sender is behind: wait for a queue to drain
			select {
			case <-wake:
			case <-ctx.Done():
				return nil // the step ended
			}
			continue
		}
		pctx, pcancel := context.WithTimeout(ctx, pollEvery)
		fs := r.cl.PollFetches(pctx)
		pcancel()
		if ctx.Err() != nil {
			return nil // the step ended
		}
		for _, fe := range fs.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) && !errors.Is(fe.Err, context.Canceled) {
				return fmt.Errorf("replay reader: %s[%d]: %w", fe.Topic, fe.Partition, fe.Err)
			}
		}
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if pt := byTP[fp.Topic][fp.Partition]; pt != nil {
				pt.take(r.cl, fp.Records)
			}
		})
	}
}

// countConnects counts the reader's successful broker connections.
type countConnects struct{ n *atomic.Int64 }

func (c countConnects) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err == nil {
		c.n.Add(1)
	}
}
