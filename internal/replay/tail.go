package replay

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// tailCall is what one call's partitions share.
type tailCall struct {
	start, end time.Time
	m          float64
	events     []Event // At from start (keep-up's shape.looped adds the warmup)
	jitter     Jitter
	stats      *Stats // the producer's: copies are scheduled at fetch (S1)
	batchBytes int64  // the producer's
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
	counts               []int64 // each event's copies due before the call's end, without those too large to send
}

func newTailPart(topic string, p int32, share, next int64, events int) *tailPart {
	return &tailPart{topic: topic, th: topicHash(topic), p: p, share: share, more: make(chan struct{}, 1),
		next: next, end: next, fetched: map[int64]int64{}, counts: make([]int64, events)}
}

// take queues one fetch's records, each with copies(c.m, …) and due = c.start +
// clock.Next(liveAt(c.events, now - c.start + its jitter draw)). One now serves the whole
// fetch: its records arrived together. It skips a record with no copies but still counts it
// fetched. It schedules a record's copies in due's second when due is before c.end, and adds
// them to the event's count unless they are too large to send. It pauses the partition once
// its queue holds its share, or, while it has backlog, once its fetches over the trailing 10 s
// reach its allowance: a caught-up tail never meets the cap (goal 6, S2). Franz-go calls are
// made under the lock, as mirror's partition.take makes them, so pauses and resumes keep their
// order.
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
			if ev >= 0 && batchSize(rec) <= c.batchBytes {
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

// Tail tails the source topics live (shadow mode, goal 2). Each call starts at the source
// partitions' end offsets, with no group, no commits and no seek back, and sends every
// record it receives as M copies. It never writes to the source cluster. Make one with
// NewTail.
type Tail struct {
	Source       []kgo.Opt          // reaches the source cluster (kconn.Opts)
	Rack         string             // clusters.<source>.rack; "" fetches from leaders (goal 7)
	Partitions   map[string][]int32 // preflight's source partitions: the tail reads only these
	Routes       []Route
	QuotaPercent float64 // source.quotaPercent (goal 6, S2)
	Producer     *Producer
	Budget       int64 // bytes held at most; 0 is readAheadBytes (goal 9)

	readerConnects atomic.Int64
	source         *Stats       // throttle the source's brokers returned to the tail, by second (S4)
	copies         int64        // copy numbers earlier calls used
	adm            *kadm.Client // the session's source admin client, made on the first call
	cl             *kgo.Client  // the running call's reader: tick resumes partitions through it
	mu             sync.Mutex
	last           *tailSamples // the last call's, for Window
	hooks          []kgo.Hook   // tests only: added to the tail's clients
}

// NewTail is the session's tail, with its throttle record made, so neither the throttle
// hook nor Window ever reads a nil one.
func NewTail(source []kgo.Opt, rack string, partitions map[string][]int32, routes []Route, quotaPercent float64,
	p *Producer, budget int64) *Tail {
	return &Tail{Source: source, Rack: rack, Partitions: partitions, Routes: routes, QuotaPercent: quotaPercent,
		Producer: p, Budget: budget, source: NewStats()}
}

// TailWindow is the tail over a keep-up step's window: run.json's steps[].tail.
type TailWindow struct {
	LagStart            int64 `json:"lag_start"`
	LagEnd              int64 `json:"lag_end"`
	Arrived             int64 `json:"arrived"`
	BudgetPausedSeconds int64 `json:"budget_paused_seconds"`
	CapPausedSeconds    int64 `json:"cap_paused_seconds"`
	SourceThrottledMs   int64 `json:"source_throttled_ms"`
	// MissingFrom and MissingTo are the window's from and to seconds when the call has no tick
	// there (RS-F1, RS-F4): its read of the source's end offsets failed or timed out (or a
	// stall skipped it), or no call ran. A from at or before the call's start second has its
	// start offsets instead, so it is never missing. LagStart or LagEnd, and Arrived, are then an
	// earlier tick's, so the window isn't measured. 0 when the tick is there. Never in
	// run.json: keep-up records no tail for such a window.
	MissingFrom int64 `json:"-"`
	MissingTo   int64 `json:"-"`
}

// Scheduled is the part of the window's Scheduled that isn't copies fetched: what its ticks added
// for the lag's growth at multiple m, below 0 when the lag shrank.
func (w TailWindow) Scheduled(m float64) int64 { return adjustment(m, w.LagStart, w.LagEnd) }

// tailTick is one grid tick's sample.
type tailTick struct {
	at             int64                      // the tick's whole second
	ends           map[string]map[int32]int64 // a failed read appends no tick
	lag            int64
	budget, capped bool // any partition so paused during second at-1
}

// tailSamples is one call's ticks.
type tailSamples struct {
	start     time.Time
	startEnds map[string]map[int32]int64
	ticks     []tailTick
	parts     []*tailPart // their fetched-by-second and maxTake, for the live tests
}

// StepWith is Step under c: keep-up's call, the only one with conditions (R1). On a live tail
// every condition is a delay (D8). It returns the call's start and each event as it ran: a
// zero start and no events when the call never started.
func (t *Tail) StepWith(ctx context.Context, multiple float64, step time.Duration, c Conditions) (Ran, error) {
	return t.stepUntil(ctx, context.Background(), multiple, step, c)
}

// Step tails the source for step at multiple, starting now. Each partition has its own
// sender, which keeps the partition's log order and sends each record's copies when they're
// due. Sending stops when the step ends; records the producer still holds are acked after
// it. Step returns the call's error, if any.
func (t *Tail) Step(ctx context.Context, multiple float64, step time.Duration) error {
	return t.StepUntil(ctx, context.Background(), multiple, step)
}

// StepUntil is Step, but the call also ends when until does, as at the step's deadline. ctx
// stays the producer's, so records already handed to it are still sent and acked.
func (t *Tail) StepUntil(ctx, until context.Context, multiple float64, step time.Duration) error {
	_, err := t.stepUntil(ctx, until, multiple, step, Conditions{})
	return err
}

// stepUntil is one call: StepUntil under c. It reads one source client from the
// partitions' end offsets, queues each record's copies at fetch (S1), samples the source's
// end offsets on the whole-second grid for the lag and the cap, and returns once the step
// has ended, every sender has stopped and the last sample's read has returned, a tick past
// the end at most. A fetch error or 10 failed samples in a row end it.
func (t *Tail) stepUntil(ctx, until context.Context, m float64, step time.Duration, c Conditions) (Ran, error) {
	t.mu.Lock()
	t.last = nil // a call that fails before its samples leaves no window, never the last call's
	t.mu.Unlock()
	base := t.nextCopies(m)
	if t.adm == nil {
		cl, err := kgo.NewClient(slices.Concat(t.Source, []kgo.Opt{kgo.ClientID(ReaderClientID),
			kgo.WithHooks(append([]kgo.Hook{countConnects{&t.readerConnects}}, t.hooks...)...)})...)
		if err != nil {
			return Ran{}, err
		}
		t.adm = kadm.NewClient(cl)
	}
	read := map[string][]int32{}
	for _, rt := range t.Routes {
		read[rt.Source] = t.Partitions[rt.Source]
	}
	startEnds, err := t.endOffsets(ctx, read)
	if err != nil {
		return Ran{}, fmt.Errorf("replay tail: reading the source's start offsets: %w", err)
	}
	start := time.Now()
	end := start.Add(step)
	// cctx is the call: ctx, until or an error end it. The samples' reads run under it, so the
	// last may outlive end, by a tick at most (RS-F1). sctx also ends at end: the senders and
	// the poll loop stop there.
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(until, cancel)()
	sctx, scancel := context.WithDeadline(cctx, end)
	defer scancel()

	from, n := map[string]map[int32]kgo.Offset{}, 0
	for tp, ps := range startEnds {
		from[tp] = map[int32]kgo.Offset{}
		for p, o := range ps {
			from[tp][p] = kgo.NewOffset().At(o)
			n++
		}
	}
	share, fetch := tailShares(cmp.Or(t.Budget, readAheadBytes), n)
	opts := slices.Concat(t.Source, []kgo.Opt{kgo.ClientID(ReaderClientID),
		kgo.ConsumePartitions(from), kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.FetchMaxWait(fetchMaxWait), kgo.FetchMaxPartitionBytes(int32(fetch)),
		kgo.ConnIdleTimeout(connIdleTimeout),
		kgo.WithHooks(append([]kgo.Hook{countConnects{&t.readerConnects}, throttleHook{t.source}}, t.hooks...)...)})
	if t.Rack != "" {
		opts = append(opts, kgo.Rack(t.Rack))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return Ran{}, err
	}
	defer cl.Close()
	t.cl = cl

	call := &tailCall{start: start, end: end, m: m, events: c.Events, jitter: c.Jitter,
		stats: t.Producer.stats, batchBytes: t.Producer.batchBytes}
	s := &tailSamples{start: start, startEnds: startEnds}
	byTP := map[string]map[int32]*tailPart{}
	var wg sync.WaitGroup
	for _, rt := range t.Routes {
		byTP[rt.Source] = map[int32]*tailPart{}
		for _, p := range read[rt.Source] {
			pt := newTailPart(rt.Source, p, share, startEnds[rt.Source][p], len(c.Events))
			byTP[rt.Source][p] = pt
			s.parts = append(s.parts, pt)
			wg.Add(1)
			go func() {
				defer wg.Done()
				t.Producer.sendQueued(ctx, sctx, cl, end, pt, rt, base)
			}()
		}
	}
	var serr error
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		serr = sampleLoop(cctx, start, end, time.Second,
			func(ctx context.Context) (map[string]map[int32]int64, error) { return t.endOffsets(ctx, read) },
			func(at time.Time, ends map[string]map[int32]int64) { t.tick(call, s.parts, s, at, ends) })
		if serr != nil {
			cancel()
		}
	}()
	perr := t.poll(sctx, cl, call, byTP)
	if perr != nil {
		cancel() // a fetch error ends the call: the senders and the sampler stop
	}
	wg.Wait()
	<-sampled
	// pop stops once the call has ended, even with records queued: their copies were
	// scheduled at fetch, so they count past the step's end.
	counts := &tally{n: make([]int64, len(c.Events))}
	for _, pt := range s.parts {
		t.Producer.pastEnd.Add(pt.rest())
		pt.mu.Lock()
		counts.add(pt.counts)
		pt.mu.Unlock()
	}
	t.mu.Lock()
	t.last = s
	t.mu.Unlock()
	ran := Ran{Started: start, Events: liveRealized(start, c.Events, counts.n)}
	if perr != nil {
		return ran, perr
	}
	return ran, serr
}

// sendQueued is one partition's sender: each record's copies when they are due, until sctx ends.
func (p *Producer) sendQueued(ctx, sctx context.Context, cl *kgo.Client, end time.Time, pt *tailPart, rt Route, base int64) {
	for {
		h, ok := pt.pop(sctx)
		if !ok {
			return
		}
		p.sendCopiesAt(ctx, sctx, end, h.rec, rt, h.due, base, h.n)
		pt.sent(cl, h)
	}
}

// poll is the call's fetch loop, until ctx ends or a fetch fails. Each wait for a fetch is
// bounded by pollEvery, and a resumed partition is fetched without one (franz-go's
// ResumeFetchPartitions starts its broker's next fetch), so a partition that sent or a tick
// resumes never waits on the loop. There is no stuckAfter: an idle partition is normal
// (goal 10).
func (t *Tail) poll(ctx context.Context, cl *kgo.Client, c *tailCall, byTP map[string]map[int32]*tailPart) error {
	for {
		pctx, pcancel := context.WithTimeout(ctx, pollEvery)
		fs := cl.PollFetches(pctx)
		pcancel()
		if ctx.Err() != nil {
			return nil // the call ended
		}
		for _, fe := range fs.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) && !errors.Is(fe.Err, context.Canceled) {
				return fmt.Errorf("replay tail: %s[%d]: %w", fe.Topic, fe.Partition, fe.Err)
			}
		}
		now := time.Now() // one fetch's records arrived together
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if pt := byTP[fp.Topic][fp.Partition]; pt != nil {
				pt.take(cl, c, fp.Records, now)
			}
		})
	}
}

// endOffsets is read's end offsets (read_uncommitted's high watermarks, D1) through the
// session's admin client. A partition that fails, or isn't listed, fails the read.
func (t *Tail) endOffsets(ctx context.Context, read map[string][]int32) (map[string]map[int32]int64, error) {
	l, err := t.adm.ListEndOffsets(ctx, slices.Collect(maps.Keys(read))...)
	if err != nil {
		return nil, err
	}
	out := map[string]map[int32]int64{}
	for tp, ps := range read {
		out[tp] = map[int32]int64{}
		for _, p := range ps {
			o, ok := l.Lookup(tp, p)
			switch {
			case !ok:
				return nil, fmt.Errorf("%s[%d]: no end offset listed", tp, p)
			case o.Err != nil:
				return nil, fmt.Errorf("%s[%d]: %w", tp, p, o.Err)
			}
			out[tp][p] = o.Offset
		}
	}
	return out, nil
}

// PassLength is 0: a live tail has no pass.
func (t *Tail) PassLength(multiple float64, c Conditions) time.Duration { return 0 }

// ReaderConnects is how many broker connections the tail's clients have opened so far.
func (t *Tail) ReaderConnects() int64 { return t.readerConnects.Load() }

// Window is the last call's tail over the unix seconds [from, to). The lags and the end
// offsets are the ticks' at from and at to, or the nearest earlier one's (the call's start
// before the first tick). The paused seconds count the ticks in (from, to]: each reports the
// second before it. The throttle is the most any one source broker returned in [from, to).
// MissingTo is to, and MissingFrom from, when the call has no tick there, or no call ran
// (RS-F1, RS-F4).
func (t *Tail) Window(from, to int64) TailWindow {
	w := TailWindow{SourceThrottledMs: t.source.Window(from, to).Throttle.Milliseconds()}
	t.mu.Lock()
	s := t.last
	t.mu.Unlock()
	tickAt := func(sec int64) bool {
		return slices.ContainsFunc(s.ticks, func(tk tailTick) bool { return tk.at == sec })
	}
	if s == nil || !tickAt(to) {
		w.MissingTo = to
	}
	// The first tick is the second after the call's start: a from at or before that start
	// second has the call's start offsets, a sample of its own (RS-F4).
	if s == nil || (from > s.start.Unix() && !tickAt(from)) {
		w.MissingFrom = from
	}
	if s == nil {
		return w
	}
	ends0, lag0 := s.at(from)
	ends1, lag1 := s.at(to)
	w.LagStart, w.LagEnd = lag0, lag1
	for tp, ps := range ends1 {
		for p, e := range ps {
			w.Arrived += e - ends0[tp][p]
		}
	}
	for _, tk := range s.ticks {
		if tk.at <= from || tk.at > to {
			continue
		}
		if tk.budget {
			w.BudgetPausedSeconds++
		}
		if tk.capped {
			w.CapPausedSeconds++
		}
	}
	return w
}

// at is the tick at second sec, or the nearest earlier one: its end offsets and lag. Before
// the first tick it is the call's start: its start offsets, and a lag of 0 by construction.
func (s *tailSamples) at(sec int64) (map[string]map[int32]int64, int64) {
	for i := len(s.ticks) - 1; i >= 0; i-- {
		if tk := s.ticks[i]; tk.at <= sec {
			return tk.ends, tk.lag
		}
	}
	return s.startEnds, 0
}

// Close closes the admin client, if made.
func (t *Tail) Close() {
	if t.adm != nil {
		t.adm.Close()
	}
}

// TailSettings are the tail's memory, connection, rack and cap settings, for tunings.csv.
func TailSettings(rack string, quotaPercent float64) map[string]string {
	clientRack := "none (Rack unset: each partition's leader serves the tail)"
	if rack != "" {
		clientRack = rack + " (Rack)"
	}
	return map[string]string{
		"read.ahead.bytes":          strconv.Itoa(readAheadBytes) + " (the whole call: one even share per partition)",
		"fetch.max.partition.bytes": "a 32nd of the share, at most 1048576 (FetchMaxPartitionBytes)",
		"connections.max.idle.ms":   strconv.FormatInt(connIdleTimeout.Milliseconds(), 10) + " (ConnIdleTimeout)",
		"client.rack":               clientRack,
		"client.id":                 ReaderClientID,
		"fetch.cap": fmt.Sprintf("%g%% over each partition's arrival rate, over a trailing 10 s "+
			"(source.quotaPercent: Understudy's own cap, not a broker quota)", quotaPercent),
	}
}

// nextCopies is this call's copy base. It advances the count by ceil(m), so no copy number repeats.
func (t *Tail) nextCopies(m float64) int64 {
	base := t.copies
	t.copies += int64(math.Ceil(m))
	return base
}

// sampleLoop runs tick at each multiple of every after start, through the last one at or
// before end, and stops when call is done. Each read of ends has until the next multiple
// (RS-F1): a hung source is a miss a tick, not one read held for kgo's 30 s retry timeout.
// So the last read may run past end, by at most every: the call's last tick isn't cut short.
// A read that fails or times out skips its tick; 10 in a row end the loop with
// "replay tail: reading the source's end offsets failed 10 times in a row: <err>".
// A read cut short because call ended is no failure of the source's.
func sampleLoop(call context.Context, start, end time.Time, every time.Duration,
	ends func(context.Context) (map[string]map[int32]int64, error),
	tick func(at time.Time, ends map[string]map[int32]int64)) error {
	misses := 0
	// The first multiple after start, as the scraper's gridStart is for a second.
	for at := start.Truncate(every).Add(every); !at.After(end); at = nextTick(at, time.Now(), every) {
		timer := time.NewTimer(time.Until(at))
		select {
		case <-timer.C:
		case <-call.Done():
			timer.Stop()
			return nil
		}
		rctx, rcancel := context.WithDeadline(call, at.Add(every))
		e, err := ends(rctx)
		rcancel()
		if err == nil {
			misses = 0
			tick(at, e)
			continue
		}
		if misses++; misses >= 10 && call.Err() == nil {
			return fmt.Errorf("replay tail: reading the source's end offsets failed 10 times in a row: %w", err)
		}
	}
	return nil
}

// nextTick is the tick after at: at+every, or, when the last read or tick ran past it, the
// multiple of every that now is in. The ticks it skips are past: read now, each would carry
// now's end offsets under an earlier second (RS-F1).
func nextTick(at, now time.Time, every time.Duration) time.Time {
	if in := now.Truncate(every); in.After(at) {
		return in
	}
	return at.Add(every)
}

// tick is one grid tick (S1, S2, S4). Each partition's lag is max(0, end − next). The tick
// adds adjustment(c.m, last lag, lag) to the second just ended, sets each partition's
// allowance from its arrivals, and appends a tailTick. An adjustment of 0 adds no second, so
// an idle source adds no empty rows to timeseries.csv.
func (t *Tail) tick(c *tailCall, parts []*tailPart, s *tailSamples, at time.Time, ends map[string]map[int32]int64) {
	sec := at.Unix()
	back, _ := s.at(sec - capSeconds) // the end offsets 10 s ago, or at the call's start if sooner
	tk := tailTick{at: sec, ends: ends}
	for _, pt := range parts {
		end := ends[pt.topic][pt.p]
		allow := allowance(end-back[pt.topic][pt.p], end-s.startEnds[pt.topic][pt.p], at.Sub(s.start), t.QuotaPercent)
		next, budget, capped := pt.tick(t.cl, sec, end, allow)
		tk.lag += max(0, end-next)
		tk.budget = tk.budget || budget
		tk.capped = tk.capped || capped
	}
	var prev int64 // the lag at the last tick: 0 at the call's start, by construction
	if n := len(s.ticks); n > 0 {
		prev = s.ticks[n-1].lag
	}
	if adj := adjustment(c.m, prev, tk.lag); adj != 0 {
		c.stats.addScheduled(sec-1, adj)
	}
	s.ticks = append(s.ticks, tk)
}
