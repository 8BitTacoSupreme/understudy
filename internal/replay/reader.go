package replay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// readAheadBytes bounds the memory the reader holds ahead of the schedule, for the whole
// step: payloads never touch disk (ADR-0004). The next pass is read while the current one
// is sent, so each partition gets an even share for each of two passes, and the total
// holds whatever the partition count or record size. A partition stops being fetched when
// it holds its share and resumes once half of it has been sent.
//
// The bound is soft by what arrives after a pause: the fetch that crossed the share and
// one in flight. Fetches are limited on the wire, to share/32 per partition (or one
// record batch, if a batch is larger), but memory holds decompressed records plus
// recordOverhead each: uncompressed 500-byte records overshoot by about a tenth of the
// share, 8:1 compression by up to half, and tiny or very compressible records by more.
const readAheadBytes = 256 << 20

// connIdleTimeout keeps the reader's connections through the wait between passes. A pass
// that fits the read-ahead is read in seconds, then the reader waits until the senders two
// passes back are done: up to a pass. franz-go closes a connection idle for 30 s, so every
// pass longer than that reconnected (lab, 3-minute window: 4 to 12 connections a step
// instead of 3). 9 minutes is the Java client's connections.max.idle.ms default, under the
// broker's 10.
const connIdleTimeout = 9 * time.Minute

// ReaderClientID is the client ID of the replay reader, mirror's and the shadow tail's
// alike; ReaderSettings and TailSettings state it as client.id.
const ReaderClientID = "understudy-replay-reader"

// ReaderSettings are the replay reader's memory and connection settings, for tunings.csv.
func ReaderSettings() map[string]string {
	return map[string]string{
		"read.ahead.bytes":          strconv.Itoa(readAheadBytes) + " (the whole step: an even share per partition for each of two passes)",
		"fetch.max.partition.bytes": "a 32nd of the share, at most 1048576 (FetchMaxPartitionBytes)",
		"connections.max.idle.ms":   strconv.FormatInt(connIdleTimeout.Milliseconds(), 10) + " (ConnIdleTimeout: kept through the wait between passes)",
		"client.id":                 ReaderClientID,
	}
}

// recordOverhead is what a queued record costs besides its key, value and headers: the
// kgo.Record, its slot in the queue, and its framing, which stays in memory with its key
// and value (franz-go decodes them in place, in the fetch buffer or the decompressed batch).
const recordOverhead = int64(unsafe.Sizeof(kgo.Record{})) + 8 + batchFraming

// batchFraming is a record batch's 61-byte header plus about 10 bytes of the record's own
// lengths and deltas: each record is counted as if it came in a batch of its own. A
// producer with linger.ms 0 writes a slow topic that way (the lab's Datagen: 2,988 of 3,000
// batches held one record), and counted without it, those records held twice what the
// reader counted. Records many to a batch are counted up to 61 bytes high, so the reader
// holds less than its budget rather than more.
const batchFraming = 61 + 10

// headerOverhead is what a header costs besides its key and value: its kgo.RecordHeader
// and its two lengths. franz-go copies the key into a string, and the original stays in the
// buffer, so size counts the key twice.
const headerOverhead = int64(unsafe.Sizeof(kgo.RecordHeader{})) + 2

// size is what rec holds in memory while it waits in a partition's queue, as franz-go
// decodes it. TestLiveReadAheadCountsWhatItHolds checks it against the heap.
func size(rec *kgo.Record) int64 {
	n := int64(len(rec.Key)+len(rec.Value)) + recordOverhead
	for _, h := range rec.Headers {
		n += headerOverhead + int64(2*len(h.Key)+len(h.Value))
	}
	return n
}

// shares splits budget over n partitions and two passes, and sizes each partition's fetch
// so what arrives after a pause stays small next to its share (franz-go's default is 1 MiB).
func shares(budget int64, n int) (share, fetch int64) {
	share = budget / int64(2*max(n, 1))
	return share, max(min(1<<20, share/32), 1)
}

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

// CheckRanges is a rerun's check that the source still holds rs (6.2, D5): every non-empty
// range lies within its partition's log, from the log start offset to the end offset. An
// empty range is never read, so it is exempt.
func CheckRanges(ctx context.Context, adm *kadm.Client, rs Ranges) error {
	topics := slices.Sorted(maps.Keys(rs))
	start, err := adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return fmt.Errorf("log start offsets: %w", err)
	}
	end, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return fmt.Errorf("log end offsets: %w", err)
	}
	return outside(rs, start, end)
}

// outside is CheckRanges' judgement on listed start and end offsets: the first range, by
// topic name then partition, that the log no longer holds.
func outside(rs Ranges, start, end kadm.ListedOffsets) error {
	for _, t := range slices.Sorted(maps.Keys(rs)) {
		for _, p := range slices.Sorted(maps.Keys(rs[t])) {
			r := rs[t][p]
			if r.End <= r.Start {
				continue // never read
			}
			s, sok := start.Lookup(t, p)
			e, eok := end.Lookup(t, p)
			if !sok || !eok {
				return fmt.Errorf("%s[%d]: not listed", t, p)
			}
			if err := errors.Join(s.Err, e.Err); err != nil {
				return fmt.Errorf("%s[%d]: %v", t, p, err)
			}
			if r.Start < s.Offset || r.End > e.Offset {
				return fmt.Errorf("%s[%d]: the recorded window is offsets [%d, %d), but the partition now holds [%d, %d)", t, p, r.Start, r.End, s.Offset, e.Offset)
			}
		}
	}
	return nil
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
// which feeds the partition's sender. A partition whose queue holds its share stops being
// fetched until half of it is sent, so a partition whose sender waits for the schedule
// never holds up another: one reader blocked like that starved the rest.
type reader struct {
	cl    *kgo.Client
	rs    Ranges // each partition has records in the window
	share int64  // bytes each partition may hold for each pass
	// idle is when the last pass had read every partition to the window's end, so every
	// partition was paused.
	idle time.Time
	// passStarted, when set (tests only), runs when a partition's sender takes its first
	// record of a pass, with the bytes read ahead for it at that moment.
	passStarted func(topic string, p int32, pass int, ready int64)
}

func newReader(conn []kgo.Opt, rs Ranges, budget int64, connects *atomic.Int64) (*reader, error) {
	start := map[string]map[int32]kgo.Offset{}
	n := 0
	for t, ps := range rs {
		start[t] = map[int32]kgo.Offset{}
		for p, rg := range ps {
			start[t][p] = kgo.NewOffset().At(rg.Start)
			n++
		}
	}
	share, fetch := shares(budget, n)
	cl, err := kgo.NewClient(slices.Concat(conn, []kgo.Opt{kgo.ClientID(ReaderClientID),
		kgo.ConsumePartitions(start),
		// The default resumes at the log's start when retention or a delete passes the next
		// record, and the step replays what is left as if it were the window (fetchErr).
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.FetchMaxWait(fetchMaxWait), kgo.FetchMaxPartitionBytes(int32(fetch)),
		kgo.ConnIdleTimeout(connIdleTimeout), kgo.WithHooks(countConnects{connects})})...)
	if err != nil {
		return nil, err
	}
	return &reader{cl: cl, rs: rs, share: share}, nil
}

func (r *reader) close() { r.cl.Close() }

// partition is one partition's state during a pass.
type partition struct {
	topic string
	p     int32
	rg    Range
	ch    chan *kgo.Record // unbuffered: the read-ahead is the queue, counted in bytes
	more  chan struct{}    // wakes the forwarder
	share int64            // bytes the queue may hold
	// started, when set, runs once the sender has taken the pass's first record (tests).
	started func(ready int64)

	mu       sync.Mutex
	queue    []*kgo.Record
	queued   int64     // bytes in queue (size)
	next     int64     // the next offset this pass needs
	finished bool      // read to the window's end, and no longer fetched
	paused   bool      // not fetched until half the share has been sent
	progress time.Time // the last record, or when fetching resumed
}

// take queues the records this pass still needs and stops fetching the partition if it
// reached the window's end, or if its queue holds its share of the read-ahead.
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
		pt.queued += size(rec)
		pt.next = rec.Offset + 1
		pt.progress = time.Now()
		if rec.Offset >= pt.rg.End-1 {
			pt.finished = true
		}
	}
	stop := !pt.paused && (pt.finished || pt.queued >= pt.share)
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

// lost reports whether the log dropped the first records this pass needs, and fp starts after
// them. The broker says so itself (OFFSET_OUT_OF_RANGE), except when a client's first metadata
// answer for the topic is an error: franz-go then lists offsets, and moves a start below the
// log's start up to it without an error. It does that only before the partition's first record,
// so only a pass's start is judged. Later, next can be behind franz-go's own position, at a
// transaction marker or a compacted batch's tail, and the log's start can pass it with nothing
// lost. A gap that the log's start hasn't passed is compaction's or a transaction marker's, and
// a broker that sends no log start gives -1.
func (pt *partition) lost(fp kgo.FetchPartition) bool {
	if len(fp.Records) == 0 {
		return false
	}
	pt.mu.Lock()
	defer pt.mu.Unlock()
	return pt.next == pt.rg.Start && !pt.finished && fp.Records[0].Offset > pt.next && fp.LogStartOffset > pt.next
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
// fetching once half the share has been sent, and closes the channel when the pass is done.
func (pt *partition) forward(ctx context.Context, cl *kgo.Client, wake chan<- struct{}) {
	defer close(pt.ch)
	for {
		pt.mu.Lock()
		if pt.paused && !pt.finished && pt.queued <= pt.share/2 {
			// Half the share is still read ahead to cover the next fetch.
			pt.paused = false
			pt.progress = time.Now()
			cl.ResumeFetchPartitions(map[string][]int32{pt.topic: {pt.p}})
			select {
			case wake <- struct{}{}:
			default:
			}
		}
		if len(pt.queue) == 0 {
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
		// Counted until the sender has it: until then the forwarder holds it.
		pt.mu.Lock()
		ready := pt.queued
		pt.queued -= size(rec)
		pt.mu.Unlock()
		if pt.started != nil {
			pt.started(ready)
			pt.started = nil
		}
	}
}

// pass reads one pass of the window, from each partition's start, and returns once every
// partition has been read to the window's end. Each record reaches its partition's channel
// in log order, and each channel is closed once all of its records are sent, or the step
// ends: that can be after pass returns.
func (r *reader) pass(ctx context.Context, pass int, out map[string]map[int32]chan *kgo.Record) (err error) {
	// The forwarders outlive the reading: they hand the rest of each queue to its sender
	// while the next pass is read, and stop early on an error here or when the step ends.
	fctx, fcancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		if err != nil {
			fcancel()
			wg.Wait() // forwarders stop and close their channels
			return
		}
		go func() { wg.Wait(); fcancel() }()
	}()
	wake := make(chan struct{}, 1)
	var parts []*partition
	byTP := map[string]map[int32]*partition{}
	seek, all := map[string]map[int32]kgo.EpochOffset{}, map[string][]int32{}
	for t, ps := range out {
		byTP[t], seek[t] = map[int32]*partition{}, map[int32]kgo.EpochOffset{}
		for p, ch := range ps {
			rg := r.rs[t][p]
			pt := &partition{topic: t, p: p, rg: rg, ch: ch, more: make(chan struct{}, 1), share: r.share,
				next: rg.Start, progress: time.Now()}
			if r.passStarted != nil {
				pt.started = func(ready int64) { r.passStarted(t, p, pass, ready) }
			}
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
		go func() { defer wg.Done(); pt.forward(fctx, r.cl, wake) }()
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
				return fetchErr(fe)
			}
		}
		if err := takeAll(r.cl, fs, byTP); err != nil {
			return err
		}
	}
}

// takeAll hands each partition its records from one poll. A partition that lost some ends the
// pass, with the error an OFFSET_OUT_OF_RANGE gives. The other partitions' records are taken
// wherever they are in the poll: the pass ends either way, and what is queued is dropped.
func takeAll(cl *kgo.Client, fs kgo.Fetches, byTP map[string]map[int32]*partition) (err error) {
	fs.EachPartition(func(fp kgo.FetchTopicPartition) {
		pt := byTP[fp.Topic][fp.Partition]
		if pt == nil {
			return
		}
		if pt.lost(fp.FetchPartition) {
			err = fetchErr(kgo.FetchError{Topic: fp.Topic, Partition: fp.Partition, Err: kerr.OffsetOutOfRange})
			return
		}
		pt.take(cl, fp.Records)
	})
	return err
}

// fetchErr is the error a failed fetch ends the pass with. OFFSET_OUT_OF_RANGE reaches it
// from the partition's leader alone: a follower that is behind, or has a later log start, is
// retried or left for the leader (franz-go).
func fetchErr(fe kgo.FetchError) error {
	if errors.Is(fe.Err, kerr.OffsetOutOfRange) {
		return fmt.Errorf("replay reader: %s[%d]: the source no longer holds the window's next record: retention or a delete moved the log past it during the run: %w", fe.Topic, fe.Partition, fe.Err)
	}
	return fmt.Errorf("replay reader: %s[%d]: %w", fe.Topic, fe.Partition, fe.Err)
}

// countConnects counts the reader's successful broker connections.
type countConnects struct{ n *atomic.Int64 }

func (c countConnects) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err == nil {
		c.n.Add(1)
	}
}
