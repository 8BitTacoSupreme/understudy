package replay

import (
	"sync"
	"time"
)

// Joiner matches what the producer sent with what the observer read, by topic, partition
// and offset (ADR-0004). E2E is read time minus send time, both from this process's
// monotonic clock, so it is single-clock by construction and needs no CreateTime.
type Joiner struct {
	mu     sync.Mutex
	record func(readAt time.Time, e2e time.Duration)
	sent   map[recordKey]ackedRecord // acked, not yet read
	read   map[recordKey]time.Time   // read, not yet acked
	readTo map[partitionKey]int64    // the next offset the observer will read
	// ackedTo is one past the highest offset acked
	ackedTo map[partitionKey]int64
	// last is the latest-sent Source acked per target and source partition, and per copy
	// when perCopy is set.
	last       map[orderKey]Source
	perCopy    bool // shadow (D3): see OrderPerCopy
	ledger     Ledger
	impossible int // matches timed backwards
	// matched, when set, is told what record is, with the record's send and size (Stats.Reads).
	matched func(sentAt time.Time, e2e time.Duration, bytes int64)
	// g is the own consumer group's half of the join (groupjoin.go); it never writes the fields above; StartGroupTiming only reads (clones) ackedTo under j.mu.
	g groupSide
}

type recordKey struct {
	topic     string
	partition int32
	offset    int64
}

// ackedRecord is an acked record that waits for its read.
type ackedRecord struct {
	sentAt time.Time
	bytes  int64
}

type partitionKey struct {
	topic     string
	partition int32
}

type orderKey struct {
	target, source partitionKey
	copy           int64 // Source.Copy with OrderPerCopy (shadow); 0 in mirror
}

// NewJoiner calls record for every matched record.
func NewJoiner(record func(readAt time.Time, e2e time.Duration)) *Joiner {
	j := &Joiner{record: record, sent: map[recordKey]ackedRecord{}, read: map[recordKey]time.Time{},
		readTo: map[partitionKey]int64{}, ackedTo: map[partitionKey]int64{}, last: map[orderKey]Source{}}
	j.g.limit = maxGroupHeld
	j.g.now = time.Now
	return j
}

// Source is where a replayed record came from: its source topic, partition and offset, and
// Copy, the pass that sent it, counted across steps. A source partition's passes run one
// after another, each in offset order, so (Copy, Offset) is the order Understudy should
// have sent the partition's records in, whatever happened inside it before the send.
type Source struct {
	Topic     string
	Partition int32
	Copy      int64
	Offset    int64
	Bytes     int64 // of its key and value
}

// before reports whether s was due to be sent before o.
func (s Source) before(o Source) bool {
	return s.Copy < o.Copy || s.Copy == o.Copy && s.Offset < o.Offset
}

// Ledger is what no-loss counts. Every acked record ends up matched, lost, unread or
// expired.
type Ledger struct {
	Matched int64 // acked and read back
	// Lost: acked, and the observer read past its offset without seeing it.
	Lost int64
	// Unread: acked, and the observer never got that far.
	Unread int64
	// Foreign: read on a target topic and never acked by Understudy: another writer's
	// record, or a duplicate of one of Understudy's.
	Foreign int64
	// OutOfOrder: landed in a target partition after a record its source partition was
	// sent later than.
	OutOfOrder int64
	// Expired: acked, unread, and below its partition's log start at the end: retention
	// deleted it before the observer got to it.
	Expired int64
}

// OrderPerCopy makes the order check per (target partition, source partition, copy) (D3):
// shadow sends a record's copies together, so a later copy of a record lands before an
// earlier copy of the next one. Call it before anything is sent.
func (j *Joiner) OrderPerCopy() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.perCopy = true
}

// Ledger returns the counts so far.
func (j *Joiner) Ledger() Ledger {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.ledger
}

// ReadTo is, per topic and partition, the next offset the observer will read.
func (j *Joiner) ReadTo() map[string]map[int32]int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := map[string]map[int32]int64{}
	for k, next := range j.readTo {
		if out[k.topic] == nil {
			out[k.topic] = map[int32]int64{}
		}
		out[k.topic][k.partition] = next
	}
	return out
}

// Acked is called when the broker acknowledged a record sent at sentAt, from src.
func (j *Joiner) Acked(topic string, partition int32, offset int64, sentAt time.Time, src Source) {
	k := recordKey{topic, partition, offset}
	j.groupAcked(k, sentAt)
	j.mu.Lock()
	defer j.mu.Unlock()
	// franz-go calls promises one at a time, in offset order per partition, so acks arrive
	// in the target log's order: a source due before one acked earlier landed out of order.
	o := orderKey{target: partitionKey{topic, partition}, source: partitionKey{src.Topic, src.Partition}}
	if j.perCopy {
		o.copy = src.Copy
	}
	if last, ok := j.last[o]; ok && src.before(last) {
		j.ledger.OutOfOrder++
	} else {
		j.last[o] = src
	}
	if p := (partitionKey{topic, partition}); offset >= j.ackedTo[p] {
		j.ackedTo[p] = offset + 1
	}
	if readAt, ok := j.read[k]; ok {
		delete(j.read, k)
		j.match(readAt, ackedRecord{sentAt, src.Bytes})
		return
	}
	// A second ack at an offset still waiting for its read: the log was truncated after
	// the first (acks 1, or an unclean leader election) and the offset written again. The
	// first record is gone.
	if _, ok := j.sent[k]; ok {
		j.ledger.Lost++
	}
	j.sent[k] = ackedRecord{sentAt, src.Bytes}
}

// Read is called when the observer read a record at readAt.
func (j *Joiner) Read(topic string, partition int32, offset int64, readAt time.Time) {
	k := recordKey{topic, partition, offset}
	j.mu.Lock()
	defer j.mu.Unlock()
	if p := (partitionKey{topic, partition}); offset >= j.readTo[p] {
		j.readTo[p] = offset + 1
	}
	if sent, ok := j.sent[k]; ok {
		delete(j.sent, k)
		j.match(readAt, sent)
		return
	}
	j.read[k] = readAt
}

// match records one E2E; the caller holds mu.
func (j *Joiner) match(readAt time.Time, sent ackedRecord) {
	j.ledger.Matched++
	d := readAt.Sub(sent.sentAt)
	if d < 0 {
		j.impossible++
		return
	}
	j.record(readAt, d)
	if j.matched != nil {
		j.matched(sent.sentAt, d, sent.bytes)
	}
}

// Pending is how many acked records are waiting for their read, and reads for their ack.
func (j *Joiner) Pending() (sent, read int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.sent), len(j.read)
}

// Sweep evicts what will not be matched and returns how many reads had no send (foreign
// records on the target topic) and how many sends were never read. A read is foreign once
// it is older than maxAge at now. A send is lost as soon as the observer has read past its
// offset (it reads each partition in order), and unread once it is older than maxAge
// without that.
func (j *Joiner) Sweep(now time.Time, maxAge time.Duration) (foreign, missed int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for k, at := range j.read {
		if now.Sub(at) > maxAge {
			delete(j.read, k)
			foreign++
		}
	}
	var lost, unread int
	for k, sent := range j.sent {
		switch {
		case j.readTo[partitionKey{k.topic, k.partition}] > k.offset:
			delete(j.sent, k)
			lost++
		case now.Sub(sent.sentAt) > maxAge:
			delete(j.sent, k)
			unread++
		}
	}
	j.ledger.Foreign += int64(foreign)
	j.ledger.Lost += int64(lost)
	j.ledger.Unread += int64(unread)
	return foreign, lost + unread
}

// Totals are the evictions over the Joiner's life: foreign reads, and sends lost, unread or
// expired.
func (j *Joiner) Totals() (foreign, missed int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return int(j.ledger.Foreign), int(j.ledger.Lost + j.ledger.Unread + j.ledger.Expired)
}

// Impossible counts reads timed before their send: a bug, never a latency.
func (j *Joiner) Impossible() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.impossible
}

// Expire counts the acked records still unread below their partition's log start as
// expired: retention deleted them before the observer read them, and the observer, which
// resumes at the log start, will read past them without their being lost. It returns how
// many expired. Call it before the final Sweep, which would count them lost.
func (j *Joiner) Expire(logStart map[string]map[int32]int64) int {
	j.mu.Lock()
	defer j.mu.Unlock()
	n := 0
	for k := range j.sent {
		if k.offset < logStart[k.topic][k.partition] {
			delete(j.sent, k)
			n++
		}
	}
	j.ledger.Expired += int64(n)
	return n
}

// AckedTo is, per topic and partition, one past the highest offset acked.
func (j *Joiner) AckedTo() map[string]map[int32]int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := map[string]map[int32]int64{}
	for k, next := range j.ackedTo {
		if out[k.topic] == nil {
			out[k.topic] = map[int32]int64{}
		}
		out[k.topic][k.partition] = next
	}
	return out
}
