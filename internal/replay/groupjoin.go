package replay

import (
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

// maxGroupHeld caps the group's held sends and early reads together, so a group that falls
// behind a step's acks cannot grow the join without bound.
const maxGroupHeld = 1_000_000

// MaxGroupHeld is maxGroupHeld for run.json's consumer.max_held.
const MaxGroupHeld = maxGroupHeld

// groupSide is the group's join (approach A): its own lock and maps, never the observer's.
type groupSide struct {
	timed                                 atomic.Bool // the lock-free fast path; under mu, nil maps also mean "not timed"
	mu                                    sync.Mutex
	limit                                 int                                       // maxGroupHeld; a test lowers it
	now                                   func() time.Time                          // the clock StartGroupTiming reads; a test replaces it
	startedAt                             time.Time                                 // when timing started: an ack of a record sent before it is an earlier step's
	record                                func(readAt time.Time, e2e time.Duration) // the group's E2E store
	held                                  map[recordKey]time.Time                   // acked while timed, not yet read by the group
	early                                 map[recordKey]time.Time                   // read by the group while timed, not yet acked
	ackedTo                               map[partitionKey]int64                    // one past the highest offset acked; starts as the observer's
	refusedAcks, refusedReads, impossible int
}

// GroupTiming is what one timed span of the group's reads left.
type GroupTiming struct {
	Missed     int64 // sent and acked while timed, and not matched by the stop: held sends left + acks refused at the cap
	CapReached bool  // the cap refused an ack or a read
	Impossible int64 // group reads timed before their send: a bug, never a latency
}

// SetGroupRecorder sets where the group's matched E2Es go. Call it before the first timed span.
func (j *Joiner) SetGroupRecorder(record func(readAt time.Time, e2e time.Duration)) {
	j.g.mu.Lock()
	defer j.g.mu.Unlock()
	j.g.record = record
}

// StartGroupTiming begins a timed span: the group's reads are joined with acks from now until
// StopGroupTiming. Reads of offsets the observer's side had already seen acked are dropped,
// and so are acks of records sent before now: an earlier step's, acked late.
func (j *Joiner) StartGroupTiming() {
	start := j.g.now()
	j.mu.Lock()
	ack := maps.Clone(j.ackedTo)
	j.mu.Unlock()
	j.g.mu.Lock()
	defer j.g.mu.Unlock()
	j.g.held = map[recordKey]time.Time{}
	j.g.early = map[recordKey]time.Time{}
	j.g.ackedTo = ack
	j.g.startedAt = start
	j.g.timed.Store(true)
}

// StopGroupTiming ends the span, reports what it left and empties the group's side.
func (j *Joiner) StopGroupTiming() GroupTiming {
	j.g.mu.Lock()
	defer j.g.mu.Unlock()
	j.g.timed.Store(false)
	out := GroupTiming{
		Missed:     int64(len(j.g.held) + j.g.refusedAcks),
		CapReached: j.g.refusedAcks+j.g.refusedReads > 0,
		Impossible: int64(j.g.impossible),
	}
	// nil, not clear: a capped map keeps its buckets after clear.
	j.g.held, j.g.early, j.g.ackedTo = nil, nil, nil
	j.g.refusedAcks, j.g.refusedReads, j.g.impossible = 0, 0, 0
	return out
}

// room reports whether the group may hold one more send or read; the caller holds g.mu.
func (g *groupSide) room() bool { return len(g.held)+len(g.early) < g.limit }

// match records one group E2E; the caller holds g.mu.
func (g *groupSide) match(readAt, sentAt time.Time) {
	if readAt.Before(sentAt) {
		g.impossible++
		return
	}
	g.record(readAt, readAt.Sub(sentAt))
}

// GroupRead is called when a member of the group fetched a record at readAt.
func (j *Joiner) GroupRead(topic string, partition int32, offset int64, readAt time.Time) {
	if !j.g.timed.Load() {
		return
	}
	k := recordKey{topic, partition, offset}
	j.g.mu.Lock()
	defer j.g.mu.Unlock()
	if j.g.held == nil {
		return
	}
	if sentAt, ok := j.g.held[k]; ok {
		delete(j.g.held, k)
		j.g.match(readAt, sentAt)
		return
	}
	// Below what was acked and not held: already matched, refused at the cap, or a re-read
	// after a rebalance. Never a second E2E.
	if offset < j.g.ackedTo[partitionKey{topic, partition}] {
		return
	}
	if !j.g.room() {
		j.g.refusedReads++
		return
	}
	j.g.early[k] = readAt
}

// groupAcked is called first in Acked: the group's half of the join for one acked record.
func (j *Joiner) groupAcked(k recordKey, sentAt time.Time) {
	if !j.g.timed.Load() {
		return
	}
	j.g.mu.Lock()
	defer j.g.mu.Unlock()
	if j.g.held == nil {
		return
	}
	if p := (partitionKey{k.topic, k.partition}); k.offset >= j.g.ackedTo[p] {
		j.g.ackedTo[p] = k.offset + 1
	}
	// Sent before timing started: an earlier step's record, not this step's to time. Never
	// held, refused or missed. ackedTo still moves past it, so a later read of it is dropped;
	// a read before this ack stays in early, which is never missed and is emptied at the stop.
	if sentAt.Before(j.g.startedAt) {
		return
	}
	if readAt, ok := j.g.early[k]; ok {
		delete(j.g.early, k)
		j.g.match(readAt, sentAt)
		return
	}
	if !j.g.room() {
		j.g.refusedAcks++
		return
	}
	j.g.held[k] = sentAt
}
