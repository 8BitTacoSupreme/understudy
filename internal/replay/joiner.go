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
	sent   map[recordKey]time.Time // acked, not yet read
	read   map[recordKey]time.Time // read, not yet acked
	// Evicted unmatched entries, and matches timed backwards.
	foreign, missed, impossible int
}

type recordKey struct {
	topic     string
	partition int32
	offset    int64
}

// NewJoiner calls record for every matched record.
func NewJoiner(record func(readAt time.Time, e2e time.Duration)) *Joiner {
	return &Joiner{record: record, sent: map[recordKey]time.Time{}, read: map[recordKey]time.Time{}}
}

// Acked is called when the broker acknowledged a record sent at sentAt.
func (j *Joiner) Acked(topic string, partition int32, offset int64, sentAt time.Time) {
	k := recordKey{topic, partition, offset}
	j.mu.Lock()
	defer j.mu.Unlock()
	if readAt, ok := j.read[k]; ok {
		delete(j.read, k)
		j.match(readAt, sentAt)
		return
	}
	j.sent[k] = sentAt
}

// Read is called when the observer read a record at readAt.
func (j *Joiner) Read(topic string, partition int32, offset int64, readAt time.Time) {
	k := recordKey{topic, partition, offset}
	j.mu.Lock()
	defer j.mu.Unlock()
	if sentAt, ok := j.sent[k]; ok {
		delete(j.sent, k)
		j.match(readAt, sentAt)
		return
	}
	j.read[k] = readAt
}

// match records one E2E; the caller holds mu.
func (j *Joiner) match(readAt, sentAt time.Time) {
	d := readAt.Sub(sentAt)
	if d < 0 {
		j.impossible++
		return
	}
	j.record(readAt, d)
}

// Pending is how many acked records are waiting for their read, and reads for their ack.
func (j *Joiner) Pending() (sent, read int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.sent), len(j.read)
}

// Sweep evicts entries older than maxAge at now and returns how many reads had no send
// (foreign records on the target topic) and how many sends were never read.
func (j *Joiner) Sweep(now time.Time, maxAge time.Duration) (foreign, missed int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for k, at := range j.read {
		if now.Sub(at) > maxAge {
			delete(j.read, k)
			foreign++
		}
	}
	for k, at := range j.sent {
		if now.Sub(at) > maxAge {
			delete(j.sent, k)
			missed++
		}
	}
	j.foreign += foreign
	j.missed += missed
	return foreign, missed
}

// Totals are the evictions over the Joiner's life.
func (j *Joiner) Totals() (foreign, missed int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.foreign, j.missed
}

// Impossible counts reads timed before their send: a bug, never a latency.
func (j *Joiner) Impossible() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.impossible
}
