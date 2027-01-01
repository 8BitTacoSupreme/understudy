package replay

import (
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
)

// LateAfter is how late a record can be and still count as on time: sent that long after it was due,
// and read back that long after its send, or thresholds.p99Ms after it where that is longer.
const LateAfter = time.Second

// Count is a number of records, and the bytes of their keys and values.
type Count struct {
	Records int64 `json:"records"`
	Bytes   int64 `json:"bytes"`
	// LeftOut is, of Late, InTime and WithinP99, the size of the largest record that the count makes
	// missing: of Late one of its own, of the others one that was sent and isn't in it.
	LeftOut int64 `json:"left_out,omitempty"`
}

func (c *Count) add(bytes int64) {
	c.Records++
	c.Bytes += bytes
}

func (c *Count) plus(o Count) {
	c.Records += o.Records
	c.Bytes += o.Bytes
	c.LeftOut = max(c.LeftOut, o.LeftOut)
}

// Volume is what became of the records sent in a window. All its counts are of those same records,
// whenever the rest happened: one at the window's edge can't be in one count and miss in the next.
type Volume struct {
	Sent Count `json:"sent"`
	// Late were sent more than LateAfter after they were due.
	Late Count `json:"late"`
	// Acked were acknowledged since, and Read were read back too.
	Acked Count `json:"acked"`
	Read  Count `json:"read"`
	// InTime were read back within LateAfter of their send, or within thresholds.p99Ms where that is
	// longer. WithinP99 were within thresholds.p99Ms: shown, never judged.
	InTime    Count `json:"in_time"`
	WithinP99 Count `json:"within_p99"`
	// BusiestSecond is the most bytes sent in one second.
	BusiestSecond int64 `json:"busiest_second_bytes"`
	Sizes         Sizes `json:"sizes"`
}

// Sizes are of the sent records' keys and values: the median, within 0.1% and never above the
// largest, and the largest.
type Sizes struct {
	P50     int64 `json:"p50"`
	Largest int64 `json:"largest"`
}

// Missing is what made lacks of v.Sent, as shares of the records and of the bytes. The bytes are
// without made.LeftOut, and never below 0. Both are 0 when nothing was sent.
func (v *Volume) Missing(made Count) (records, bytes float64) {
	if v.Sent.Records > 0 {
		records = float64(v.Sent.Records-made.Records) / float64(v.Sent.Records)
	}
	if v.Sent.Bytes > 0 { // records can all be empty
		bytes = max(0, float64(v.Sent.Bytes-made.Bytes-made.LeftOut)/float64(v.Sent.Bytes))
	}
	return records, bytes
}

// volumeSecond is Volume's counts for the records sent in one second, without Sent: SendSecond has it.
type volumeSecond struct {
	late, acked, read, inTime, withinP99 Count
	largest                              int64
	// The sizes in bytes of all sent, of those in time and of those within p99Ms.
	sizes, inTimeSizes, withinP99Sizes hdr.Hist
}

// Reads makes j tell s of each record that was read back, and s count those in time under p99,
// thresholds.p99Ms. Call it before anything is sent.
func (s *Stats) Reads(j *Joiner, p99 time.Duration) {
	s.mu.Lock()
	s.p99, s.limit = p99, max(p99, LateAfter)
	s.mu.Unlock()
	j.mu.Lock()
	j.matched = s.readBack
	j.mu.Unlock()
}

// readBack counts a record sent at sentAt that was read e2e later, in the second of its send.
func (s *Stats) readBack(sentAt time.Time, e2e time.Duration, bytes int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := &s.bucket(sentAt.Unix()).volume
	v.read.add(bytes)
	if e2e <= s.limit {
		v.inTime.add(bytes)
		_ = v.inTimeSizes.Record(bytes)
	}
	if e2e <= s.p99 {
		v.withinP99.add(bytes)
		_ = v.withinP99Sizes.Record(bytes)
	}
}

// Volume is of the records sent in the whole seconds [from, to) (unix seconds), as it stands at now.
// A second whose records could still be read back in time is in none of the six counts yet, but it is
// in BusiestSecond and Sizes.
func (s *Stats) Volume(from, to int64, now time.Time) *Volume {
	s.mu.Lock()
	defer s.mu.Unlock()
	settled := now.Add(-s.limit).Unix() // the seconds before this one are
	v := &Volume{}
	var sizes []*hdr.Hist
	for _, b := range s.secs {
		if b.Unix < from || b.Unix >= to {
			continue
		}
		v.BusiestSecond = max(v.BusiestSecond, b.Bytes)
		v.Sizes.Largest = max(v.Sizes.Largest, b.volume.largest)
		sizes = append(sizes, &b.volume.sizes)
		if b.Unix >= settled {
			continue
		}
		v.Sent.plus(Count{Records: b.Sent, Bytes: b.Bytes})
		v.Late.plus(b.volume.late)
		v.Acked.plus(b.volume.acked)
		v.Read.plus(b.volume.read)
		v.InTime.plus(b.volume.inTime)
		v.WithinP99.plus(b.volume.withinP99)
		v.InTime.leaveOut(b, b.volume.inTime, &b.volume.inTimeSizes)
		v.WithinP99.leaveOut(b, b.volume.withinP99, &b.volume.withinP99Sizes)
	}
	v.Sizes.P50 = min(hdr.Median(sizes), v.Sizes.Largest) // a bucket's top can be over the largest
	return v
}

// leaveOut raises c.LeftOut to the largest record that was sent in b's second and isn't in made, whose
// sizes are sizes. It compares the two histograms only where that can be larger than what c has.
func (c *Count) leaveOut(b *SendSecond, made Count, sizes *hdr.Hist) {
	if b.Sent > made.Records && b.volume.largest > c.LeftOut {
		c.LeftOut = max(c.LeftOut, min(hdr.LargestMissing(&b.volume.sizes, sizes), b.volume.largest))
	}
}

// lane is one source partition's sender, as of the last record that it took.
type lane struct {
	sent   time.Time     // when it took that record
	behind time.Duration // how far behind its schedule waiting for acknowledgements had put it then
	// held is how long after sent Produce let go of the record, in ns: 0 while it still holds it, and 1
	// when the record didn't have to wait for room in the producer's buffer.
	held atomic.Int64
}

// stood is how far behind the sender was at at, before it took another record. One that is behind takes
// its next record at once. So since Produce let go it had nothing to take: that time makes up for its
// waits, and after LateAfter of it the sender had none due. Below 0 is as good as 0.
func (l *lane) stood(at time.Time) time.Duration {
	since, held := at.Sub(l.sent), time.Duration(l.held.Load())
	if held == 0 || held > since {
		return l.behind + since // Produce still had the record
	}
	if since-held >= LateAfter {
		return 0
	}
	return l.behind + held - (since - held)
}

// Behind is the sender that waiting for acknowledgements had put furthest behind its schedule.
type Behind struct {
	Topic   string // the source topic
	By      time.Duration
	OneSize bool // every record that the senders took since the run began had one size
}

// took is from's sender taking its next record at at, delay after that was due. The caller holds mu.
func (s *Stats) took(from partitionKey, at time.Time, delay time.Duration) *lane {
	l := s.lanes[from]
	if l == nil {
		l = &lane{sent: at}
		s.lanes[from] = l
	}
	if l.behind+time.Duration(l.held.Load()) > LateAfter {
		// A step is judged some seconds after its window's end: keep where the sender stood at each whole
		// second since its last record. This one was next in line then, so the sender was behind by no more
		// than this one was late by that second.
		for sec := l.sent.Unix() + 1; sec <= at.Unix(); sec++ {
			end := time.Unix(sec, 0)
			by := min(l.stood(end), delay-at.Sub(end))
			if by > max(LateAfter, s.behind[sec].By) {
				s.behind[sec] = Behind{Topic: from.topic, By: by}
			}
		}
	}
	// What makes it late beyond the waits is its source, or Understudy. Once it is on time, the waits are
	// made up for.
	l.sent, l.behind = at, max(0, min(l.stood(at), delay))
	l.held.Store(0)
	return l
}

// Behind is the sender that was furthest behind at end (unix seconds), or the zero Behind when none was by
// more than LateAfter. What was due there and not taken yet is in no count.
func (s *Stats) Behind(end int64) Behind {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, at := s.behind[end], time.Unix(end, 0)
	for from, l := range s.lanes {
		if l.sent.After(at) {
			continue // took kept where it stood at end
		}
		if by := l.stood(at); by > max(LateAfter, b.By) {
			b = Behind{Topic: from.topic, By: by}
		}
	}
	b.OneSize = b.By > 0 && s.smallest == s.largest
	return b
}

// room tells whether the producer's buffer was full while Produce held a record. Without that, the time
// that ordinary calls take would add up to a wait for the cluster. It counts as franz-go does, but a
// record is in it from just before its Produce, also while that waits for room, until its promise. So
// whichever came last while a record waits has found the buffer full, and it came no earlier than that
// record.
type room struct {
	records, bytes atomic.Int64
	full           atomic.Int64 // how many records found it full
}

// enter counts a record of size bytes in. It returns full as it was before: when that has grown by the
// time that Produce returns, the record may have waited for room.
func (r *room) enter(size int64) (full int64) {
	full = r.full.Load()
	records, bytes := r.records.Add(1), r.bytes.Add(size)
	if records > maxBufferedRecords || bytes > maxBufferedBytes {
		r.full.Add(1)
	}
	return full
}

func (r *room) leave(size int64) {
	r.records.Add(-1)
	r.bytes.Add(-size)
}

// bufferSize is what franz-go counts for rec in its buffer.
func bufferSize(rec *kgo.Record) int64 {
	n := len(rec.Key) + len(rec.Value)
	for _, h := range rec.Headers {
		n += len(h.Key) + len(h.Value)
	}
	return int64(n)
}

// TooLarge is the records that don't fit: how many, and the batchBytes that the largest needs.
type TooLarge struct {
	Records int64 `json:"records"`
	Needs   int64 `json:"needs_batch_bytes"`
}

func (t *TooLarge) plus(o TooLarge) {
	t.Records += o.Records
	t.Needs = max(t.Needs, o.Needs)
}

// AddTooLarge takes a record due at due out of that second's Scheduled and into its TooLarge: it
// is never sent. needs is the batchBytes that would hold it. Exported, so that the tests of
// internal/run can fill a Stats.
func (s *Stats) AddTooLarge(due time.Time, needs int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bucket(due.Unix())
	b.Scheduled--
	b.tooLarge.plus(TooLarge{Records: 1, Needs: needs})
}

// TooLarge is the whole run's.
func (s *Stats) TooLarge() TooLarge {
	s.mu.Lock()
	defer s.mu.Unlock()
	var t TooLarge
	for _, b := range s.secs {
		t.plus(b.tooLarge)
	}
	return t
}

// batchLimit is the most that a record's own batch (batchSize) can have: target.producer.batchBytes,
// or MaxBufferedBytes if that is less.
func batchLimit(p config.Producer) int64 { return min(int64(*p.BatchBytes), maxBufferedBytes) }

// batchHeader is the most that franz-go 1.22.3 counts for a batch before its first record: the
// 61-byte header, and 4 for its length. It counts that until it knows the broker's produce version,
// and for versions 3 to 8. From version 9 on the length takes 1.
const batchHeader = 61 + 4

// batchSize is the most bytes that franz-go counts for a batch that holds rec alone,
// uncompressed. It refuses a record for which its count is over ProducerBatchMaxBytes, without
// asking the broker. So none that it refuses gets past batchSize, and one that is 1 to 3 bytes over
// what fits is left out although franz-go would take it from produce version 9 on.
func batchSize(rec *kgo.Record) int64 {
	field := func(n int) int { return kbin.VarintLen(int32(n)) + n }
	// Attributes and the two deltas, then the key, the value and the headers.
	n := 3 + field(len(rec.Key)) + field(len(rec.Value)) + kbin.VarintLen(int32(len(rec.Headers)))
	for _, h := range rec.Headers {
		n += field(len(h.Key)) + field(len(h.Value))
	}
	return int64(batchHeader + field(n))
}
