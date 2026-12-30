package replay

import (
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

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
