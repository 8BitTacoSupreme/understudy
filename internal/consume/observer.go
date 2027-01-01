// Package consume is the passive observer: a group-less consumer that reads the target
// topics from their end and records E2E latency (receive time − CreateTime) per second.
// It commits nothing and joins no group, so it can't disturb the cluster's own consumers.
package consume

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/hdr"
)

// batchHeaderBytes is the size of a v2 record batch header (baseOffset 8, length 4,
// leader epoch 4, magic 1, crc 4, attributes 2, last offset delta 4, base and max
// timestamp 8+8, producer id 8, epoch 2, base sequence 4, record count 4). franz-go's
// CompressedBytes is only the records section (source.go: len(t.Records)), while the
// broker's BytesInPerSec counts whole batches, so wire bytes = CompressedBytes + 61.
const batchHeaderBytes = 61

// maxE2EMicros bounds the histogram: E2E over an hour is recorded as overflow.
const maxE2EMicros = int64(time.Hour / time.Microsecond)

// Second is everything observed during one wall-clock second (observer clock).
type Second struct {
	Unix int64 `json:"unix"`
	// Records counts data records; LogAppendTime and Negatives are subsets of it.
	Records int64 `json:"records"`
	// LogAppendTime records carry the broker's append time, not the producer's, so their
	// E2E isn't recorded.
	LogAppendTime int64 `json:"log_append_time"`
	// Negatives arrived before their CreateTime: the stamping clock is ahead of ours.
	Negatives int64 `json:"negatives"`
	Overflow  int64 `json:"overflow"`
	Batches   int64 `json:"batches"`
	WireBytes int64 `json:"wire_bytes"`
	// FetchErrors counts errors returned by polling.
	FetchErrors int64    `json:"fetch_errors"`
	hist        hdr.Hist // E2E in µs
}

// Observer implements franz-go's fetch hooks and keeps per-second buckets.
type Observer struct {
	mu      sync.Mutex
	secs    map[int64]*Second
	newest  int64 // the newest second with an E2E value
	lastErr string
	// keyed, when set, receives every record instead of the CreateTime E2E (replay mode).
	keyed func(topic string, partition int32, offset int64, at time.Time)
}

// NewObserver returns an empty observer that measures E2E from CreateTime.
func NewObserver() *Observer { return &Observer{secs: map[int64]*Second{}} }

// NewKeyedObserver returns an observer for replay mode (ADR-0004). It counts records and
// passes each one's topic, partition, offset and read time to match; the matcher reports
// E2E back with RecordE2E. CreateTime is not used.
func NewKeyedObserver(match func(topic string, partition int32, offset int64, at time.Time)) *Observer {
	return &Observer{secs: map[int64]*Second{}, keyed: match}
}

// RecordE2E adds one E2E measured elsewhere (by the replay matcher), in the second of at.
func (o *Observer) RecordE2E(at time.Time, d time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.recordLatency(o.bucket(at.Unix()), d)
}

func (o *Observer) bucket(sec int64) *Second {
	b := o.secs[sec]
	if b == nil {
		b = &Second{Unix: sec}
		o.secs[sec] = b
	}
	return b
}

// OnFetchRecordBuffered is called by franz-go once a fetch response has been decoded,
// for each record, before the record is polled. Measuring here leaves the poll loop out.
func (o *Observer) OnFetchRecordBuffered(r *kgo.Record) {
	now := time.Now()
	if o.keyed != nil {
		o.mu.Lock()
		o.bucket(now.Unix()).Records++
		o.mu.Unlock()
		// Outside the lock: the matcher may call RecordE2E.
		o.keyed(r.Topic, r.Partition, r.Offset, now)
		return
	}
	o.record(r.Timestamp, r.Attrs.TimestampType() == 1, now)
}

func (o *Observer) record(ts time.Time, logAppendTime bool, now time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	b := o.bucket(now.Unix())
	b.Records++
	if logAppendTime {
		b.LogAppendTime++
		return
	}
	d := now.Sub(ts)
	if d < 0 {
		b.Negatives++
		return
	}
	o.recordLatency(b, d)
}

// recordLatency adds d to b's histogram; the caller holds mu.
func (o *Observer) recordLatency(b *Second, d time.Duration) {
	us := d.Microseconds()
	if us < 1 {
		us = 1 // CreateTime has 1 ms resolution, so a sub-µs E2E only means "this millisecond"
	}
	if err := b.hist.Record(us); err != nil {
		b.Overflow++
	}
	if b.Unix > o.newest { // pack the seconds now hdr.PackAfter behind
		o.newest = b.Unix
		for _, old := range o.secs {
			if old.Unix <= b.Unix-hdr.PackAfter {
				old.hist.Pack()
			}
		}
	}
}

// OnFetchBatchRead counts batches and their bytes on the wire.
func (o *Observer) OnFetchBatchRead(_ kgo.BrokerMetadata, _ string, _ int32, m kgo.FetchBatchMetrics) {
	o.batch(m, time.Now())
}

func (o *Observer) batch(m kgo.FetchBatchMetrics, now time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	b := o.bucket(now.Unix())
	b.Batches++
	b.WireBytes += int64(m.CompressedBytes) + batchHeaderBytes
}

func (o *Observer) fetchError(err error, now time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.bucket(now.Unix()).FetchErrors++
	o.lastErr = err.Error()
}

// Seconds returns a copy of every bucket in time order.
func (o *Observer) Seconds() []Second {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]Second, 0, len(o.secs))
	for _, b := range o.secs {
		c := *b
		c.hist = b.hist.Copy()
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Unix < out[j].Unix })
	return out
}

// LastError is the most recent fetch error, if any.
func (o *Observer) LastError() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lastErr
}

// Latency is an E2E distribution in milliseconds. OK is false when no CreateTime record
// was measured, so an idle topic never shows a latency.
type Latency = hdr.Latency

// Summary aggregates a run of seconds.
type Summary struct {
	Records       int64   `json:"records"`
	LogAppendTime int64   `json:"log_append_time"`
	Negatives     int64   `json:"negatives"`
	Overflow      int64   `json:"overflow"`
	Batches       int64   `json:"batches"`
	WireBytes     int64   `json:"wire_bytes"`
	FetchErrors   int64   `json:"fetch_errors"`
	E2E           Latency `json:"e2e"`
}

// Summarize merges the seconds in [from, to) (unix seconds).
func Summarize(secs []Second, from, to int64) Summary {
	var s Summary
	h := hdrhistogram.New(1, maxE2EMicros, 3)
	for _, b := range secs {
		if b.Unix < from || b.Unix >= to {
			continue
		}
		s.Records += b.Records
		s.LogAppendTime += b.LogAppendTime
		s.Negatives += b.Negatives
		s.Overflow += b.Overflow
		s.Batches += b.Batches
		s.WireBytes += b.WireBytes
		s.FetchErrors += b.FetchErrors
		if r := b.hist.Read(); r != nil {
			h.Merge(r)
		}
	}
	s.E2E = hdr.LatencyOf(h)
	return s
}

// SecondLatency is one second's E2E distribution.
func (b Second) Latency() Latency { return hdr.LatencyOf(b.hist.Read()) }

// ClientID is the observer's client.id on the target cluster: a broker quota can name it.
const ClientID = "understudy-observer"

// Settings are the observer consumer settings of every mode, set explicitly so tunings.csv can
// state them rather than rely on client defaults. A replay's run.json has one more, from
// PartitionLimit.
var Settings = map[string]string{
	"client.id":       ClientID,
	"group.id":        "(none: direct partition consumption, nothing committed)",
	"start.offset":    "end of log at assignment",
	"fetch.min.bytes": "1",
	"fetch.max.wait":  "500ms",
	"isolation.level": "read_uncommitted",
	"check.crcs":      "true",
	"client.library":  "franz-go",
}

// maxPartitionBytes is how much a replay's observer reads from a partition in one fetch, by the
// batchBytes of the producer whose records it reads. One fetch per broker is open at a time, so
// that is all it reads of a partition in a round trip, while the producer has up to 5 batches
// open. 8 and not 5, because a fetch also takes the time of its transfer; and 8 batches of the
// default 131,072 bytes are 1 MiB, franz-go's default and the least it reads here. 50 MiB is
// franz-go's limit for a whole fetch: it cuts a partition's to that without a word, and run.json
// must say what is used. The cut comes before the int32: batchBytes has no maximum in the config.
func maxPartitionBytes(batchBytes int) int32 {
	return int32(min(max(1<<20, 8*batchBytes), 50<<20))
}

// PartitionLimit says what maxPartitionBytes gives, for the observer's settings in run.json.
func PartitionLimit(batchBytes int) string {
	return fmt.Sprintf("%d (FetchMaxPartitionBytes: 8 x target.producer.batchBytes, at least 1048576 and at most 52428800)", maxPartitionBytes(batchBytes))
}

// Run consumes topics from their current end until ctx ends. Records are dropped after the
// hooks have measured them. conn reaches the cluster (kconn.Opts).
func Run(ctx context.Context, conn []kgo.Opt, topics []string, o *Observer, extra ...kgo.Opt) error {
	return run(ctx, conn, o, append([]kgo.Opt{
		// No ConsumerGroup: direct consumption of every partition, nothing committed.
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	}, extra...)...)
}

// RunFrom consumes exactly the given partitions, each from its given offset, until ctx
// ends. Replay mode starts it at the end offsets taken before the first send, so no
// replayed record is missed while the client finds the end. batchBytes is
// target.producer.batchBytes, that of the producer whose records it reads back: it sets how
// much one fetch takes (maxPartitionBytes).
func RunFrom(ctx context.Context, conn []kgo.Opt, offsets map[string]map[int32]int64, batchBytes int, o *Observer) error {
	at := map[string]map[int32]kgo.Offset{}
	for t, ps := range offsets {
		at[t] = map[int32]kgo.Offset{}
		for p, off := range ps {
			at[t][p] = kgo.NewOffset().At(off)
		}
	}
	return run(ctx, conn, o, kgo.ConsumePartitions(at), kgo.FetchMaxPartitionBytes(maxPartitionBytes(batchBytes)))
}

func run(ctx context.Context, conn []kgo.Opt, o *Observer, consume ...kgo.Opt) error {
	opts := slices.Concat(conn, []kgo.Opt{
		kgo.ClientID(ClientID),
		// fetch.min.bytes=1: the broker answers as soon as any record lands, so the
		// long-poll wait never adds to E2E. 500 ms matches the Java client default.
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(500 * time.Millisecond),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.WithHooks(o),
	}, consume)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer cl.Close()
	for {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fs.EachError(func(_ string, _ int32, err error) {
			if err != context.Canceled {
				o.fetchError(err, time.Now())
			}
		})
	}
}
