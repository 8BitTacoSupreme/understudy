// Package consume is the passive observer: a group-less consumer that reads the target
// topics from their end and records E2E latency (receive time − CreateTime) per second.
// It commits nothing and joins no group, so it can't disturb the cluster's own consumers.
package consume

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/twmb/franz-go/pkg/kgo"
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
	FetchErrors int64                   `json:"fetch_errors"`
	hist        *hdrhistogram.Histogram // E2E in µs
}

// Observer implements franz-go's fetch hooks and keeps per-second buckets.
type Observer struct {
	mu      sync.Mutex
	secs    map[int64]*Second
	lastErr string
}

// NewObserver returns an empty observer.
func NewObserver() *Observer { return &Observer{secs: map[int64]*Second{}} }

func (o *Observer) bucket(sec int64) *Second {
	b := o.secs[sec]
	if b == nil {
		// 3 significant figures: 0.1% resolution from 1 µs to an hour.
		b = &Second{Unix: sec, hist: hdrhistogram.New(1, maxE2EMicros, 3)}
		o.secs[sec] = b
	}
	return b
}

// OnFetchRecordBuffered is called by franz-go once a fetch response has been decoded,
// for each record, before the record is polled. Measuring here leaves the poll loop out.
func (o *Observer) OnFetchRecordBuffered(r *kgo.Record) {
	o.record(r.Timestamp, r.Attrs.TimestampType() == 1, time.Now())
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
	us := d.Microseconds()
	if us < 1 {
		us = 1 // CreateTime has 1 ms resolution, so a sub-µs E2E only means "this millisecond"
	}
	if err := b.hist.RecordValue(us); err != nil {
		b.Overflow++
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
		c.hist = hdrhistogram.Import(b.hist.Export())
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
// was measured, so an idle topic never shows a latency. Percentiles and Max are the top
// of their HDR bucket (3 significant figures): at most 0.1% above the recorded value.
type Latency struct {
	OK   bool    `json:"ok"`
	N    int64   `json:"n"`
	Min  float64 `json:"min_ms"`
	P50  float64 `json:"p50_ms"`
	P95  float64 `json:"p95_ms"`
	P99  float64 `json:"p99_ms"`
	P999 float64 `json:"p999_ms"`
	Max  float64 `json:"max_ms"`
}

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
		if b.hist != nil {
			h.Merge(b.hist)
		}
	}
	s.E2E = latency(h)
	return s
}

// SecondLatency is one second's E2E distribution.
func (b Second) Latency() Latency { return latency(b.hist) }

func latency(h *hdrhistogram.Histogram) Latency {
	if h == nil || h.TotalCount() == 0 {
		return Latency{}
	}
	ms := func(us int64) float64 { return float64(us) / 1000 }
	return Latency{
		OK:   true,
		N:    h.TotalCount(),
		Min:  ms(h.Min()),
		P50:  ms(h.ValueAtQuantile(50)),
		P95:  ms(h.ValueAtQuantile(95)),
		P99:  ms(h.ValueAtQuantile(99)),
		P999: ms(h.ValueAtQuantile(99.9)),
		Max:  ms(h.Max()),
	}
}

// Settings are the observer consumer settings, set explicitly so tunings.csv can state
// them rather than rely on client defaults.
var Settings = map[string]string{
	"client.id":       "understudy-observer",
	"group.id":        "(none: direct partition consumption, nothing committed)",
	"start.offset":    "end of log at assignment",
	"fetch.min.bytes": "1",
	"fetch.max.wait":  "500ms",
	"isolation.level": "read_uncommitted",
	"check.crcs":      "true",
	"client.library":  "franz-go",
}

// Run consumes topics from their current end until ctx ends. Records are dropped after the
// hooks have measured them.
func Run(ctx context.Context, seeds, topics []string, o *Observer, extra ...kgo.Opt) error {
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(seeds...),
		kgo.ClientID("understudy-observer"),
		// No ConsumerGroup: direct consumption of every partition, nothing committed.
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		// fetch.min.bytes=1: the broker answers as soon as any record lands, so the
		// long-poll wait never adds to E2E. 500 ms matches the Java client default.
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(500 * time.Millisecond),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.WithHooks(o),
	}, extra...)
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
