package replay

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
)

// maxBufferedRecords is franz-go's default, set explicitly so tunings.csv can state it.
// When the buffer is full, Produce blocks, the sender falls behind its schedule, and the
// send delay shows it.
const maxBufferedRecords = 50000

// maxBufferedBytes caps the same buffer in bytes, as the Java client's buffer.memory does
// (and with its default): franz-go's is unlimited, so 50,000 records of 1 MB could hold
// 50 GB. Produce blocks at whichever limit comes first.
const maxBufferedBytes = 32 << 20

// ProducerSettings is how target.producer maps onto franz-go, for tunings.csv. The two
// clients' settings aren't one to one, so each value names the franz-go option it set.
func ProducerSettings(p config.Producer, timestamps string) map[string]string {
	return map[string]string{
		"acks":                 p.Acks + " (RequiredAcks)",
		"enable.idempotence":   strconv.FormatBool(*p.Idempotent) + " (DisableIdempotentWrite when false)",
		"compression.type":     p.Compression + " (ProducerBatchCompression)",
		"linger.ms":            strconv.Itoa(*p.LingerMs) + " (ProducerLinger)",
		"batch.size":           strconv.Itoa(*p.BatchBytes) + " (ProducerBatchMaxBytes: franz-go's per-batch maximum, the nearest match)",
		"max.buffered.records": strconv.Itoa(maxBufferedRecords) + " (MaxBufferedRecords)",
		"buffer.memory":        strconv.Itoa(maxBufferedBytes) + " (MaxBufferedBytes)",
		"partitioner":          "source partition when the partition counts match (ManualPartitioner), else Kafka murmur2 on the key (StickyKeyPartitioner)",
		"record.timestamp":     timestamps,
		"client.id":            "understudy-replay",
		"client.library":       "franz-go",
	}
}

func producerOpts(p config.Producer) []kgo.Opt {
	acks := map[string]kgo.Acks{"all": kgo.AllISRAcks(), "1": kgo.LeaderAck(), "0": kgo.NoAck()}[p.Acks]
	codec := map[string]kgo.CompressionCodec{
		"none": kgo.NoCompression(), "gzip": kgo.GzipCompression(), "snappy": kgo.SnappyCompression(),
		"lz4": kgo.Lz4Compression(), "zstd": kgo.ZstdCompression(),
	}[p.Compression]
	opts := []kgo.Opt{
		kgo.RequiredAcks(acks),
		kgo.ProducerBatchCompression(codec),
		kgo.ProducerLinger(time.Duration(*p.LingerMs) * time.Millisecond),
		kgo.ProducerBatchMaxBytes(int32(*p.BatchBytes)),
		kgo.MaxBufferedRecords(maxBufferedRecords),
		kgo.MaxBufferedBytes(maxBufferedBytes),
	}
	if !*p.Idempotent {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}
	return opts
}

// routePartitioner keeps a record's source partition on routes whose partition counts
// match, and hashes the key the way the Java client does on the others.
type routePartitioner struct{ keep map[string]bool }

func (rp routePartitioner) ForTopic(topic string) kgo.TopicPartitioner {
	if rp.keep[topic] {
		return kgo.ManualPartitioner().ForTopic(topic)
	}
	return kgo.StickyKeyPartitioner(nil).ForTopic(topic)
}

// Producer sends replayed records to the approved target. It can only be made from an
// Approved, so nothing is sent unless Guard passed.
type Producer struct {
	cl         *kgo.Client
	joiner     *Joiner
	stats      *Stats
	keepSource bool // target.timestamps: source
}

// NewProducer connects to the target and checks, before anything is sent, that the
// cluster it reached is the one Guard approved: the bootstrap may not resolve to the same
// cluster twice.
func NewProducer(ctx context.Context, brokers []string, a *Approved, t config.Target, j *Joiner, st *Stats) (*Producer, error) {
	if a == nil || a.clusterID == "" {
		return nil, errors.New("replay: nothing approved: Guard must pass before a producer exists")
	}
	keep := map[string]bool{}
	for _, r := range a.routes {
		keep[r.Target] = r.KeepPartition
	}
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("understudy-replay"),
		kgo.RecordPartitioner(routePartitioner{keep: keep}),
	}, producerOpts(t.Producer)...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	md, err := kadm.NewClient(cl).BrokerMetadata(ctx)
	if err != nil {
		cl.Close()
		return nil, fmt.Errorf("replay: reading the target's cluster ID: %w", err)
	}
	if md.Cluster != a.clusterID {
		cl.Close()
		return nil, fmt.Errorf("replay: the producer reached cluster %q, but Guard approved %q: nothing was sent", md.Cluster, a.clusterID)
	}
	return &Producer{cl: cl, joiner: j, stats: st, keepSource: t.Timestamps == "source"}, nil
}

// Send produces a copy of src to route's target. due is when the schedule wanted it sent;
// the difference from now is the send delay. Key, value and headers are never changed.
func (p *Producer) Send(ctx context.Context, src *kgo.Record, route Route, due time.Time) {
	r := &kgo.Record{Topic: route.Target, Key: src.Key, Value: src.Value, Headers: src.Headers}
	if route.KeepPartition {
		r.Partition = src.Partition
	}
	if p.keepSource {
		r.Timestamp = src.Timestamp
	} // else franz-go stamps time.Now() at Produce: the send time (ADR-0004)
	sentAt := time.Now()
	p.stats.sent(sentAt, sentAt.Sub(due), len(src.Key)+len(src.Value))
	p.cl.Produce(ctx, r, func(r *kgo.Record, err error) {
		if err != nil {
			p.stats.failed(time.Now(), err)
			return
		}
		ackedAt := time.Now()
		p.stats.acked(ackedAt, ackedAt.Sub(sentAt))
		p.joiner.Acked(r.Topic, r.Partition, r.Offset, sentAt)
	})
}

// Close waits up to timeout for buffered records, then closes the client.
func (p *Producer) Close(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := p.cl.Flush(ctx)
	p.cl.Close()
	return err
}

// SendSecond is what the producer did in one second, bucketed by send time (acks by ack
// time).
type SendSecond struct {
	Unix int64 `json:"unix"`
	// Scheduled counts records due in this second, whenever they were actually sent.
	Scheduled int64 `json:"scheduled"`
	Sent      int64 `json:"sent"`
	Acked     int64 `json:"acked"`
	Failed    int64 `json:"failed"`
	Bytes     int64 `json:"bytes"` // key + value bytes sent
	// MaxDelayMs and P99DelayMs: how far behind schedule sends were. Sends up to sendEarly
	// ahead of schedule count as 0.
	MaxDelayMs float64 `json:"max_delay_ms"`
	P99DelayMs float64 `json:"p99_delay_ms"`
	// AckP99Ms and AckMaxMs: time from send to the broker's ack, for acks in this second.
	AckP99Ms float64 `json:"ack_p99_ms"`
	AckMaxMs float64 `json:"ack_max_ms"`
	delay    hdr.Hist
	ack      hdr.Hist
}

// Stats collects SendSeconds.
type Stats struct {
	mu      sync.Mutex
	secs    map[int64]*SendSecond
	newest  int64 // the newest second with a send or an ack
	lastErr string
}

// wrote packs the histograms of the seconds hdr.PackAfter behind sec, when sec (a send or
// an ack, never a schedule: records are scheduled well ahead) is the newest yet.
func (s *Stats) wrote(sec int64) {
	if sec <= s.newest {
		return
	}
	s.newest = sec
	for _, b := range s.secs {
		if b.Unix <= sec-hdr.PackAfter {
			b.delay.Pack()
			b.ack.Pack()
		}
	}
}

// NewStats returns empty send statistics.
func NewStats() *Stats { return &Stats{secs: map[int64]*SendSecond{}} }

func (s *Stats) bucket(sec int64) *SendSecond {
	b := s.secs[sec]
	if b == nil {
		b = &SendSecond{Unix: sec}
		s.secs[sec] = b
	}
	return b
}

func (s *Stats) scheduled(due time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bucket(due.Unix()).Scheduled++
}

func (s *Stats) sent(at time.Time, delay time.Duration, bytes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bucket(at.Unix())
	b.Sent++
	b.Bytes += int64(bytes)
	_ = b.delay.Record(max(delay.Microseconds(), 1)) // an hour behind is past the histogram: the step is long lost anyway
	s.wrote(b.Unix)
}

func (s *Stats) acked(at time.Time, took time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bucket(at.Unix())
	b.Acked++
	_ = b.ack.Record(max(took.Microseconds(), 1)) // over an hour: off the histogram, and the step long failed
	s.wrote(b.Unix)
}

func (s *Stats) failed(at time.Time, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bucket(at.Unix()).Failed++
	s.lastErr = err.Error()
}

// Seconds returns a copy of every second in time order, with the delay percentiles filled in.
func (s *Stats) Seconds() []SendSecond {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SendSecond, 0, len(s.secs))
	for _, b := range s.secs {
		c := *b
		if d := b.delay.Read(); d != nil {
			c.MaxDelayMs = float64(d.Max()) / 1000
			c.P99DelayMs = float64(d.ValueAtQuantile(99)) / 1000
		}
		if a := b.ack.Read(); a != nil {
			c.AckMaxMs = float64(a.Max()) / 1000
			c.AckP99Ms = float64(a.ValueAtQuantile(99)) / 1000
		}
		c.delay, c.ack = hdr.Hist{}, hdr.Hist{}
		out = append(out, c)
	}
	sortSeconds(out)
	return out
}

// LastError is the most recent produce error, if any.
func (s *Stats) LastError() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastErr
}
