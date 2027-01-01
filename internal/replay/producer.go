package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
)

// ClientID is the producer's client.id on the target cluster: a broker quota can name it.
const ClientID = "understudy-replay"

// maxBufferedRecords is franz-go's default, set explicitly so tunings.csv can state it.
// When the buffer is full, Produce blocks, the sender falls behind its schedule, and the
// send delay shows it.
const maxBufferedRecords = 50000

// MaxBufferedRecords is the same buffer, for S3's warning: it compares a pause's held records
// with it.
const MaxBufferedRecords = maxBufferedRecords

// maxBufferedBytes caps the same buffer in bytes, as the Java client's buffer.memory does
// (and with its default): franz-go's is unlimited, so 50,000 records of 1 MB could hold
// 50 GB. Produce blocks at whichever limit comes first.
const maxBufferedBytes = 32 << 20

// MaxBufferedBytes is the producer's whole buffer, and the most that a record's own batch can have
// (batchLimit). franz-go counts only a record's key, value and headers in its buffer, so with a
// larger batchBytes it would also take a record whose batch is a little over this.
const MaxBufferedBytes = maxBufferedBytes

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
		"client.id":            ClientID,
		"client.library":       "franz-go",
		"retries":              "unlimited (RecordRetries and RecordDeliveryTimeout unset: franz-go's defaults)",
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
	keepSource bool  // target.timestamps: source
	batchBytes int64 // see batchLimit

	room    room         // what cl's buffer holds
	pastEnd atomic.Int64 // see PastStepEnd
}

// PastStepEnd counts records a step's senders took from the reader but never sent: due
// after the step ended, or still waiting to be sent when it ended. They are not losses.
// Records still queued in the reader when the step ended are counted nowhere.
func (p *Producer) PastStepEnd() int64 { return p.pastEnd.Load() }

// NewProducer connects to the target and checks, before anything is sent, that the
// cluster it reached is the one Guard approved: the bootstrap may not resolve to the same
// cluster twice. conn reaches the target (kconn.Opts).
func NewProducer(ctx context.Context, conn []kgo.Opt, a *Approved, t config.Target, j *Joiner, st *Stats) (*Producer, error) {
	if a == nil || a.clusterID == "" {
		return nil, errors.New("replay: nothing approved: Guard must pass before a producer exists")
	}
	keep := map[string]bool{}
	for _, r := range a.routes {
		keep[r.Target] = r.KeepPartition
	}
	opts := slices.Concat(conn, []kgo.Opt{
		kgo.ClientID(ClientID),
		kgo.RecordPartitioner(routePartitioner{keep: keep}),
		kgo.WithHooks(throttleHook{st}),
	}, producerOpts(t.Producer))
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
	return &Producer{cl: cl, joiner: j, stats: st, keepSource: t.Timestamps == "source", batchBytes: batchLimit(t.Producer)}, nil
}

// Send produces a copy of src to route's target. due is when the schedule wanted it sent;
// the difference from now is the send delay. copy is the pass sending it, counted across
// steps (Source.Copy). Key, value and headers are never changed. A record that batchBytes can't
// hold isn't sent: it is counted as too large.
func (p *Producer) Send(ctx context.Context, src *kgo.Record, route Route, due time.Time, copy int64) {
	if n := batchSize(src); n > p.batchBytes {
		p.stats.AddTooLarge(due, n)
		return
	}
	r := &kgo.Record{Topic: route.Target, Key: src.Key, Value: src.Value, Headers: src.Headers}
	if route.KeepPartition {
		r.Partition = src.Partition
	}
	if p.keepSource {
		r.Timestamp = src.Timestamp
	} // else franz-go stamps time.Now() at Produce: the send time (ADR-0004)
	bytes := len(src.Key) + len(src.Value)
	size := bufferSize(src)
	from := Source{Topic: src.Topic, Partition: src.Partition, Copy: copy, Offset: src.Offset, Bytes: int64(bytes)}
	sentAt := time.Now()
	l := p.stats.sent(partitionKey{src.Topic, src.Partition}, sentAt, sentAt.Sub(due), bytes)
	full := p.room.enter(size)
	p.cl.Produce(ctx, r, func(r *kgo.Record, err error) {
		p.room.leave(size)
		if err != nil {
			p.stats.failed(time.Now(), err)
			return
		}
		p.stats.acked(time.Now(), sentAt, bytes)
		p.joiner.Acked(r.Topic, r.Partition, r.Offset, sentAt, from)
	})
	held := time.Duration(1) // Produce let go of it, and it didn't have to wait
	if p.room.full.Load() > full {
		held = max(held, time.Since(sentAt))
	}
	l.held.Store(int64(held))
}

// Flush waits until every buffered record has been acked or has failed, or ctx ends.
func (p *Producer) Flush(ctx context.Context) error { return p.cl.Flush(ctx) }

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
	// Scheduled counts records due in this second, whenever they were actually sent, without those
	// too large to send.
	Scheduled int64 `json:"scheduled"`
	Sent      int64 `json:"sent"`
	Acked     int64 `json:"acked"`
	Failed    int64 `json:"failed"`
	Bytes     int64 `json:"bytes"` // key + value bytes sent
	// Delay is how far behind schedule this second's sends were (sends up to sendEarly
	// ahead of it count as 0), and Ack the time from send to the broker's ack for this
	// second's acks.
	Delay hdr.Latency `json:"delay"`
	Ack   hdr.Latency `json:"ack"`
	delay hdr.Hist
	ack   hdr.Hist
	// throttleMs is the throttle each broker returned to this client in this second, in
	// whole ms, by broker ID.
	throttleMs map[int32]int64
	tooLarge   TooLarge
	volume     volumeSecond
}

// SendWindow is what the producer did in a window of whole seconds.
type SendWindow struct {
	Scheduled, Sent, Acked, Failed int64
	Bytes                          int64 // key + value bytes sent
	// Delay and Ack are the distributions of every send and every ack in the window.
	Delay, Ack hdr.Latency
	// Throttle is the most throttle any one broker returned to this client in the window.
	// Brokers throttle at the same time, so a sum over brokers would overstate the wait.
	Throttle time.Duration
	// TooLarge is the records due in the window that were never sent: see batchSize.
	TooLarge TooLarge
}

// Stats collects SendSeconds.
type Stats struct {
	mu      sync.Mutex
	secs    map[int64]*SendSecond
	newest  int64 // the newest second with a send or an ack
	lastErr string
	// sinceMark is the first produce error after the last MarkErrors ("" for none).
	sinceMark string
	// p99 and limit are the longest that a record in Volume's WithinP99 and InTime took: see Reads.
	p99, limit time.Duration
	// lanes is by source partition, and behind by whole second, only where a sender was over LateAfter
	// behind: see took.
	lanes  map[partitionKey]*lane
	behind map[int64]Behind
	// smallest and largest are the bytes of the records that the senders took since the run began, those
	// that Produce still holds too.
	smallest, largest int64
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
			b.volume.sizes.Pack()
			b.volume.inTimeSizes.Pack()
			b.volume.withinP99Sizes.Pack()
		}
	}
}

// NewStats returns empty send statistics.
func NewStats() *Stats {
	return &Stats{secs: map[int64]*SendSecond{}, lanes: map[partitionKey]*lane{}, behind: map[int64]Behind{}, smallest: math.MaxInt64}
}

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

// addScheduled adds n to second sec's Scheduled, as n calls of scheduled with a due time
// in sec would. n may be negative: S1's adjustment for a lag that fell.
func (s *Stats) addScheduled(sec, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bucket(sec).Scheduled += n
}

// sent counts a record that from's sender takes at at, delay after it was due, with bytes in its key and
// value. It returns the sender's lane: once Produce has let go of the record, the caller stores held.
func (s *Stats) sent(from partitionKey, at time.Time, delay time.Duration, bytes int) *lane {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bucket(at.Unix())
	b.Sent++
	b.Bytes += int64(bytes)
	_ = b.delay.Record(max(delay.Microseconds(), 1)) // an hour behind is past the histogram: the step is long lost anyway
	b.volume.largest = max(b.volume.largest, int64(bytes))
	_ = b.volume.sizes.Record(int64(bytes)) // no record has the 3.6 GB that are too much for it
	if delay > LateAfter {
		b.volume.late.add(int64(bytes))
		b.volume.late.LeftOut = max(b.volume.late.LeftOut, int64(bytes))
	}
	s.smallest, s.largest = min(s.smallest, int64(bytes)), max(s.largest, int64(bytes))
	s.wrote(b.Unix)
	return s.took(from, at, delay)
}

// acked counts the acknowledgement, at at, of a record sent at sentAt.
func (s *Stats) acked(at, sentAt time.Time, bytes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bucket(at.Unix())
	b.Acked++
	_ = b.ack.Record(max(at.Sub(sentAt).Microseconds(), 1)) // over an hour: off the histogram, and the step long failed
	s.bucket(sentAt.Unix()).volume.acked.add(int64(bytes))  // Volume counts it in the second of its send
	s.wrote(b.Unix)
}

func (s *Stats) failed(at time.Time, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bucket(at.Unix()).Failed++
	s.lastErr = err.Error()
	if s.sinceMark == "" {
		s.sinceMark = s.lastErr
	}
}

// MarkErrors forgets every produce error so far for FirstErrorSinceMark. LastError and the
// failed counts are unchanged.
func (s *Stats) MarkErrors() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sinceMark = ""
}

// FirstErrorSinceMark is the first produce error after the last MarkErrors, or "" if none.
func (s *Stats) FirstErrorSinceMark() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sinceMark
}

// throttled adds a broker's throttle (rounded up to a whole millisecond, so a short one
// still counts) to that broker's total for the second it was reported in. It is not a
// send or an ack, so it does not advance newest.
func (s *Stats) throttled(at time.Time, broker int32, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.bucket(at.Unix())
	if b.throttleMs == nil {
		b.throttleMs = map[int32]int64{}
	}
	b.throttleMs[broker] += int64((d + time.Millisecond - 1) / time.Millisecond)
}

// throttleHook records every broker throttle franz-go reports. franz-go calls it from its
// own goroutines; Stats' lock covers that.
type throttleHook struct{ st *Stats }

func (h throttleHook) OnBrokerThrottle(m kgo.BrokerMetadata, d time.Duration, _ bool) {
	h.st.throttled(time.Now(), m.NodeID, d)
}

var _ kgo.HookBrokerThrottle = throttleHook{}

// Seconds returns a copy of every second in time order, with the delay percentiles filled in.
func (s *Stats) Seconds() []SendSecond {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SendSecond, 0, len(s.secs))
	for _, b := range s.secs {
		c := *b
		c.Delay, c.Ack = hdr.LatencyOf(b.delay.Read()), hdr.LatencyOf(b.ack.Read())
		c.delay, c.ack, c.volume, c.throttleMs = hdr.Hist{}, hdr.Hist{}, volumeSecond{}, nil
		out = append(out, c)
	}
	sortSeconds(out)
	return out
}

// Window sums the seconds in [from, to) (unix seconds). Its send delay and time to ack
// come from one histogram of all their sends and acks: a slow second counts for its share
// of them, not for the window.
func (s *Stats) Window(from, to int64) SendWindow {
	s.mu.Lock()
	defer s.mu.Unlock()
	var w SendWindow
	var delays, acks []*hdr.Hist
	throttleMs := map[int32]int64{} // by broker, over the window
	for _, b := range s.secs {
		if b.Unix < from || b.Unix >= to {
			continue
		}
		w.Scheduled += b.Scheduled
		w.Sent += b.Sent
		w.Acked += b.Acked
		w.Failed += b.Failed
		w.Bytes += b.Bytes
		w.TooLarge.plus(b.tooLarge)
		for id, ms := range b.throttleMs {
			throttleMs[id] += ms
		}
		delays, acks = append(delays, &b.delay), append(acks, &b.ack)
	}
	for _, ms := range throttleMs {
		w.Throttle = max(w.Throttle, time.Duration(ms)*time.Millisecond)
	}
	w.Delay, w.Ack = hdr.MergedLatency(delays), hdr.MergedLatency(acks)
	return w
}

// LastError is the most recent produce error, if any.
func (s *Stats) LastError() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastErr
}

// Failed is how many sends failed over the whole run. Window would merge every second's
// latency histograms to say the same.
func (s *Stats) Failed() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, b := range s.secs {
		n += b.Failed
	}
	return n
}
