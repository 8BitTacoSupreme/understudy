package replay

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
)

// target.producer must reach franz-go exactly: its own defaults differ from the schema's
// (linger 10 ms, snappy), so a setting that didn't apply would silently change the load.
func TestProducerOptionsFollowTheConfig(t *testing.T) {
	check := func(name string, p config.Producer, linger time.Duration, batch int32, acks kgo.Acks, codec kgo.CompressionCodec, noIdempotence bool) {
		t.Helper()
		cl, err := kgo.NewClient(producerOpts(p)...) // never connects: nothing is produced
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		if got := cl.OptValue(kgo.ProducerLinger); got != linger {
			t.Errorf("%s: linger = %v, want %v", name, got, linger)
		}
		if got := cl.OptValue(kgo.ProducerBatchMaxBytes); got != batch {
			t.Errorf("%s: batch max bytes = %v, want %v", name, got, batch)
		}
		if got := cl.OptValue(kgo.RequiredAcks); got != acks {
			t.Errorf("%s: acks = %v, want %v", name, got, acks)
		}
		if got, ok := cl.OptValue(kgo.ProducerBatchCompression).([]kgo.CompressionCodec); !ok || len(got) != 1 || got[0] != codec {
			t.Errorf("%s: compression = %v, want [%v]", name, cl.OptValue(kgo.ProducerBatchCompression), codec)
		}
		if got := cl.OptValue(kgo.DisableIdempotentWrite); got != noIdempotence {
			t.Errorf("%s: idempotence disabled = %v, want %v", name, got, noIdempotence)
		}
		// The buffer is capped in bytes too (franz-go's default is unlimited).
		if got := cl.OptValue(kgo.MaxBufferedBytes); got != int64(32<<20) {
			t.Errorf("%s: max buffered bytes = %v, want 32 MiB", name, got)
		}
	}
	defaults := mirrorConfig(t).Target.Producer
	check("schema defaults", defaults, 5*time.Millisecond, 131072, kgo.AllISRAcks(), kgo.ZstdCompression(), false)

	p := filepath.Join(t.TempDir(), "u.yaml")
	body := `version: 1
name: p
source:
  mode: mirror
  topics: [{name: a, replayAs: b}]
  window: {from: "2026-11-30T10:00:00Z", to: "2026-11-30T10:10:00Z"}
clusters:
  x: {bootstrap: "x:9092", security: {protocol: PLAINTEXT}}
target:
  cluster: x
  allowClusterIds: [id]
  producer: {acks: "1", idempotent: false, compression: lz4, lingerMs: 20, batchBytes: 65536}
`
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	check("explicit", c.Target.Producer, 20*time.Millisecond, 65536, kgo.LeaderAck(), kgo.Lz4Compression(), true)
	for _, codec := range []struct {
		name string
		want kgo.CompressionCodec
	}{{"none", kgo.NoCompression()}, {"gzip", kgo.GzipCompression()}, {"snappy", kgo.SnappyCompression()}} {
		q := c.Target.Producer
		q.Compression = codec.name
		check(codec.name, q, 20*time.Millisecond, 65536, kgo.LeaderAck(), codec.want, true)
	}
	q := c.Target.Producer
	q.Acks = "0"
	check("acks 0", q, 20*time.Millisecond, 65536, kgo.NoAck(), kgo.Lz4Compression(), true)
}

// A run keeps every second until it ends, so finished seconds hold their send-delay and
// ack histograms packed. Each second's percentiles must be exactly those of plain
// histograms, including a late value for a packed second. Scheduling ahead (the reader
// schedules up to a read-ahead in advance) must not pack seconds still being sent.
func TestStatsPacksFinishedSeconds(t *testing.T) {
	s := NewStats()
	base := time.Unix(1_800_000_000, 0)
	const n = 60
	delays, acks := map[int64]*hdrhistogram.Histogram{}, map[int64]*hdrhistogram.Histogram{}
	add := func(m map[int64]*hdrhistogram.Histogram, sec int64, us int64) {
		if m[sec] == nil {
			m[sec] = hdrhistogram.New(1, int64(time.Hour/time.Microsecond), 3)
		}
		_ = m[sec].RecordValue(us)
	}
	for sec := int64(0); sec < n; sec++ {
		at := base.Add(time.Duration(sec) * time.Second)
		s.scheduled(at.Add(75 * time.Second))
		for i := int64(0); i < 200; i++ {
			d, a := time.Duration(i*50+sec)*time.Microsecond, time.Duration(2000+i*13)*time.Microsecond
			s.sent(partitionKey{}, at, d, 10)
			s.acked(at, at.Add(-a), 10)
			add(delays, sec, max(d.Microseconds(), 1))
			add(acks, sec, a.Microseconds())
		}
	}
	// The last hdr.PackAfter seconds stay live, although records were scheduled 75 s ahead.
	live := hdrhistogram.New(1, int64(time.Hour/time.Microsecond), 3).ByteSize()
	for sec := int64(n - hdr.PackAfter); sec < n; sec++ {
		if b := s.secs[base.Unix()+sec]; b.delay.Size() != live || b.ack.Size() != live {
			t.Errorf("second %d of %d holds %d + %d bytes, want both live (%d)", sec, n, b.delay.Size(), b.ack.Size(), live)
		}
	}
	s.sent(partitionKey{}, base.Add(5*time.Second), 3*time.Second, 10)
	add(delays, 5, 3_000_000)

	held := 0
	for _, b := range s.secs {
		held += b.delay.Size() + b.ack.Size()
	}
	if limit := 2*(hdr.PackAfter+2)*live + 2*n*8<<10; held > limit {
		t.Errorf("%d seconds hold %d KB of histograms, want at most %d KB", n, held>>10, limit>>10)
	}
	got := map[int64]SendSecond{}
	for _, c := range s.Seconds() {
		got[c.Unix] = c
	}
	for sec := int64(0); sec < n; sec++ {
		c, d, a := got[base.Unix()+sec], delays[sec], acks[sec]
		if c.Delay != hdr.LatencyOf(d) || c.Ack != hdr.LatencyOf(a) {
			t.Errorf("second %d: delay %+v, ack %+v; want %+v, %+v", sec, c.Delay, c.Ack, hdr.LatencyOf(d), hdr.LatencyOf(a))
		}
		if size := c.volume.sizes.Size(); size != 0 {
			t.Errorf("second %d: the copy that Seconds returns still holds %d bytes of sizes", sec, size)
		}
	}
}

// A window's percentiles are those of every send in it, not a combination of its seconds'
// own: one slow second must not set the window's p99. Here 990 of 1,000 sends take 1 to
// 990 ms, spread over 9 seconds, and the 10 slowest (991 to 1,000 ms) all fall in one
// second, whose own p99 is 1,000 ms. Over the window, p50 is 500 ms, p90 900, p99 990.
func TestStatsWindowPercentilesAreOfEverySend(t *testing.T) {
	s := NewStats()
	base := time.Unix(1_800_000_000, 0)
	for ms := 1; ms <= 1000; ms++ {
		sec := int64(1 + ms%9) // seconds 1 to 9
		if ms > 990 {
			sec = 5
		}
		at := base.Add(time.Duration(sec) * time.Second)
		s.scheduled(at)
		s.sent(partitionKey{}, at, time.Duration(ms)*time.Millisecond, 10)
		s.acked(at, at.Add(-time.Duration(2*ms)*time.Millisecond), 10)
	}
	s.failed(base.Add(3*time.Second), errors.New("boom"))
	s.sent(partitionKey{}, base, time.Hour/2, 10) // second 0, outside the window
	s.sent(partitionKey{}, base.Add(10*time.Second), time.Hour/2, 10)
	w := s.Window(base.Unix()+1, base.Unix()+10)
	near := func(got, want float64) bool { return got >= want && got <= want*1.001 } // HDR: the top of a 0.1% bucket
	if w.Sent != 1000 || w.Delay.N != 1000 || !near(w.Delay.P50, 500) || !near(w.Delay.P90, 900) || !near(w.Delay.P95, 950) ||
		!near(w.Delay.P99, 990) || !near(w.Delay.P999, 999) || !near(w.Delay.Max, 1000) || !near(w.Delay.Min, 1) {
		t.Errorf("window send delay: %d sent, %+v; want 1000 sends, min 1, p50 500, p90 900, p95 950, p99 990, p99.9 999, max 1000 ms", w.Sent, w.Delay)
	}
	if w.Scheduled != 1000 || w.Failed != 1 || w.Bytes != 10000 {
		t.Errorf("window: %d scheduled, %d failed, %d bytes; want 1000, 1, 10000", w.Scheduled, w.Failed, w.Bytes)
	}
	if w.Acked != 1000 || w.Ack.N != 1000 || !near(w.Ack.P50, 1000) || !near(w.Ack.P90, 1800) || !near(w.Ack.P99, 1980) || !near(w.Ack.Max, 2000) {
		t.Errorf("window time to ack: %d acked, %+v; want 1000 acks, p50 1000, p90 1800, p99 1980, max 2000 ms", w.Acked, w.Ack)
	}
	if e := s.Window(base.Unix()+20, base.Unix()+30); e.Delay.OK || e.Ack.OK || e.Sent != 0 {
		t.Errorf("an empty window: %+v; want nothing, and no latency", e)
	}
}

// A window's throttle is the most any one broker returned in its seconds: brokers throttle
// at the same time, so a sum over brokers would overstate the wait. One broker's throttles
// add up, each rounded up to a whole millisecond so a short one still counts.
func TestStatsWindowThrottleIsTheBusiestBrokers(t *testing.T) {
	s := NewStats()
	t0 := time.Unix(1_800_000_000, 0)
	s.throttled(t0, 1, 30*time.Millisecond)
	s.throttled(t0, 1, 20*time.Millisecond)
	s.throttled(t0.Add(time.Second), 1, 400*time.Microsecond)
	s.throttled(t0, 2, 50*time.Millisecond)                    // beside broker 1's, not added to them
	s.throttled(t0.Add(5*time.Second), 1, 10*time.Millisecond) // outside the window
	if got, want := s.Window(t0.Unix(), t0.Unix()+2).Throttle, 51*time.Millisecond; got != want {
		t.Errorf("window throttle = %v, want %v (broker 1: 30 + 20 + 400us rounded up to 1; broker 2: 50)", got, want)
	}
	// Broker 2's throttle in a later second adds to its own: 55 ms, now the most.
	s.throttled(t0.Add(time.Second), 2, 5*time.Millisecond)
	if got, want := s.Window(t0.Unix(), t0.Unix()+2).Throttle, 55*time.Millisecond; got != want {
		t.Errorf("window throttle = %v, want %v (broker 2: 50 + 5)", got, want)
	}
	if got := s.Window(t0.Unix()+2, t0.Unix()+5).Throttle; got != 0 {
		t.Errorf("a window with no throttle reads %v, want 0", got)
	}
}

// The hook franz-go calls on a broker's throttle records into the current second, against
// the broker that returned it.
func TestThrottleHookRecords(t *testing.T) {
	s := NewStats()
	before := time.Now().Unix()
	throttleHook{s}.OnBrokerThrottle(kgo.BrokerMetadata{NodeID: 3}, 30*time.Millisecond, true)
	throttleHook{s}.OnBrokerThrottle(kgo.BrokerMetadata{NodeID: 4}, 20*time.Millisecond, true)
	if got := s.Window(before, time.Now().Unix()+1).Throttle; got != 30*time.Millisecond {
		t.Errorf("window throttle after the hook = %v, want 30ms (broker 3's; broker 4's 20 ms beside it)", got)
	}
}

// Failed is the run's failed sends, every second of it, read without merging any latency
// histogram: no-loss needs only the count.
func TestStatsFirstErrorSinceMark(t *testing.T) {
	s := NewStats()
	base := time.Unix(1_800_000_000, 0)
	s.failed(base, errors.New("before the mark"))
	s.MarkErrors()
	if got := s.FirstErrorSinceMark(); got != "" {
		t.Errorf("no error since the mark: FirstErrorSinceMark = %q; want \"\"", got)
	}
	s.failed(base.Add(time.Second), errors.New("A"))
	s.failed(base.Add(2*time.Second), errors.New("B"))
	if got := s.FirstErrorSinceMark(); got != "A" {
		t.Errorf("errors A then B after the mark: FirstErrorSinceMark = %q; want A", got)
	}
	if got := s.LastError(); got != "B" {
		t.Errorf("LastError = %q; want B (the mark doesn't change it)", got)
	}
}

// replay.producer's retries says the client retries without limit, and the client agrees:
// producerOpts sets neither limit, and franz-go's defaults are unlimited.
func TestProducerSettingsStateTheRetries(t *testing.T) {
	p := mirrorConfig(t).Target.Producer
	const want = "unlimited (RecordRetries and RecordDeliveryTimeout unset: franz-go's defaults)"
	if got := ProducerSettings(p, "send")["retries"]; got != want {
		t.Errorf("retries = %q, want %q", got, want)
	}
	cl, err := kgo.NewClient(producerOpts(p)...) // never connects: nothing is produced
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if got := fmt.Sprint(cl.OptValue(kgo.RecordRetries)); got != "9223372036854775807" {
		t.Errorf("RecordRetries = %s, want 9223372036854775807 (unlimited)", got)
	}
	if got := fmt.Sprint(cl.OptValue(kgo.RecordDeliveryTimeout)); got != "0s" {
		t.Errorf("RecordDeliveryTimeout = %s, want 0s (none)", got)
	}
}

func TestStatsFailedCountsEveryFailedSend(t *testing.T) {
	s := NewStats()
	base := time.Unix(1_800_000_000, 0)
	for i := range 3 {
		s.failed(base.Add(time.Duration(i*20)*time.Second), errors.New("boom")) // seconds apart, some packed
	}
	s.sent(partitionKey{}, base.Add(time.Minute), time.Millisecond, 10)
	if got, want := s.Failed(), s.Window(0, 1<<62).Failed; got != 3 || want != 3 {
		t.Errorf("Failed = %d, Window's = %d; want 3", got, want)
	}
}
