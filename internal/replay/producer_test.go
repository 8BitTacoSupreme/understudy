package replay

import (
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
  x: {bootstrap: "x:9092"}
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
			s.sent(at, d, 10)
			s.acked(at, a)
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
	s.sent(base.Add(5*time.Second), 3*time.Second, 10)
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
		if c.MaxDelayMs != float64(d.Max())/1000 || c.P99DelayMs != float64(d.ValueAtQuantile(99))/1000 ||
			c.AckMaxMs != float64(a.Max())/1000 || c.AckP99Ms != float64(a.ValueAtQuantile(99))/1000 {
			t.Errorf("second %d: delay max %v p99 %v, ack max %v p99 %v; want %v %v %v %v", sec,
				c.MaxDelayMs, c.P99DelayMs, c.AckMaxMs, c.AckP99Ms,
				float64(d.Max())/1000, float64(d.ValueAtQuantile(99))/1000, float64(a.Max())/1000, float64(a.ValueAtQuantile(99))/1000)
		}
	}
}
