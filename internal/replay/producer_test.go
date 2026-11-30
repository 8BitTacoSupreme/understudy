package replay

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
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
