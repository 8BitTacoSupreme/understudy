//go:build integration

// Integration tests: the Kafka client must read records byte-for-byte on the
// architecture it runs on. They are the P0 big-endian spike (ADR-0001). Run them
// natively, under s390x qemu and on real s390x hardware with `make it` / `make it-s390x`.
//
// Requires a running cluster. UNDERSTUDY_IT_BOOTSTRAP is mandatory: with the
// `integration` tag set, a missing broker is a failure, never a skip, so this can't
// pass without testing anything.
package consume

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	itPartitions = 3
	itRecords    = 3000
)

func itBootstrap(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if v == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set; integration tests need a cluster (see `make it`)")
	}
	return strings.Split(v, ",")
}

func itRF(t *testing.T) int16 {
	t.Helper()
	if v := os.Getenv("UNDERSTUDY_IT_RF"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("UNDERSTUDY_IT_RF=%q: %v", v, err)
		}
		return int16(n)
	}
	return 3
}

// batchCodecs records the compression codec of every batch the client reads, per topic.
type batchCodecs struct {
	mu   sync.Mutex
	seen map[string]map[uint8]int
}

func (b *batchCodecs) OnFetchBatchRead(_ kgo.BrokerMetadata, topic string, _ int32, m kgo.FetchBatchMetrics) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.seen == nil {
		b.seen = map[string]map[uint8]int{}
	}
	if b.seen[topic] == nil {
		b.seen[topic] = map[uint8]int{}
	}
	b.seen[topic][m.CompressionType]++
}

// OnProduceBatchWritten records the producer's view of each batch it wrote, so a codec
// mismatch can be pinned to the producer or the consumer side.
func (b *batchCodecs) OnProduceBatchWritten(_ kgo.BrokerMetadata, topic string, _ int32, m kgo.ProduceBatchMetrics) {
	b.OnFetchBatchRead(kgo.BrokerMetadata{}, "produced:"+topic, 0, kgo.FetchBatchMetrics{CompressionType: m.CompressionType})
}

func (b *batchCodecs) forTopic(topic string) map[uint8]int {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := map[uint8]int{}
	for k, v := range b.seen[topic] {
		out[k] = v
	}
	return out
}

// Codec IDs as written in the record batch attributes (KIP-110 numbering).
var itCodecs = []struct {
	name  string
	id    uint8
	codec kgo.CompressionCodec
}{
	{"none", 0, kgo.NoCompression()},
	{"gzip", 1, kgo.GzipCompression()},
	{"snappy", 2, kgo.SnappyCompression()},
	{"lz4", 3, kgo.Lz4Compression()},
	{"zstd", 4, kgo.ZstdCompression()},
}

// itPayload is deterministic on every architecture: math/rand/v2's PCG is specified
// bit-for-bit, so arm64, amd64 and s390x produce the same bytes for the same index.
//
// It must also be compressible. franz-go keeps a compressed batch only if it is
// smaller than the input (kgo/sink.go: `len(compressed) < len(toCompress)`), so
// incompressible bytes would silently go out uncompressed and the codec path would
// never be tested. Each payload is a 256-byte random block (covering arbitrary byte
// values) repeated verbatim, except that each repeat starts with its own big-endian
// repeat counter: 254 of every 256 bytes repeat exactly (LZ codecs compress that well),
// and the counter still catches reordered or duplicated chunks.
// (An earlier version XORed each repeat with a constant. That changes every byte, so
// LZ finds no matches and the batches went out uncompressed.)
func itPayload(i int) []byte {
	r := rand.New(rand.NewPCG(uint64(i), 0x5a5a))
	var block [256]byte
	for j := range block {
		block[j] = byte(r.Uint32())
	}
	b := make([]byte, (i*37)%4096)
	for j := range b {
		b[j] = block[j%256]
	}
	for k := 0; k*256+1 < len(b); k++ {
		binary.BigEndian.PutUint16(b[k*256:], uint16(k))
	}
	return b
}

func newAdmin(t *testing.T, seeds []string) *kadm.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		t.Fatalf("admin client: %v", err)
	}
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

func createTopic(t *testing.T, adm *kadm.Client, topic string, rf int16) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := adm.CreateTopics(ctx, itPartitions, rf, nil, topic)
	if err != nil {
		t.Fatalf("create %s: %v", topic, err)
	}
	if err := resp.Error(); err != nil {
		t.Fatalf("create %s: %v", topic, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = adm.DeleteTopics(ctx, topic)
	})
}

// consumeAll reads every partition of topic from the start, with direct assignment
// (no consumer group, the same mode the passive observer uses), until want records
// arrive or the deadline passes.
func consumeAll(t *testing.T, seeds []string, topic string, partitions int32, want int, hook *batchCodecs) []*kgo.Record {
	t.Helper()
	offsets := map[int32]kgo.Offset{}
	for p := int32(0); p < partitions; p++ {
		offsets[p] = kgo.NewOffset().AtStart()
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}),
		kgo.WithHooks(hook),
	)
	if err != nil {
		t.Fatalf("consumer client: %v", err)
	}
	defer cl.Close()

	// Generous: under qemu emulation everything is ~10-50x slower.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var got []*kgo.Record
	for len(got) < want {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%s: timed out with %d/%d records", topic, len(got), want)
		}
		// A CRC mismatch or a decompression failure surfaces here. That is exactly the
		// failure a byte-order bug produces.
		for _, fe := range fetches.Errors() {
			t.Fatalf("%s: fetch error on partition %d: %v", fe.Topic, fe.Partition, fe.Err)
		}
		got = append(got, fetches.Records()...)
	}
	if len(got) != want {
		t.Fatalf("%s: got %d records, want exactly %d", topic, len(got), want)
	}
	return got
}

// TestRoundTripEveryCodec: produce with franz-go on this architecture, consume it back
// and compare every key, value, header and timestamp byte for byte, once per codec.
func TestRoundTripEveryCodec(t *testing.T) {
	seeds := itBootstrap(t)
	adm := newAdmin(t, seeds)
	base := time.Now().Add(-250 * time.Millisecond).Truncate(time.Millisecond)

	for _, c := range itCodecs {
		t.Run(c.name, func(t *testing.T) {
			topic := fmt.Sprintf("understudy-it-rt-%s-%d", c.name, time.Now().UnixNano())
			createTopic(t, adm, topic, itRF(t))

			prodHook := &batchCodecs{}
			prod, err := kgo.NewClient(
				kgo.SeedBrokers(seeds...),
				kgo.DefaultProduceTopic(topic),
				kgo.ProducerBatchCompression(c.codec),
				kgo.RequiredAcks(kgo.AllISRAcks()),
				kgo.WithHooks(prodHook),
			)
			if err != nil {
				t.Fatalf("producer: %v", err)
			}
			records := make([]*kgo.Record, itRecords)
			for i := range records {
				hdr := make([]byte, 4)
				binary.BigEndian.PutUint32(hdr, uint32(i)) // explicit byte order on the wire
				records[i] = &kgo.Record{
					Key:       []byte(fmt.Sprintf("k-%05d", i)),
					Value:     itPayload(i),
					Headers:   []kgo.RecordHeader{{Key: "i", Value: hdr}},
					Timestamp: base.Add(time.Duration(i) * time.Millisecond),
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			err = prod.ProduceSync(ctx, records...).FirstErr()
			cancel()
			prod.Close()
			if err != nil {
				t.Fatalf("produce: %v", err)
			}

			hook := &batchCodecs{}
			got := consumeAll(t, seeds, topic, itPartitions, itRecords, hook)

			seen := map[int]bool{}
			for _, r := range got {
				var i int
				if _, err := fmt.Sscanf(string(r.Key), "k-%05d", &i); err != nil {
					t.Fatalf("unparseable key %q: %v", r.Key, err)
				}
				if seen[i] {
					t.Fatalf("record %d delivered twice", i)
				}
				seen[i] = true
				if want := itPayload(i); string(r.Value) != string(want) {
					t.Fatalf("record %d: value differs (len got %d, want %d)", i, len(r.Value), len(want))
				}
				if len(r.Headers) != 1 || r.Headers[0].Key != "i" || binary.BigEndian.Uint32(r.Headers[0].Value) != uint32(i) {
					t.Fatalf("record %d: header differs: %+v", i, r.Headers)
				}
				if want := base.Add(time.Duration(i) * time.Millisecond); !r.Timestamp.Equal(want) {
					t.Fatalf("record %d: timestamp %v, want %v", i, r.Timestamp, want)
				}
				if tt := r.Attrs.TimestampType(); tt != 0 {
					t.Fatalf("record %d: timestamp type %d, want 0 (CreateTime)", i, tt)
				}
			}

			produced := prodHook.forTopic("produced:" + topic)
			if len(produced) != 1 || produced[c.id] == 0 {
				t.Fatalf("producer wrote batch codecs %v, want only codec %d (%s)", produced, c.id, c.name)
			}
			codecs := hook.forTopic(topic)
			if len(codecs) != 1 || codecs[c.id] == 0 {
				t.Fatalf("consumer read batch codecs %v, want only codec %d (%s)", codecs, c.id, c.name)
			}
		})
	}
}

// TestDecodeJavaProducedBatches: batches written by the Java producer (lab/seed-java-batches.sh,
// kafka-producer-perf-test) must decode on this architecture. The Java producer is what
// ShadowTraffic and most real clients use, so this is the codec path the observer
// actually exercises. perf-test payloads are uppercase ASCII letters, so content is
// checked byte by byte too, not just length.
func TestDecodeJavaProducedBatches(t *testing.T) {
	seeds := itBootstrap(t)
	prefix := os.Getenv("UNDERSTUDY_IT_JAVA_PREFIX")
	if prefix == "" {
		t.Fatal("UNDERSTUDY_IT_JAVA_PREFIX is not set; run lab/seed-java-batches.sh first (see `make it`)")
	}
	const want, size = 20000, 1024 // must match lab/seed-java-batches.sh

	for _, c := range itCodecs {
		t.Run(c.name, func(t *testing.T) {
			topic := prefix + "-" + c.name
			hook := &batchCodecs{}
			got := consumeAll(t, seeds, topic, itPartitions, want, hook)
			for n, r := range got {
				if len(r.Value) != size {
					t.Fatalf("record %d: value length %d, want %d", n, len(r.Value), size)
				}
				for j, ch := range r.Value {
					if ch < 'A' || ch > 'Z' {
						t.Fatalf("record %d byte %d = %#x: corrupt decode (perf-test writes only A-Z)", n, j, ch)
					}
				}
			}
			codecs := hook.forTopic(topic)
			if len(codecs) != 1 || codecs[c.id] == 0 {
				t.Fatalf("batch codecs seen = %v, want only codec %d (%s)", codecs, c.id, c.name)
			}
		})
	}
}
