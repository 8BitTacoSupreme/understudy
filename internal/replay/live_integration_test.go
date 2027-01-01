//go:build integration

package replay

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// The test creates its own source and target topics (test setup only: Understudy itself
// never creates topics), seeds a 3-second window, replays it at 3x and checks what arrived.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

func liveBootstrap(t *testing.T) string {
	t.Helper()
	b := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if b == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	return b
}

// liveTopics creates a source and a target topic with partitions partitions each and
// deletes them when the test ends. Close adm's client with t.Cleanup registered before
// this call, never with defer: a deferred Close runs before any cleanup, so the delete
// fails (reported as an error) and the topics stay on the cluster.
func liveTopics(t *testing.T, adm *kadm.Client, partitions int32) (src, dst string) {
	t.Helper()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst = "understudy-it-replay-src-"+suffix, "understudy-it-replay-dst-"+suffix
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := adm.CreateTopics(ctx, partitions, 1, nil, src, dst)
	if err != nil {
		t.Fatal(err)
	}
	if err := res.Error(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		res, err := adm.DeleteTopics(ctx, src, dst)
		if err == nil {
			err = res.Error()
		}
		if err != nil {
			t.Errorf("cleanup: deleting topics %s, %s: %v", src, dst, err)
		}
	})
	return src, dst
}

func liveConfig(t *testing.T, boot, src, dst string, from, to time.Time) *config.Config {
	t.Helper()
	body := fmt.Sprintf(`version: 1
name: it-replay
source:
  mode: mirror
  topics:
    - name: %s
      replayAs: %s
  window:
    from: "%s"
    to: "%s"
clusters:
  lab:
    bootstrap: %s
    security:
      protocol: PLAINTEXT
target:
  cluster: lab
  allowClusterIds: ["%s"]
`, src, dst, from.Format(time.RFC3339Nano), to.Format(time.RFC3339Nano), boot, labID)
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// liveN records are in the seeded window.
const liveN = 300

// seedWindow writes liveN records to src, one every 10 ms over 3 s an hour ago,
// round-robin over 3 partitions, each with a key, a value and a header. Around them, per
// partition: one record before the window (produced first, so at a lower offset), one
// after it, and one late record after that. None of those may be replayed.
func seedWindow(t *testing.T, ctx context.Context, cl *kgo.Client, src string) (from, to time.Time, sent map[string]*kgo.Record) {
	t.Helper()
	from = time.Now().Add(-time.Hour).Truncate(time.Second)
	to = from.Add(3 * time.Second)
	produce := func(r *kgo.Record) {
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	outside := func(i int, ts time.Time) {
		produce(&kgo.Record{Topic: src, Partition: int32(i % 3), Key: []byte(fmt.Sprintf("outside%d", i)), Timestamp: ts})
	}
	for i := 0; i < 3; i++ {
		outside(i, from.Add(-time.Duration(3-i)*time.Second))
	}
	sent = map[string]*kgo.Record{}
	for i := 0; i < liveN; i++ {
		r := &kgo.Record{Topic: src, Partition: int32(i % 3),
			Key: []byte(fmt.Sprintf("k%03d", i)), Value: []byte(strings.Repeat("v", i)),
			Headers:   []kgo.RecordHeader{{Key: "seq", Value: []byte(strconv.Itoa(i))}},
			Timestamp: from.Add(time.Duration(i) * 10 * time.Millisecond)}
		sent[string(r.Key)] = r
		produce(r)
	}
	for i := 3; i < 6; i++ {
		outside(i, to.Add(time.Duration(i)*time.Millisecond))
	}
	// Late records: stored after the window's end offset but stamped inside it (a producer
	// whose clock lags). The window is an offset range, so these are outside it too.
	for i := 6; i < 9; i++ {
		outside(i, from.Add(1500*time.Millisecond))
	}
	return from, to, sent
}

// A step shorter than the window sends exactly the records due inside it: at 3x, record i
// is due at i × 10 ms / 3, so the first 500 ms hold records 0 to 149.
func TestLiveShortStepSendsOnlyWhatFits(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	src, dst := liveTopics(t, adm, 3)
	from, to, _ := seedWindow(t, ctx, cl, src)
	cfg := liveConfig(t, boot, src, dst, from, to)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	ranges, _, err := WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	stats := NewStats()
	prod, err := NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, NewJoiner(func(time.Time, time.Duration) {}), stats)
	if err != nil {
		t.Fatal(err)
	}
	rp := &Replayer{Source: []kgo.Opt{kgo.SeedBrokers(boot)}, Ranges: ranges, Routes: a.Routes(),
		Window: Schedule{From: from, Length: to.Sub(from)}, Producer: prod}
	if err := rp.Step(ctx, 3, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	var scheduled, sentN, acked int64
	for _, s := range stats.Seconds() {
		scheduled += s.Scheduled
		sentN += s.Sent
		acked += s.Acked
	}
	if scheduled != 150 || sentN != 150 || acked != 150 {
		t.Errorf("a 500 ms step at 3x scheduled %d, sent %d and acked %d records; want 150 of each", scheduled, sentN, acked)
	}
	// The other 150 were due after the step. How many the senders saw before the reader
	// stopped depends on its read-ahead, but never none and never more.
	if past := prod.PastStepEnd(); past < 1 || past > 150 {
		t.Errorf("%d records counted as due past the step end; want 1 to 150", past)
	}
	// And a step longer than the window is refused, since it doesn't loop.
	if err := rp.Step(ctx, 3, 2*time.Second); err == nil || !strings.Contains(err.Error(), "lengthen source.window or set source.conditions.loop") {
		t.Errorf("a 2 s step over a 1 s pass: %v", err)
	}
}

// Passes smaller than a read-ahead share are read whole at once, so without a limit every
// pass of a step would be read up front: memory would grow with the pass count. A pass is
// read only once the senders two passes back are done, so at most two are held.
func TestLiveAtMostTwoPassesAreHeld(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	src, dst := liveTopics(t, adm, 3)
	from, to, _ := seedWindow(t, ctx, cl, src)
	cfg := liveConfig(t, boot, src, dst, from, to)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	ranges, _, err := WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	prod, err := NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, NewJoiner(func(time.Time, time.Duration) {}), NewStats())
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close(10 * time.Second)
	rp := &Replayer{Source: []kgo.Opt{kgo.SeedBrokers(boot)}, Ranges: ranges, Routes: a.Routes(),
		Window: Schedule{From: from, Length: to.Sub(from), Loop: true}, Producer: prod}
	var mu sync.Mutex
	var reads, most int
	var opened int64 // the reader's connections once the first pass was read
	rp.passRead = func(pass, sending int) {
		mu.Lock()
		reads++
		most = max(most, sending)
		if pass == 1 {
			opened = rp.ReaderConnects()
		}
		mu.Unlock()
	}
	const passes = 5 // 1 s each: the 3 s window at 3x, about 32 KB a partition, far below a share
	if err := rp.Step(ctx, 3, passes*time.Second); err != nil {
		t.Fatal(err)
	}
	if reads != passes || most > 1 {
		t.Errorf("read %d passes, with up to %d earlier passes still being sent; want %d passes, at most 1 (two held)", reads, most, passes)
	}
	// Later passes reuse the first pass's connections. A seek that cancels a fetch the
	// broker still holds drops that connection (franz-go): with a 5 s FetchMaxWait, every
	// pass here reconnected.
	if n := rp.ReaderConnects(); opened == 0 || n != opened {
		t.Errorf("the reader had %d connections after the first pass and %d after %d passes; want no new ones", opened, n, passes)
	}
}

// The window is the offset range found when the replay starts. Records that arrive later
// stay out, even when their timestamps fall inside the window: here the window ends at
// the log end, and five such records are appended after the offsets are found.
func TestLiveWindowIsAnOffsetRange(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	src, dst := liveTopics(t, adm, 1)
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	to := from.Add(time.Second)
	produce := func(key string, ts time.Time) {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: src, Key: []byte(key), Timestamp: ts}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 10; i++ {
		produce(fmt.Sprintf("in%d", i), from.Add(time.Duration(i)*100*time.Millisecond))
	}
	cfg := liveConfig(t, boot, src, dst, from, to)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	ranges, _, err := WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if r := ranges[src][0]; r.Start != 0 || r.End != 10 {
		t.Fatalf("window = %+v, want [0, 10)", r)
	}
	for i := 0; i < 5; i++ {
		produce(fmt.Sprintf("late%d", i), from.Add(500*time.Millisecond))
	}
	stats := NewStats()
	prod, err := NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, NewJoiner(func(time.Time, time.Duration) {}), stats)
	if err != nil {
		t.Fatal(err)
	}
	rp := &Replayer{Source: []kgo.Opt{kgo.SeedBrokers(boot)}, Ranges: ranges, Routes: a.Routes(),
		Window: Schedule{From: from, Length: to.Sub(from)}, Producer: prod}
	if err := rp.Step(ctx, 1, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	var sent int64
	for _, s := range stats.Seconds() {
		sent += s.Sent
	}
	if sent != 10 {
		t.Errorf("sent %d records; want the 10 in the window, none of the 5 late ones", sent)
	}
}

// More bytes per partition than its read-ahead share: a partition whose share is full
// (its sender waiting for the schedule) must not hold up the others. Found by the first
// lab run: one shared reader blocked on a full partition and the rest fell 80 s behind.
func TestLivePartitionsDontWaitForEachOther(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	// Small uncompressed batches: a fetch is limited on the wire and returns at least one
	// whole batch, so a compressed or large batch would bring more than share/32 in memory
	// (readAheadBytes explains the overshoot).
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchMaxBytes(16<<10), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	// Partition 3 stays empty: with nothing in the window and nothing after it, the reader
	// must leave it out, or it never reaches the window's end and the second pass never starts.
	src, dst := liveTopics(t, adm, 4)
	const perPartition = 6000 // 500-byte values: about 4 MB a pass, against a 1 MiB share
	value := make([]byte, 500)
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	to := from.Add(3 * time.Second)
	for i := 0; i < 3*perPartition; i++ {
		cl.Produce(ctx, &kgo.Record{Topic: src, Partition: int32(i % 3), Value: value,
			Timestamp: from.Add(time.Duration(i) * 3 * time.Second / (3 * perPartition))}, nil)
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	cfg := liveConfig(t, boot, src, dst, from, to)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	ranges, _, err := WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	stats := NewStats()
	prod, err := NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, NewJoiner(func(time.Time, time.Duration) {}), stats)
	if err != nil {
		t.Fatal(err)
	}
	// Three passes of a window that ends at the log end: each partition's reader must see
	// that it reached the window's end, or the next pass never starts.
	// A 6 MiB budget: 1 MiB for each of 3 partitions and 2 passes.
	const share = 1 << 20
	rp := &Replayer{Source: []kgo.Opt{kgo.SeedBrokers(boot)}, Ranges: ranges, Routes: a.Routes(),
		Window: Schedule{From: from, Length: to.Sub(from), Loop: true}, Producer: prod, readAheadBytes: 6 * share}
	const passes = 3
	var mu sync.Mutex
	ready := map[[2]int]int64{} // {partition, pass}: bytes read ahead when the pass started
	rp.passStarted = func(_ string, p int32, pass int, n int64) {
		mu.Lock()
		ready[[2]int{int(p), pass}] = n
		mu.Unlock()
	}
	if err := rp.Step(ctx, 1, passes*3*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	// Each later pass is read while the one before it is still being sent, so its first
	// records are waiting when they're due. Read only after the previous pass's senders
	// finished, they came one fetch late: the send-delay spike at every pass boundary.
	// The read-ahead fills the share and stops there, but for what arrives after the pause:
	// at most two fetches of share/32 on the wire, plus each record's overhead in memory.
	for p := 0; p < 3; p++ {
		for pass := 1; pass < passes; pass++ {
			if n := ready[[2]int{p, pass}]; n < share || n > share*5/4 {
				t.Errorf("partition %d: %d bytes were read ahead when pass %d started; want the share (%d) and at most a quarter more", p, n, pass, share)
			}
		}
	}
	all := stats.Window(0, 1<<62)
	sent, maxDelay := all.Sent, all.Delay.Max
	if sent != passes*3*perPartition || maxDelay > 250 {
		t.Errorf("sent %d of %d records in %d passes, max send delay %.0f ms; want all of them, none more than 250 ms late", sent, passes*3*perPartition, passes, maxDelay)
	}
	// One client reads the whole step. A consumer client connects at most twice to each
	// broker (metadata and fetch) plus once to each seed, however many partitions and
	// passes; a client per partition per pass churned connections on the source cluster,
	// and so would a seek that cancels a long-polling fetch at every pass.
	brokers, err := adm.ListBrokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n, limit := rp.ReaderConnects(), int64(2*len(brokers)+1); n == 0 || n > limit {
		t.Errorf("the reader opened %d broker connections for %d passes over 3 partitions; want 1 to %d (one client for the step)", n, passes, limit)
	}
}

// The reader's count of what it holds (size) is checked against the heap: for records as a
// slow producer with linger.ms 0 writes them (one per batch, with headers, like the lab's
// Datagen, where it once counted under half of what was held) and as a busy one does (many
// to a batch, plain and compressed). Each case reads a window that fits its share, with no
// sender taking records, so the reader holds all of it.
func TestLiveReadAheadCountsWhatItHolds(t *testing.T) {
	boot := liveBootstrap(t)
	datagen := []kgo.RecordHeader{{Key: "task.generation", Value: []byte("0")}, {Key: "task.id", Value: []byte("2")},
		{Key: "current.iteration", Value: []byte("123456")}}
	cases := []struct {
		name     string
		n, value int
		headers  []kgo.RecordHeader
		oneByOne bool // each record produced once the one before it was acked: one per batch
		codec    kgo.CompressionCodec
	}{
		{name: "one record per batch, three headers", n: 20000, value: 33, headers: datagen, oneByOne: true, codec: kgo.NoCompression()},
		{name: "40-byte values, many to a batch", n: 100000, value: 40, codec: kgo.NoCompression()},
		{name: "500-byte values, many to a batch, lz4", n: 40000, value: 500, codec: kgo.Lz4Compression()},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			var batches, produced atomic.Int64
			cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()),
				kgo.ProducerBatchCompression(c.codec), kgo.WithHooks(countBatches{&batches, &produced}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(cl.Close)
			adm := kadm.NewClient(cl)
			src, _ := liveTopics(t, adm, 4)
			from := time.Now().Add(-time.Hour).Truncate(time.Second)
			to := from.Add(3 * time.Second)
			rec := func(i int) *kgo.Record {
				v := make([]byte, c.value)
				copy(v, fmt.Sprintf("value-%d-", i)) // compresses like text, not like zeros
				return &kgo.Record{Topic: src, Partition: int32(i % 4), Key: []byte(fmt.Sprintf("User_%d", i%10)), Value: v,
					Headers: c.headers, Timestamp: from.Add(time.Duration(i) * 3 * time.Second / time.Duration(c.n))}
			}
			errs := make(chan error, c.n)
			if c.oneByOne {
				var wg sync.WaitGroup
				for p := range 4 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := p; i < c.n; i += 4 {
							if err := cl.ProduceSync(ctx, rec(i)).FirstErr(); err != nil {
								errs <- err
								return
							}
						}
					}()
				}
				wg.Wait()
			} else {
				for i := range c.n {
					cl.Produce(ctx, rec(i), func(_ *kgo.Record, err error) {
						if err != nil {
							errs <- err
						}
					})
				}
				if err := cl.Flush(ctx); err != nil {
					t.Fatal(err)
				}
			}
			close(errs)
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
			if b, n := batches.Load(), produced.Load(); n != int64(c.n) || c.oneByOne && b != n || !c.oneByOne && b*10 > n {
				t.Fatalf("setup: produced %d of %d records in %d batches; want one record per batch: %v, else at least 10", n, c.n, b, c.oneByOne)
			}
			ranges, _, err := WindowOffsets(ctx, adm, []string{src}, from, to)
			if err != nil {
				t.Fatal(err)
			}
			// Before the reader exists: its client starts fetching when it is made, and the
			// pass's seek drops what it fetched, so a heap read in between can hold a copy of
			// the window that is gone by the end.
			before := heapLive()
			rd, err := newReader([]kgo.Opt{kgo.SeedBrokers(boot)}, ranges, readAheadBytes, new(atomic.Int64))
			if err != nil {
				t.Fatal(err)
			}
			defer rd.close()
			out := map[string]map[int32]chan *kgo.Record{src: {}}
			for p := range ranges[src] {
				out[src][p] = make(chan *kgo.Record) // no sender: the reader holds the whole window
			}
			pctx, pcancel := context.WithCancel(ctx)
			defer pcancel()
			if err := rd.pass(pctx, 0, out); err != nil {
				t.Fatal(err)
			}
			held := heapLive() - before
			var counted int64
			n := 0
			for _, ch := range out[src] {
				for r := range ch {
					counted += size(r)
					n++
				}
			}
			if n != c.n {
				t.Fatalf("the reader held %d records; want the whole window, %d", n, c.n)
			}
			ratio := float64(held) / float64(counted)
			t.Logf("%d records: counted %d bytes (%.0f each), the heap grew %d (%.0f each): %.2f times the count",
				n, counted, float64(counted)/float64(n), held, float64(held)/float64(n), ratio)
			if ratio < 0.5 || ratio > 1.15 {
				t.Errorf("the heap held %.2f times what the reader counted; want 0.5 to 1.15", ratio)
			}
		})
	}
}

// heapLive is the heap in use once collections have freed what nothing references. One
// collection doesn't: sync.Pool contents (franz-go's lz4 decoders and decompression buffers,
// reused across batches, not held by records) survive the first in a victim cache, and
// franz-go's pooled zstd encoders and decoders, which earlier tests' producers leave behind,
// carry finalizers, so the collection that finds them unreachable only queues the finalizer
// and a later one frees them. Two collections counted 6 MB of zstd encoders as held before
// a read and freed them during it, so the heap seemed to grow by less than nothing.
func heapLive() int64 {
	for i := range 5 {
		if i > 0 {
			time.Sleep(10 * time.Millisecond) // the finalizers the last collection queued run
		}
		runtime.GC()
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// countBatches counts the batches and records a producer wrote.
type countBatches struct{ batches, records *atomic.Int64 }

func (c countBatches) OnProduceBatchWritten(_ kgo.BrokerMetadata, _ string, _ int32, m kgo.ProduceBatchMetrics) {
	c.batches.Add(1)
	c.records.Add(int64(m.NumRecords))
}

func TestLiveReplayRoundTrip(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	src, dst := liveTopics(t, adm, 3)

	const n = liveN
	from, to, sent := seedWindow(t, ctx, cl, src)

	cfg := liveConfig(t, boot, src, dst, from, to)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	ranges, notes, err := WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if ranges.Offsets() != n || len(notes) != 0 {
		t.Fatalf("window = %v (%d offsets), notes %q; want %d offsets", ranges, ranges.Offsets(), notes, n)
	}

	// The observer starts at the target's end offsets, taken before the first send.
	ends, err := adm.ListEndOffsets(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	start := map[string]map[int32]int64{dst: {}}
	ends.Each(func(o kadm.ListedOffset) { start[dst][o.Partition] = o.Offset })
	var j *Joiner
	obs := consume.NewKeyedObserver(func(tp string, p int32, off int64, at time.Time) { j.Read(tp, p, off, at) })
	j = NewJoiner(obs.RecordE2E)
	octx, stopObserver := context.WithCancel(ctx)
	defer stopObserver()
	go func() {
		_ = consume.RunFrom(octx, []kgo.Opt{kgo.SeedBrokers(boot)}, start, *cfg.Target.Producer.BatchBytes, obs)
	}()

	stats := NewStats()
	prod, err := NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, j, stats)
	if err != nil {
		t.Fatal(err)
	}
	rp := &Replayer{Source: []kgo.Opt{kgo.SeedBrokers(boot)}, Ranges: ranges, Routes: a.Routes(),
		Window: Schedule{From: from, Length: to.Sub(from)}, Producer: prod}
	stepStart := time.Now()
	// 3 s at 3x is a 1 s step.
	if err := rp.Step(ctx, 3, time.Second); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(stepStart)
	if err := prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if elapsed < 900*time.Millisecond || elapsed > 2500*time.Millisecond {
		t.Errorf("a 3 s window at 3x took %v; want about 1 s", elapsed)
	}

	// Wait for the observer to read everything the producer had acked.
	deadline := time.Now().Add(20 * time.Second)
	for {
		s, r := j.Pending()
		if s == 0 && r == 0 && consume.Summarize(obs.Seconds(), 0, 1<<62).E2E.N == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 20 s: %d acked and unread, %d read and unacked, %d E2E", s, r, consume.Summarize(obs.Seconds(), 0, 1<<62).E2E.N)
		}
		time.Sleep(100 * time.Millisecond)
	}

	total := stats.Window(0, 1<<62)
	// Time to ack is measured: at least a millisecond (the producer lingers 5 ms before a
	// batch goes out), and no longer than the slowest E2E could allow.
	if total.Ack.N != n || total.Ack.P99 < 1 || total.Ack.Max < total.Ack.P99 || total.Ack.Max > 5000 {
		t.Errorf("time to ack: %d acks, p99 %.2f ms, max %.2f ms; want %d acks", total.Ack.N, total.Ack.P99, total.Ack.Max, n)
	}
	if total.Sent != n || total.Acked != n || total.Failed != 0 {
		t.Errorf("producer: %d sent, %d acked, %d failed (%s); want %d, %d, 0", total.Sent, total.Acked, total.Failed, stats.LastError(), n, n)
	}
	e2e := consume.Summarize(obs.Seconds(), 0, 1<<62).E2E
	if !e2e.OK || e2e.Min <= 0 || e2e.Max > 5000 {
		t.Errorf("E2E = %+v", e2e)
	}
	if j.Impossible() != 0 {
		t.Errorf("%d reads were timed before their sends", j.Impossible())
	}
	t.Logf("replayed %d records in %v; send delay max %.2f ms; E2E p50 %.2f p99 %.2f ms", n, elapsed, total.Delay.Max, e2e.P50, e2e.P99)

	// Read the target back: every record once, in its source partition, byte for byte,
	// stamped with the send time, not the source's (an hour earlier).
	rd, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{dst: {
		0: kgo.NewOffset().At(start[dst][0]), 1: kgo.NewOffset().At(start[dst][1]), 2: kgo.NewOffset().At(start[dst][2]),
	}}))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	got := map[string]bool{}
	for len(got) < n {
		fctx, fcancel := context.WithTimeout(ctx, 10*time.Second)
		fs := rd.PollFetches(fctx)
		timedOut := fctx.Err() != nil
		fcancel()
		if timedOut {
			t.Fatalf("read back %d of %d records", len(got), n)
		}
		fs.EachRecord(func(r *kgo.Record) {
			want, ok := sent[string(r.Key)]
			switch {
			case !ok:
				t.Errorf("unexpected record key %q", r.Key)
			case got[string(r.Key)]:
				t.Errorf("record %q arrived twice", r.Key)
			case r.Partition != want.Partition:
				t.Errorf("record %q in partition %d, source partition %d", r.Key, r.Partition, want.Partition)
			case !bytes.Equal(r.Value, want.Value) || len(r.Headers) != 1 || string(r.Headers[0].Value) != string(want.Headers[0].Value):
				t.Errorf("record %q changed in transit", r.Key)
			case r.Timestamp.Before(stepStart.Add(-time.Second)) || r.Timestamp.After(time.Now()):
				t.Errorf("record %q timestamp %v is not its send time (step started %v)", r.Key, r.Timestamp, stepStart)
			}
			got[string(r.Key)] = true
		})
	}

	// No-loss: a clean round trip loses, duplicates and reorders nothing.
	if past := prod.PastStepEnd(); past != 0 {
		t.Errorf("%d records were due past a step that held the whole window", past)
	}
	j.Sweep(time.Now(), 0)
	if got, want := j.Ledger(), (Ledger{Matched: n}); got != want {
		t.Errorf("clean round trip: ledger %+v; want %+v", got, want)
	}
	// One extra copy of a replayed record, written into the target by someone else, is one
	// duplicate or foreign record.
	var dup *kgo.Record
	for _, r := range sent {
		if r.Partition == 0 {
			dup = &kgo.Record{Topic: dst, Partition: 0, Key: r.Key, Value: r.Value}
			break
		}
	}
	if err := cl.ProduceSync(ctx, dup).FirstErr(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(20 * time.Second); j.ReadTo()[dst][0] <= dup.Offset; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the observer didn't read the extra copy at %s[0]@%d", dst, dup.Offset)
		}
	}
	j.Sweep(time.Now(), 0)
	if got, want := j.Ledger(), (Ledger{Matched: n, Foreign: 1}); got != want {
		t.Errorf("after one extra copy: ledger %+v; want %+v", got, want)
	}
	// A second step is the next copy of the window, not a reorder: the copy number counts on.
	// prod is closed, so a second producer sends on the same joiner.
	prod, err = NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, j, stats)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close(10 * time.Second)
	rp.Producer = prod
	if err := rp.Step(ctx, 3, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := prod.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := j.Ledger().OutOfOrder; got != 0 {
		t.Errorf("a second step: %d out of order; want 0", got)
	}
	// Two records of one source partition, sent swapped through the real producer into one
	// target partition: one is out of order.
	var lo, hi *kgo.Record
	for _, r := range sent {
		if r.Partition == 0 {
			if lo == nil {
				lo = r
			} else if hi == nil {
				hi = r
			}
		}
	}
	if lo.Offset > hi.Offset {
		lo, hi = hi, lo
	}
	prod.Send(ctx, hi, a.Routes()[0], time.Now(), 99)
	prod.Send(ctx, lo, a.Routes()[0], time.Now(), 99)
	if err := prod.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Each acknowledged record made room in the buffer again, or later sends would count as waits for it.
	if records, size := prod.room.records.Load(), prod.room.bytes.Load(); records != 0 || size != 0 {
		t.Errorf("all is sent and acknowledged, and %d records with %d B still count as in the producer's buffer; want none", records, size)
	}
	for deadline := time.Now().Add(5 * time.Second); j.Ledger().OutOfOrder == 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond) // the last ack's promise may still be running
	}
	if w := stats.Window(0, 1<<62); w.Acked != 2*n+2 || w.Failed != 0 {
		t.Errorf("two steps and two swapped sends: %d acked, %d failed; want %d, 0", w.Acked, w.Failed, 2*n+2)
	}
	if got := j.Ledger().OutOfOrder; got != 1 {
		t.Errorf("offsets %d then %d of %s[0] sent swapped: %d out of order; want 1", hi.Offset, lo.Offset, src, got)
	}
}

// The producer checks the cluster it actually reached against the approved ID, so a
// bootstrap that resolves elsewhere sends nothing.
func TestLiveProducerRefusesAnotherCluster(t *testing.T) {
	boot := liveBootstrap(t)
	cfg := liveConfig(t, boot, "a", "b", time.Now().Add(-time.Hour), time.Now())
	a := &Approved{clusterID: "not-this-cluster"}
	_, err := NewProducer(context.Background(), []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, NewJoiner(func(time.Time, time.Duration) {}), NewStats())
	if err == nil || !strings.Contains(err.Error(), `but Guard approved "not-this-cluster": nothing was sent`) {
		t.Fatalf("NewProducer = %v", err)
	}
	if _, err := NewProducer(context.Background(), []kgo.Opt{kgo.SeedBrokers(boot)}, nil, cfg.Target, nil, nil); err == nil ||
		!strings.Contains(err.Error(), "Guard must pass") {
		t.Fatalf("NewProducer without approval = %v", err)
	}
}

// liveGroupTopic creates a 3-partition topic (liveTopics also makes a partner, unused here)
// holding 100 records in each partition, and returns it with its end offsets.
func liveGroupTopic(t *testing.T, ctx context.Context, cl *kgo.Client, adm *kadm.Client) (string, map[string]map[int32]int64) {
	t.Helper()
	topic, _ := liveTopics(t, adm, 3)
	for i := range 300 {
		cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: int32(i % 3), Value: []byte(strconv.Itoa(i))}, nil)
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	listed, err := adm.ListEndOffsets(ctx, topic)
	if err == nil {
		err = listed.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	ends := map[string]map[int32]int64{topic: {}}
	listed.Each(func(o kadm.ListedOffset) { ends[topic][o.Partition] = o.Offset })
	if want := map[int32]int64{0: 100, 1: 100, 2: 100}; !maps.Equal(ends[topic], want) {
		t.Fatalf("setup: end offsets %v, want 100 in each partition", ends[topic])
	}
	return topic, ends
}

func liveGroupName() string {
	return "understudy-it-group-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// cleanupGroup deletes group name when the test ends; a group already gone is fine.
func cleanupGroup(t *testing.T, adm *kadm.Client, name string) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		rs, err := adm.DeleteGroups(ctx, name)
		if err == nil {
			err = rs.Error()
		}
		if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			t.Errorf("cleanup: deleting group %s: %v", name, err)
		}
	})
}

// startLiveGroup starts a group of members through conn. When the test ends, it closes the
// group unless the test did, then deletes it (cleanupGroup).
func startLiveGroup(t *testing.T, adm *kadm.Client, conn []kgo.Opt, members int, commitInterval time.Duration, start map[string]map[int32]int64) (*Group, func(context.Context) error) {
	t.Helper()
	name := liveGroupName()
	cleanupGroup(t, adm, name)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	g, err := StartGroup(ctx, conn, name, members, commitInterval, start, 30*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	t.Cleanup(func() {
		if closed {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := g.Close(ctx); err != nil {
			t.Errorf("cleanup: closing group %s: %v", name, err)
		}
	})
	return g, func(ctx context.Context) error {
		closed = true
		return g.Close(ctx)
	}
}

func liveGroupClient(t *testing.T, boot string) (*kgo.Client, *kadm.Client) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl, kadm.NewClient(cl)
}

// lateJoiners holds back every member after the first by d (OnNewClient runs inside
// NewClient, before the client connects), as on a cluster the others reach later.
type lateJoiners struct {
	d       time.Duration
	members atomic.Int32
}

func (l *lateJoiners) OnNewClient(cl *kgo.Client) {
	if cl.OptValue(kgo.ConsumerGroup) != "" && l.members.Add(1) == 2 {
		time.Sleep(l.d)
	}
}

// Four members on three partitions, so one has none. The group is ready only once every
// member has joined, so nothing rebalances after it is. Started together, the four join
// one generation on the lab in about 100 ms, which would test nothing; so the others start
// a second after the first, which joins alone and takes every partition, and their joins
// rebalance the group, cooperatively: a revoke round, then an assign round. The members
// read the topic to its end and commit it, and Close leaves no group behind.
func TestLiveGroupReadsCommitsAndIsDeleted(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, _ := liveGroupTopic(t, ctx, cl, adm)
	began := time.Now()
	conn := []kgo.Opt{kgo.SeedBrokers(boot), kgo.WithHooks(&lateJoiners{d: time.Second})}
	g, closeGroup := startLiveGroup(t, adm, conn, 4, 100*time.Millisecond, map[string]map[int32]int64{topic: {0: 0, 1: 0, 2: 0}})
	readyAt := time.Now()
	t.Logf("ready after %v and %d rebalances", readyAt.Sub(began).Round(time.Millisecond), g.Rebalances(began, readyAt))
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		lags, err := adm.Lag(ctx, g.Name())
		if err == nil {
			err = lags.Error()
		}
		lag := lags[g.Name()].Lag
		if err == nil && len(lag[topic]) == 3 && lag.Total() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 20 s: lag %d on %d partitions (error %v); want 0 on 3", lag.Total(), len(lag[topic]), err)
		}
	}
	// A member that joins after "ready" makes the others rebalance at their next heartbeat,
	// every 3 s: watch for two of them.
	time.Sleep(time.Until(readyAt.Add(6 * time.Second)))
	if n := g.Rebalances(readyAt, time.Now()); n != 0 {
		t.Errorf("the group rebalanced %d times in the 6 s after it was ready; want 0", n)
	}
	if err := closeGroup(ctx); err != nil {
		t.Fatal(err)
	}
	ds, err := adm.DescribeGroups(ctx, g.Name())
	if err != nil {
		t.Fatal(err)
	}
	if d := ds[g.Name()]; d.State != "Dead" {
		t.Errorf("after Close, group %s is %q (error %v); want Dead", g.Name(), d.State, d.Err)
	}
}

// ResetTo moves every member's partitions to the given offsets, so the members read on from
// there, and commits exactly those offsets, whether or not a member ever polled the
// partition. Nothing autocommits within the hour, so a commit seen here is ResetTo's or the
// revoke callback's: a member that gives a partition up commits what it read (see below).
func TestLiveGroupResetToCommitsTheGivenOffsets(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, ends := liveGroupTopic(t, ctx, cl, adm)
	at := func(o int64) map[string]map[int32]int64 { return map[string]map[int32]int64{topic: {0: o, 1: o, 2: o}} }
	committed := func(g *Group, want map[string]map[int32]int64) {
		t.Helper()
		got, err := adm.FetchOffsets(ctx, g.Name())
		if err == nil {
			err = got.Error()
		}
		if err != nil {
			t.Fatal(err)
		}
		for p, o := range want[topic] {
			if r, ok := got.Lookup(topic, p); !ok || r.At != o {
				t.Errorf("partition %d: committed %d (found %v); want %d", p, r.At, ok, o)
			}
		}
	}
	// The members read every record once, so the count says where they read from.
	readTo := func(g *Group, n int64) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); g.read.Load() < n && time.Now().Before(deadline); {
			time.Sleep(50 * time.Millisecond)
		}
		if got := g.read.Load(); got != n {
			t.Fatalf("the members read %d records; want %d", got, n)
		}
	}

	// Polled: the members read all 300 records, move back to 10 and read the last 90 of
	// each partition again, then move to the end. The second member starts late, so the
	// first reads everything, then gives a partition up: it commits what it read, or the
	// second would read that partition again.
	g, closeGroup := startLiveGroup(t, adm, []kgo.Opt{kgo.SeedBrokers(boot), kgo.WithHooks(&lateJoiners{d: time.Second})}, 2, time.Hour, at(0))
	readTo(g, 300)
	if err := g.ResetTo(ctx, at(10)); err != nil {
		t.Fatal(err)
	}
	committed(g, at(10))
	readTo(g, 300+3*90)
	if err := g.ResetTo(ctx, ends); err != nil {
		t.Fatal(err)
	}
	committed(g, ends)
	if err := closeGroup(ctx); err != nil {
		t.Fatal(err)
	}

	// Never polled: the members start at the end, so after 2 s they have polled nothing.
	g, closeGroup = startLiveGroup(t, adm, []kgo.Opt{kgo.SeedBrokers(boot)}, 2, time.Hour, ends)
	time.Sleep(2 * time.Second)
	readTo(g, 0)
	if err := g.ResetTo(ctx, at(50)); err != nil {
		t.Fatal(err)
	}
	committed(g, at(50))
	readTo(g, 3*50)
	// A partition no member holds (the topic has three) is reported, not skipped.
	beyond := at(100)
	beyond[topic][3] = 100
	if err := g.ResetTo(ctx, beyond); err == nil || err.Error() != "3 of 4 partitions reset (not reset: "+topic+"[3]): the group was rebalancing" {
		t.Errorf("ResetTo with a partition no member holds: %v", err)
	}
	if err := closeGroup(ctx); err != nil {
		t.Fatal(err)
	}
}

// A group that isn't ready in time is an error naming the group, what is missing and the
// ACL it needs, and StartGroup leaves no group behind. The broker refuses every member's
// join: their session timeout is above its 30-minute maximum. (The lab has no authorizer
// to refuse them for a missing ACL.) A short wait alone isn't enough: on the lab, two
// members can join one stable generation before the first readiness check returns.
func TestLiveGroupNotReadyInTimeIsRemoved(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, _ := liveGroupTopic(t, ctx, cl, adm)
	name := liveGroupName()
	cleanupGroup(t, adm, name)
	refused := []kgo.Opt{kgo.SeedBrokers(boot), kgo.SessionTimeout(31 * time.Minute)}
	_, err := StartGroup(ctx, refused, name, 2, time.Second, map[string]map[int32]int64{topic: {0: 0, 1: 0, 2: 0}}, 2*time.Second, nil)
	want := "consumer group " + name + `: 0 of 3 partitions assigned after 2s: Understudy's own group needs READ on consumer groups prefixed "understudy-"; set target.consumers.members: 0 to run without it`
	if err == nil || err.Error() != want {
		t.Fatalf("StartGroup with every join refused: %v; want %s", err, want)
	}
	ds, err := adm.DescribeGroups(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if d := ds[name]; d.State != "Dead" {
		t.Errorf("after a failed start, group %s is %q (error %v); want Dead", name, d.State, d.Err)
	}
}

// A start whose ctx ends while it waits for the group (a Ctrl-C) still removes the group,
// and its error is the ctx's, blaming no ACL. Every join is refused, as above, so the group
// is never ready and the ctx's 3 s deadline lands in the minute's wait.
func TestLiveGroupCancelledStartIsRemovedAndBlamesNoACL(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, _ := liveGroupTopic(t, ctx, cl, adm)
	name := liveGroupName()
	cleanupGroup(t, adm, name)
	refused := []kgo.Opt{kgo.SeedBrokers(boot), kgo.SessionTimeout(31 * time.Minute)}
	sctx, scancel := context.WithTimeout(ctx, 3*time.Second)
	defer scancel()
	_, err := StartGroup(sctx, refused, name, 2, time.Second, map[string]map[int32]int64{topic: {0: 0, 1: 0, 2: 0}}, time.Minute, nil)
	if err == nil {
		t.Fatal("StartGroup with every join refused and its ctx ending: no error")
	}
	if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "needs READ") {
		t.Errorf("StartGroup whose ctx ended while it waited: %v; want the ctx's deadline, no ACL", err)
	}
	ds, err := adm.DescribeGroups(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if d := ds[name]; d.State != "Dead" {
		t.Errorf("after a cancelled start, group %s is %q (error %v); want Dead", name, d.State, d.Err)
	}
}

// produceTo writes n records to topic, round-robin over its first parts partitions.
func produceTo(t *testing.T, ctx context.Context, cl *kgo.Client, topic string, parts, n int) {
	t.Helper()
	for i := range n {
		cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: int32(i % parts), Value: []byte(strconv.Itoa(i))}, nil)
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

// lagReaches0 waits up to within for the group's lag on topic to be 0 over parts partitions.
func lagReaches0(t *testing.T, ctx context.Context, adm *kadm.Client, name, topic string, parts int, within time.Duration) {
	t.Helper()
	var total int64
	var seen int
	var err error
	for deadline := time.Now().Add(within); ; time.Sleep(100 * time.Millisecond) {
		var lags kadm.DescribedGroupLags
		lags, err = adm.Lag(ctx, name)
		if err == nil {
			err = lags.Error()
		}
		lag := lags[name].Lag
		total, seen = lag.Total(), len(lag[topic])
		if err == nil && seen == parts && total == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after %v: lag %d on %d partitions (error %v); want 0 on %d", within, total, seen, err, parts)
		}
	}
}

func groupState(t *testing.T, ctx context.Context, adm *kadm.Client, name string) kadm.DescribedGroup {
	t.Helper()
	ds, err := adm.DescribeGroups(ctx, name)
	if err == nil {
		err = ds.Error()
	}
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		t.Fatal(err)
	}
	return ds[name]
}

func committedSum(t *testing.T, ctx context.Context, adm *kadm.Client, name, topic string, parts int) int64 {
	t.Helper()
	got, err := adm.FetchOffsets(ctx, name)
	if err == nil {
		err = got.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	var sum int64
	for p := range int32(parts) {
		o, ok := got.Lookup(topic, p)
		if !ok {
			t.Fatalf("partition %d has no commit", p)
		}
		sum += o.At
	}
	return sum
}

// readRises waits up to 20 s for g.Read() to be base+n, then holds 1 s to see it stay.
func readRises(t *testing.T, g *Group, base, n int64) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); g.Read() < base+n && time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(time.Second)
	if got := g.Read() - base; got != n {
		t.Fatalf("the members read %d more records; want exactly %d", got, n)
	}
}

// Stop makes every member commit what it read and leave, so the group is Empty with its
// commits; Rejoin starts new members from those commits, so they read exactly what came
// after, and the count carries on. Close then deletes the group.
func TestLiveGroupStopAndRejoinResumeFromTheCommits(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, _ := liveTopics(t, adm, 3)
	produceTo(t, ctx, cl, topic, 3, 300)
	g, closeGroup := startLiveGroup(t, adm, []kgo.Opt{kgo.SeedBrokers(boot)}, 2, 100*time.Millisecond, map[string]map[int32]int64{topic: {0: 0, 1: 0, 2: 0}})
	lagReaches0(t, ctx, adm, g.Name(), topic, 3, 20*time.Second)
	g.Stop()
	g.Stop() // twice is safe
	if d := groupState(t, ctx, adm, g.Name()); d.State != "Empty" {
		t.Fatalf("after Stop, group %s is %q (error %v); want Empty", g.Name(), d.State, d.Err)
	}
	if sum := committedSum(t, ctx, adm, g.Name(), topic, 3); sum != 300 {
		t.Errorf("after Stop, the commits sum to %d; want 300", sum)
	}
	base := g.Read()
	produceTo(t, ctx, cl, topic, 3, 300)
	if err := g.Rejoin(ctx, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	lagReaches0(t, ctx, adm, g.Name(), topic, 3, 20*time.Second)
	readRises(t, g, base, 300)
	if err := closeGroup(ctx); err != nil {
		t.Fatal(err)
	}
	if d := groupState(t, ctx, adm, g.Name()); d.State != "Dead" {
		t.Errorf("after Close, group %s is %q (error %v); want Dead", g.Name(), d.State, d.Err)
	}
}

// A commit that retention has deleted past is out of range, and the rejoining members must
// start from the log's start (AtStart), not its end: they read what is left.
func TestLiveGroupRejoinReadsFromTheLogStartWhenTheCommitIsGone(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, _ := liveTopics(t, adm, 1)
	produceTo(t, ctx, cl, topic, 1, 100)
	g, _ := startLiveGroup(t, adm, []kgo.Opt{kgo.SeedBrokers(boot)}, 1, 100*time.Millisecond, map[string]map[int32]int64{topic: {0: 0}})
	lagReaches0(t, ctx, adm, g.Name(), topic, 1, 20*time.Second)
	g.Stop()
	if sum := committedSum(t, ctx, adm, g.Name(), topic, 1); sum != 100 {
		t.Fatalf("after Stop, the commit is %d; want 100", sum)
	}
	produceTo(t, ctx, cl, topic, 1, 100)
	var del kadm.Offsets
	del.AddOffset(topic, 0, 150, -1)
	rs, err := adm.DeleteRecords(ctx, del)
	if err == nil {
		err = rs.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	base := g.Read()
	if err := g.Rejoin(ctx, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	readRises(t, g, base, 50)
}

// A signal while the group is stopped still ends in Close, which removes the group.
func TestLiveGroupCloseAfterStopDeletesTheGroup(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, _ := liveGroupTopic(t, ctx, cl, adm)
	g, closeGroup := startLiveGroup(t, adm, []kgo.Opt{kgo.SeedBrokers(boot)}, 2, 100*time.Millisecond, map[string]map[int32]int64{topic: {0: 0, 1: 0, 2: 0}})
	g.Stop()
	if err := closeGroup(ctx); err != nil {
		t.Fatal(err)
	}
	if d := groupState(t, ctx, adm, g.Name()); d.State != "Dead" {
		t.Errorf("after Stop and Close, group %s is %q (error %v); want Dead", g.Name(), d.State, d.Err)
	}
}

// A rejoin that isn't ready in time is an error, and it stops the members it started, so
// they don't hold the group; Close then removes it.
func TestLiveGroupRejoinTimeoutStopsItsMembers(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, adm := liveGroupClient(t, boot)
	topic, _ := liveGroupTopic(t, ctx, cl, adm)
	g, closeGroup := startLiveGroup(t, adm, []kgo.Opt{kgo.SeedBrokers(boot)}, 2, 100*time.Millisecond, map[string]map[int32]int64{topic: {0: 0, 1: 0, 2: 0}})
	g.Stop()
	// On the lab a rejoin is ready within ~100 ms, so a short wait alone doesn't time out.
	// A fourth partition, which the topic lacks, is never assigned: the new members join
	// (so they are there to be stopped) but the group is never ready.
	g.start = map[string]map[int32]int64{topic: {0: 0, 1: 0, 2: 0, 3: 0}}
	err := g.Rejoin(ctx, time.Millisecond)
	time.Sleep(3 * time.Second) // long enough for members that weren't stopped to join
	if err == nil || !strings.Contains(err.Error(), "rejoin:") || !strings.Contains(err.Error(), "partitions assigned after") {
		t.Fatalf("Rejoin with a 1 ms wait: %v; want an error with %q and %q", err, "rejoin:", "partitions assigned after")
	}
	var members int
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		members = len(groupState(t, ctx, adm, g.Name()).Members)
		if members == 0 || time.Now().After(deadline) {
			break
		}
	}
	if members != 0 {
		t.Errorf("10 s after a failed Rejoin the group has %d members; want 0", members)
	}
	if err := closeGroup(ctx); err != nil {
		t.Fatal(err)
	}
	if d := groupState(t, ctx, adm, g.Name()); d.State != "Dead" {
		t.Errorf("after Close, group %s is %q (error %v); want Dead", g.Name(), d.State, d.Err)
	}
}

// StepUntil ends its step when until ends: the senders stop scheduling, and the step
// returns nil, well before its 60 s are up.
func TestLiveStepUntilEndsWhenUntilEnds(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	src, dst := liveTopics(t, adm, 3)
	from, to, _ := seedWindow(t, ctx, cl, src)
	cfg := liveConfig(t, boot, src, dst, from, to)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	ranges, _, err := WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	stats := NewStats()
	prod, err := NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, NewJoiner(func(time.Time, time.Duration) {}), stats)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close(10 * time.Second)
	rp := &Replayer{Source: []kgo.Opt{kgo.SeedBrokers(boot)}, Ranges: ranges, Routes: a.Routes(),
		Window: Schedule{From: from, Length: to.Sub(from), Loop: true}, Producer: prod}
	// The step's own ctx is the producer's; if StepUntil never ends, cancelling it frees the test.
	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	until, ucancel := context.WithCancel(ctx)
	defer ucancel()
	done := make(chan error, 1)
	go func() { done <- rp.StepUntil(sctx, until, 1, 60*time.Second) }()
	time.Sleep(3 * time.Second)
	cancelledAt := time.Now()
	ucancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("StepUntil: %v", err)
		}
		if took := time.Since(cancelledAt); took > 2*time.Second {
			t.Errorf("StepUntil returned %v after until ended; want within 2 s", took)
		}
	case <-time.After(10 * time.Second):
		scancel()
		<-done
		t.Fatal("StepUntil still running 10 s after until ended; want it back within 2 s")
	}
	time.Sleep(2 * time.Second) // let any wrongly scheduled record show in a later second
	if err := prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	var before, after int64
	for _, s := range stats.Seconds() {
		if time.Unix(s.Unix, 0).Before(cancelledAt) {
			before += s.Scheduled
		}
		if !time.Unix(s.Unix, 0).Before(cancelledAt.Add(time.Second)) {
			after += s.Scheduled
		}
	}
	if before == 0 {
		t.Error("nothing was scheduled before until ended; the test saw no traffic")
	}
	if after != 0 {
		t.Errorf("%d records scheduled in whole seconds starting a second after until ended; want 0", after)
	}
}

// shapedRig replays seedWindow's 300 records (100 a second over 3 s, round-robin over 3
// partitions, so each partition's records are 30 ms apart), looped, into an empty target:
// the conditions' known answers at the replay level (L1-L4).
type shapedRig struct {
	rp    *Replayer
	prod  *Producer
	stats *Stats
	cl    *kgo.Client
	dst   string
	ends  map[int32]int64 // the target's end offsets, taken before any send
}

// liveShaped is TestLiveShortStepSendsOnlyWhatFits's setup, with a window that loops.
func liveShaped(t *testing.T, ctx context.Context) *shapedRig {
	t.Helper()
	boot := liveBootstrap(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	src, dst := liveTopics(t, adm, 3)
	from, to, _ := seedWindow(t, ctx, cl, src)
	cfg := liveConfig(t, boot, src, dst, from, to)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	ranges, _, err := WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := adm.ListEndOffsets(ctx, dst)
	if err == nil {
		err = listed.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	ends := map[int32]int64{}
	listed.Each(func(o kadm.ListedOffset) { ends[o.Partition] = o.Offset })
	stats := NewStats()
	prod, err := NewProducer(ctx, []kgo.Opt{kgo.SeedBrokers(boot)}, a, cfg.Target, NewJoiner(func(time.Time, time.Duration) {}), stats)
	if err != nil {
		t.Fatal(err)
	}
	rp := &Replayer{Source: []kgo.Opt{kgo.SeedBrokers(boot)}, Ranges: ranges, Routes: a.Routes(),
		Window: Schedule{From: from, Length: to.Sub(from), Loop: true}, Producer: prod}
	return &shapedRig{rp: rp, prod: prod, stats: stats, cl: cl, dst: dst, ends: ends}
}

// wholeSeconds are the unix seconds u wholly inside [from, to): u ≥ ceil(from), u+1 ≤ to.
func wholeSeconds(from, to time.Time) []int64 {
	u := from.Unix()
	if from.After(time.Unix(u, 0)) {
		u++
	}
	var out []int64
	for ; !time.Unix(u+1, 0).After(to); u++ {
		out = append(out, u)
	}
	return out
}

// bySecond is st's seconds by unix second. A second missing from it is the zero SendSecond:
// nothing scheduled or sent.
func bySecond(st *Stats) map[int64]SendSecond {
	out := map[int64]SendSecond{}
	for _, s := range st.Seconds() {
		out[s.Unix] = s
	}
	return out
}

// L1. A pause holds its records, sending none, then flushes them at once. At 1x, the pause
// at 4 s for 4 s holds the 4 s of records due in it (400) and sends them at 8 s. The 12 s
// call still schedules its 1,200 records: a pause moves records, it drops none. Both counts
// are exact by the schedule; the ±3 only absorbs a record at a pass edge read after the
// call's end.
func TestLivePauseHoldsThenFlushes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveShaped(t, ctx)
	ran, err := r.rp.StepWith(ctx, 1, 12*time.Second, Conditions{Events: []Event{{At: 4 * time.Second, Pause: 4 * time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if len(ran.Events) != 1 {
		t.Fatalf("realized events %+v; want the one pause", ran.Events)
	}
	secs := bySecond(r.stats)
	held := ran.Events[0].Records
	// The first whole second inside can start within a send latency of the pause's start, so
	// a record due just before the pause can land in it: it is skipped.
	inside := wholeSeconds(ran.Started.Add(4*time.Second), ran.Started.Add(8*time.Second))
	if len(inside) > 0 {
		inside = inside[1:]
	}
	var in []string
	for _, u := range inside {
		in = append(in, fmt.Sprintf("%d/%d", secs[u].Sent, secs[u].Scheduled))
	}
	before := secs[ran.Started.Add(3*time.Second).Unix()] // wholly before the pause
	flush := ran.Started.Add(8 * time.Second).Unix()
	flushed := secs[flush].Sent + secs[flush+1].Sent
	all := r.stats.Window(0, 1<<62)
	t.Logf("passes %d; held %d; inside seconds sent/scheduled %s; the second before sent %d; the flush second and the next sent %d+%d; scheduled %d, sent %d; send delay max %.2f ms",
		ran.Passes, held, strings.Join(in, " "), before.Sent, secs[flush].Sent, secs[flush+1].Sent, all.Scheduled, all.Sent, all.Delay.Max)

	if len(inside) < 2 {
		t.Errorf("%d whole seconds inside the 4 s pause after the first; want at least 2", len(inside))
	}
	for _, u := range inside {
		if s := secs[u]; s.Sent != 0 || s.Scheduled != 0 {
			t.Errorf("second %d, inside the pause, sent %d and scheduled %d; want 0 and 0", u, s.Sent, s.Scheduled)
		}
	}
	if before.Sent == 0 {
		t.Error("the second before the pause sent nothing: the series is empty, so its zeros prove nothing")
	}
	if held < 397 || held > 403 {
		t.Errorf("the pause held %d records; want 397 to 403 (400: its 4 s at 100 a second)", held)
	}
	if flushed < held {
		t.Errorf("the second holding the flush and the next sent %d; want at least the %d held", flushed, held)
	}
	if all.Delay.Max >= 1000 {
		t.Errorf("send delay max %.2f ms; want under 1000: the hold isn't send delay", all.Delay.Max)
	}
	if all.Scheduled < 1197 || all.Scheduled > 1203 {
		t.Errorf("the 12 s call scheduled %d; want 1197 to 1203 (1,200: a pause drops nothing)", all.Scheduled)
	}
}

// L2. A burst compresses as configured. At 1x, the burst at 3 s plays 6 s of the schedule
// (600 records) into 2 s: 300 a second, then 100 a second after it. The 12 s call schedules
// 1,600: the burst brought 4 s of traffic forward. ±3 as in L1.
func TestLiveBurstCompresses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveShaped(t, ctx)
	ran, err := r.rp.StepWith(ctx, 1, 12*time.Second, Conditions{Events: []Event{{At: 3 * time.Second, Compress: 6 * time.Second, Into: 2 * time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if len(ran.Events) != 1 {
		t.Fatalf("realized events %+v; want the one burst", ran.Events)
	}
	secs := bySecond(r.stats)
	in := ran.Events[0].Records
	during := wholeSeconds(ran.Started.Add(3*time.Second), ran.Started.Add(5*time.Second))
	after := wholeSeconds(ran.Started.Add(5*time.Second), ran.Started.Add(12*time.Second))
	sent := func(us []int64) string {
		var out []string
		for _, u := range us {
			out = append(out, strconv.FormatInt(secs[u].Sent, 10))
		}
		return strings.Join(out, " ")
	}
	all := r.stats.Window(0, 1<<62)
	t.Logf("passes %d; the burst sent %d; whole seconds sent during it %s, after it %s; scheduled %d, sent %d; send delay max %.2f ms",
		ran.Passes, in, sent(during), sent(after), all.Scheduled, all.Sent, all.Delay.Max)

	if in < 597 || in > 603 {
		t.Errorf("the burst sent %d records; want 597 to 603 (600: its 6 s at 100 a second)", in)
	}
	if len(during) < 1 || len(after) < 6 {
		t.Errorf("%d whole seconds during the burst and %d after it; want at least 1 and 6", len(during), len(after))
	}
	for _, u := range during {
		if n := secs[u].Sent; n < 270 || n > 330 {
			t.Errorf("second %d, during the burst, sent %d; want 270 to 330 (3x the 100 a second)", u, n)
		}
	}
	for _, u := range after {
		if n := secs[u].Sent; n < 90 || n > 110 {
			t.Errorf("second %d, after the burst, sent %d; want 90 to 110", u, n)
		}
	}
	if all.Scheduled < 1597 || all.Scheduled > 1603 {
		t.Errorf("the 12 s call scheduled %d; want 1597 to 1603 (1,600: the burst brought 4 s forward)", all.Scheduled)
	}
}

// L3. loop: false replays the window once. At 3x a pass is 1 s; the call is the pass plus
// its 50 ms of jitter (Planner ruling: without the jitter the call is exactly one pass, and
// Passes is 1 whether or not it honours loop: false, so the known-bad couldn't fail). Every
// record is due within the call, and no second pass starts.
func TestLiveOnceReplaysTheWindowOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveShaped(t, ctx)
	c := Conditions{Once: true, Jitter: Jitter{Seed: 1, Max: 50 * time.Millisecond}}
	step := r.rp.PassLength(3, c) + 50*time.Millisecond
	if step != 1050*time.Millisecond {
		t.Fatalf("setup: the call is %v; want 1.05 s (a 1 s pass at 3x, plus 50 ms)", step)
	}
	ran, err := r.rp.StepWith(ctx, 3, step, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	all := r.stats.Window(0, 1<<62)
	past := r.prod.PastStepEnd()
	t.Logf("a %v call: passes %d; scheduled %d, sent %d, acked %d; past the end %d; send delay max %.2f ms",
		step, ran.Passes, all.Scheduled, all.Sent, all.Acked, past, all.Delay.Max)
	if all.Scheduled != liveN || all.Sent != liveN || all.Acked != liveN {
		t.Errorf("scheduled %d, sent %d and acked %d; want %d of each: the window once", all.Scheduled, all.Sent, all.Acked, liveN)
	}
	if past != 0 {
		t.Errorf("%d records counted as due past the call's end; want 0: no second pass", past)
	}
	if ran.Passes != 1 {
		t.Errorf("the call planned %d passes; want 1", ran.Passes)
	}
}

// A source that loses part of the window between two steps (retention, or a delete) fails the
// next step with an error that says so. The loss is at a pass's start, so partition.lost gives
// the same error without NoResetOffset; TestLiveStepFailsWhenTheSourceLosesRecordsMidPass
// covers that option. The step before the delete sends all of it.
func TestLiveStepFailsWhenTheSourceLosesTheWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveShaped(t, ctx)
	defer r.prod.Close(10 * time.Second)
	// One pass a step, with room after it: at 3x the last record is due at 1 s of 1.2 s.
	r.rp.Window = Schedule{From: r.rp.Window.From, Length: 3600 * time.Millisecond}
	step := func() (sent int64, err error) {
		before := r.stats.Window(0, 1<<62).Sent
		err = r.rp.Step(ctx, 3, 1200*time.Millisecond)
		return r.stats.Window(0, 1<<62).Sent - before, err
	}
	if sent, err := step(); err != nil || sent != liveN {
		t.Fatalf("before the delete, the step sent %d records and returned %v; want the window's %d and no error", sent, err, liveN)
	}

	src := r.rp.Routes[0].Source
	rg := r.rp.Ranges[src][1]
	cut := rg.Start + (rg.End-rg.Start)/2
	adm := kadm.NewClient(r.cl)
	var del kadm.Offsets
	del.AddOffset(src, 1, cut, -1)
	rs, err := adm.DeleteRecords(ctx, del)
	if err == nil {
		err = rs.Error()
	}
	if err != nil {
		t.Fatal(err)
	}

	sent, err := step()
	t.Logf("%s[1] lost offsets [%d, %d) of its range [%d, %d): the step sent %d of %d records and returned %v", src, rg.Start, cut, rg.Start, rg.End, sent, liveN, err)
	if err == nil {
		t.Fatalf("after the delete, the step returned no error and sent %d of the window's %d records; want an error", sent, liveN)
	}
	want := fmt.Sprintf("replay reader: %s[1]: the source no longer holds the window's next record: retention or a delete moved the log past it during the run: %v", src, kerr.OffsetOutOfRange)
	if err.Error() != want || !errors.Is(err, kerr.OffsetOutOfRange) {
		t.Errorf("after the delete, the step returned %q\nwant %q, wrapping OFFSET_OUT_OF_RANGE", err, want)
	}
}

// The same loss in the middle of a pass, which only NoResetOffset catches: partition.lost judges
// a pass's start, and franz-go's default would go on from the log's new start and skip the lost
// records without an error. The share is one record, so the first fetch, a batch, fills it: the
// partition is paused until its forwarder has handed that batch over. passStarted runs in the
// forwarder, so the reader stays where it is while the test deletes. By then franz-go may have
// asked for one batch more, so the cut is further on than that.
func TestLiveStepFailsWhenTheSourceLosesRecordsMidPass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveShaped(t, ctx)
	defer r.prod.Close(10 * time.Second)
	src := r.rp.Routes[0].Source
	const n, batch = 1000, 100 // 2 ms apart: 2 s at 1x
	recs := make([]*kgo.Record, n)
	for i := range recs {
		recs[i] = &kgo.Record{Topic: src, Partition: 1, Value: make([]byte, 100),
			Timestamp: r.rp.Window.From.Add(time.Duration(i) * 2 * time.Millisecond)}
	}
	for b := range slices.Chunk(recs, batch) {
		if err := r.cl.ProduceSync(ctx, b...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	rg := Range{Start: recs[0].Offset, End: recs[n-1].Offset + 1}
	cut := rg.Start + n*3/4
	r.rp.Ranges = Ranges{src: {1: rg}}
	r.rp.Window = Schedule{From: r.rp.Window.From, Length: 30 * time.Second}
	share := size(recs[0])
	r.rp.readAheadBytes = 2 * share // one partition, two passes

	adm := kadm.NewClient(r.cl)
	var next, logStart int64 // the reader's next offset at the delete, and the log's start after it
	var delErr error
	r.rp.passStarted = func(_ string, _ int32, _ int, ready int64) {
		next = rg.Start + ready/share
		var del kadm.Offsets
		del.AddOffset(src, 1, cut, -1)
		rs, err := adm.DeleteRecords(ctx, del)
		if err == nil {
			err = rs.Error()
		}
		got, _ := rs.Lookup(src, 1)
		logStart, delErr = got.LowWatermark, err
	}
	err := r.rp.Step(ctx, 1, 30*time.Second) // returns once the forwarder and the sender are done
	sent, read := r.stats.Window(0, 1<<62).Sent, next-rg.Start
	t.Logf("%s[1], range [%d, %d): the reader was at %d when the log's start moved to %d; the step sent %d of %d records and returned %v",
		src, rg.Start, rg.End, next, logStart, sent, n, err)
	if delErr != nil || logStart != cut || next <= rg.Start || next+batch >= cut || cut >= rg.End {
		t.Fatalf("setup: the delete (error %v) moved the log's start to %d with the reader at %d of [%d, %d); want it at %d, over a batch of %d past the reader, which has read some records",
			delErr, logStart, next, rg.Start, rg.End, cut, batch)
	}
	if sent < read {
		t.Fatalf("setup: the step sent %d of the %d records read before the delete and returned %v; want it to go on until it fetches again", sent, read, err)
	}
	if err == nil {
		t.Fatalf("the step lost offsets [%d, %d) in mid-pass, returned no error and sent %d of the window's %d records; want an error", next, cut, sent, n)
	}
	want := fmt.Sprintf("replay reader: %s[1]: the source no longer holds the window's next record: retention or a delete moved the log past it during the run: %v", src, kerr.OffsetOutOfRange)
	if err.Error() != want || !errors.Is(err, kerr.OffsetOutOfRange) {
		t.Errorf("the step returned %q\nwant %q, wrapping OFFSET_OUT_OF_RANGE", err, want)
	}
	if sent > read+batch {
		t.Errorf("the step sent %d records; want at most %d: what was read before the delete, and the batch franz-go may have asked for by then", sent, read+batch)
	}
}

// L4. Jitter keeps each partition's order. At 1x, up to 200 ms of jitter against each
// partition's 30 ms gaps: the partition's clock holds a record that drew less than the one
// ahead of it until that one is due. Removing the clock can't invert sends (one goroutine per
// partition sends in log order whatever the due times say), but then a record behind a long
// draw is sent after it and measured late, about 170 ms. So the send delay stays under
// 100 ms, and the order read back is the end-to-end property (Planner ruling).
func TestLiveJitterKeepsPartitionOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveShaped(t, ctx)
	c := Conditions{Once: true, Jitter: Jitter{Seed: 1, Max: 200 * time.Millisecond}}
	step := r.rp.PassLength(1, c) + 200*time.Millisecond
	ran, err := r.rp.StepWith(ctx, 1, step, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	delay := r.stats.Window(0, 1<<62).Delay
	// Read the target back from its end offsets before the call (as TestLiveReplayRoundTrip).
	at := map[int32]kgo.Offset{}
	for p, o := range r.ends {
		at[p] = kgo.NewOffset().At(o)
	}
	rd, err := kgo.NewClient(kgo.SeedBrokers(liveBootstrap(t)), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{r.dst: at}))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	type read struct {
		offset int64
		seq    int
	}
	got := map[int32][]read{}
	n := 0
	for n < liveN {
		fctx, fcancel := context.WithTimeout(ctx, 10*time.Second)
		fs := rd.PollFetches(fctx)
		timedOut := fctx.Err() != nil
		fcancel()
		if timedOut {
			t.Fatalf("read back %d of %d records", n, liveN)
		}
		fs.EachRecord(func(rec *kgo.Record) {
			seq := -1
			if len(rec.Headers) == 1 && rec.Headers[0].Key == "seq" {
				seq, _ = strconv.Atoi(string(rec.Headers[0].Value))
			}
			got[rec.Partition] = append(got[rec.Partition], read{rec.Offset, seq})
			n++
		})
	}
	t.Logf("a %v call: passes %d; read back %d records over %d partitions; send delay p99 %.2f ms, max %.2f ms",
		step, ran.Passes, n, len(got), delay.P99, delay.Max)
	if n != liveN {
		t.Errorf("read back %d records; want %d", n, liveN)
	}
	for p, rs := range got {
		for i := 1; i < len(rs); i++ {
			if rs[i].offset <= rs[i-1].offset || rs[i].seq <= rs[i-1].seq {
				t.Errorf("partition %d: seq %d at offset %d, then seq %d at offset %d; want seq to rise with the offset",
					p, rs[i-1].seq, rs[i-1].offset, rs[i].seq, rs[i].offset)
			}
		}
	}
	if delay.Max >= 100 {
		t.Errorf("send delay max %.2f ms; want under 100: each partition's clock holds a record until the one ahead of it is due", delay.Max)
	}
}

// A pause still holding when its call ends counts none of its records: they are due at its
// flush, after the end, so they are never sent. At 1x, an 8 s call with a pause at 4 s for
// 10 s reads two passes: the 400 records before 4 s are sent, and the 200 in [4 s, 6 s) are
// held for a flush at 14 s and count past the end. Config refuses such a pause (R14's tail
// guard), so only a direct call reaches it: this is the held count's due.Before(end) half
// (Task 8). ±3 as in L1.
func TestLivePausePastTheCallsEndCountsNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveShaped(t, ctx)
	ran, err := r.rp.StepWith(ctx, 1, 8*time.Second, Conditions{Events: []Event{{At: 4 * time.Second, Pause: 10 * time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.prod.Close(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if len(ran.Events) != 1 {
		t.Fatalf("realized events %+v; want the one pause", ran.Events)
	}
	all := r.stats.Window(0, 1<<62)
	past := r.prod.PastStepEnd()
	t.Logf("passes %d; the pause counted %d; scheduled %d, sent %d; past the end %d", ran.Passes, ran.Events[0].Records, all.Scheduled, all.Sent, past)
	if n := ran.Events[0].Records; n != 0 {
		t.Errorf("the pause counted %d records; want 0: what it held is due at its flush, after the call's end", n)
	}
	if all.Scheduled < 397 || all.Scheduled > 403 {
		t.Errorf("the 8 s call scheduled %d; want 397 to 403 (400: the 4 s before the pause)", all.Scheduled)
	}
	if past < 197 || past > 203 {
		t.Errorf("%d records counted as due past the call's end; want 197 to 203 (200: the pause's 2 s of the second pass)", past)
	}
}
