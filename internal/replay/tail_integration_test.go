//go:build integration

package replay

// The tail's known answers on the all-in-one lab (make it-aio): K2, K4 and K6 of the shadow
// spec, and the call's live paths (RS-T4a). The source is the lab's Datagen topic, read live,
// except in K2: its known-bad writes to the source it reads, so a test-owned topic and feeder
// stand in for Datagen there (P-F17).

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

// datagen is the lab's live topic: the Datagen connector understudy-m1-datagen writes it,
// 6 partitions, about 800 records a second of about 39 B.
const datagen = "understudy.m1.datagen"

// tailRig tails src into a test-owned dst with as many partitions, so every route keeps its
// partition.
type tailRig struct {
	tail     *Tail
	prod     *Producer
	stats    *Stats
	j        *Joiner
	adm      *kadm.Client
	src, dst string
	closed   sync.Once
}

// liveTopic creates topic with partitions partitions and rf replicas, waits until every broker
// lists it (onEveryBroker), and deletes it when the test ends. Register cl's Close with
// t.Cleanup before this call (see liveTopics).
func liveTopic(t *testing.T, ctx context.Context, cl *kgo.Client, topic string, partitions int32, rf int16) {
	t.Helper()
	adm := kadm.NewClient(cl)
	res, err := adm.CreateTopics(ctx, partitions, rf, nil, topic)
	if err == nil {
		err = res.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		res, err := adm.DeleteTopics(ctx, topic)
		if err == nil {
			err = res.Error()
		}
		if err != nil {
			t.Errorf("cleanup: deleting topic %s: %v", topic, err)
		}
	})
	onEveryBroker(t, ctx, cl, topic)
}

// onEveryBroker waits up to 10 s for each broker's own metadata to list topics, with no topic
// or partition error. On the 3-broker lab a broker can answer for a moment without a topic
// CreateTopics just made, and a client's metadata request may go to any broker.
func onEveryBroker(t *testing.T, ctx context.Context, cl *kgo.Client, topics ...string) {
	t.Helper()
	md, err := kadm.NewClient(cl).BrokerMetadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	for _, tp := range topics {
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = kmsg.StringPtr(tp)
		req.Topics = append(req.Topics, rt)
	}
	deadline := time.Now().Add(10 * time.Second)
	for _, b := range md.Brokers {
		for {
			resp, err := req.RequestWith(ctx, cl.Broker(int(b.NodeID)))
			missing := metadataMissing(resp, err, len(topics))
			if missing == "" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("setup: broker %d doesn't list %v 10 s after they were made: %s", b.NodeID, topics, missing)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// metadataMissing is what keeps a metadata response from listing its n topics whole, or "".
func metadataMissing(resp *kmsg.MetadataResponse, err error, n int) string {
	if err != nil {
		return err.Error()
	}
	if len(resp.Topics) != n {
		return fmt.Sprintf("%d of %d topics", len(resp.Topics), n)
	}
	for _, rt := range resp.Topics {
		if rt.ErrorCode != 0 {
			return fmt.Sprintf("a topic has error code %d", rt.ErrorCode)
		}
		for _, p := range rt.Partitions {
			if p.ErrorCode != 0 {
				return fmt.Sprintf("partition %d has error code %d", p.Partition, p.ErrorCode)
			}
		}
	}
	return ""
}

// liveShadowConfig tails src on the lab into dst, with the lab's live cluster ID allowed.
func liveShadowConfig(t *testing.T, boot, src, dst, clusterID string) *config.Config {
	t.Helper()
	body := fmt.Sprintf(`version: 1
name: it-tail
source:
  mode: shadow
  cluster: lab
  topics:
    - name: %s
      replayAs: %s
clusters:
  lab:
    bootstrap: %s
    security:
      protocol: PLAINTEXT
target:
  cluster: lab
  allowClusterIds: ["%s"]
`, src, dst, boot, clusterID)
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

// liveTailRig makes understudy-it-tail-dst-<suffix> with partitions partitions, and a tail of
// src into it through Guard, a producer and a joiner that orders per copy. Guard allows the
// cluster ID the lab reports (P-F15), not a constant. boot may list brokers comma-separated
// (the 3-broker lab's). dst has a replica on each broker, up to 3: the 3-broker lab's
// min.insync.replicas is 2, so an RF 1 dst there would take none of the producer's writes.
func liveTailRig(t *testing.T, ctx context.Context, boot, src string, partitions int32) *tailRig {
	t.Helper()
	seeds := kgo.SeedBrokers(strings.Split(boot, ",")...)
	cl, err := kgo.NewClient(seeds)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered before the topic's delete, so it runs after it
	adm := kadm.NewClient(cl)
	md, err := adm.BrokerMetadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dst := "understudy-it-tail-dst-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	liveTopic(t, ctx, cl, dst, partitions, int16(min(len(md.Brokers), 3)))
	cfg := liveShadowConfig(t, boot, src, dst, md.Cluster)
	desc, err := kadmin.Describe(ctx, adm, []string{src, dst})
	if err != nil {
		t.Fatal(err)
	}
	a, err := Guard(cfg, desc, desc)
	if err != nil {
		t.Fatal(err)
	}
	if rts := a.Routes(); len(rts) != 1 || !rts[0].KeepPartition {
		t.Fatalf("setup: routes %+v; want one that keeps the partition", rts)
	}
	stats := NewStats()
	j := NewJoiner(func(time.Time, time.Duration) {})
	j.OrderPerCopy()
	prod, err := NewProducer(ctx, []kgo.Opt{seeds}, a, cfg.Target, j, stats)
	if err != nil {
		t.Fatal(err)
	}
	parts := map[string][]int32{}
	for _, tp := range desc.Topics {
		if tp.Name == src {
			parts[src] = tp.Partitions
		}
	}
	r := &tailRig{tail: NewTail([]kgo.Opt{seeds}, "", parts, a.Routes(), *cfg.Source.QuotaPercent, prod, 0),
		prod: prod, stats: stats, j: j, adm: adm, src: src, dst: dst}
	t.Cleanup(func() { r.finish(t) })
	return r
}

// finish closes the producer, waiting up to 10 s for its acks, then the tail. It runs once:
// the rig's cleanup calls it too, for a test that stopped before it did.
func (r *tailRig) finish(t *testing.T) {
	r.closed.Do(func() {
		if err := r.prod.Close(10 * time.Second); err != nil {
			t.Errorf("closing the producer: %v", err)
		}
		r.tail.Close()
	})
}

// partFetches is one source partition's fetches in a call.
type partFetches struct {
	fetched map[int64]int64 // records by unix second
	maxTake int64           // the most records one fetch brought
	next    int64           // one past the last offset taken
}

// lastCall is the tail's last call: its samples and each source partition's fetches. Every
// call that started stores its samples, which Window reads.
func lastCall(t *testing.T, tl *Tail) (*tailSamples, map[int32]partFetches) {
	t.Helper()
	tl.mu.Lock()
	s := tl.last
	tl.mu.Unlock()
	if s == nil {
		t.Fatal("the call stored no samples: Window has nothing to answer from")
	}
	out := map[int32]partFetches{}
	for _, pt := range s.parts {
		pt.mu.Lock()
		out[pt.p] = partFetches{fetched: maps.Clone(pt.fetched), maxTake: pt.maxTake, next: pt.next}
		pt.mu.Unlock()
	}
	return s, out
}

// accounted checks that every record the call fetched was sent or counted past the step's
// end. At 1x a record is one copy, scheduled at fetch, so none may go missing: rest counts
// those still queued when the call ended.
func accounted(t *testing.T, r *tailRig, fs map[int32]partFetches) {
	t.Helper()
	var fetched int64
	for _, f := range fs {
		for _, n := range f.fetched {
			fetched += n
		}
	}
	sent, past := r.stats.Window(0, 1<<62).Sent, r.prod.PastStepEnd()
	t.Logf("fetched %d; sent %d; past the step's end %d", fetched, sent, past)
	if fetched == 0 {
		t.Error("the call fetched nothing: the source had no traffic")
	}
	if sent+past != fetched {
		t.Errorf("sent %d + past the step's end %d = %d; want the %d fetched: every fetched copy is sent or counted",
			sent, past, sent+past, fetched)
	}
}

// meanArrivals is the call's mean arrivals a second: Window's Arrived over the call's whole
// seconds [from, to).
func meanArrivals(t *testing.T, tl *Tail, started time.Time, step time.Duration) (mean float64, from, to int64) {
	t.Helper()
	whole := wholeSeconds(started, started.Add(step))
	if len(whole) == 0 {
		t.Fatalf("a %v call from %v has no whole second", step, started)
	}
	from, to = whole[0], whole[len(whole)-1]+1
	w := tl.Window(from, to)
	if w.Arrived <= 0 {
		t.Fatalf("Window(%d, %d) = %+v: nothing arrived over the call's whole seconds", from, to, w)
	}
	return float64(w.Arrived) / float64(len(whole)), from, to
}

// endOffsets is topic's end offsets now.
func endOffsets(t *testing.T, ctx context.Context, adm *kadm.Client, topic string) map[int32]int64 {
	t.Helper()
	l, err := adm.ListEndOffsets(ctx, topic)
	if err == nil {
		err = l.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	out := map[int32]int64{}
	l.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out
}

// readRange reads topic's partitions from from[p] up to, not including, to[p], passing each
// record to each in offset order, until every partition is read or each returns false.
func readRange(t *testing.T, ctx context.Context, boot, topic string, from, to map[int32]int64, each func(*kgo.Record) bool) {
	t.Helper()
	at, left := map[int32]kgo.Offset{}, map[int32]bool{}
	for p, o := range from {
		if to[p] > o {
			at[p], left[p] = kgo.NewOffset().At(o), true
		}
	}
	if len(at) == 0 {
		return
	}
	rd, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: at}))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	for more := true; more && len(left) > 0; {
		fctx, fcancel := context.WithTimeout(ctx, 10*time.Second)
		fs := rd.PollFetches(fctx)
		timedOut := fctx.Err() != nil
		fcancel()
		if timedOut {
			t.Fatalf("reading %s back: partitions %v still short of their end after 10 s", topic, slices.Sorted(maps.Keys(left)))
		}
		if errs := fs.Errors(); len(errs) > 0 {
			t.Fatalf("reading %s back: %v", topic, errs)
		}
		fs.EachRecord(func(rec *kgo.Record) {
			if !more || !left[rec.Partition] || rec.Offset >= to[rec.Partition] {
				return
			}
			more = each(rec)
			if rec.Offset+1 >= to[rec.Partition] {
				delete(left, rec.Partition)
			}
		})
	}
}

// requestKeys counts the requests a client wrote, by key.
type requestKeys struct {
	mu sync.Mutex
	n  map[int16]int64
}

func (k *requestKeys) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.n[key]++
}

// feed produces to topic's partitions in turn through cl, a record every every (5 ms is 200
// a second), until the returned stop. stop waits for every record to be acked.
func feed(t *testing.T, ctx context.Context, cl *kgo.Client, topic string, partitions int32, every time.Duration) (stop func()) {
	t.Helper()
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(every)
		defer tick.Stop()
		for i := int32(0); ; i++ {
			select {
			case <-quit:
				return
			case <-tick.C:
			}
			cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: i % partitions, Value: []byte("feed-" + strconv.Itoa(int(i)))}, nil)
		}
	}()
	return func() {
		close(quit)
		<-done
		if err := cl.Flush(ctx); err != nil {
			t.Errorf("flushing the feed: %v", err)
		}
	}
}

// K2. The tail is read-only. A 15 s call at 1x writes no record to the source, joins no group
// and sends only read-only requests. The source is a test-owned topic fed 200 records a second
// by a producer with no producer ID (idempotence off), so a record in it with the rig's
// producer ID can only be a write by the replay.
//
// Planner ruling, the allowlist: stronger than the spec's two keys (OffsetCommit and
// JoinGroup). A read-only key that franz-go adds later goes in only with that run's log beside
// it, never a write key.
func TestLiveTailIsReadOnly(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	fcl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.DisableIdempotentWrite())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fcl.Close)
	src := "understudy-it-tail-src-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	liveTopic(t, ctx, fcl, src, 6, 1)
	stopFeed := feed(t, ctx, fcl, src, 6, 5*time.Millisecond)
	r := liveTailRig(t, ctx, boot, src, 6)
	keys := &requestKeys{n: map[int16]int64{}}
	r.tail.hooks = []kgo.Hook{keys}
	if _, err := r.tail.StepWith(ctx, 1, 15*time.Second, Conditions{}); err != nil {
		t.Fatal(err)
	}
	pid, _, err := r.prod.cl.ProducerID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
	stopFeed()
	if pid < 0 {
		t.Fatalf("the rig's producer ID is %d; want one ≥ 0 (idempotent, the default): with -1 the feed's own records would match", pid)
	}
	ends := endOffsets(t, ctx, r.adm, src)
	var read, ours int64
	var firstOurs string
	readRange(t, ctx, boot, src, s.startEnds[src], ends, func(rec *kgo.Record) bool {
		read++
		if rec.ProducerID == pid {
			ours++
			firstOurs = fmt.Sprintf("%s[%d]@%d", rec.Topic, rec.Partition, rec.Offset)
			return false // a write to the source: no need to read on
		}
		return true
	})
	groups, err := r.adm.ListGroups(ctx)
	if err != nil {
		t.Fatal(err)
	}
	keys.mu.Lock()
	seen := maps.Clone(keys.n)
	keys.mu.Unlock()
	t.Logf("the tail's requests by key: %v; the replay's producer ID %d; read %d of %s's records from the tail's start offsets %v to %v; %d with that ID",
		seen, pid, read, src, s.startEnds[src], ends, ours)

	readOnly := map[int16]string{1: "Fetch", 2: "ListOffsets", 3: "Metadata", 17: "SASLHandshake", 18: "ApiVersions",
		23: "OffsetForLeaderEpoch", 36: "SASLAuthenticate"}
	for _, k := range slices.Sorted(maps.Keys(seen)) {
		if _, ok := readOnly[k]; !ok {
			t.Errorf("the tail sent %d requests with key %d; want only the read-only keys %v", seen[k], k, readOnly)
		}
	}
	for k, name := range map[int16]string{0: "Produce", 8: "OffsetCommit", 11: "JoinGroup"} {
		if seen[k] != 0 {
			t.Errorf("the tail sent %d %s requests (key %d); want 0", seen[k], name, k)
		}
	}
	if seen[1] == 0 {
		t.Error("the hook counted no Fetch request: it saw nothing of the tail")
	}
	if read < 1000 {
		t.Errorf("read %d of the source's records over the call; want at least 1000", read)
	}
	if ours != 0 {
		t.Errorf("the source holds a record with the replay's producer ID %d (first at %s); want none: the tail never writes to the source", pid, firstOurs)
	}
	for _, g := range slices.Sorted(maps.Keys(groups)) {
		if strings.HasPrefix(g, "understudy-") {
			t.Errorf("the source cluster lists group %s; want no understudy- group", g)
		}
	}
}

// F3, F4 (falsify M5). The tail reads uncommitted (D1), as mirror mode does, so the records of
// a transaction the source aborts are replayed too; and both its clients carry the client ID
// the README tells operators to put a quota on. The source is a test-owned topic: while a 12 s
// call at 1x tails it, a transactional producer commits 200 records and then aborts 200 more.
// Read committed, the tail would skip the aborted 200.
func TestLiveTailReplaysAbortedRecords(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	txn, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.TransactionalID("understudy-it-txn-"+suffix),
		kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(txn.Close)
	src := "understudy-it-tail-txn-" + suffix
	liveTopic(t, ctx, txn, src, 1, 1)
	r := liveTailRig(t, ctx, boot, src, 1)
	clients := &clientOpts{}
	r.tail.hooks = []kgo.Hook{clients}

	called := make(chan error, 1)
	go func() {
		_, err := r.tail.StepWith(ctx, 1, 12*time.Second, Conditions{})
		called <- err
	}()
	// The tail lists its start offsets before it makes its reader, so once the reader exists
	// every transaction below is past the start.
	for deadline := time.Now().Add(10 * time.Second); !slices.ContainsFunc(clients.clients(), func(c tailClient) bool { return c.reads }); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the tail made no reader within 10 s")
		}
	}
	transaction := func(kind string, end kgo.TransactionEndTry) {
		if err := txn.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		recs := make([]*kgo.Record, 200)
		for i := range recs {
			recs[i] = &kgo.Record{Topic: src, Partition: 0, Value: []byte(kind + "-" + strconv.Itoa(i))}
		}
		if err := txn.ProduceSync(ctx, recs...).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := txn.EndTransaction(ctx, end); err != nil {
			t.Fatal(err)
		}
	}
	transaction("committed", kgo.TryCommit)
	transaction("aborted", kgo.TryAbort)
	if err := <-called; err != nil {
		t.Fatal(err)
	}
	s, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)

	got := map[string]bool{}
	readRange(t, ctx, boot, r.dst, map[int32]int64{0: 0}, endOffsets(t, ctx, r.adm, r.dst), func(rec *kgo.Record) bool {
		got[string(rec.Value)] = true
		return true
	})
	t.Logf("%s from its start offsets %v: %d distinct values replayed into %s", src, s.startEnds[src], len(got), r.dst)
	for _, kind := range []string{"committed", "aborted"} {
		var missing []int
		for i := range 200 {
			if !got[kind+"-"+strconv.Itoa(i)] {
				missing = append(missing, i)
			}
		}
		if len(missing) > 0 {
			t.Errorf("the replay lacks %d of the source's 200 %s records (first %s-%d): the tail reads uncommitted (D1), so it replays every record the source received, committed or not",
				len(missing), kind, kind, missing[0])
		}
	}
	// The admin client (end offsets) is made first, then the call's reader.
	if got, want := clients.clients(), []tailClient{{id: "understudy-replay-reader"}, {id: "understudy-replay-reader", reads: true}}; !slices.Equal(got, want) {
		t.Errorf("the tail's clients: %+v, want %+v: the README's quota is on client ID understudy-replay-reader", got, want)
	}
}

// K4. A tail that fell behind catches up under the cap (S2, RS-T3a, RS-T3b). The budget is
// 96 KiB, so a pause at 5 s for 20 s fills each busy partition's share within a second and
// pauses it there, and the tail falls behind until the flush at 25 s. It then catches up at
// most 20% faster than the source receives.
//
// Each partition's allowance A is computed here from the recorded ticks. Over every trailing
// 10 s that ends while the partition has backlog, it fetched at most the window's largest A
// plus its largest fetch: the last second with a fetch was capped at its A, and the fetch that
// crossed it added at most that. K4 doesn't check a caught-up partition: none catches up within
// the call, and RS-T3a is pinned by the unit tests TestTailPartCaughtUpNeverMeetsTheCap and
// TestTailPartWithBacklogMeetsTheCap.
//
// Planner ruling: catch-up comes from a pause that overflows the tail's budget, not from
// removing K3's target quota: a quota on understudy-replay set here would throttle the run
// package's live tests.
func TestLiveTailCatchUpIsCapped(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	r.tail.Budget = 96 << 10
	if r.tail.QuotaPercent != 20 {
		t.Fatalf("setup: quotaPercent %g; want the default 20", r.tail.QuotaPercent)
	}
	const step = 60 * time.Second
	ran, err := r.tail.StepWith(ctx, 1, step, Conditions{Events: []Event{{At: 5 * time.Second, Pause: 20 * time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	s, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
	if len(s.ticks) < 40 {
		t.Fatalf("the 60 s call recorded %d ticks; want at least 40", len(s.ticks))
	}
	src := r.src

	flush := ran.Started.Add(25 * time.Second)
	var pre tailTick // the last tick before the flush: after it, a tick races the flush's fetches
	for _, tk := range s.ticks {
		if time.Unix(tk.at, 0).Before(flush) {
			pre = tk
		}
	}
	last := s.ticks[len(s.ticks)-1]
	w := r.tail.Window(ran.Started.Add(26*time.Second).Unix(), ran.Started.Add(step).Unix())
	t.Logf("the lag at %d (the last tick before the flush) %d, at %d (the call's last tick) %d; cap-paused seconds after 26 s %d; budget-paused %d",
		pre.at, pre.lag, last.at, last.lag, w.CapPausedSeconds, w.BudgetPausedSeconds)
	if pre.lag < 5000 {
		t.Errorf("the lag before the flush is %d; want at least 5000: the pause didn't put the tail behind", pre.lag)
	}
	if w.CapPausedSeconds < 10 {
		t.Errorf("%d seconds paused by the cap after 26 s; want at least 10", w.CapPausedSeconds)
	}
	if last.lag >= pre.lag {
		t.Errorf("the lag at the call's end is %d; want below the %d before the flush: the tail didn't catch up at all", last.lag, pre.lag)
	}

	// endsAt is the source's end offsets at the tick at sec, or the nearest earlier one, or
	// the call's start offsets.
	endsAt := func(sec int64) map[int32]int64 {
		e := s.startEnds[src]
		for _, tk := range s.ticks {
			if tk.at <= sec {
				e = tk.ends[src]
			}
		}
		return e
	}
	// allow is S2's allowance at each tick, by partition.
	allow := map[int64]map[int32]int64{}
	for _, tk := range s.ticks {
		el := time.Unix(tk.at, 0).Sub(s.start).Seconds()
		back := endsAt(tk.at - 10)
		allow[tk.at] = map[int32]int64{}
		for p, e := range tk.ends[src] {
			surplus := math.Floor(0.2 * float64(e-s.startEnds[src][p]) / el * math.Min(el, 10))
			allow[tk.at][p] = max(1, e-back[p]+int64(surplus))
		}
	}
	// The source's offsets have no gaps, so where the tail stood at the end of second u is
	// its start offset plus what it fetched through u.
	for p, f := range fs {
		var n int64
		for _, k := range f.fetched {
			n += k
		}
		if s.startEnds[src][p]+n != f.next {
			t.Fatalf("partition %d: start offset %d + %d fetched is %d, but the tail's next offset is %d: the source's offsets have gaps",
				p, s.startEnds[src][p], n, s.startEnds[src][p]+n, f.next)
		}
	}
	nextAt := func(p int32, u int64) int64 {
		n := s.startEnds[src][p]
		for sec, k := range fs[p].fetched {
			if sec <= u {
				n += k
			}
		}
		return n
	}
	backlog := func(p int32, u int64) bool { return nextAt(p, u) < endsAt(u)[p] }

	type nearest struct {
		u, got, bound int64
		windows       int
	}
	near := map[int32]nearest{}
	first := s.ticks[0].at
	for u := first + 10; u <= last.at; u++ {
		var sumGot, sumBound int64
		for _, p := range slices.Sorted(maps.Keys(fs)) {
			if !backlog(p, u) {
				continue
			}
			f := fs[p]
			var got, maxA int64
			for sec := u - 9; sec <= u; sec++ {
				got += f.fetched[sec]
				if a, ok := allow[sec][p]; ok {
					maxA = max(maxA, a)
				}
			}
			if maxA == 0 { // no tick in the window: the nearest earlier one's
				for _, tk := range s.ticks {
					if tk.at < u-9 {
						maxA = allow[tk.at][p]
					}
				}
			}
			bound := maxA + f.maxTake
			if got > bound {
				t.Errorf("partition %d, the 10 s through second %d (with backlog): fetched %d; want at most %d (the largest allowance %d + the largest fetch %d)",
					p, u, got, bound, maxA, f.maxTake)
			}
			n := near[p]
			n.windows++
			if n.bound == 0 || float64(got)/float64(bound) > float64(n.got)/float64(n.bound) {
				n.u, n.got, n.bound = u, got, bound
			}
			near[p] = n
			sumGot, sumBound = sumGot+got, sumBound+bound
		}
		if sumGot > sumBound {
			t.Errorf("the 10 s through second %d, summed over the partitions with backlog: fetched %d; want at most %d", u, sumGot, sumBound)
		}
	}
	windows := 0
	for _, p := range slices.Sorted(maps.Keys(fs)) {
		n := near[p]
		windows += n.windows
		t.Logf("partition %d: largest fetch %d; %d windows with backlog, the nearest the bound at second %d: fetched %d of %d",
			p, fs[p].maxTake, n.windows, n.u, n.got, n.bound)
	}
	if windows == 0 {
		t.Error("no trailing 10 s ended with backlog: the cap's bound was never tested")
	}
}

// K6, a pause. At 1x a pause at 4 s for 4 s sends nothing in its span and holds what arrived
// there (4 s of arrivals) for a flush at 8 s. Being held isn't send delay, and a pause moves
// records but drops none: what the call's whole seconds scheduled is what arrived in them.
func TestLiveTailPauseHoldsThenFlushes(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	const step = 12 * time.Second
	ran, err := r.tail.StepWith(ctx, 1, step, Conditions{Events: []Event{{At: 4 * time.Second, Pause: 4 * time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	_, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
	if len(ran.Events) != 1 {
		t.Fatalf("realized events %+v; want the one pause", ran.Events)
	}
	mean, from, to := meanArrivals(t, r.tail, ran.Started, step)
	secs := bySecond(r.stats)
	held := ran.Events[0].Records
	inside := wholeSeconds(ran.Started.Add(4*time.Second), ran.Started.Add(8*time.Second))
	var in []string
	for _, u := range inside {
		in = append(in, strconv.FormatInt(secs[u].Sent, 10))
	}
	flush := ran.Started.Add(8 * time.Second).Unix()
	flushed := secs[flush].Sent + secs[flush+1].Sent
	all := r.stats.Window(0, 1<<62)
	scheduled, arrived := r.stats.Window(from, to).Scheduled, r.tail.Window(from, to).Arrived
	t.Logf("mean arrivals %.1f/s; the pause held %d (%.2fx); inside it, whole seconds sent %s; the flush second and the next sent %d+%d; over [%d, %d) scheduled %d, arrived %d; send delay max %.2f ms",
		mean, held, float64(held)/mean, strings.Join(in, " "), secs[flush].Sent, secs[flush+1].Sent, from, to, scheduled, arrived, all.Delay.Max)

	if len(inside) < 3 {
		t.Errorf("%d whole seconds inside the 4 s pause; want at least 3", len(inside))
	}
	for _, u := range inside {
		if n := secs[u].Sent; n != 0 {
			t.Errorf("second %d, inside the pause, sent %d; want 0", u, n)
		}
	}
	if float64(held) < 3*mean || float64(held) > 5*mean {
		t.Errorf("the pause held %d records; want 3x to 5x the mean %.1f a second (%.0f to %.0f): its 4 s of arrivals", held, mean, 3*mean, 5*mean)
	}
	if flushed < held {
		t.Errorf("the second holding the flush and the next sent %d; want at least the %d held", flushed, held)
	}
	if all.Delay.Max >= 1000 {
		t.Errorf("send delay max %.2f ms; want under 1000: the hold isn't send delay", all.Delay.Max)
	}
	if math.Abs(float64(scheduled-arrived)) > 0.02*float64(arrived) {
		t.Errorf("over the whole seconds [%d, %d) scheduled %d; want within 2%% of the %d that arrived: a pause drops nothing", from, to, scheduled, arrived)
	}
}

// K6, a burst. At 1x a burst at 3 s compressing 6 s into 2 s holds what arrives in [3 s, 9 s)
// and releases it over [7 s, 9 s): nothing is sent in [3 s, 7 s), the release runs at 3x the
// arrival rate, and after 9 s the tail sends at the arrival rate again.
func TestLiveTailBurstReleasesAtItsEnd(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	const step = 12 * time.Second
	ran, err := r.tail.StepWith(ctx, 1, step, Conditions{Events: []Event{{At: 3 * time.Second, Compress: 6 * time.Second, Into: 2 * time.Second}}})
	if err != nil {
		t.Fatal(err)
	}
	_, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
	if len(ran.Events) != 1 {
		t.Fatalf("realized events %+v; want the one burst", ran.Events)
	}
	mean, _, _ := meanArrivals(t, r.tail, ran.Started, step)
	secs := bySecond(r.stats)
	sent := func(us []int64) string {
		var out []string
		for _, u := range us {
			out = append(out, strconv.FormatInt(secs[u].Sent, 10))
		}
		return strings.Join(out, " ")
	}
	held := wholeSeconds(ran.Started.Add(3*time.Second), ran.Started.Add(7*time.Second))
	release := wholeSeconds(ran.Started.Add(7*time.Second), ran.Started.Add(9*time.Second))
	after := wholeSeconds(ran.Started.Add(9*time.Second), ran.Started.Add(step))
	got := ran.Events[0]
	t.Logf("mean arrivals %.1f/s; the burst %+v; whole seconds sent while it held %s, during its release %s, after it %s",
		mean, got, sent(held), sent(release), sent(after))

	want := Realized{Kind: "burst", Start: ran.Started.Add(3 * time.Second).UTC(), End: ran.Started.Add(9 * time.Second).UTC()}
	if got.Kind != want.Kind || !got.Start.Equal(want.Start) || !got.End.Equal(want.End) || got.Records <= 0 {
		t.Errorf("the realized burst %+v; want %s from %v to %v with records > 0", got, want.Kind, want.Start, want.End)
	}
	if len(held) < 3 || len(release) < 1 || len(after) < 2 {
		t.Errorf("%d, %d and %d whole seconds while the burst held, released and after it; want at least 3, 1 and 2", len(held), len(release), len(after))
	}
	for _, u := range held {
		if n := secs[u].Sent; n != 0 {
			t.Errorf("second %d, while the burst held, sent %d; want 0", u, n)
		}
	}
	for _, u := range release {
		if n := float64(secs[u].Sent); n < 2*mean || n > 4*mean {
			t.Errorf("second %d, during the burst's release, sent %.0f; want 2x to 4x the mean %.1f (%.0f to %.0f)", u, n, mean, 2*mean, 4*mean)
		}
	}
	for _, u := range after {
		if n := float64(secs[u].Sent); n < 0.5*mean || n > 1.5*mean {
			t.Errorf("second %d, after the burst, sent %.0f; want 0.5x to 1.5x the mean %.1f (%.0f to %.0f)", u, n, mean, 0.5*mean, 1.5*mean)
		}
	}
}

// K6, jitter. At 1x, 200 ms of jitter keeps each partition's order: dst holds, in order, the
// source's records from the tail's start offsets. A sender sends in queue order, so a lost
// partition clock shows as send delay, not reordering (5.1's L4 ruling): the delay's p99 stays
// under 100 ms.
func TestLiveTailJitterKeepsPartitionOrder(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	before := endOffsets(t, ctx, r.adm, r.dst)
	if _, err := r.tail.StepWith(ctx, 1, 12*time.Second, Conditions{Jitter: Jitter{Seed: 1, Max: 200 * time.Millisecond}}); err != nil {
		t.Fatal(err)
	}
	s, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
	delay := r.stats.Window(0, 1<<62).Delay
	after := endOffsets(t, ctx, r.adm, r.dst)
	got := map[int32][]*kgo.Record{}
	readRange(t, ctx, boot, r.dst, before, after, func(rec *kgo.Record) bool {
		got[rec.Partition] = append(got[rec.Partition], rec)
		return true
	})
	to, n := map[int32]int64{}, 0
	for p, rs := range got {
		to[p] = s.startEnds[r.src][p] + int64(len(rs))
		n += len(rs)
	}
	want := map[int32][]*kgo.Record{}
	readRange(t, ctx, boot, r.src, s.startEnds[r.src], to, func(rec *kgo.Record) bool {
		want[rec.Partition] = append(want[rec.Partition], rec)
		return true
	})
	t.Logf("read back %d records over %d partitions; send delay p99 %.2f ms, max %.2f ms", n, len(got), delay.P99, delay.Max)
	for _, p := range slices.Sorted(maps.Keys(got)) {
		for i, rec := range got[p] {
			if i >= len(want[p]) || !slices.Equal(rec.Value, want[p][i].Value) {
				t.Errorf("partition %d: dst's record %d isn't the source's %d from the tail's start offset %d: the order is lost",
					p, i, i, s.startEnds[r.src][p])
				break
			}
		}
	}
	if n < 1000 {
		t.Errorf("read back %d records; want at least 1000", n)
	}
	if delay.P99 >= 100 {
		t.Errorf("send delay p99 %.2f ms; want under 100: each partition's clock holds a record until the one ahead of it is due", delay.P99)
	}
}

// RS-T4a. StepUntil ends within about a second of until, long before its step does.
func TestLiveTailStepUntilEndsWhenUntilEnds(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	// The call's own ctx is the producer's; if StepUntil never ends, cancelling it frees the test.
	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	until, ucancel := context.WithCancel(ctx)
	defer ucancel()
	done := make(chan error, 1)
	go func() { done <- r.tail.StepUntil(sctx, until, 1, 60*time.Second) }()
	time.Sleep(3 * time.Second)
	cancelledAt := time.Now()
	ucancel()
	select {
	case err := <-done:
		took := time.Since(cancelledAt)
		t.Logf("StepUntil returned %v after until ended: %v", took, err)
		if err != nil {
			t.Errorf("StepUntil: %v", err)
		}
		if took > time.Second {
			t.Errorf("StepUntil returned %v after until ended; want within 1 s", took)
		}
	case <-time.After(10 * time.Second):
		scancel()
		<-done
		t.Fatal("StepUntil still running 10 s after until ended; want it back within 1 s")
	}
	_, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
}

// P-F7. A call cut short while a pause holds records counts them past the step's end: the
// record each sender waits on, and, through rest, every record queued behind it. At 1x a
// pause from 2 s for 20 s holds what arrives after 2 s for a flush at 22 s; until ends the
// 30 s call at 5 s.
func TestLiveTailCutShortCountsWhatItHeld(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	until, ucancel := context.WithCancel(ctx)
	defer ucancel()
	cut := make(chan time.Time, 1)
	go func() {
		time.Sleep(5 * time.Second)
		cut <- time.Now()
		ucancel()
	}()
	ran, err := r.tail.stepUntil(ctx, until, 1, 30*time.Second, Conditions{Events: []Event{{At: 2 * time.Second, Pause: 20 * time.Second}}})
	returned := time.Now()
	if err != nil {
		t.Fatal(err)
	}
	cutAt := <-cut
	_, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
	var heldFetched int64 // fetched in the whole seconds inside the pause: none of it is due before 22 s
	for _, u := range wholeSeconds(ran.Started.Add(2*time.Second), cutAt) {
		for _, f := range fs {
			heldFetched += f.fetched[u]
		}
	}
	past := r.prod.PastStepEnd()
	t.Logf("returned %v after until ended; fetched %d in the pause's whole seconds before the cut; past the step's end %d",
		returned.Sub(cutAt), heldFetched, past)
	if took := returned.Sub(cutAt); took > time.Second {
		t.Errorf("the call returned %v after until ended; want within 1 s", took)
	}
	if heldFetched == 0 {
		t.Error("nothing was fetched while the pause held: the test saw no traffic")
	}
	if past < heldFetched {
		t.Errorf("%d records counted past the step's end; want at least the %d fetched while the pause held", past, heldFetched)
	}
}

// RS-T4a. A sampler that fails 10 reads in a row ends the call with its error, within about a
// second of the 10th failure, not at the step's end. The sampler's admin client is closed 2 s
// into a 60 s call, so each read from the next tick on fails; the reader's own client goes on
// fetching.
func TestLiveTailSamplerFailureEndsTheCall(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	acl, err := kgo.NewClient(kgo.SeedBrokers(boot))
	if err != nil {
		t.Fatal(err)
	}
	r.tail.adm = kadm.NewClient(acl) // the call reads its start offsets and its samples through it
	closed := make(chan time.Time, 1)
	go func() {
		time.Sleep(2 * time.Second)
		closed <- time.Now()
		acl.Close()
	}()
	_, err = r.tail.StepWith(ctx, 1, 60*time.Second, Conditions{})
	returned := time.Now()
	took := returned.Sub(<-closed)
	t.Logf("the call returned %v after the sampler's client closed: %v", took, err)
	if err == nil || !strings.Contains(err.Error(), "replay tail: reading the source's end offsets failed 10 times in a row") {
		t.Errorf("the call returned %v; want the sampler's 10-failures error", err)
	}
	if took > 15*time.Second {
		t.Errorf("the call returned %v after the sampler's client closed; want within 15 s (10 failed reads a second apart), not at the step's end", took)
	}
	_, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
}

// readerCatcher hands over the tail's reader client, the one made with ConsumePartitions.
type readerCatcher chan *kgo.Client

func (c readerCatcher) OnNewClient(cl *kgo.Client) {
	if ps, _ := cl.OptValue(kgo.ConsumePartitions).(map[string]map[int32]kgo.Offset); len(ps) > 0 {
		select {
		case c <- cl:
		default:
		}
	}
}

// RS-T4a. A fetch error ends the call at once with that error. The reader's client is closed
// 2 s into a 60 s call: its next poll fails with ErrClientClosed.
func TestLiveTailFetchErrorEndsTheCall(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	readers := make(readerCatcher, 1)
	r.tail.hooks = []kgo.Hook{readers}
	closed := make(chan time.Time, 1)
	go func() {
		select {
		case cl := <-readers:
			time.Sleep(2 * time.Second)
			closed <- time.Now()
			cl.Close()
		case <-time.After(10 * time.Second):
			close(closed) // no reader made: the receive below gets the zero time
		}
	}()
	_, err := r.tail.StepWith(ctx, 1, 60*time.Second, Conditions{})
	returned := time.Now()
	at := <-closed
	if at.IsZero() {
		t.Fatal("the tail made no client with ConsumePartitions within 10 s")
	}
	took := returned.Sub(at)
	t.Logf("the call returned %v after its reader closed: %v", took, err)
	if !errors.Is(err, kgo.ErrClientClosed) {
		t.Errorf("the call returned %v; want the fetch's error, ErrClientClosed", err)
	}
	if took > time.Second {
		t.Errorf("the call returned %v after its reader closed; want within 1 s", took)
	}
	_, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
}

// heldOffsets holds a client's ListOffsets answers in kgo's read loop, as a slow or hung
// source broker would: the nth answer (from 1), read at now, waits hold(n, now), or until
// release closes. kgo fails a request whose ctx ends while its answer waits (abandonOnCancel),
// so the hold is the read's latency as the tail's sampler sees it.
type heldOffsets struct {
	hold    func(n int64, now time.Time) time.Duration
	n       atomic.Int64
	release chan struct{}
}

func (h *heldOffsets) OnBrokerRead(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	if key != kmsg.ListOffsets.Int16() {
		return
	}
	if d := h.hold(h.n.Add(1), time.Now()); d > 0 {
		select {
		case <-time.After(d):
		case <-h.release:
		}
	}
}

// heldAdmin gives the tail an admin client whose ListOffsets answers h holds. Close h.release
// before the rig's finish closes the client.
func heldAdmin(t *testing.T, r *tailRig, boot string, h *heldOffsets) {
	t.Helper()
	h.release = make(chan struct{})
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.WithHooks(h))
	if err != nil {
		t.Fatal(err)
	}
	r.tail.adm = kadm.NewClient(cl) // the call reads its start offsets and its samples through it
}

// RS-F1 (3), final review FFR (a). The call's last tick isn't cut short at the step's end: its
// read may outlive the end, by a tick at most. The start offsets are answered just after a
// whole second, so the 5 s call ends a few ms into its last second; every later answer waits
// until half a second into its tick, so the last tick's comes after the end. That tick is
// still taken, and the call returns within a tick of its end.
func TestLiveTailLastTickOutlivesTheStep(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	h := &heldOffsets{hold: func(n int64, now time.Time) time.Duration {
		sec := now.Truncate(time.Second)
		if n == 1 { // the start offsets: answered 20 ms into the next second
			return sec.Add(time.Second + 20*time.Millisecond).Sub(now)
		}
		if half := sec.Add(time.Second / 2); now.Before(half) {
			return half.Sub(now)
		}
		return 0
	}}
	heldAdmin(t, r, boot, h)
	const step = 5 * time.Second
	ran, err := r.tail.StepWith(ctx, 1, step, Conditions{})
	returned := time.Now()
	close(h.release)
	if err != nil {
		t.Fatalf("StepWith: %v", err)
	}
	end := ran.Started.Add(step)
	last := end.Truncate(time.Second)
	if into := end.Sub(last); into >= time.Second/2 {
		t.Fatalf("setup: the call ended %v into its last second; its last tick's answer, at 500 ms, wouldn't come after the end", into)
	}
	s, fs := lastCall(t, r.tail)
	var at []int64
	for _, tk := range s.ticks {
		at = append(at, tk.at)
	}
	t.Logf("ended %v into second %d; returned %v after the end; ticks at %v", end.Sub(last), last.Unix(), returned.Sub(end), at)
	if !slices.Contains(at, last.Unix()) {
		t.Errorf("no tick at %d, the call's last, whose read answered 500 ms in, after the end: ticks at %v; want it taken, not cut short at the end", last.Unix(), at)
	}
	if w := r.tail.Window(ran.Started.Unix()+1, last.Unix()); w.MissingFrom != 0 || w.MissingTo != 0 {
		t.Errorf("Window to the last tick %d: %+v; want it measured", last.Unix(), w)
	}
	if took := returned.Sub(end); took > time.Second+200*time.Millisecond {
		t.Errorf("the call returned %v after its end; want within a tick (1 s) and slack", took)
	}
	accounted(t, r, fs)
	r.finish(t)
}

// RS-F1 (1), final review I1. A hung source broker ends the call within about 10 s, with the
// sampler's 10-misses error, and not 5-7 minutes later: each read has until the next tick,
// where kgo's own retries would hold it about 30 s. From 2 s into a 60 s call every
// ListOffsets answer waits 3 s in the admin client's read loop, so each read times out.
func TestLiveTailHungSourceEndsTheCall(t *testing.T) {
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := liveTailRig(t, ctx, boot, datagen, 6)
	var hung atomic.Bool
	h := &heldOffsets{hold: func(int64, time.Time) time.Duration {
		if hung.Load() {
			return 3 * time.Second
		}
		return 0
	}}
	heldAdmin(t, r, boot, h)
	hungAt := make(chan time.Time, 1)
	go func() {
		time.Sleep(2 * time.Second)
		hungAt <- time.Now()
		hung.Store(true)
	}()
	cctx, ccancel := context.WithCancel(ctx)
	defer ccancel()
	done := make(chan error, 1)
	go func() {
		_, err := r.tail.StepWith(cctx, 1, 60*time.Second, Conditions{})
		done <- err
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(30 * time.Second):
		close(h.release)
		ccancel()
		<-done
		t.Fatal("the source hung 2 s into a 60 s call: the call still runs 28 s later; want it ended within about 10 s")
	}
	returned := time.Now()
	close(h.release)
	took := returned.Sub(<-hungAt)
	t.Logf("the call returned %v after the source hung: %v", took, err)
	if err == nil || !strings.Contains(err.Error(), "replay tail: reading the source's end offsets failed 10 times in a row") ||
		!errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the call returned %v; want the sampler's 10-misses error, wrapping context.DeadlineExceeded", err)
	}
	if took > 13*time.Second {
		t.Errorf("the call returned %v after the source hung; want within about 10 s: 10 reads, each cut at its next tick", took)
	}
	_, fs := lastCall(t, r.tail)
	accounted(t, r, fs)
	r.finish(t)
}
