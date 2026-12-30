//go:build integration

package wizard

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

const labID = "MkU3OEVBNTcwNTJENDM2Qk"

// liveCluster is the lab through dial, and a topic of this test's own with a client that writes to it.
func liveCluster(t *testing.T, ctx context.Context, what string, partitions int32) (c *cluster, name string, cl *kgo.Client) {
	t.Helper()
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip; see make it-aio)")
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchMaxBytes(16<<10), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the topic cleanup below
	adm := kadm.NewClient(cl)
	name = "understudy-it-init-" + what + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if res, err := adm.CreateTopics(ctx, partitions, 1, nil, name); err != nil || res.Error() != nil {
		t.Fatalf("create topic: %v %v", err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, name); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting %s: %v %v", name, err, res.Error())
		}
	})
	c, err = dial(ctx, connection{bootstrap: boot, protocol: "PLAINTEXT"}.cluster(), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, name, cl
}

// What each of cluster's functions gives on a real broker. Partition 1 ends on a transaction marker,
// which is an offset that no reader sees unless it asks to.
func TestLiveInitReadsACluster(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c, name, cl := liveCluster(t, ctx, "reads", 2)
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	later := func(seconds int) time.Time { return at.Add(time.Duration(seconds) * time.Second) }
	for i := range 3 {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: name, Partition: 0, Timestamp: later(i)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	txn, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")), kgo.TransactionalID(name),
		kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Close()
	if err := txn.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := txn.ProduceSync(ctx, &kgo.Record{Topic: name, Partition: 1, Timestamp: at}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := txn.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}

	if c.id != labID || len(c.brokers) != 1 || c.topics[name] != (topic{partitions: 2, rf: 1}) || !c.topics["__consumer_offsets"].internal {
		t.Errorf("cluster %q, brokers %+v, the topic %+v; want %s, one broker, 2 partitions and RF 1", c.id, c.brokers, c.topics[name], labID)
	}
	if configs, err := c.configs(ctx, name); err != nil || configs["retention.ms"] == "" || configs["cleanup.policy"] != "delete" {
		t.Errorf("configs: retention.ms %q, cleanup.policy %q, %v", configs["retention.ms"], configs["cleanup.policy"], err)
	}
	// This broker has no authorizer, so it lists every operation.
	if ops, err := c.rights(ctx, name); err != nil || !slices.Contains(ops, kadm.OpRead) || !slices.Contains(ops, kadm.OpWrite) {
		t.Errorf("rights: %v, %v; want READ and WRITE among them", ops, err)
	}
	if may, err := c.groups(ctx); !may || err != nil {
		t.Errorf("groups: %t, %v; want true", may, err)
	}
	if got, err := c.offsetsAt(ctx, later(1).UnixMilli(), name); err != nil || got[name][0].Offset != 1 || got[name][0].Timestamp != later(1).UnixMilli() {
		t.Errorf("the first offset from T+1s on is %+v, %v; want 1", got[name][0], err)
	}
	if got, err := c.newest(ctx, name); err != nil || got[name][0].Timestamp != later(2).UnixMilli() {
		t.Errorf("the newest record is %+v, %v; want it stamped T+2s", got[name][0], err)
	}
	starts, err := c.starts(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	ends, err := c.ends(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	whole := map[int32]replay.Range{}
	for p := range int32(2) {
		whole[p] = replay.Range{Start: starts[name][p].Offset, End: ends[name][p].Offset}
	}
	if want := map[int32]replay.Range{0: {Start: 0, End: 3}, 1: {Start: 0, End: 2}}; !maps.Equal(whole, want) {
		t.Fatalf("the log is %v, want %v: a record and its marker in partition 1", whole, want)
	}

	// Three batches, and two: a record's and its marker's.
	sizes := c.sizes(ctx, name)
	if len(sizes) != 2 || sizes[part{name, 1}] <= 0 || sizes[part{name, 0}] <= sizes[part{name, 1}] {
		t.Errorf("the logs' sizes are %v, want partition 0's above partition 1's, and both above 0", sizes)
	}

	began := time.Now()
	first, err := c.firstRecords(ctx, replay.Ranges{name: whole})
	took := time.Since(began)
	if err != nil || len(first) != 1 || !sameTimes(first[part{name, 0}], []time.Time{at, later(1), later(2)}) {
		t.Errorf("first records %v, %v; want partition 0's three, and nothing for partition 1's one", first, err)
	}
	if took > 10*time.Second {
		t.Errorf("reading them took %s, want under 10 s", took)
	}
	// Partition 0 alone, so that nothing is read twice: its three batches are its whole log, to the byte.
	_, err = c.firstRecords(ctx, replay.Ranges{name: {0: whole[0]}})
	if got, want := c.heads[readAt{part{name, 0}, whole[0]}], (stored{sizes[part{name, 0}], 3}); err != nil || got != want {
		t.Errorf("partition 0 as stored: %+v, %v; want %+v", got, err, want)
	}

	rs, _, err := c.window(ctx, []string{name}, at, later(2))
	if err != nil || rs[name][0] != (replay.Range{Start: 0, End: 2}) {
		t.Errorf("the window T to T+2s is %+v, %v; want offsets 0 to 2 of partition 0", rs[name][0], err)
	}

	if ops, err := c.rights(ctx, name+"-none"); err == nil {
		t.Errorf("rights to a topic that doesn't exist: %v, want an error", ops)
	}
	// Without the error, the file would say that retention sets no limit, when nobody knows.
	if configs, err := c.configs(ctx, name+"-none"); err == nil {
		t.Errorf("configs of a topic that doesn't exist: %d values, want an error", len(configs))
	}
	again, err := dial(ctx, connection{bootstrap: os.Getenv("UNDERSTUDY_IT_BOOTSTRAP"), protocol: "PLAINTEXT"}.cluster(), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	defer again.close()
	if _, there := again.topics[name+"-none"]; there {
		t.Error("asking for the rights to a topic that didn't exist made it")
		if res, err := kadm.NewClient(cl).DeleteTopics(ctx, name+"-none"); err != nil || res.Error() != nil {
			t.Errorf("deleting it: %v %v", err, res.Error())
		}
	}
}

func sameTimes(got, want []time.Time) bool { return slices.EqualFunc(got, want, time.Time.Equal) }

// The first 100 records of each range, or as many as it has, in log order: on 50 partitions, each
// with 150 records a second apart. Partition 0's are a kilobyte each, so they take more than one fetch.
func TestLiveInitReadsTheFirstRecords(t *testing.T) {
	const partitions, records = 50, 150
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c, name, cl := liveCluster(t, ctx, "first", partitions)
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	stamps := func(from, to int) []time.Time {
		var ts []time.Time
		for i := from; i < to; i++ {
			ts = append(ts, at.Add(time.Duration(i)*time.Second))
		}
		return ts
	}
	for p := range partitions {
		value := bytes.Repeat([]byte("u"), 100)
		if p == 0 {
			value = bytes.Repeat([]byte("u"), 1000)
		}
		for _, ts := range stamps(0, records) {
			cl.Produce(ctx, &kgo.Record{Topic: name, Partition: int32(p), Value: value, Timestamp: ts}, func(_ *kgo.Record, err error) {
				if err != nil {
					t.Errorf("seed: %v", err)
				}
			})
		}
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if t.Failed() {
		t.FailNow()
	}

	ranges, want := map[int32]replay.Range{}, map[part][]time.Time{}
	for p := range int32(partitions) {
		ranges[p], want[part{name, p}] = replay.Range{Start: 20, End: records}, stamps(20, 120)
	}
	ranges[1], want[part{name, 1}] = replay.Range{Start: 20, End: 50}, stamps(20, 50) // nothing at or past the end
	ranges[2] = replay.Range{Start: 20, End: 21}                                      // one record
	ranges[3] = replay.Range{Start: 150, End: 150}                                    // empty
	delete(want, part{name, 2})
	delete(want, part{name, 3})

	began := time.Now()
	first, err := c.firstRecords(ctx, replay.Ranges{name: ranges})
	took := time.Since(began)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != len(want) {
		t.Errorf("%d partitions have first records, want %d", len(first), len(want))
	}
	for p, times := range want {
		if !sameTimes(first[p], times) {
			t.Errorf("%s: %d records, want the %d from %s on", p, len(first[p]), len(times), stamp(times[0]))
		}
	}
	t.Logf("the first records of %d partitions: %s", partitions, took.Round(time.Millisecond))

	gone := replay.Ranges{name: {4: {Start: 1000, End: 1100}}}
	if first, err := c.firstRecords(ctx, gone); !errors.Is(err, kerr.OffsetOutOfRange) {
		t.Errorf("a range that the log doesn't hold: %v, %v; want OFFSET_OUT_OF_RANGE", first, err)
	}
}
