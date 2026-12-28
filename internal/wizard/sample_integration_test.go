//go:build integration

package wizard

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

// A week's search on 50 partitions: how many calls it takes, that every boundary's answer is the
// record that was planted there, and how long it took. There is no limit on the time here, since
// the lab shares its VM; the logged figure is what is judged.
func TestLiveInitSamplesAWeek(t *testing.T) {
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip; see make it-aio)")
	}
	const partitions, minutes = 50, 7 * 24 * 60
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	// Uncompressed, so that the log holds the bytes and rolls segments as a topic in use does.
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchMaxBytes(16<<10), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the topic cleanup below
	adm := kadm.NewClient(cl)
	topic := "understudy-it-init-week-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	configs := map[string]*string{"retention.ms": kadm.StringPtr("-1"), "segment.bytes": kadm.StringPtr("1048576")}
	if res, err := adm.CreateTopics(ctx, partitions, 1, configs, topic); err != nil || res.Error() != nil {
		t.Fatalf("create topic: %v %v", err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, topic); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting %s: %v %v", topic, err, res.Error())
		}
	})

	end := time.Now().UTC().Truncate(bucket)
	start := end.Add(-168 * time.Hour)
	value := bytes.Repeat([]byte("u"), 200)
	for m := range minutes {
		minute := start.Add(time.Duration(m) * time.Minute)
		for p := range partitions {
			cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: int32(p), Value: value,
				Timestamp: minute.Add(time.Duration(p) * time.Second)}, func(_ *kgo.Record, err error) {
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

	floor, err := kadmin.RTTFloor(ctx, cl, 1, 20)
	if err != nil {
		t.Fatal(err)
	}
	parts := make([]part, partitions)
	for p := range parts {
		parts[p] = part{topic, int32(p)}
	}
	calls := 0
	list := func(ctx context.Context, ms int64) (kadm.ListedOffsets, error) {
		calls++
		return adm.ListOffsetsAfterMilli(ctx, ms, topic)
	}
	began := time.Now()
	g, err := sample(ctx, list, parts, start, end, func(int, int) {})
	took := time.Since(began)
	if err != nil {
		t.Fatal(err)
	}

	if calls != 2017 || len(g.at) != 2017 {
		t.Fatalf("%d calls and %d boundaries, want 2017 of each", calls, len(g.at))
	}
	for i, row := range g.at {
		for j, got := range row {
			if want := int64(5 * i); got != want {
				t.Fatalf("boundary %d, %s: offset %d, want %d", i, parts[j], got, want)
			}
		}
	}
	mean := took / time.Duration(calls)
	t.Logf("sampled a week on %d partitions: %d calls in %s, mean %s per call, round-trip floor %s",
		partitions, calls, took.Round(time.Millisecond), mean, floor)
	if mean < floor {
		t.Errorf("mean %s per call is below the round-trip floor %s: something wasn't asked", mean, floor)
	}
}
