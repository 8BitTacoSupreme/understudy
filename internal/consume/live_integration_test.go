//go:build integration

package consume

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// Proves the observer measures what it claims: a producer that exists only in this test
// stamps CreateTime with a known offset from now, and the observer must report it.

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

func liveSeeds(t *testing.T) []string {
	t.Helper()
	s := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if s == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	return strings.Split(s, ",")
}

// freshTopic deletes and recreates a one-partition topic with the given configs.
func freshTopic(t *testing.T, ctx context.Context, adm *kadm.Client, name string, configs map[string]*string) {
	t.Helper()
	_, _ = adm.DeleteTopics(ctx, name)
	deadline := time.Now().Add(30 * time.Second)
	for {
		r, err := adm.CreateTopic(ctx, 1, 1, configs, name)
		if err == nil && r.Err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("create %s: %v %v", name, err, r.Err)
		}
		time.Sleep(500 * time.Millisecond) // deletion still in progress
	}
}

// observe runs the observer on topic while produce() runs, then returns the summary.
// Before the observer starts, 20 records stamped 10 s in the past are written: the
// observer starts at the end of the log, so it must never measure them.
func observe(t *testing.T, seeds []string, topic string, produce func(*kgo.Client)) Summary {
	t.Helper()
	pre, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	produceAt(t, -10*time.Second, 20)(pre)
	pre.Close()

	o := NewObserver()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, []kgo.Opt{kgo.SeedBrokers(seeds...)}, []string{topic}, o) }()
	// The observer starts at the end of the log, so give it time to resolve offsets
	// before the records it must see are produced.
	time.Sleep(2 * time.Second)

	p, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.DefaultProduceTopic(topic), kgo.ProducerLinger(0))
	if err != nil {
		t.Fatal(err)
	}
	produce(p)
	p.Close()
	time.Sleep(time.Second) // let the last fetch land
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if e := o.LastError(); e != "" {
		t.Fatalf("observer fetch error: %s", e)
	}
	return Summarize(o.Seconds(), 0, 1<<62)
}

// produceAt sends n records at 20 ms intervals, each stamped offset from now.
func produceAt(t *testing.T, offset time.Duration, n int) func(*kgo.Client) {
	return func(p *kgo.Client) {
		for i := 0; i < n; i++ {
			r := &kgo.Record{Value: []byte("understudy-it"), Timestamp: time.Now().Add(offset)}
			if err := p.ProduceSync(context.Background(), r).FirstErr(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestLiveE2EKnownOffset(t *testing.T) {
	seeds := liveSeeds(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	rtt, err := kadmin.RTTFloor(ctx, cl, 1, 20)
	if err != nil {
		t.Fatal(err)
	}
	rttMs := float64(rtt) / float64(time.Millisecond)

	t.Run("CreateTime 250 ms in the past", func(t *testing.T) {
		topic := "understudy.it.e2e.past"
		freshTopic(t, ctx, adm, topic, nil)
		s := observe(t, seeds, topic, produceAt(t, -250*time.Millisecond, 100))
		if s.Records < 90 || s.Records > 100 || !s.E2E.OK {
			t.Fatalf("observed %d records, want 90..100 of the 100 produced after start: %+v", s.Records, s)
		}
		// The 20 records written before the observer started are 10 s old; seeing any
		// of them would push the max far past 250 ms.
		if s.E2E.Max > 250+rttMs+50 {
			t.Errorf("max = %.3f ms: the observer read records from before it started", s.E2E.Max)
		}
		// Measured E2E = 250 ms + produce + broker + fetch, plus up to 1 ms because
		// CreateTime is truncated to the millisecond. So the p50 lies between 250 and
		// 250 + one round trip + a few ms of broker and client time.
		lo, hi := 250.0, 250+rttMs+5
		if s.E2E.P50 < lo || s.E2E.P50 > hi {
			t.Errorf("p50 = %.3f ms, want within [%.1f, %.1f] (RTT floor %.3f ms)", s.E2E.P50, lo, hi, rttMs)
		}
		if s.E2E.Min < 249.8 { // HDR lowest-equivalent rounding at 250 ms is < 0.2 ms
			t.Errorf("min = %.3f ms: below the 250 ms that was stamped", s.E2E.Min)
		}
		if s.Negatives != 0 || s.LogAppendTime != 0 {
			t.Errorf("unexpected counts: %+v", s)
		}
		if s.Batches == 0 || s.WireBytes < int64(s.Batches)*batchHeaderBytes {
			t.Errorf("batch accounting: %d batches, %d bytes", s.Batches, s.WireBytes)
		}
		t.Logf("past: n=%d p50=%.3f p99=%.3f min=%.3f ms, rtt floor %.3f ms", s.E2E.N, s.E2E.P50, s.E2E.P99, s.E2E.Min, rttMs)
	})

	t.Run("CreateTime in the future counts as negative", func(t *testing.T) {
		topic := "understudy.it.e2e.future"
		freshTopic(t, ctx, adm, topic, nil)
		s := observe(t, seeds, topic, produceAt(t, 10*time.Second, 50))
		if s.Records < 45 || s.Negatives != s.Records || s.E2E.OK {
			t.Errorf("future-stamped records must all be negatives with no latency: %+v", s)
		}
	})

	t.Run("LogAppendTime is counted, not measured", func(t *testing.T) {
		topic := "understudy.it.e2e.logappend"
		lat := "LogAppendTime"
		freshTopic(t, ctx, adm, topic, map[string]*string{"message.timestamp.type": &lat})
		s := observe(t, seeds, topic, produceAt(t, -250*time.Millisecond, 50))
		if s.Records < 45 || s.LogAppendTime != s.Records || s.E2E.OK {
			t.Errorf("LogAppendTime records must be counted and not measured: %+v", s)
		}
	})
}
