package replay

import (
	"context"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The reader's per-partition logic, without a broker: pausing and resuming only change
// the client's own fetch state, and nothing here makes it dial.

func offlineClient(t *testing.T) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func records(offsets ...int64) []*kgo.Record {
	rs := make([]*kgo.Record, len(offsets))
	for i, o := range offsets {
		rs[i] = &kgo.Record{Topic: "t", Offset: o}
	}
	return rs
}

func newPartition(rg Range, chCap int) *partition {
	return &partition{topic: "t", p: 0, rg: rg, ch: make(chan *kgo.Record, chCap),
		more: make(chan struct{}, 1), next: rg.Start, progress: time.Now()}
}

func queued(pt *partition) []int64 {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	var os []int64
	for _, r := range pt.queue {
		os = append(os, r.Offset)
	}
	return os
}

// pausedInClient is what the client won't fetch.
func pausedInClient(cl *kgo.Client) map[string][]int32 { return cl.PauseFetchPartitions(nil) }

var pausedT0 = map[string][]int32{"t": {0}}

func TestReaderStartsAtTheWindowStart(t *testing.T) {
	rd, err := newReader([]string{"127.0.0.1:1"}, Ranges{"t": {0: {Start: 5, End: 9}}}, new(atomic.Int64))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.close()
	got := rd.cl.OptValue(kgo.ConsumePartitions).(map[string]map[int32]kgo.Offset)
	if o := got["t"][0].EpochOffset().Offset; o != 5 {
		t.Errorf("starts at offset %d; want the window's start, 5", o)
	}
}

func TestPartitionStopsAtTheWindowsLastOffset(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 10, End: 13}, 10)
	pt.take(cl, records(10, 11, 12))
	if q := queued(pt); !reflect.DeepEqual(q, []int64{10, 11, 12}) || !pt.finished {
		t.Errorf("queued %v, finished %v; want [10 11 12], finished", q, pt.finished)
	}
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Errorf("client pauses %v; want %v: nothing past the window is fetched", p, pausedT0)
	}
}

// The window's last offset can be a transaction marker or a compaction gap, which is
// never returned: the first record past the window ends it.
func TestPartitionStopsAtTheFirstRecordPastTheWindow(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 10, End: 13}, 10)
	pt.take(cl, records(10, 11, 14, 15))
	if q := queued(pt); !reflect.DeepEqual(q, []int64{10, 11}) || !pt.finished {
		t.Errorf("queued %v, finished %v; want [10 11], finished", q, pt.finished)
	}
}

func TestPartitionSkipsWhatThisPassAlreadyRead(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 10, End: 20}, 10)
	pt.take(cl, records(8, 9, 10, 11))
	pt.take(cl, records(11, 12))
	if q := queued(pt); !reflect.DeepEqual(q, []int64{10, 11, 12}) {
		t.Errorf("queued %v; want [10 11 12]: each offset once, none before the window", q)
	}
}

// A sender waiting for the schedule must not hold up other partitions or fill memory:
// its partition stops being fetched, and resumes once its queue has drained.
func TestPartitionPausesWhileItsSenderIsBehind(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 100}, 2)
	pt.take(cl, records(0, 1, 2)) // three records, room for two
	if p := pausedInClient(cl); !pt.paused || !reflect.DeepEqual(p, pausedT0) {
		t.Fatalf("paused %v, client pauses %v; want paused: the queue won't fit the channel", pt.paused, p)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := make(chan struct{}, 1)
	go pt.forward(ctx, cl, wake)
	for want := int64(0); want < 3; want++ {
		if rec := <-pt.ch; rec.Offset != want {
			t.Fatalf("forwarded offset %d; want %d (log order)", rec.Offset, want)
		}
	}
	select {
	case <-wake:
	case <-time.After(5 * time.Second):
		t.Fatal("no wake after the queue drained")
	}
	pt.mu.Lock()
	paused := pt.paused
	pt.mu.Unlock()
	if p := pausedInClient(cl); paused || len(p) != 0 {
		t.Errorf("paused %v, client pauses %v; want fetching again", paused, p)
	}
}

func TestPartitionClosesItsChannelWhenThePassIsDone(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 2}, 10)
	pt.take(cl, records(0, 1))
	go pt.forward(context.Background(), cl, make(chan struct{}, 1))
	var got []int64
	timeout := time.After(5 * time.Second)
	for {
		select {
		case rec, ok := <-pt.ch:
			if !ok {
				if !reflect.DeepEqual(got, []int64{0, 1}) {
					t.Errorf("forwarded %v; want [0 1]", got)
				}
				return
			}
			got = append(got, rec.Offset)
		case <-timeout:
			t.Fatalf("channel not closed after the window's end; forwarded %v", got)
		}
	}
}

// A partition that reaches the window's end while paused stays paused: resuming it
// would fetch past the window until the next pass.
func TestPartitionThatFinishesWhilePausedStaysPaused(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 5}, 1)
	pt.take(cl, records(0, 1, 2))
	pt.take(cl, records(3, 4))
	go pt.forward(context.Background(), cl, make(chan struct{}, 1))
	timeout := time.After(5 * time.Second)
	for open := true; open; {
		select {
		case _, open = <-pt.ch:
		case <-timeout:
			t.Fatal("channel not closed after the window's end")
		}
	}
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Errorf("client pauses %v; want %v", p, pausedT0)
	}
}

func TestPartitionForwarderStopsWhenTheStepEnds(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 100}, 0)
	pt.take(cl, records(0, 1, 2)) // nobody receives: the forwarder blocks on its first send
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { pt.forward(ctx, cl, make(chan struct{}, 1)); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("forwarder still running after the step ended")
	}
	if _, open := <-pt.ch; open {
		t.Error("channel still open after the forwarder stopped")
	}
}
