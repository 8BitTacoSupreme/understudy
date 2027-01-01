package replay

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// unsent is a Producer with a run's options and a closed port for a broker: what it is given stays in its
// buffer.
func unsent(t *testing.T) *Producer {
	t.Helper()
	batchBytes := maxBufferedBytes // by default a record of 1 MiB is too large to send
	p := mirrorConfig(t).Target.Producer
	p.BatchBytes = &batchBytes
	cl, err := kgo.NewClient(append(producerOpts(p), kgo.SeedBrokers("127.0.0.1:1"))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return &Producer{cl: cl, stats: NewStats(), batchBytes: batchLimit(p)}
}

// give sends r as the next record of a partition of topic src, late after it was due, and returns the lane
// of the partition's sender.
func give(ctx context.Context, p *Producer, partition int32, late time.Duration, r kgo.Record) *lane {
	r.Topic, r.Partition = "src", partition
	p.Send(ctx, &r, Route{Source: "src", Target: "dst"}, time.Now().Add(-late), 0)
	p.stats.mu.Lock()
	defer p.stats.mu.Unlock()
	return p.stats.lanes[partitionKey{"src", partition}]
}

// A source that is 30 s late: its sender's calls of Produce take time, and none of them waited.
func TestBehindLeavesTheCallsOfALateSourceOut(t *testing.T) {
	const records = 40_000
	p := unsent(t)
	began := time.Now()
	var l *lane
	var held int64
	for range records {
		l = give(context.Background(), p, 0, 30*time.Second, kgo.Record{Value: make([]byte, 100)})
		held += l.held.Load()
	}
	if held != records || l.behind > time.Millisecond {
		t.Errorf("%d calls in %v count as a wait of %d ns, and put the sender %v behind; want 1 ns each and at most 1 ms, as the buffer had room all along",
			records, time.Since(began), held, l.behind)
	}
}

// Produce waits at whichever of the buffer's two limits comes first, and Send counts that wait.
func TestSendSeesAFullBuffer(t *testing.T) {
	const quarter = 1 << 18
	for _, c := range []struct {
		name string
		fit  int
		r    kgo.Record
		wait time.Duration // how long one more waits for room
	}{
		{"values of 1 MiB", 32, kgo.Record{Value: make([]byte, 4*quarter)}, 200 * time.Millisecond},
		{"1 MiB, half of it in a header", 32, kgo.Record{Key: make([]byte, quarter), Value: make([]byte, quarter),
			Headers: []kgo.RecordHeader{{Key: strings.Repeat("h", quarter), Value: make([]byte, quarter)}}}, 50 * time.Millisecond},
		{"empty records", 50_000, kgo.Record{}, 50 * time.Millisecond},
	} {
		p := unsent(t)
		var l *lane
		var held int64
		for range c.fit {
			l = give(context.Background(), p, 0, 30*time.Second, c.r)
			held += l.held.Load()
		}
		if held != int64(c.fit) {
			t.Errorf("%s: %d fit, and %d ns count as a wait; want 1 ns each", c.name, c.fit, held)
		}
		began := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), c.wait)
		give(ctx, p, 0, 30*time.Second, c.r)
		cancel()
		// The wait, and not the 30 s that the record was late.
		if held, call := time.Duration(l.held.Load()), time.Since(began); held < c.wait || held > call {
			t.Errorf("%s: one more waited %v for room in a call of %v, and %v count", c.name, c.wait, call, held)
		}
		// Each leaves the buffer with its promise, as it does with an acknowledgement, and with all of its size.
		if err := p.cl.AbortBufferedRecords(context.Background()); err != nil {
			t.Fatal(err)
		}
		if records, bytes := p.room.records.Load(), p.room.bytes.Load(); records != 0 || bytes != 0 {
			t.Errorf("%s: the buffer is empty again, and %d records with %d bytes count as in it; want none", c.name, records, bytes)
		}
		give(context.Background(), p, 0, 30*time.Second, c.r)
		if held := l.held.Load(); held != 1 {
			t.Errorf("%s: the buffer is empty again, and %d ns count as a wait; want 1", c.name, held)
		}
	}
}

// Twelve senders reach the last room at once. Whichever of them have to wait, all their waits count, also
// that of one which was counted in before the buffer was full.
func TestSendSeesAFullBufferWithManySenders(t *testing.T) {
	const senders, fit = 12, 6
	const wait = 3 * time.Millisecond
	// The case itself: two are counted in, and the second reaches the producer first and takes the room.
	var r room
	first := r.enter(maxBufferedBytes)
	r.enter(1)
	if r.full.Load() <= first {
		t.Error("the buffer was filled after a record was counted in, and its wait doesn't count")
	}

	p := unsent(t)
	most := make([]byte, maxBufferedBytes-fit<<10)
	for range 200 {
		ctx, cancel := context.WithCancel(context.Background())
		give(ctx, p, senders, 0, kgo.Record{Value: most})
		lanes, waited := make([]*lane, senders), make([]bool, senders)
		var returned atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range senders {
			wg.Go(func() {
				<-start
				lanes[i] = give(ctx, p, int32(i), 0, kgo.Record{Value: make([]byte, 1<<10)})
				waited[i] = ctx.Err() != nil
				returned.Add(1)
			})
		}
		close(start)
		// Until each is in the buffer or waits for room, and those that are in it have returned.
		for began := time.Now(); p.cl.BufferedProduceRecords() < 1+senders || returned.Load() < fit; time.Sleep(50 * time.Microsecond) {
			if time.Since(began) > 10*time.Second {
				cancel()
				t.Fatalf("the producer has %d records, and %d senders returned; want %d and %d",
					p.cl.BufferedProduceRecords(), returned.Load(), 1+senders, fit)
			}
		}
		time.Sleep(wait)
		cancel()
		wg.Wait()
		counted := 0
		for i, l := range lanes {
			if waited[i] && l != nil && time.Duration(l.held.Load()) >= wait {
				counted++
			}
		}
		if counted != senders-fit {
			t.Fatalf("%d waits of %v or more count, want those of the %d that didn't fit", counted, wait, senders-fit)
		}
		if err := p.cl.AbortBufferedRecords(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// While Produce holds a record, its sender falls behind by as much time as passes.
func TestSendSeesThatProduceWaits(t *testing.T) {
	p := unsent(t)
	minute := time.Now().Unix() + 60 // from now
	give(context.Background(), p, 0, 0, kgo.Record{Value: make([]byte, maxBufferedBytes-1_000)})
	if b := p.stats.Behind(minute); b != (Behind{}) {
		t.Errorf("Produce let go of the first record, and its sender is behind: %+v", b)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		give(ctx, p, 0, 0, kgo.Record{Value: make([]byte, 2_000)})
	}()
	for began := time.Now(); p.stats.Window(0, 1<<62).Sent < 2; time.Sleep(time.Millisecond) {
		if time.Since(began) > 10*time.Second {
			t.Fatal("the second record was never taken")
		}
	}
	one, two := p.stats.Behind(minute), p.stats.Behind(minute+60)
	if one.Topic != "src" || one.By < 45*time.Second || one.By > time.Minute || two.By-one.By != time.Minute {
		t.Errorf("Produce holds the second record: %+v a minute after it was taken, and %+v after two; want src, a minute behind and two", one, two)
	}
	cancel()
	<-done
	if b := p.stats.Behind(minute); b != (Behind{}) {
		t.Errorf("Produce let go of the second record too, and its sender is behind: %+v", b)
	}
}

// BenchmarkRoom is what the buffer's two counters cost for one record.
func BenchmarkRoom(b *testing.B) {
	var r room
	for b.Loop() {
		r.enter(100)
		r.leave(100)
	}
}
