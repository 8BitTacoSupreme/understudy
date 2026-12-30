package replay

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// A record that doesn't fit batchBytes is counted by the second it was due, and never handed to the
// producer. The seed is a closed port, so what is handed over stays in the client's buffer.
func TestSendLeavesOutARecordThatIsTooLarge(t *testing.T) {
	record := func(value int, headers ...kgo.RecordHeader) *kgo.Record {
		return &kgo.Record{Topic: "src", Value: make([]byte, value), Headers: headers}
	}
	header := func(key, value int) kgo.RecordHeader {
		return kgo.RecordHeader{Key: strings.Repeat("h", key), Value: make([]byte, value)}
	}
	for _, c := range []struct {
		name string
		rec  *kgo.Record
		want int64
	}{
		// 65 before the record, 2 for its length, 3 for its attributes and deltas, 1 for no key, 2 and
		// 3,000 for the value, 1 for no headers.
		{"a value of 3,000 bytes", record(3_000), 3_074},
		{"a value of 140,000", record(140_000), 140_076},
		{"a value of 3,000 and a key of 100", &kgo.Record{Key: make([]byte, 100), Value: make([]byte, 3_000)}, 3_175},
		{"a header of 4,000", record(10, header(1, 4_000)), 4_087},
		{"a header with a key of 70", record(10, header(70, 130)), 287},
		{"64 empty headers", record(10, make([]kgo.RecordHeader, 64)...), 212}, // their number takes 2
	} {
		if got := batchSize(c.rec); got != c.want {
			t.Errorf("batchSize of %s = %d, want %d", c.name, got, c.want)
		}
	}
	for configured, want := range map[int]int64{4_096: 4_096, 64 << 20: 32 << 20} {
		if got := batchLimit(config.Producer{BatchBytes: &configured}); got != want {
			t.Errorf("batchBytes %d: the largest batch sent is %d, want %d", configured, got, want)
		}
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	rt := Route{Source: "src", Target: "dst"}
	due := time.Now().Add(-time.Hour)
	sec := due.Unix()
	rig := func(batchBytes int64) *Producer {
		return &Producer{cl: cl, stats: NewStats(), batchBytes: batchBytes}
	}

	p := rig(3_073)
	p.stats.scheduled(due)
	p.Send(context.Background(), record(3_000), rt, due, 0)
	if n := cl.BufferedProduceRecords(); n != 0 {
		t.Errorf("batchBytes 3073: the producer holds %d records, want none", n)
	}
	w := p.stats.Window(sec, sec+1)
	if w.Scheduled != 0 || w.Sent != 0 || w.Bytes != 0 || w.TooLarge != (TooLarge{Records: 1, Needs: 3_074}) {
		t.Errorf("batchBytes 3073: %d scheduled, %d sent, %d bytes, too large %+v; want 0, 0, 0 and 1 that needs 3074",
			w.Scheduled, w.Sent, w.Bytes, w.TooLarge)
	}
	for _, other := range []SendWindow{p.stats.Window(0, sec), p.stats.Window(sec+1, 1<<62)} {
		if other.TooLarge != (TooLarge{}) || other.Sent != 0 || other.Scheduled != 0 {
			t.Errorf("outside the second it was due: %d scheduled, %d sent, too large %+v; want nothing", other.Scheduled, other.Sent, other.TooLarge)
		}
	}

	// The number that the reason names is enough.
	p = rig(3_074)
	p.stats.scheduled(due)
	p.Send(context.Background(), record(3_000), rt, due, 0)
	if n := cl.BufferedProduceRecords(); n != 1 {
		t.Errorf("batchBytes 3074: the producer holds %d records, want 1", n)
	}
	if w := p.stats.Window(0, 1<<62); w.Scheduled != 1 || w.Sent != 1 || w.TooLarge != (TooLarge{}) {
		t.Errorf("batchBytes 3074: %d scheduled, %d sent, too large %+v; want 1, 1 and none", w.Scheduled, w.Sent, w.TooLarge)
	}

	// The larger one needs the number, also when a smaller one comes after it.
	p = rig(3_073)
	for _, r := range []*kgo.Record{record(10, header(1, 4_000)), record(3_000)} {
		p.stats.scheduled(due)
		p.Send(context.Background(), r, rt, due, 0)
	}
	if got := p.stats.TooLarge(); got != (TooLarge{Records: 2, Needs: 4_087}) {
		t.Errorf("a header of 4,000 bytes and then a value of 3,000: %+v, want 2 that need 4087", got)
	}

	// Shadow: each copy counts.
	p = rig(3_073)
	now := time.Now()
	p.stats.addScheduled(now.Unix(), 3)
	p.sendCopiesAt(context.Background(), context.Background(), now.Add(time.Hour), record(3_000), rt, now, 0, 3)
	if w := p.stats.Window(0, 1<<62); w.Scheduled != 0 || w.Sent != 0 || w.TooLarge.Records != 3 {
		t.Errorf("3 copies: %d scheduled, %d sent, too large %+v; want 0, 0 and 3", w.Scheduled, w.Sent, w.TooLarge)
	}

	// The whole run's are of every second, and a window's of its own.
	s := NewStats()
	s.AddTooLarge(due, 5_000)
	s.AddTooLarge(due.Add(10*time.Second), 5_000)
	s.AddTooLarge(due.Add(20*time.Second), 5_000)
	if got := s.TooLarge(); got != (TooLarge{Records: 3, Needs: 5_000}) {
		t.Errorf("the run's: %+v, want 3 that need 5000", got)
	}
	if got := s.Window(sec, sec+11).TooLarge; got != (TooLarge{Records: 2, Needs: 5_000}) {
		t.Errorf("the window of the first 11 s: %+v, want 2 that need 5000", got)
	}
	sum := TooLarge{Records: 1, Needs: 500}
	sum.plus(TooLarge{Records: 1, Needs: 100})
	if sum != (TooLarge{Records: 2, Needs: 500}) {
		t.Errorf("500 plus a smaller one of 100: %+v, want 2 that need 500", sum)
	}
}

// Four records due at the end of a pause, 9 s ago: the second is a byte too large, and the third just
// fits. The pause held the three that are sent, and the other is counted in the second it was due, by
// mirror's sender and by shadow's.
func TestAPauseHoldsWhatIsSent(t *testing.T) {
	const batchBytes = 3_073
	start := time.Now().Add(-10 * time.Second)
	due, end := start.Add(time.Second).Unix(), start.Add(time.Hour)
	pause := []Event{{Pause: time.Second}}
	recs := records(0, 1, 2, 3)
	recs[1].Value = make([]byte, 3_000)
	recs[2].Value = make([]byte, 2_999)
	if got := batchSize(recs[2]); got != batchBytes {
		t.Fatalf("the third needs %d bytes, want %d", got, batchBytes)
	}
	rt := Route{Source: "t", Target: "dst"}
	check := func(name string, p *Producer, copies int64, held []int64) {
		t.Helper()
		if !slices.Equal(held, []int64{3 * copies}) {
			t.Errorf("%s: the pause held %d, want the %d that fit", name, held, 3*copies)
		}
		if w := p.stats.Window(0, 1<<62); w.Sent != 3*copies {
			t.Errorf("%s: %d sent, want the %d that fit", name, w.Sent, 3*copies)
		}
		w := p.stats.Window(due, due+1)
		if w.Scheduled != 3*copies || w.TooLarge != (TooLarge{Records: copies, Needs: 3_074}) {
			t.Errorf("%s: in the second they were due: %d scheduled, too large %+v; want %d, and %d that needs 3074",
				name, w.Scheduled, w.TooLarge, 3*copies, copies)
		}
	}

	p := &Producer{cl: offlineClient(t), stats: NewStats(), batchBytes: batchBytes}
	s := sched(1, false)
	s.Timeline = NewTimeline(pause)
	k := newShaper(s, Conditions{Events: pause}, "t", 0, 0)
	ch := make(chan *kgo.Record, len(recs))
	for _, r := range recs {
		r.Timestamp = s.From
		ch <- r
	}
	close(ch)
	held := make([]int64, 1)
	p.sendPass(context.Background(), context.Background(), start, end, &k, &PartitionClock{}, ch, rt, 0, held)
	check("mirror", p, 1, held)

	p = &Producer{cl: offlineClient(t), stats: NewStats(), batchBytes: batchBytes}
	pt := newTailPart("t", 0, 1<<20, 0, 1)
	pt.take(p.cl, &tailCall{start: start, end: end, m: 2, events: pause, stats: p.stats, batchBytes: batchBytes}, recs, start)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		p.sendQueued(context.Background(), ctx, p.cl, end, pt, rt, 0)
	}()
	queued := func() int64 {
		pt.mu.Lock()
		defer pt.mu.Unlock()
		return pt.queued
	}
	for give := time.Now().Add(5 * time.Second); queued() > 0 && time.Now().Before(give); {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-stopped
	check("shadow", p, 2, pt.counts)
}
