package replay

import (
	"context"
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
	// Of 3,000: 66 before the record, 2 for its length, 3 for its attributes and deltas, 1 for no key,
	// 2 and 3,000 for the value, 1 for no headers.
	for value, want := range map[int]int64{3_000: 3_075, 140_000: 140_077} {
		if got := batchSize(record(value)); got != want {
			t.Errorf("batchSize of a value of %d bytes = %d, want %d", value, got, want)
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

	p := rig(3_074)
	p.stats.scheduled(due)
	p.Send(context.Background(), record(3_000), rt, due, 0)
	if n := cl.BufferedProduceRecords(); n != 0 {
		t.Errorf("batchBytes 3074: the producer holds %d records, want none", n)
	}
	w := p.stats.Window(sec, sec+1)
	if w.Scheduled != 0 || w.Sent != 0 || w.Bytes != 0 || w.TooLarge != (TooLarge{Records: 1, Needs: 3_075}) {
		t.Errorf("batchBytes 3074: %d scheduled, %d sent, %d bytes, too large %+v; want 0, 0, 0 and 1 that needs 3075",
			w.Scheduled, w.Sent, w.Bytes, w.TooLarge)
	}
	for _, other := range []SendWindow{p.stats.Window(0, sec), p.stats.Window(sec+1, 1<<62)} {
		if other.TooLarge != (TooLarge{}) || other.Sent != 0 || other.Scheduled != 0 {
			t.Errorf("outside the second it was due: %d scheduled, %d sent, too large %+v; want nothing", other.Scheduled, other.Sent, other.TooLarge)
		}
	}

	// The number that the reason names is enough.
	p = rig(3_075)
	p.stats.scheduled(due)
	p.Send(context.Background(), record(3_000), rt, due, 0)
	if n := cl.BufferedProduceRecords(); n != 1 {
		t.Errorf("batchBytes 3075: the producer holds %d records, want 1", n)
	}
	if w := p.stats.Window(0, 1<<62); w.Scheduled != 1 || w.Sent != 1 || w.TooLarge != (TooLarge{}) {
		t.Errorf("batchBytes 3075: %d scheduled, %d sent, too large %+v; want 1, 1 and none", w.Scheduled, w.Sent, w.TooLarge)
	}

	// The larger one needs the number, also when a smaller one comes after it, and headers count.
	p = rig(3_074)
	for _, r := range []*kgo.Record{record(10, kgo.RecordHeader{Key: "h", Value: make([]byte, 4_000)}), record(3_000)} {
		p.stats.scheduled(due)
		p.Send(context.Background(), r, rt, due, 0)
	}
	if got := p.stats.TooLarge(); got.Records != 2 || got.Needs <= 4_000 {
		t.Errorf("a header of 4,000 bytes and then a value of 3,000: %+v, want 2 that need over 4000", got)
	}

	// Shadow: each copy counts.
	p = rig(3_074)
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
