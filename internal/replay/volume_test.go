package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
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

// volumeRig takes records through Stats and the Joiner without a broker.
type volumeRig struct {
	s      *Stats
	j      *Joiner
	offset int64
}

func newVolumeRig(p99 time.Duration) *volumeRig {
	r := &volumeRig{s: NewStats(), j: NewJoiner(func(time.Time, time.Duration) {})}
	r.s.Reads(r.j, p99)
	return r
}

const never = time.Duration(-1) // no acknowledgement came, or no read

// follow is one record sent at sent, delay after it was due, and acknowledged and read back ack and
// read after its send, in the order of the two.
func (r *volumeRig) follow(sent time.Time, bytes int, delay, ack, read time.Duration) {
	r.offset++
	r.s.sent(partitionKey{}, sent, delay, bytes).held.Store(1)
	if read != never && read < ack {
		r.j.Read("t", 0, r.offset, sent.Add(read))
	}
	if ack != never {
		r.s.acked(sent.Add(ack), sent, bytes)
		r.j.Acked("t", 0, r.offset, sent, Source{Bytes: int64(bytes)})
	}
	if read != never && read >= ack {
		r.j.Read("t", 0, r.offset, sent.Add(read))
	}
}

// Every count is of the records sent in the window, whenever the rest happened, and each at its limit.
func TestVolumeFollowsTheSameRecords(t *testing.T) {
	const ms, sec = time.Millisecond, time.Second
	from := time.Unix(1_800_000_000, 0)
	at, last := from.Add(5*sec+300*ms), from.Add(10*sec-ms)
	// The counts that a record is in, by letter: Sent, Late, Acked, Read, in Time, within P99Ms.
	fates := []struct {
		name             string
		sent             time.Time
		delay, ack, read time.Duration
		in               [2]string // for a p99Ms of 100, and of 2,000
	}{
		{"on time and read", at, 0, 5 * ms, 6 * ms, [2]string{"SARTP", "SARTP"}},
		{"sent 1 s late", at, sec, 5 * ms, 6 * ms, [2]string{"SARTP", "SARTP"}},
		{"sent 1 ms later than that", at, sec + ms, 5 * ms, 6 * ms, [2]string{"SLARTP", "SLARTP"}},
		{"never read", at, 0, 5 * ms, never, [2]string{"SA", "SA"}},
		{"never acknowledged", at, 0, never, never, [2]string{"S", "S"}},
		{"read before its acknowledgement", at, 0, 8 * ms, 6 * ms, [2]string{"SARTP", "SARTP"}},
		{"read at 100 ms", at, 0, 5 * ms, 100 * ms, [2]string{"SARTP", "SARTP"}},
		{"read at 101 ms", at, 0, 5 * ms, 101 * ms, [2]string{"SART", "SARTP"}},
		{"read at 1 s", at, 0, 5 * ms, sec, [2]string{"SART", "SARTP"}},
		{"read at 1.001 s", at, 0, 5 * ms, sec + ms, [2]string{"SAR", "SARTP"}},
		{"read at 2 s", at, 0, 5 * ms, 2 * sec, [2]string{"SAR", "SARTP"}},
		{"read at 2.001 s", at, 0, 5 * ms, 2*sec + ms, [2]string{"SAR", "SAR"}},
		{"acknowledged and read half a minute later", at, 0, 30 * sec, 31 * sec, [2]string{"SAR", "SAR"}},
		{"sent late in the last second, the rest after it", last, 2 * sec, 5 * ms, 6 * ms, [2]string{"SLARTP", "SLARTP"}},
		{"sent before the window, the rest in it", from.Add(-ms), 2 * sec, 5 * ms, 6 * ms, [2]string{}},
	}
	for i, p99 := range []time.Duration{100 * ms, 2 * sec} {
		r := newVolumeRig(p99)
		for n, f := range fates {
			r.follow(f.sent, 1<<n, f.delay, f.ack, f.read) // so the bytes of a count tell which records it has
		}
		v := r.s.Volume(from.Unix(), from.Unix()+10, from.Add(time.Minute))
		for _, c := range []struct {
			letter string
			got    Count
		}{{"S", v.Sent}, {"L", v.Late}, {"A", v.Acked}, {"R", v.Read}, {"T", v.InTime}, {"P", v.WithinP99}} {
			var records int64
			for n, f := range fates {
				has, want := c.got.Bytes&(1<<n) != 0, strings.Contains(f.in[i], c.letter)
				if want {
					records++
				}
				if has != want {
					t.Errorf("p99Ms %v, a record %s: in %s %v, want %v", p99, f.name, c.letter, has, want)
				}
			}
			if c.got.Records != records {
				t.Errorf("p99Ms %v: %d records in %s, want %d", p99, c.got.Records, c.letter, records)
			}
		}
	}

	// The busiest second and the largest record are exact. The median is within 0.1%, and never above the
	// largest: the top of the bucket of 50,001 is 50,015.
	for _, c := range []struct {
		name                  string
		seconds               [][]int
		p50, largest, busiest int64
	}{
		{"one size", [][]int{{50_001, 50_001}, {50_001}}, 50_001, 50_001, 100_002},
		{"two sizes", [][]int{{120_001, 50_001}, {50_001, 50_001}, {50_001}}, 50_001, 120_001, 170_002},
	} {
		r := newVolumeRig(100 * ms)
		for _, outside := range []int{-1, len(c.seconds)} {
			r.follow(from.Add(time.Duration(outside)*sec), 1_000_000, 0, 5*ms, 6*ms)
		}
		for i, sizes := range c.seconds {
			for _, n := range sizes {
				r.follow(from.Add(time.Duration(i)*sec), n, 0, 5*ms, 6*ms)
			}
		}
		for range 20 { // the seconds come out of a map, in another order each time
			v := r.s.Volume(from.Unix(), from.Unix()+int64(len(c.seconds)), from.Add(time.Minute))
			if v.Sizes.Largest != c.largest || v.BusiestSecond != c.busiest {
				t.Fatalf("%s: largest %d, busiest second %d; want %d and %d", c.name, v.Sizes.Largest, v.BusiestSecond, c.largest, c.busiest)
			}
			if v.Sizes.P50 < c.p50 || v.Sizes.P50 > min(c.p50+c.p50/1000, c.largest) {
				t.Fatalf("%s: median %d, want %d or up to 0.1%% more, and at most the largest, %d", c.name, v.Sizes.P50, c.p50, c.largest)
			}
		}
	}
}

// An acknowledgement counts in the second in which sent counted its record, by the same reading of the
// clock. The wall clock and the one that measures how long it took are read one after the other and drift
// apart, so the time of the acknowledgement less what it took can be in another second.
func TestAckedCountsInTheSecondOfTheSend(t *testing.T) {
	for range 1_000_000 {
		sentAt, at := time.Now(), time.Now()
		workedOut := at.Add(-at.Sub(sentAt))
		if workedOut.UnixNano() == sentAt.UnixNano() {
			continue
		}
		// Move both, so that a second begins at the later of the two.
		later := max(workedOut.UnixNano(), sentAt.UnixNano())
		shift := time.Second - time.Duration(later%int64(time.Second))
		sentAt, at = sentAt.Add(shift), at.Add(shift)
		s := NewStats()
		s.sent(partitionKey{}, sentAt, 0, 10)
		s.acked(at, sentAt, 10)
		v := s.Volume(sentAt.Unix(), sentAt.Unix()+1, at.Add(time.Minute))
		if want := (Count{Records: 1, Bytes: 10}); v.Sent != want || v.Acked != want {
			t.Errorf("in the second of the send: sent %+v, acknowledged %+v; want one of 10 bytes in both", v.Sent, v.Acked)
		}
		return
	}
	t.Error("the two clocks agreed a million times: nothing was tested")
}

// A second whose records could still be read back in time isn't in the six counts yet. In each of 20
// seconds, one record is read back and one of 1 MB is never acknowledged, both sent late.
func TestVolumeLeavesUnsettledSecondsOut(t *testing.T) {
	const ms, sec = time.Millisecond, time.Second
	const lost = 1_000_000
	from := time.Unix(1_800_000_000, 0)
	for _, c := range []struct {
		p99, after time.Duration // the step is judged after its window's end
		seconds    int           // in the counts
	}{
		{100 * ms, 4200 * ms, 20},
		{100 * ms, sec, 20},
		{100 * ms, sec - 1, 19},
		{5 * sec, 4200 * ms, 19},
		{60 * sec, 4200 * ms, 0},
	} {
		r := newVolumeRig(c.p99)
		for i := range 20 {
			at := from.Add(time.Duration(i) * sec)
			r.follow(at, 1<<i, 2*sec, 5*ms, 6*ms)
			r.follow(at, lost, 2*sec, never, never)
		}
		v := r.s.Volume(from.Unix(), from.Unix()+20, from.Add(20*sec+c.after))
		n, read := int64(c.seconds), int64(1)<<c.seconds-1
		var leftOut int64
		if n > 0 {
			leftOut = lost
		}
		for _, count := range []struct {
			name      string
			got, want Count
		}{
			{"sent", v.Sent, Count{Records: 2 * n, Bytes: read + n*lost}},
			{"late", v.Late, Count{Records: 2 * n, Bytes: read + n*lost, LeftOut: leftOut}},
			{"acked", v.Acked, Count{Records: n, Bytes: read}},
			{"read", v.Read, Count{Records: n, Bytes: read}},
			{"in time", v.InTime, Count{Records: n, Bytes: read, LeftOut: leftOut}},
			{"within p99Ms", v.WithinP99, Count{Records: n, Bytes: read, LeftOut: leftOut}},
		} {
			if count.got != count.want {
				t.Errorf("p99Ms %v, %v after the window: %s %+v, want %+v, of %d seconds", c.p99, c.after, count.name, count.got, count.want, n)
			}
		}
		// Half of the 40 have up to 1<<19 bytes.
		if v.BusiestSecond != lost+1<<19 || v.Sizes.Largest != lost || v.Sizes.P50 < 1<<19 {
			t.Errorf("p99Ms %v, %v after the window: busiest second %d, sizes %+v; want those of all 20 seconds",
				c.p99, c.after, v.BusiestSecond, v.Sizes)
		}
	}
}

func TestVolumeMissing(t *testing.T) {
	const ms = time.Millisecond
	check := func(name string, v *Volume, made Count, want string) {
		t.Helper()
		records, bytes := v.Missing(made)
		if got := fmt.Sprintf("%.2f%% %.2f%%", 100*records, 100*bytes); got != want || bytes < 0 {
			t.Errorf("%s: %v and %v missing, %s; want %s", name, records, bytes, got, want)
		}
	}
	// Step 1 of the design's example, as run.json has it.
	const step1 = `{"sent":{"records":2412000,"bytes":1440000000},"late":{"records":0,"bytes":0},` +
		`"acked":{"records":2412000,"bytes":1440000000},"read":{"records":2412000,"bytes":1440000000},` +
		`"in_time":{"records":2409000,"bytes":1140000000,"left_out":100000},` +
		`"within_p99":{"records":2407800,"bytes":1020000000,"left_out":100000},` +
		`"busiest_second_bytes":2500000,"sizes":{"p50":100,"largest":100000}}`
	v := &Volume{}
	if err := json.Unmarshal([]byte(step1), v); err != nil {
		t.Fatal(err)
	}
	if again, err := json.Marshal(v); err != nil || string(again) != step1 {
		t.Errorf("run.json's volume: %s, %v\nwant %s", again, err, step1)
	}
	check("in time", v, v.InTime, "0.12% 20.83%")
	check("within p99Ms", v, v.WithinP99, "0.17% 29.16%")
	check("read", v, v.Read, "0.00% 0.00%")

	from := time.Unix(1_800_000_000, 0)
	volume := func(records func(r *volumeRig)) *Volume {
		r := newVolumeRig(100 * ms)
		records(r)
		return r.s.Volume(from.Unix(), from.Unix()+10, from.Add(time.Minute))
	}
	v = volume(func(*volumeRig) {})
	check("nothing sent", v, v.InTime, "0.00% 0.00%")
	v = volume(func(r *volumeRig) {
		for i := range 9_999 {
			r.follow(from.Add(time.Duration(i)*ms), 100, 0, 5*ms, 6*ms)
		}
		r.follow(from, 10_000_000, 0, never, never)
	})
	check("one of 10 MB among 10,000", v, v.InTime, "0.01% 0.00%")
	v = volume(func(r *volumeRig) {
		for i := range 1_000 {
			read := 6 * ms
			if i%100 == 0 {
				read = never
			}
			r.follow(from.Add(time.Duration(i)*ms), 0, 0, 5*ms, read)
		}
	})
	check("1,000 of 0 bytes, 10 of them never read", v, v.InTime, "1.00% 0.00%")
	// The largest missing one can read up to 0.1% too large, and the share isn't below 0 then.
	v = volume(func(r *volumeRig) {
		r.follow(from, 120_000, 0, 5*ms, 6*ms)
		r.follow(from, 50_000, 0, never, never)
	})
	if v.InTime.LeftOut <= 50_000 {
		t.Errorf("one of 50 kB missing: %d left out; want the top of its bucket, over 50000", v.InTime.LeftOut)
	}
	check("one of 50 kB beside one of 120 kB", v, v.InTime, "50.00% 0.00%")
}

// The record that is left out is the largest of the missing ones: one that arrived excuses nothing,
// however large it is.
func TestVolumeLeavesOutTheLargestMissingRecord(t *testing.T) {
	const ms, sec = time.Millisecond, time.Second
	from := time.Unix(1_800_000_000, 0)
	many := []int{50_000, 120_000, 700}
	for _, c := range []struct {
		name                    string
		sizes                   []int // of the records with this fate, in seconds 1, 5 and 9
		delay, ack, read        time.Duration
		lost                    int   // one more in second 5, as late as the others and never acknowledged
		inTime, withinP99, late int64 // left out
	}{
		{"none", nil, 0, 0, 0, 0, 0, 0, 0},
		{"one never acknowledged", many[:1], 0, never, never, 0, 50_000, 50_000, 0},
		{"three never acknowledged", many, 0, never, never, 0, 120_000, 120_000, 0},
		{"three sent 2 s late, and read", many, 2 * sec, 5 * ms, 6 * ms, 0, 0, 0, 120_000},
		{"the same, then one of 600 B as late", many, 2 * sec, 5 * ms, 6 * ms, 600, 600, 600, 120_000},
		{"three read after 500 ms", many, 0, 5 * ms, 500 * ms, 0, 0, 120_000, 0},
		{"the same, then one of 600 B never acknowledged", many, 0, 5 * ms, 500 * ms, 600, 600, 120_000, 0},
	} {
		r := newVolumeRig(100 * ms)
		for i := range 1_000 {
			r.follow(from.Add(time.Duration(i)*10*ms), 100, 0, 5*ms, 6*ms)
		}
		second := func(i int) time.Time { return from.Add(time.Duration(1+4*i) * sec) }
		for i, arrived := range []int{25_000_000, 120_000, 50_000} {
			r.follow(second(i), arrived, 0, 5*ms, 6*ms)
		}
		for i, n := range c.sizes {
			r.follow(second(i), n, c.delay, c.ack, c.read)
		}
		if c.lost > 0 {
			r.follow(second(1), c.lost, c.delay, never, never)
		}
		for _, packed := range []bool{false, true} {
			if packed {
				r.s.sent(partitionKey{}, from.Add(time.Minute), 0, 1) // packs every second of the window
			}
			for i := range many {
				b := &r.s.secs[second(i).Unix()].volume
				for name, h := range map[string]*hdr.Hist{"all": &b.sizes, "in time": &b.inTimeSizes, "within p99Ms": &b.withinP99Sizes} {
					if size := h.Size(); size == 0 || (size <= 10_000) != packed { // live, one has 188 KB
						t.Errorf("%s: the sizes of %s in a second, packed %v, take %d bytes", c.name, name, packed, size)
					}
				}
			}
			v := r.s.Volume(from.Unix(), from.Unix()+10, from.Add(time.Hour))
			for _, l := range []struct {
				name      string
				got, want int64
			}{{"in time", v.InTime.LeftOut, c.inTime}, {"within p99Ms", v.WithinP99.LeftOut, c.withinP99}} {
				if l.got < l.want || l.got > l.want+l.want/1000 {
					t.Errorf("%s, packed %v: %d left out of %s, want %d or up to 0.1%% more", c.name, packed, l.got, l.name, l.want)
				}
			}
			if v.Late.LeftOut != c.late {
				t.Errorf("%s, packed %v: %d left out of late, want %d", c.name, packed, v.Late.LeftOut, c.late)
			}
		}
	}
}

// paced is the sender of a topic's one partition, without a producer. A record reaches it every so often,
// late after it was due, and it takes each as soon as Produce has let go of the one before. Times are
// after from.
type paced struct {
	s           *Stats
	topic       string
	from        time.Time
	every, late time.Duration
	hold        func(at time.Duration) time.Duration // how long Produce holds a record taken at at

	taken    int
	at, held time.Duration // of the last one
	lane     *lane
}

// takeUntil takes every record that it can before end. Produce can still hold the last one then.
func (p *paced) takeUntil(end time.Duration) {
	for {
		came := time.Duration(p.taken) * p.every
		at := max(came, p.at+p.held)
		if p.lane != nil && p.at+p.held <= end {
			p.letGo()
		}
		if at >= end {
			return
		}
		p.at, p.held = at, max(1, p.hold(at))
		p.lane = p.s.sent(partitionKey{p.topic, 0}, p.from.Add(at), at-came+p.late, 100)
		p.taken++
	}
}

func (p *paced) letGo() { p.lane.held.Store(int64(p.held)) }

// A sender whose source is on time is late only because it waited: it is behind by the end less the time
// at which the record that Produce holds then was due. Once the next one is taken, by the end less the
// time at which that one was due. Whether its source is on time or late, a wait that it has made up for
// doesn't count.
func TestBehindIsWhatWaitingForTheBufferCost(t *testing.T) {
	const ms, sec = time.Millisecond, time.Second
	from := time.Unix(1_800_000_000, 0)
	always := func(hold time.Duration) func(time.Duration) time.Duration {
		return func(time.Duration) time.Duration { return hold }
	}
	once := func(taken, hold time.Duration) func(time.Duration) time.Duration {
		return func(at time.Duration) time.Duration {
			if at == taken {
				return hold
			}
			return 0
		}
	}
	short := func(at time.Duration) time.Duration {
		if at%(5*sec) == 0 {
			return 100 * ms
		}
		return 0
	}
	for _, c := range []struct {
		name             string
		end, every, late time.Duration
		hold             func(time.Duration) time.Duration
		want, later      time.Duration // while the record that is held then is the last, and after the next one
	}{
		{"one wait of 300 s, and on", 400 * sec, 100 * ms, 0, once(100*sec, 350*sec), 300 * sec, 299_900 * ms},
		{"waits of 11 s", 120 * sec, 100 * ms, 0, always(11 * sec), 119 * sec, 118_900 * ms},
		{"waits of 0.9 s", 120 * sec, 100 * ms, 0, always(900 * ms), 106_700 * ms, 106_600 * ms},
		{"a wait that began after the end", 120 * sec, 100 * ms, 0, once(121*sec, 5*sec), 0, 0},
		{"a wait over the end", 120 * sec, 100 * ms, 0, once(117*sec, 5*sec), 3 * sec, 2_900 * ms},
		{"the same, with a source 30 s late", 120 * sec, 100 * ms, 30 * sec, once(117*sec, 5*sec), 3 * sec, 3 * sec},
		{"a wait that was made up for", 120 * sec, 100 * ms, 0, once(60*sec, 5*sec), 0, 0},
		{"one that was made up for, with a source 30 s late", 120 * sec, 100 * ms, 30 * sec, once(60*sec, 5*sec), 0, 0},
		{"240 waits of 0.1 s, each made up for, with a source 20 s late", 1200 * sec, 100 * ms, 20 * sec, short, 0, 0},
		{"exactly 1 s", 120 * sec, 100 * ms, 0, once(119*sec, 5*sec), 0, 0},
		{"1.1 s, and then exactly 1 s", 120 * sec, 100 * ms, 0, once(118_900*ms, 5*sec), 1_100 * ms, 0},
		// A sender that took nothing for 1 s after its wait had nothing due. Less can be a pause of Understudy.
		{"a wait until 1 s before the end, with nothing due behind it", 120 * sec, 100 * sec, 0, once(100*sec, 19*sec), 0, 0},
		{"a wait until 0.9 s before the end", 120 * sec, 100 * sec, 0, once(100*sec, 19_100*ms), 18_200 * ms, 0},
		{"a wait until 2 s before the next, with a source 30 s late", 120 * sec, 10 * sec, 30 * sec, once(110*sec, 8*sec), 0, 0},
	} {
		p := &paced{s: NewStats(), topic: "docs", from: from, every: c.every, late: c.late, hold: c.hold}
		check := func(when string, by time.Duration) {
			t.Helper()
			want := Behind{Topic: "docs", By: by, OneSize: true}
			if by == 0 {
				want = Behind{}
			}
			if got := p.s.Behind(from.Add(c.end).Unix()); got != want {
				t.Errorf("%s, asked %s: %+v, want %+v", c.name, when, got, want)
			}
		}
		p.takeUntil(c.end)
		check("at the end", c.want)
		p.letGo()
		check("when Produce had let go", c.want)
		p.takeUntil(c.end + 100*sec)
		check("after the next record", c.later)
	}

	// Of two senders it is the one that is further behind, in whatever order they come.
	s := NewStats()
	images := &paced{s: s, topic: "images", from: from, every: 100 * ms, hold: once(110*sec, 12*sec)}
	docs := &paced{s: s, topic: "docs", from: from, every: 100 * ms, hold: once(117*sec, 5*sec)}
	for _, c := range []struct{ until, by time.Duration }{{120 * sec, 10 * sec}, {200 * sec, 9_900 * ms}} {
		images.takeUntil(c.until)
		docs.takeUntil(c.until)
		for range 20 { // the senders come out of a map, in another order each time
			if got, want := s.Behind(from.Unix()+120), (Behind{Topic: "images", By: c.by, OneSize: true}); got != want {
				t.Fatalf("two senders, asked at %v: %+v, want %+v", c.until, got, want)
			}
		}
	}
}

// A record that is stuck since the warmup isn't in the window, and it is the one that the size is about.
func TestBehindKnowsTheSizesSinceTheRunBegan(t *testing.T) {
	const ms, sec = time.Millisecond, time.Second
	from := time.Unix(1_800_000_000, 0)
	for _, c := range []struct {
		stuck   int
		oneSize bool
	}{{50_000, false}, {50, false}, {100, true}} {
		s := NewStats()
		s.sent(partitionKey{"docs", 0}, from.Add(-30*sec), 0, c.stuck) // Produce never lets go of it
		for i := range 1_200 {
			s.sent(partitionKey{"small", 0}, from.Add(time.Duration(i)*100*ms), 0, 100).held.Store(1)
		}
		if v := s.Volume(from.Unix(), from.Unix()+120, from.Add(time.Hour)); v.Sent.Records != 1_200 || v.Sizes.Largest != 100 {
			t.Errorf("the window has %d records, the largest of %d bytes; want 1200 of 100", v.Sent.Records, v.Sizes.Largest)
		}
		want := Behind{Topic: "docs", By: 150 * sec, OneSize: c.oneSize}
		if got := s.Behind(from.Unix() + 120); got != want {
			t.Errorf("one of %d bytes stuck, and all others have 100: %+v, want %+v", c.stuck, got, want)
		}
	}
}

// BenchmarkRecordAccounting is what one record costs in Stats and the Joiner: scheduled, sent, acknowledged
// and read back, at 100,000 a second.
func BenchmarkRecordAccounting(b *testing.B) {
	const ms = time.Millisecond
	r := newVolumeRig(100 * ms)
	from := time.Now()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		at, bytes := from.Add(time.Duration(i)*10*time.Microsecond), 100
		if i%111 == 0 {
			bytes = 50_000
		}
		r.s.scheduled(at)
		r.s.sent(partitionKey{"src", 0}, at, 0, bytes).held.Store(1)
		r.s.acked(at.Add(5*ms), at, bytes)
		r.j.Acked("dst", 0, int64(i), at, Source{Topic: "src", Offset: int64(i), Bytes: int64(bytes)})
		r.j.Read("dst", 0, int64(i), at.Add(6*ms))
	}
}
