package consume

import (
	"errors"
	"testing"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/hdr"
)

var base = time.Unix(1_795_985_000, 0)

// hdrNear: got is within HDR precision of want: never below it, at most 0.1% above.
func hdrNear(got, want float64) bool { return got >= want && got <= want*1.001 }

// In replay mode the observer doesn't use CreateTime: it counts each record and hands its
// topic, partition, offset and read time to the matcher, which reports the E2E back.
func TestKeyedModeHandsRecordsToTheMatcher(t *testing.T) {
	var got []string
	o := NewKeyedObserver(func(topic string, partition int32, offset int64, at time.Time) {
		got = append(got, topic)
		if partition != 2 || offset != 41 || at.IsZero() {
			t.Errorf("matcher got %s/%d@%d at %v", topic, partition, offset, at)
		}
	})
	o.OnFetchRecordBuffered(&kgo.Record{Topic: "t.replay", Partition: 2, Offset: 41, Timestamp: time.Now().Add(-time.Hour)})
	if len(got) != 1 || got[0] != "t.replay" {
		t.Fatalf("matcher calls = %v", got)
	}
	s := Summarize(o.Seconds(), 0, 1<<62)
	if s.Records != 1 || s.E2E.OK {
		t.Errorf("summary = %+v: the record counts, but CreateTime (an hour old) must not become an E2E", s)
	}
	o.RecordE2E(base.Add(300*time.Millisecond), 7*time.Millisecond)
	secs := o.Seconds()
	var l Latency
	for _, b := range secs {
		if b.Unix == base.Unix() {
			l = b.Latency()
		}
	}
	if !l.OK || l.N != 1 || !hdrNear(l.P50, 7) {
		t.Errorf("RecordE2E second = %+v", l)
	}
}

func TestRecordBucketsE2EBySecond(t *testing.T) {
	o := NewObserver()
	// Second 0: E2E of 10, 20, 30 ms. Second 1: 250 ms.
	for _, ms := range []int{10, 20, 30} {
		now := base.Add(500 * time.Millisecond)
		o.record(now.Add(-time.Duration(ms)*time.Millisecond), false, now)
	}
	now := base.Add(1500 * time.Millisecond)
	o.record(now.Add(-250*time.Millisecond), false, now)

	secs := o.Seconds()
	if len(secs) != 2 || secs[0].Unix != base.Unix() || secs[1].Unix != base.Unix()+1 {
		t.Fatalf("buckets = %+v", secs)
	}
	l := secs[0].Latency()
	// HDR with 3 significant figures reports the top of each value bucket: at most 0.1%
	// above the recorded value (20 ms -> 20.015).
	if !l.OK || l.N != 3 || !hdrNear(l.Min, 10) || !hdrNear(l.P50, 20) || !hdrNear(l.Max, 30) {
		t.Errorf("second 0 latency = %+v", l)
	}
	all := Summarize(secs, base.Unix(), base.Unix()+2)
	if all.Records != 4 || all.E2E.N != 4 || !hdrNear(all.E2E.Max, 250) {
		t.Errorf("summary = %+v", all)
	}
	// [from, to) excludes the second second.
	first := Summarize(secs, base.Unix(), base.Unix()+1)
	if first.Records != 3 || !hdrNear(first.E2E.Max, 30) {
		t.Errorf("window [0,1) = %+v", first)
	}
}

func TestNegativeAndLogAppendTimeAreCountedNotMeasured(t *testing.T) {
	o := NewObserver()
	now := base.Add(100 * time.Millisecond)
	o.record(now.Add(5*time.Millisecond), false, now) // stamped in our future
	o.record(now.Add(-3*time.Millisecond), true, now)
	s := Summarize(o.Seconds(), base.Unix(), base.Unix()+1)
	if s.Records != 2 || s.Negatives != 1 || s.LogAppendTime != 1 {
		t.Errorf("summary = %+v", s)
	}
	if s.E2E.OK {
		t.Errorf("no CreateTime record was measurable, yet E2E = %+v", s.E2E)
	}
}

func TestIdleWindowHasNoLatency(t *testing.T) {
	s := Summarize(nil, 0, 100)
	if s.E2E.OK || s.Records != 0 {
		t.Errorf("empty window = %+v", s)
	}
}

func TestBatchBytesIncludeTheHeader(t *testing.T) {
	o := NewObserver()
	now := base.Add(time.Millisecond)
	o.batch(kgo.FetchBatchMetrics{NumRecords: 3, CompressedBytes: 100}, now)
	o.batch(kgo.FetchBatchMetrics{NumRecords: 1, CompressedBytes: 40}, now)
	s := Summarize(o.Seconds(), base.Unix(), base.Unix()+1)
	// (100 + 61) + (40 + 61) = 262 bytes on the wire, as the broker counts them.
	if s.Batches != 2 || s.WireBytes != 262 {
		t.Errorf("summary = %+v", s)
	}
}

func TestFetchErrorsAreRecorded(t *testing.T) {
	o := NewObserver()
	o.fetchError(errors.New("NOT_LEADER_FOR_PARTITION"), base)
	if s := Summarize(o.Seconds(), base.Unix(), base.Unix()+1); s.FetchErrors != 1 || o.LastError() != "NOT_LEADER_FOR_PARTITION" {
		t.Errorf("summary = %+v, last error %q", s, o.LastError())
	}
}

func TestSecondsReturnsCopies(t *testing.T) {
	o := NewObserver()
	o.record(base, false, base.Add(time.Millisecond))
	secs := o.Seconds()
	o.record(base, false, base.Add(2*time.Millisecond))
	if secs[0].Records != 1 || secs[0].Latency().N != 1 {
		t.Errorf("a later record changed an earlier copy: %+v", secs[0])
	}
}

// A run keeps every second until it ends, so finished seconds hold their E2E histogram
// packed. Results must be exactly those of plain histograms, including a late value for a
// second already packed (E2E is recorded when a read is matched to its ack, which can come
// after the read).
func TestObserverPacksFinishedSeconds(t *testing.T) {
	o := NewKeyedObserver(func(string, int32, int64, time.Time) {})
	want := hdrhistogram.New(1, maxE2EMicros, 3)
	const n = 60
	for sec := int64(0); sec < n; sec++ {
		for i := int64(0); i < 200; i++ {
			d := time.Duration(1000+sec*37+i*11) * time.Microsecond
			o.RecordE2E(base.Add(time.Duration(sec)*time.Second), d)
			_ = want.RecordValue(d.Microseconds())
		}
	}
	// The last hdr.PackAfter seconds stay live: values for them may still come.
	live := hdrhistogram.New(1, maxE2EMicros, 3).ByteSize()
	for sec := int64(n - hdr.PackAfter); sec < n; sec++ {
		if got := o.secs[base.Unix()+sec].hist.Size(); got != live {
			t.Errorf("second %d of %d holds %d bytes, want it live (%d)", sec, n, got, live)
		}
	}
	o.RecordE2E(base.Add(5*time.Second), 7*time.Second)
	_ = want.RecordValue(7_000_000)

	held := 0
	for _, b := range o.secs {
		held += b.hist.Size()
	}
	// Live: those seconds plus the unpacked late one, at 188 KB each.
	if limit := (hdr.PackAfter+2)*live + n*8<<10; held > limit {
		t.Errorf("%d seconds hold %d KB of histograms, want at most %d KB", n, held>>10, limit>>10)
	}
	got := Summarize(o.Seconds(), base.Unix(), base.Unix()+n)
	if got.E2E != hdr.LatencyOf(want) {
		t.Errorf("E2E over packed seconds = %+v, want %+v", got.E2E, hdr.LatencyOf(want))
	}
	if l := o.Seconds()[5].Latency(); l.N != 201 || l.Max != hdr.LatencyOf(want).Max {
		t.Errorf("second 5 (packed, then a late value) = %+v, want 201 values up to %v ms", l, hdr.LatencyOf(want).Max)
	}
}
