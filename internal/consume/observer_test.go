package consume

import (
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var base = time.Unix(1_795_985_000, 0)

// hdrNear: got is within HDR precision of want: never below it, at most 0.1% above.
func hdrNear(got, want float64) bool { return got >= want && got <= want*1.001 }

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
