package replay

import (
	"testing"
	"time"
)

type sample struct {
	at  time.Time
	e2e time.Duration
}

func newTestJoiner() (*Joiner, *[]sample) {
	var got []sample
	return NewJoiner(func(at time.Time, d time.Duration) { got = append(got, sample{at, d}) }), &got
}

var j0 = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

// The observer can read a record before the producer's ack for it arrives; E2E is the
// same either way: read time minus send time.
func TestJoinerMatchesInEitherOrder(t *testing.T) {
	j, got := newTestJoiner()
	j.Acked("t", 0, 10, j0, Source{})                         // ack first
	j.Read("t", 0, 10, j0.Add(3*time.Millisecond))            // then read
	j.Read("t", 1, 10, j0.Add(9*time.Millisecond))            // read first (other partition, same offset)
	j.Acked("t", 1, 10, j0.Add(2*time.Millisecond), Source{}) // then ack
	j.Read("u", 0, 10, j0.Add(20*time.Millisecond))           // other topic, same partition and offset
	j.Acked("u", 0, 10, j0.Add(5*time.Millisecond), Source{})
	want := []sample{
		{j0.Add(3 * time.Millisecond), 3 * time.Millisecond},
		{j0.Add(9 * time.Millisecond), 7 * time.Millisecond},
		{j0.Add(20 * time.Millisecond), 15 * time.Millisecond},
	}
	if len(*got) != len(want) {
		t.Fatalf("got %v, want %v", *got, want)
	}
	for i := range want {
		if (*got)[i] != want[i] {
			t.Errorf("sample %d = %v, want %v", i, (*got)[i], want[i])
		}
	}
	if s, r := j.Pending(); s != 0 || r != 0 {
		t.Errorf("pending after every match = %d sent, %d read; want 0, 0", s, r)
	}
}

// Records nobody matches are evicted and counted: a read with no send is a record someone
// else wrote to the target topic; a send never read is a record the observer missed.
func TestJoinerSweepCountsTheUnmatched(t *testing.T) {
	j, got := newTestJoiner()
	j.Read("t", 0, 1, j0)                                // foreign record
	j.Acked("t", 0, 2, j0, Source{})                     // never read
	j.Acked("t", 0, 3, j0.Add(50*time.Second), Source{}) // still young
	foreign, missed := j.Sweep(j0.Add(70*time.Second), time.Minute)
	if foreign != 1 || missed != 1 {
		t.Errorf("sweep = %d foreign, %d missed; want 1, 1", foreign, missed)
	}
	if s, r := j.Pending(); s != 1 || r != 0 {
		t.Errorf("after the sweep %d sent, %d read are pending; want 1, 0 (the young one stays)", s, r)
	}
	j.Read("t", 0, 3, j0.Add(71*time.Second))
	if len(*got) != 1 || (*got)[0].e2e != 21*time.Second {
		t.Errorf("the young record must still match: %v", *got)
	}
	f, m := j.Totals()
	if f != 1 || m != 1 {
		t.Errorf("totals = %d foreign, %d missed", f, m)
	}
}

// A read before its send is impossible on one clock, so it is counted, never recorded.
func TestJoinerCountsReadsBeforeSends(t *testing.T) {
	j, got := newTestJoiner()
	j.Read("t", 0, 1, j0)
	j.Acked("t", 0, 1, j0.Add(time.Millisecond), Source{})
	if len(*got) != 0 || j.Impossible() != 1 {
		t.Errorf("recorded %v, impossible %d; want nothing recorded and 1 impossible", *got, j.Impossible())
	}
}

// Out of order: in a target partition, a record landed after one its source partition sent
// later. Sent order is (copy, source offset): the copy number counts passes across steps, so
// a new pass or step is not a reorder, and different source partitions are never compared.
func TestJoinerCountsOutOfOrderBySendOrder(t *testing.T) {
	j, _ := newTestJoiner()
	s0 := func(copy, off int64) Source { return Source{Topic: "s", Partition: 0, Copy: copy, Offset: off} }
	j.Acked("t", 0, 10, j0, s0(0, 100))
	j.Acked("t", 0, 11, j0, s0(0, 101))
	j.Acked("t", 0, 12, j0, s0(0, 104))
	j.Acked("t", 0, 13, j0, s0(0, 102))                                   // sent before 104, landed after it
	j.Acked("t", 0, 14, j0, s0(0, 103))                                   // so was this one
	j.Acked("t", 0, 15, j0, Source{Topic: "s", Partition: 1, Offset: 7})  // another source partition
	j.Acked("t", 1, 0, j0, s0(0, 101))                                    // another target partition
	j.Acked("t", 0, 16, j0, s0(1, 100))                                   // the next copy starts the window again
	j.Acked("t", 0, 17, j0, Source{Topic: "u", Partition: 0, Offset: 50}) // another source topic
	if got := j.Ledger().OutOfOrder; got != 2 {
		t.Errorf("out of order = %d; want 2 (102 and 103 after 104 in t[0])", got)
	}
}

// The ledger tells an acked record the observer read past without seeing (lost) from one
// it never got to (unread). Lost needs no age: the observer reads a partition in order, so
// once it is past an offset that record will never come. An unread record is kept until it
// is old, because the observer may just be behind.
func TestJoinerLedgerTellsLostFromUnread(t *testing.T) {
	j, _ := newTestJoiner()
	j.Acked("t", 0, 10, j0.Add(70*time.Second), Source{})
	j.Read("t", 0, 11, j0.Add(70*time.Second)) // past offset 10: it is lost, young as it is
	j.Acked("t", 0, 20, j0.Add(70*time.Second), Source{})
	j.Acked("t", 1, 5, j0, Source{}) // old, and t[1] was never read: unread
	j.Read("t", 2, 30, j0)           // old read, never acked: foreign
	j.Acked("t", 3, 7, j0, Source{}) // matched
	j.Read("t", 3, 7, j0.Add(time.Millisecond))
	if _, missed := j.Sweep(j0.Add(71*time.Second), time.Minute); missed != 2 {
		t.Errorf("sweep missed %d; want 2 (one lost, one unread)", missed)
	}
	want := Ledger{Matched: 1, Lost: 1, Unread: 1, Foreign: 1}
	if got := j.Ledger(); got != want {
		t.Errorf("ledger = %+v; want %+v", got, want)
	}
	if s, r := j.Pending(); s != 1 || r != 1 {
		t.Errorf("pending = %d acked, %d read; want 1, 1 (t[0]@20 waits; the read of t[0]@11 waits for its ack)", s, r)
	}
}

// ReadTo is how far the observer has read each partition: the next offset it will read.
func TestJoinerReadTo(t *testing.T) {
	j, _ := newTestJoiner()
	j.Read("t", 0, 3, j0)
	j.Read("t", 0, 7, j0)
	j.Read("u", 2, 0, j0)
	got := j.ReadTo()
	if len(got) != 2 || got["t"][0] != 8 || got["u"][2] != 1 {
		t.Errorf("ReadTo = %v; want t[0]=8, u[2]=1", got)
	}
}
