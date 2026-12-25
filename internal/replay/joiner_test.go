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

// D3: shadow sends a record's copies together, so in a target partition copy 1 of offset
// 10 lands before copy 0 of offset 11. Each copy on its own is in order; mirror's (copy,
// offset) order counts it out of order. Per copy, a copy's own swap still counts.
func TestJoinerOrdersEachCopyOnItsOwn(t *testing.T) {
	s0 := func(copy, off int64) Source { return Source{Topic: "s", Partition: 0, Copy: copy, Offset: off} }
	ack := func(j *Joiner, srcs ...Source) int64 {
		for i, src := range srcs {
			j.Acked("t", 0, int64(i), j0, src)
		}
		return j.Ledger().OutOfOrder
	}
	together := []Source{s0(0, 10), s0(1, 10), s0(0, 11), s0(1, 11)}
	shadow, _ := newTestJoiner()
	shadow.OrderPerCopy()
	if got := ack(shadow, together...); got != 0 {
		t.Errorf("per copy, copies sent together: out of order = %d; want 0", got)
	}
	mirror, _ := newTestJoiner()
	if got := ack(mirror, together...); got != 1 {
		t.Errorf("mirror, copies sent together: out of order = %d; want 1 (copy 0 of 11 after copy 1 of 10)", got)
	}
	// Every offset's copies land in copy order, so only a key per copy sees copy 0's swap.
	// Mirror's order would count 2: copy 0's 10, and copy 1's 11 after copy 2's 10.
	swapped, _ := newTestJoiner()
	swapped.OrderPerCopy()
	if got := ack(swapped, s0(0, 11), s0(0, 10), s0(1, 10), s0(2, 10), s0(1, 11), s0(2, 11)); got != 1 {
		t.Errorf("per copy, copy 0's 11 landed before its 10: out of order = %d; want 1", got)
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

// Two acks at one offset: the log was truncated after the first (acks 1, or an unclean
// leader election) and the offset written again. The first record is gone: it is lost, not
// silently replaced by the second.
func TestJoinerCountsAReusedOffsetsFirstAckLost(t *testing.T) {
	j, _ := newTestJoiner()
	j.Acked("t", 0, 10, j0, Source{Topic: "s", Offset: 1})
	j.Acked("t", 0, 10, j0.Add(time.Second), Source{Topic: "s", Offset: 2})
	j.Read("t", 0, 10, j0.Add(2*time.Second))
	j.Sweep(j0.Add(3*time.Second), 0)
	if want, got := (Ledger{Matched: 1, Lost: 1}), j.Ledger(); got != want {
		t.Errorf("ledger = %+v; want %+v (the first ack's record lost, the second's read)", got, want)
	}
}

// Retention can delete records before the observer reads them, and the observer then
// resumes at the log start, past them. An acked record below the log start expired: the
// cluster stored it and deleted it as configured, so it is not lost. One at or above the
// log start that the observer read past is still lost. A partition the log starts aren't
// given for expires nothing.
func TestJoinerExpireTellsRetentionFromLoss(t *testing.T) {
	j, _ := newTestJoiner()
	for off := int64(20); off <= 32; off++ {
		j.Acked("t", 0, off, j0, Source{})
	}
	j.Read("t", 0, 30, j0.Add(time.Second)) // the first read after resuming at the log start, 30
	j.Read("t", 0, 32, j0.Add(time.Second)) // past 31: lost
	j.Acked("t", 1, 5, j0, Source{})        // t[1]'s log start is 0: never read, so unread
	j.Acked("u", 0, 3, j0, Source{})        // no log start given for u: unread
	j.Acked("t", 2, 7, j0, Source{})        // at t[2]'s log start, 7: still there, so unread
	if n := j.Expire(map[string]map[int32]int64{"t": {0: 30, 1: 0, 2: 7}}); n != 10 {
		t.Errorf("Expire = %d; want 10 (t[0]@20..29)", n)
	}
	j.Sweep(j0.Add(2*time.Second), 0)
	if want, got := (Ledger{Matched: 2, Lost: 1, Unread: 3, Expired: 10}), j.Ledger(); got != want {
		t.Errorf("ledger = %+v; want %+v", got, want)
	}
	if _, missed := j.Totals(); missed != 14 {
		t.Errorf("totals missed %d; want 14 (1 lost, 3 unread, 10 expired: none was read)", missed)
	}
}

// AckedTo is, per partition, one past the highest offset acked. With acks 1 the leader acks
// before its followers have the record, so the high watermark can trail what was acked:
// the drain waits for the acked offsets too.
func TestJoinerAckedTo(t *testing.T) {
	j, _ := newTestJoiner()
	j.Acked("t", 0, 7, j0, Source{})
	j.Acked("t", 0, 3, j0, Source{})
	j.Read("u", 1, 0, j0) // read first, then acked: still acked
	j.Acked("u", 1, 0, j0, Source{})
	got := j.AckedTo()
	if len(got) != 2 || len(got["t"]) != 1 || got["t"][0] != 8 || got["u"][1] != 1 {
		t.Errorf("AckedTo = %v; want t[0]=8, u[1]=1", got)
	}
}
