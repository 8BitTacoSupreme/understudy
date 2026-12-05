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
	j.Acked("t", 0, 10, j0)                         // ack first
	j.Read("t", 0, 10, j0.Add(3*time.Millisecond))  // then read
	j.Read("t", 1, 10, j0.Add(9*time.Millisecond))  // read first (other partition, same offset)
	j.Acked("t", 1, 10, j0.Add(2*time.Millisecond)) // then ack
	j.Read("u", 0, 10, j0.Add(20*time.Millisecond)) // other topic, same partition and offset
	j.Acked("u", 0, 10, j0.Add(5*time.Millisecond))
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
	j.Read("t", 0, 1, j0)                      // foreign record
	j.Acked("t", 0, 2, j0)                     // never read
	j.Acked("t", 0, 3, j0.Add(50*time.Second)) // still young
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
	j.Acked("t", 0, 1, j0.Add(time.Millisecond))
	if len(*got) != 0 || j.Impossible() != 1 {
		t.Errorf("recorded %v, impossible %d; want nothing recorded and 1 impossible", *got, j.Impossible())
	}
}
