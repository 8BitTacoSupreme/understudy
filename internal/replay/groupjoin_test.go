package replay

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

// newGroupJoiner is newTestJoiner plus a group recorder that captures the group's samples.
// limit 0 keeps maxGroupHeld.
func newGroupJoiner(limit int) (j *Joiner, obs, grp *[]sample) {
	j, obs = newTestJoiner()
	var g []sample
	j.SetGroupRecorder(func(at time.Time, d time.Duration) { g = append(g, sample{at, d}) })
	if limit > 0 {
		j.g.limit = limit
	}
	j.g.now = func() time.Time { return j0 } // timing starts at j0, on the tests' clock
	return j, obs, &g
}

// An ack of a record sent before timing started is an earlier step's, acked late: never
// held, refused, matched or missed. A read of it is dropped, or waits in early, which is
// never missed and is emptied at the stop.
func TestJoinerGroupSkipsAcksSentBeforeStart(t *testing.T) {
	j, _, grp := newGroupJoiner(0)
	j.StartGroupTiming()
	j.Acked("t", 0, 10, j0.Add(-ms(1)), Source{}) // the last step's, acked after the start
	j.Acked("t", 2, 30, j0.Add(-ms(2)), Source{}) // the last step's; the group reset past it
	j.g.mu.Lock()
	held := len(j.g.held)
	j.g.mu.Unlock()
	if held != 0 {
		t.Errorf("held %d after an ack sent before the start, want 0", held)
	}
	j.GroupRead("t", 0, 10, j0.Add(ms(2)))        // read after that ack: below ackedTo
	j.GroupRead("t", 1, 20, j0.Add(ms(1)))        // read before its late ack: waits in early
	j.Acked("t", 1, 20, j0.Add(-ms(5)), Source{}) // the last step's, so it never matches
	j.Acked("t", 0, 11, j0, Source{})             // this step's
	j.GroupRead("t", 0, 11, j0.Add(ms(3)))
	wantSamples(t, "group", grp, []sample{{j0.Add(ms(3)), ms(3)}})
	// Only the read of 1/20 waits: the barrier sits after the ackedTo advance, so the read of
	// 0/10 was dropped as below ackedTo.
	j.g.mu.Lock()
	early := len(j.g.early)
	j.g.mu.Unlock()
	if early != 1 {
		t.Errorf("early %d before Stop, want 1: the read of 0/10 is below ackedTo", early)
	}
	if got := j.StopGroupTiming(); got != (GroupTiming{}) {
		t.Errorf("Stop = %+v, want zero: the last step's acks are never this step's missed", got)
	}
}

// A Stop racing an in-flight read or ack leaves timed true with the maps nil: both must
// return, not write to a nil map (a panic in kgo's fetch goroutine or the producer callback).
func TestJoinerGroupRacedStopHoldsNothing(t *testing.T) {
	j, _, grp := newGroupJoiner(0)
	j.g.timed.Store(true)
	j.GroupRead("t", 0, 1, j0)
	j.Acked("t", 0, 1, j0, Source{})
	if j.g.held != nil || j.g.early != nil || j.g.ackedTo != nil || len(*grp) != 0 {
		t.Errorf("held %v, early %v, ackedTo %v, samples %d; want nothing held",
			j.g.held, j.g.early, j.g.ackedTo, len(*grp))
	}
}

// NewJoiner's own clock starts the timing: a record sent an hour before is skipped, one sent
// after is held until the stop.
func TestJoinerGroupStartsOnTheWallClock(t *testing.T) {
	j, _ := newTestJoiner()
	j.SetGroupRecorder(func(time.Time, time.Duration) {})
	j.StartGroupTiming()
	now := time.Now()
	j.Acked("t", 0, 1, now.Add(-time.Hour), Source{})
	j.Acked("t", 0, 2, now.Add(time.Millisecond), Source{})
	if got := j.StopGroupTiming(); got.Missed != 1 {
		t.Errorf("Stop = %+v, want missed 1: only the record sent after the start", got)
	}
}

// run.json's consumer.max_held states the cap the joiner really has.
func TestNewJoinerCapsTheGroupAtMaxGroupHeld(t *testing.T) {
	if MaxGroupHeld != 1_000_000 {
		t.Errorf("MaxGroupHeld = %d, want 1000000", MaxGroupHeld)
	}
	if got := NewJoiner(nil).g.limit; got != MaxGroupHeld {
		t.Errorf("NewJoiner's group limit = %d, want MaxGroupHeld (%d)", got, MaxGroupHeld)
	}
}

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func wantSamples(t *testing.T, who string, got *[]sample, want []sample) {
	t.Helper()
	if !reflect.DeepEqual(*got, want) {
		t.Errorf("%s samples = %v, want %v", who, *got, want)
	}
}

// The group can read a record before its ack arrives; its E2E is the same either way, and
// the observer's matches are untouched.
func TestJoinerGroupMatchesInEitherOrder(t *testing.T) {
	j, obs, grp := newGroupJoiner(0)
	j.StartGroupTiming()
	j.Acked("t", 0, 10, j0, Source{})
	j.Read("t", 0, 10, j0.Add(ms(3)))
	j.GroupRead("t", 0, 10, j0.Add(ms(4)))
	j.GroupRead("t", 1, 10, j0.Add(ms(9)))
	j.Acked("t", 1, 10, j0.Add(ms(2)), Source{})
	j.Read("t", 1, 10, j0.Add(ms(5)))
	wantSamples(t, "group", grp, []sample{{j0.Add(ms(4)), ms(4)}, {j0.Add(ms(9)), ms(7)}})
	wantSamples(t, "observer", obs, []sample{{j0.Add(ms(3)), ms(3)}, {j0.Add(ms(5)), ms(3)}})
	if m := j.Ledger().Matched; m != 2 {
		t.Errorf("Matched = %d, want 2 (the group's matches must not count for no-loss)", m)
	}
	if s, r := j.Pending(); s != 0 || r != 0 {
		t.Errorf("Pending = %d, %d; want 0, 0", s, r)
	}
	if got := j.StopGroupTiming(); got != (GroupTiming{}) {
		t.Errorf("Stop = %+v, want zero", got)
	}
}

// R3: the group's side never changes what the observer's side holds, counts or reports.
func TestJoinerGroupLeavesTheObserverAlone(t *testing.T) {
	script := func(j *Joiner, group bool) {
		if group {
			j.StartGroupTiming()
		}
		for off := int64(0); off <= 5; off++ {
			j.Acked("t", 0, off, j0, Source{})
		}
		for _, off := range []int64{0, 1, 2, 4} {
			j.Read("t", 0, off, j0.Add(ms(2)))
		}
		if group {
			for off := int64(0); off <= 5; off++ {
				j.GroupRead("t", 0, off, j0.Add(ms(3)))
			}
		}
	}
	a, aObs, _ := newGroupJoiner(0)
	b, bObs := newTestJoiner()
	script(a, true)
	script(b, false)
	wantSamples(t, "twin", aObs, *bObs)
	if a.Ledger() != b.Ledger() || !reflect.DeepEqual(a.ReadTo(), b.ReadTo()) ||
		!reflect.DeepEqual(a.AckedTo(), b.AckedTo()) || a.Impossible() != b.Impossible() {
		t.Errorf("observer state differs: ledger %+v vs %+v, readTo %v vs %v, ackedTo %v vs %v",
			a.Ledger(), b.Ledger(), a.ReadTo(), b.ReadTo(), a.AckedTo(), b.AckedTo())
	}
	as, ar := a.Pending()
	bs, br := b.Pending()
	if as != bs || ar != br {
		t.Errorf("Pending = %d, %d; twin %d, %d", as, ar, bs, br)
	}
	a.Sweep(j0.Add(time.Hour), 0)
	b.Sweep(j0.Add(time.Hour), 0)
	if a.Ledger() != b.Ledger() {
		t.Errorf("after Sweep: ledger %+v, twin %+v", a.Ledger(), b.Ledger())
	}
	if l := a.Ledger(); l.Lost != 1 || l.Unread != 1 {
		t.Errorf("after Sweep Lost %d, Unread %d; want 1, 1", l.Lost, l.Unread)
	}
}

// R4: outside a timed span the group holds nothing, and a stop empties what a span held.
func TestJoinerGroupUntimedHoldsNothing(t *testing.T) {
	j, _, grp := newGroupJoiner(0)
	pass := func(label string, off int64) {
		t.Helper()
		j.Acked("t", 0, off, j0, Source{})
		j.GroupRead("t", 0, off, j0.Add(ms(1)))
		j.GroupRead("t", 0, off+100, j0.Add(ms(1)))
		j.Read("t", 0, off, j0.Add(ms(1)))
		if j.g.held != nil || j.g.early != nil {
			t.Errorf("%s: held %v, early %v; want both nil", label, j.g.held, j.g.early)
		}
		if len(*grp) != 0 {
			t.Errorf("%s: the group recorded %v while not timed", label, *grp)
		}
		if s, r := j.Pending(); s != 0 || r != 0 {
			t.Errorf("%s: Pending = %d, %d; want 0, 0", label, s, r)
		}
	}
	pass("never started", 0)
	j.StartGroupTiming()
	j.GroupRead("t", 0, 50, j0)
	j.StopGroupTiming()
	*grp = nil
	pass("after a stop", 1)
}

// R4, S5: the cap counts held and early together, and a refusal is counted.
func TestJoinerGroupCap(t *testing.T) {
	t.Run("acks fill held", func(t *testing.T) {
		j, _, grp := newGroupJoiner(3)
		j.StartGroupTiming()
		for off := int64(0); off < 5; off++ {
			j.Acked("t", 0, off, j0, Source{})
		}
		if len(j.g.held) != 3 || j.g.refusedAcks != 2 {
			t.Fatalf("held %d, refusedAcks %d; want 3, 2", len(j.g.held), j.g.refusedAcks)
		}
		j.GroupRead("t", 0, 3, j0.Add(ms(1)))
		j.GroupRead("t", 0, 4, j0.Add(ms(1)))
		if len(j.g.early) != 0 {
			t.Errorf("early = %v; reads of refused acks are below ackedTo and must be dropped", j.g.early)
		}
		j.GroupRead("t", 0, 0, j0.Add(ms(2)))
		if len(j.g.held) != 2 || len(*grp) != 1 {
			t.Errorf("held %d, samples %d; want 2, 1", len(j.g.held), len(*grp))
		}
		j.Acked("t", 0, 5, j0, Source{})
		if len(j.g.held) != 3 {
			t.Errorf("held %d after ack 5; want 3 (a match freed room)", len(j.g.held))
		}
		j.GroupRead("t", 0, 5, j0.Add(ms(3)))
		if len(*grp) != 2 {
			t.Errorf("samples %d; want 2", len(*grp))
		}
		got := j.StopGroupTiming()
		if got != (GroupTiming{Missed: 4, CapReached: true}) {
			t.Errorf("Stop = %+v; want Missed 4, CapReached", got)
		}
		if j.g.held != nil || j.g.early != nil {
			t.Errorf("after Stop held %v, early %v; want nil", j.g.held, j.g.early)
		}
	})
	t.Run("reads fill early, then an ack and a read are refused", func(t *testing.T) {
		j, _, _ := newGroupJoiner(3)
		j.StartGroupTiming()
		for off := int64(10); off <= 12; off++ {
			j.GroupRead("t", 0, off, j0.Add(ms(1)))
		}
		j.Acked("t", 0, 9, j0, Source{})
		j.GroupRead("t", 0, 13, j0.Add(ms(1)))
		if j.g.refusedAcks != 1 || j.g.refusedReads != 1 || len(j.g.early) != 3 {
			t.Fatalf("refusedAcks %d, refusedReads %d, early %d; want 1, 1, 3",
				j.g.refusedAcks, j.g.refusedReads, len(j.g.early))
		}
		for off := int64(10); off <= 12; off++ {
			j.Acked("t", 0, off, j0, Source{})
		}
		if got := j.StopGroupTiming(); got != (GroupTiming{Missed: 1, CapReached: true}) {
			t.Errorf("Stop = %+v; want Missed 1, CapReached", got)
		}
	})
	t.Run("reads alone reach the cap", func(t *testing.T) {
		j, _, grp := newGroupJoiner(3)
		j.StartGroupTiming()
		for off := int64(10); off <= 13; off++ {
			j.GroupRead("t", 0, off, j0.Add(ms(1)))
		}
		for off := int64(10); off <= 12; off++ {
			j.Acked("t", 0, off, j0, Source{})
		}
		if len(*grp) != 3 {
			t.Errorf("samples %d; want 3", len(*grp))
		}
		if got := j.StopGroupTiming(); got != (GroupTiming{Missed: 0, CapReached: true}) {
			t.Errorf("Stop = %+v; want Missed 0, CapReached", got)
		}
	})
}

// Review Focus 1: a rebalance that re-reads from the last commit must not give a second E2E.
func TestJoinerGroupDropsReadsBelowAckedTo(t *testing.T) {
	j, _, grp := newGroupJoiner(0)
	for off := int64(0); off < 5; off++ {
		j.Acked("t", 0, off, j0, Source{})
		j.Read("t", 0, off, j0.Add(ms(1)))
	}
	j.StartGroupTiming()
	j.GroupRead("t", 0, 3, j0.Add(ms(2)))
	if len(j.g.early) != 0 || len(*grp) != 0 {
		t.Errorf("read 3 below ackedTo: early %d, samples %d; want 0, 0", len(j.g.early), len(*grp))
	}
	j.GroupRead("t", 0, 5, j0.Add(ms(2)))
	if len(j.g.early) != 1 {
		t.Errorf("read 5 (= ackedTo): early %d; want 1", len(j.g.early))
	}
	j.Acked("t", 0, 5, j0, Source{})
	if len(j.g.early) != 0 || len(*grp) != 1 {
		t.Errorf("ack 5: early %d, samples %d; want 0, 1", len(j.g.early), len(*grp))
	}
	j.Acked("t", 0, 6, j0, Source{})
	j.GroupRead("t", 0, 6, j0.Add(ms(3)))
	j.GroupRead("t", 0, 6, j0.Add(ms(4)))
	if len(j.g.early) != 0 || len(*grp) != 2 {
		t.Errorf("read 6 twice: early %d, samples %d; want 0, 2", len(j.g.early), len(*grp))
	}
	j.GroupRead("t", 2, 0, j0.Add(ms(5)))
	if len(j.g.early) != 1 {
		t.Errorf("read of a never-acked partition: early %d; want 1", len(j.g.early))
	}
}

// Review Focus 2: another writer's record waits in early, never matches, never counts as missed.
func TestJoinerGroupForeignReadIsNotMissed(t *testing.T) {
	j, _, grp := newGroupJoiner(0)
	j.StartGroupTiming()
	j.GroupRead("t", 0, 7, j0)
	for off := int64(8); off <= 9; off++ {
		j.Acked("t", 0, off, j0, Source{})
		j.GroupRead("t", 0, off, j0.Add(ms(1)))
	}
	if len(*grp) != 2 {
		t.Errorf("samples %d; want 2", len(*grp))
	}
	if got := j.StopGroupTiming(); got != (GroupTiming{}) {
		t.Errorf("Stop = %+v; want zero", got)
	}
	if j.g.early != nil {
		t.Errorf("early = %v after Stop; want nil", j.g.early)
	}
}

func TestJoinerGroupStopThenStart(t *testing.T) {
	j, _, _ := newGroupJoiner(2)
	j.StartGroupTiming()
	j.Acked("t", 0, 0, j0, Source{})
	j.GroupRead("t", 0, 9, j0)
	j.Acked("t", 0, 1, j0, Source{})
	j.Acked("t", 0, 2, j0, Source{})
	if got := j.StopGroupTiming(); got != (GroupTiming{Missed: 3, CapReached: true}) {
		t.Errorf("step 1 Stop = %+v; want Missed 3, CapReached", got)
	}
	j.StartGroupTiming()
	j.GroupRead("t", 0, 0, j0)
	if len(j.g.early) != 0 {
		t.Errorf("step 2: read 0 is below the copied ackedTo (3) but early = %v", j.g.early)
	}
	j.Acked("t", 0, 9, j0, Source{})
	if got := j.StopGroupTiming(); got != (GroupTiming{Missed: 1}) {
		t.Errorf("step 2 Stop = %+v; want Missed 1, no cap (the stop emptied early and the counts)", got)
	}
}

func TestJoinerGroupNegativeIsImpossible(t *testing.T) {
	j, _, grp := newGroupJoiner(0)
	j.StartGroupTiming()
	j.GroupRead("t", 0, 1, j0)
	j.Acked("t", 0, 1, j0.Add(ms(1)), Source{})
	if len(*grp) != 0 {
		t.Errorf("recorded %v; want nothing", *grp)
	}
	if got := j.StopGroupTiming(); got != (GroupTiming{Impossible: 1}) {
		t.Errorf("Stop = %+v; want Impossible 1", got)
	}
}

// Review Focus 3: run under -race.
func TestJoinerGroupConcurrentReaders(t *testing.T) {
	const n = 20000
	j, obs, grp := newGroupJoiner(0)
	j.StartGroupTiming()
	at := func(i int) (int32, int64) { return int32(i % 2), int64(i / 2) }
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < n; i++ {
			p, off := at(i)
			j.Acked("t", p, off, j0, Source{})
		}
	}()
	for q := 0; q < 4; q++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := q * n / 4; i < (q+1)*n/4; i++ {
				p, off := at(i)
				j.GroupRead("t", p, off, j0.Add(ms(1)))
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < n; i++ {
			p, off := at(i)
			j.Read("t", p, off, j0.Add(ms(1)))
		}
	}()
	wg.Wait()
	if got := j.StopGroupTiming(); got != (GroupTiming{}) {
		t.Errorf("Stop = %+v; want zero", got)
	}
	if len(*grp) != n || len(*obs) != n {
		t.Errorf("samples: group %d, observer %d; want %d each", len(*grp), len(*obs), n)
	}
}
