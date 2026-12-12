package run

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// No-loss fails on anything lost, duplicated or reordered. Records the observer never
// reached are unknown, not lost, so they make it inconclusive; so does checking nothing.
// Failed sends and records left unsent at a step end are reported but are not losses.
func TestJudgeNoLoss(t *testing.T) {
	for _, c := range []struct {
		name         string
		l            replay.Ledger
		status, want string
	}{
		{"clean", replay.Ledger{Matched: 5}, "pass", "✅ No records lost, duplicated or out of order within a partition (5 checked)."},
		{"lost", replay.Ledger{Matched: 4, Lost: 1}, "fail", "❌ No-loss failed: 1 lost, 0 duplicate or foreign, 0 out of order (5 checked)."},
		{"duplicate", replay.Ledger{Matched: 5, Foreign: 1}, "fail", "❌ No-loss failed: 0 lost, 1 duplicate or foreign, 0 out of order (5 checked)."},
		{"reordered", replay.Ledger{Matched: 5, OutOfOrder: 2}, "fail", "❌ No-loss failed: 0 lost, 0 duplicate or foreign, 2 out of order (5 checked)."},
		{"unread", replay.Ledger{Matched: 3, Unread: 2}, "inconclusive", "⚠️ No-loss: 2 of 5 acked records were not read back within 30s of the end; none was lost."},
		{"nothing acked", replay.Ledger{}, "inconclusive", "⚠️ No-loss: nothing was acked, so nothing was checked."},
	} {
		n := newNoLoss(c.l, 7, 9, 30*time.Second)
		if n.Status != c.status || n.Verdict != c.want {
			t.Errorf("%s: %s %q; want %s %q", c.name, n.Status, n.Verdict, c.status, c.want)
		}
		if l := c.l; n.Acked != l.Matched+l.Lost+l.Unread || n.Read != l.Matched || n.FailedSends != 7 || n.PastStepEnd != 9 {
			t.Errorf("%s: counts %+v from ledger %+v", c.name, n, l)
		}
	}
}

// run.json names the count for what it holds: records a step's senders took but never
// sent, due after the step ended or still waiting when it ended, not only those due past it.
func TestNoLossJSONNamesTheUnsentCount(t *testing.T) {
	b, err := json.Marshal(&NoLoss{PastStepEnd: 9})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"unsent_at_step_end":9`) {
		t.Errorf("no_loss JSON = %s; want \"unsent_at_step_end\":9", b)
	}
}

// The drain waits until the observer has read every partition up to its high watermark. A
// partition nothing landed in during the test (watermark = where the observer started)
// needs no read.
func TestDrainWaitsForEveryPartition(t *testing.T) {
	start := map[string]map[int32]int64{"t": {0: 10, 1: 5}}
	hwm := map[string]map[int32]int64{"t": {0: 20, 1: 5}}
	polls := 0
	readTo := func() map[string]map[int32]int64 {
		polls++
		if polls < 3 {
			return map[string]map[int32]int64{"t": {0: 19}}
		}
		return map[string]map[int32]int64{"t": {0: 20}}
	}
	if !drain(readTo, start, hwm, time.Second, time.Millisecond) || polls != 3 {
		t.Errorf("drain stopped after %d polls; want drained on the third", polls)
	}
	stuck := func() map[string]map[int32]int64 { return map[string]map[int32]int64{"t": {0: 19}} }
	t0 := time.Now()
	if drain(stuck, start, hwm, 50*time.Millisecond, time.Millisecond) {
		t.Error("an observer stuck one record short drained")
	}
	if took := time.Since(t0); took < 50*time.Millisecond || took > time.Second {
		t.Errorf("a stuck drain took %v; want about the 50 ms bound", took)
	}
}

// Preflight refuses no-loss if something else writes to the replayAs topics: their end
// offsets moved between two reads.
func TestEndsMoved(t *testing.T) {
	a := map[string]map[int32]int64{"t": {0: 10, 1: 5}, "u": {0: 1}}
	if m := endsMoved(a, a); len(m) != 0 {
		t.Errorf("unchanged ends moved: %q", m)
	}
	b := map[string]map[int32]int64{"t": {0: 10, 1: 7}, "u": {0: 1}}
	if m := endsMoved(a, b); !slices.Equal(m, []string{"t[1] 5 -> 7"}) {
		t.Errorf("endsMoved = %q; want [t[1] 5 -> 7]", m)
	}
}
