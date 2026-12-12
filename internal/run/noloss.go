package run

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// NoLoss is the no-loss test: every record the target acknowledged to Understudy's
// producer, looked for on the target by topic, partition and offset, never by content:
// looping repeats identical records (ADR-0004).
type NoLoss struct {
	Status  string `json:"status"` // pass, fail or inconclusive
	Verdict string `json:"verdict"`
	// Acked is every record the target acknowledged: each was read back, lost or unread.
	Acked int64 `json:"acked"`
	Read  int64 `json:"read"`
	// Lost: acked, and the observer read past its offset without seeing it.
	Lost int64 `json:"lost"`
	// Unread: acked, and the observer hadn't reached it when the drain ended. Not a loss.
	Unread int64 `json:"unread"`
	// Foreign: read on a replayAs topic and never acked: a duplicate or another writer's.
	Foreign int64 `json:"duplicate_or_foreign"`
	// OutOfOrder: landed after a record its source partition was sent later than.
	OutOfOrder int64 `json:"out_of_order"`
	// Not losses: sends that failed (keep-up counts them), and records a step's senders took
	// from the reader but never sent: due after it ended, or still waiting to be sent when it
	// ended. Records still queued in the reader when a step ended are counted nowhere.
	FailedSends int64 `json:"failed_sends"`
	PastStepEnd int64 `json:"unsent_at_step_end"`
	// The drain: the replayAs high watermarks after the last ack, whether the observer read
	// up to them within the bound, and how long it took.
	HighWatermarks map[string]map[int32]int64 `json:"high_watermarks"`
	Drained        bool                       `json:"drained"`
	DrainSeconds   float64                    `json:"drain_seconds"`
}

const (
	// noLossStill is how long preflight watches the replayAs end offsets: no-loss counts
	// every record on them, so nothing else may write to them.
	noLossStill = 3 * time.Second
	// noLossDrain bounds the wait for the observer to read up to the high watermarks.
	noLossDrain = 30 * time.Second
)

// checkTargetStill refuses the run if the replayAs end offsets move in noLossStill.
func (e *engine) checkTargetStill(ctx context.Context, adm *kadm.Client) error {
	a, err := endOffsets(ctx, adm, e.topics)
	if err == nil {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-time.After(noLossStill):
		}
	}
	var b map[string]map[int32]int64
	if err == nil {
		b, err = endOffsets(ctx, adm, e.topics)
	}
	if err == nil {
		if moved := endsMoved(a, b); len(moved) > 0 {
			err = fmt.Errorf("no-loss: the replayAs end offsets moved in %v (%s): something else writes to them; stop it, or set tests.noLoss.enabled: false to run anyway",
				noLossStill, strings.Join(moved, ", "))
		}
	}
	if err != nil {
		e.check("no-loss target", "fail", "%v", err)
		return err
	}
	e.check("no-loss target", "pass", "the replayAs end offsets held still for %v", noLossStill)
	return nil
}

// noLoss runs at the end of the tests: it waits for every buffered record's ack, reads the
// replayAs high watermarks, gives the observer up to noLossDrain to read up to them, and
// counts the joiner's ledger.
func (e *engine) noLoss(ctx context.Context, s *session) *NoLoss {
	fctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	if err := s.prod.Flush(fctx); err != nil {
		e.r.Notes = append(e.r.Notes, "no-loss: producer flush: "+err.Error())
	}
	cancel()
	kc, err := kgo.NewClient(slices.Concat(e.conn, []kgo.Opt{kgo.ClientID("understudy-noloss")})...)
	var hwm map[string]map[int32]int64
	if err == nil {
		hwm, err = endOffsets(ctx, kadm.NewClient(kc), e.topics)
		kc.Close()
	}
	if err != nil {
		return &NoLoss{Status: "inconclusive", Verdict: "⚠️ No-loss: the replayAs high watermarks couldn't be read: " + err.Error()}
	}
	t0 := time.Now()
	drained := drain(s.j.ReadTo, s.start, hwm, noLossDrain, 100*time.Millisecond)
	took := time.Since(t0)
	s.j.Sweep(time.Now(), 0)
	n := newNoLoss(s.j.Ledger(), s.stats.Window(0, 1<<62).Failed, s.prod.PastStepEnd(), noLossDrain)
	n.HighWatermarks, n.Drained, n.DrainSeconds = hwm, drained, took.Seconds()
	e.logf("no-loss: %s", n.Verdict)
	return n
}

// newNoLoss counts the ledger and judges it. bound is how long the drain waited.
func newNoLoss(l replay.Ledger, failed, pastEnd int64, bound time.Duration) *NoLoss {
	n := &NoLoss{Acked: l.Matched + l.Lost + l.Unread, Read: l.Matched, Lost: l.Lost, Unread: l.Unread,
		Foreign: l.Foreign, OutOfOrder: l.OutOfOrder, FailedSends: failed, PastStepEnd: pastEnd}
	switch {
	case n.Lost > 0 || n.Foreign > 0 || n.OutOfOrder > 0:
		n.Status = "fail"
		n.Verdict = fmt.Sprintf("❌ No-loss failed: %d lost, %d duplicate or foreign, %d out of order (%d checked).",
			n.Lost, n.Foreign, n.OutOfOrder, n.Acked)
	case n.Acked == 0:
		n.Status, n.Verdict = "inconclusive", "⚠️ No-loss: nothing was acked, so nothing was checked."
	case n.Unread > 0:
		n.Status = "inconclusive"
		n.Verdict = fmt.Sprintf("⚠️ No-loss: %d of %d acked records were not read back within %v of the end; none was lost.",
			n.Unread, n.Acked, bound)
	default:
		n.Status = "pass"
		n.Verdict = fmt.Sprintf("✅ No records lost, duplicated or out of order within a partition (%d checked).", n.Acked)
	}
	return n
}

// drain polls readTo every poll until the observer has read each partition in hwm up to its
// watermark, or bound passes. start is where the observer began.
func drain(readTo func() map[string]map[int32]int64, start, hwm map[string]map[int32]int64, bound, poll time.Duration) bool {
	for end := time.Now().Add(bound); ; time.Sleep(poll) {
		at := readTo()
		behind := false
		for t, ps := range hwm {
			for p, w := range ps {
				if max(at[t][p], start[t][p]) < w {
					behind = true
				}
			}
		}
		if !behind {
			return true
		}
		if time.Now().After(end) {
			return false
		}
	}
}

// endsMoved lists the partitions whose end offset differs from a to b.
func endsMoved(a, b map[string]map[int32]int64) []string {
	var out []string
	for t, ps := range b {
		for p, off := range ps {
			if was := a[t][p]; was != off {
				out = append(out, fmt.Sprintf("%s[%d] %d -> %d", t, p, was, off))
			}
		}
	}
	slices.Sort(out)
	return out
}
