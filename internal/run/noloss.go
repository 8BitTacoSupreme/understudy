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
	// Acked is every record the target acknowledged: each was read back, lost, unread or
	// expired.
	Acked int64 `json:"acked"`
	Read  int64 `json:"read"`
	// Lost: acked, and the observer read past its offset without seeing it, or its offset
	// was acked again (the log was truncated after the first ack).
	Lost int64 `json:"lost"`
	// Unread: acked, and the observer hadn't reached it when the drain ended. Not a loss.
	Unread int64 `json:"unread"`
	// Expired: acked, unread, and below the log start at the end: retention deleted it
	// before the observer read it. Not a loss.
	Expired int64 `json:"expired_by_retention"`
	// Foreign: read on a replayAs topic and never acked: a duplicate or another writer's,
	// or, if a send failed or the final flush didn't finish, maybe Understudy's own.
	Foreign int64 `json:"duplicate_or_foreign"`
	// OutOfOrder: landed after a record its source partition was sent later than.
	OutOfOrder int64 `json:"out_of_order"`
	// Not losses: sends that failed (keep-up counts them), and records a step's senders took
	// from the reader but never sent: due after it ended, or still waiting to be sent when it
	// ended. Records still queued in the reader when a step ended are counted nowhere.
	FailedSends int64 `json:"failed_sends"`
	PastStepEnd int64 `json:"unsent_at_step_end"`
	// The drain: the replayAs high watermarks after the last ack, whether the observer read
	// up to them and to every acked offset within the bound, and how long it took.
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
			err = targetMoved(moved)
		}
	}
	if err != nil {
		e.check("no-loss target", "fail", "%v", err)
		return err
	}
	e.check("no-loss target", "pass", "the replayAs end offsets held still for %v", noLossStill)
	return nil
}

// noLossCover is what no-loss's verdict says of the traffic it counted. The zero value is a run
// with a ladder: nothing more to say.
type noLossCover struct {
	clause string // follows the verdict's count
	reason string // why no-loss can't pass: nothing was acked around a broker loss
}

// noLossCovers is what no-loss counts in r, once broker-loss is over. Without a ladder only
// broker-loss sent anything, at 1x, and one that wasn't "not run" has a broker that left: a signal
// before the leave keeps no-loss from running.
func noLossCovers(r *Result) noLossCover {
	bl := r.BrokerLoss
	switch {
	case r.KeepUp != nil:
		return noLossCover{}
	case bl.Status == "not run": // first: a broker may have left all the same
		return noLossCover{clause: " at 1× traffic only; broker-loss didn't run", reason: "no broker loss was checked"}
	case bl.Sends.Acked == 0:
		return noLossCover{clause: fmt.Sprintf(" at 1× traffic only, none of them after broker %d left", *bl.LeftBroker),
			reason: fmt.Sprintf("no record was acked after broker %d left", *bl.LeftBroker)}
	}
	return noLossCover{clause: fmt.Sprintf(" at 1× traffic only, %d of them after broker %d left", bl.Sends.Acked, *bl.LeftBroker)}
}

// countNoLoss is engine.noLoss: a test replaces it to run mirror without a producer.
var countNoLoss = (*engine).noLoss

// noLoss runs at the end of the tests: it waits for every buffered record's ack, reads the
// replayAs high watermarks, gives the observer up to noLossDrain to read up to them and to
// every acked offset, expires what retention deleted unread, and counts the joiner's ledger.
// It sends nothing. c is what the verdict says of the traffic it counted.
func (e *engine) noLoss(ctx context.Context, s *session, c noLossCover) *NoLoss {
	fctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	ferr := s.prod.Flush(fctx)
	cancel()
	if ferr != nil {
		e.r.Notes = append(e.r.Notes, "no-loss: producer flush: "+ferr.Error())
	}
	kc, err := kgo.NewClient(slices.Concat(e.conn, []kgo.Opt{kgo.ClientID("understudy-noloss")})...)
	if err != nil {
		return &NoLoss{Status: "inconclusive", Verdict: "⚠️ No-loss: the replayAs high watermarks couldn't be read: " + err.Error()}
	}
	defer kc.Close()
	adm := kadm.NewClient(kc)
	hwm, err := endOffsets(ctx, adm, e.topics)
	if err != nil {
		return &NoLoss{Status: "inconclusive", Verdict: "⚠️ No-loss: the replayAs high watermarks couldn't be read: " + err.Error()}
	}
	t0 := time.Now()
	drained := drain(ctx, s.j.ReadTo, s.start, maxEnds(hwm, s.j.AckedTo()), noLossDrain, 100*time.Millisecond)
	took := time.Since(t0)
	// The observer resumes at the log start when retention deletes what it hasn't read, so
	// acked records below the log start expired: only the rest can be lost.
	logStart, err := startOffsets(ctx, adm, e.topics)
	if err != nil {
		return &NoLoss{Status: "inconclusive", Verdict: "⚠️ No-loss: the replayAs log-start offsets couldn't be read: " + err.Error(),
			HighWatermarks: hwm, Drained: drained, DrainSeconds: took.Seconds()}
	}
	s.j.Expire(logStart)
	s.j.Sweep(time.Now(), 0)
	n := newNoLoss(s.j.Ledger(), s.stats.Failed(), s.prod.PastStepEnd(), s.stats.TooLarge().Records, noLossDrain, drained, ferr == nil, c)
	n.HighWatermarks, n.Drained, n.DrainSeconds = hwm, drained, took.Seconds()
	e.logf("no-loss: %s", n.Verdict)
	return n
}

// newNoLoss counts the ledger and judges it. failed is the run's failed sends, tooLarge its
// records that were too large to send, bound how long the drain waited, drained whether the
// observer reached every partition's end within it, flushed whether every buffered record's
// ack came back before the count, and c what the ledger covers.
func newNoLoss(l replay.Ledger, failed, pastEnd, tooLarge int64, bound time.Duration, drained, flushed bool, c noLossCover) *NoLoss {
	n := &NoLoss{Acked: l.Matched + l.Lost + l.Unread + l.Expired, Read: l.Matched, Lost: l.Lost, Unread: l.Unread,
		Expired: l.Expired, Foreign: l.Foreign, OutOfOrder: l.OutOfOrder, FailedSends: failed, PastStepEnd: pastEnd}
	// A read with no ack is a duplicate or another writer's record only when every send's
	// outcome is known: a send that failed, or one whose ack the flush didn't wait for, may
	// have landed.
	var unknown []string
	if !flushed {
		unknown = append(unknown, "the final flush didn't finish")
	}
	if failed > 0 {
		unknown = append(unknown, fmt.Sprintf("%d %s failed", failed, agree(failed, "send", "sends")))
	}
	if c.clause != "" && failed > 0 {
		counted := fmt.Sprintf("%d failed sends aren't", failed)
		if failed == 1 {
			counted = "1 failed send isn't"
		}
		c.clause += "; " + counted + " counted"
	}
	// Last: added before the check above, this clause would bring in the failed sends after a ladder.
	if tooLarge > 0 {
		c.clause += fmt.Sprintf("; %d %s counted", tooLarge, agree(tooLarge, "record was too large to send and isn't", "records were too large to send and aren't"))
	}
	var why []string
	if c.reason != "" {
		why = append(why, c.reason)
	}
	if n.Foreign > 0 && len(unknown) > 0 {
		why = append(why, fmt.Sprintf("%d read with no ack may be Understudy's own %s (%s)", n.Foreign, agree(n.Foreign, "record", "records"), strings.Join(unknown, ", ")))
	}
	if n.Unread > 0 {
		why = append(why, fmt.Sprintf("%d of %d acked records %s not read back within %v of the end", n.Unread, n.Acked, agree(n.Unread, "was", "were"), bound))
	}
	if n.Expired > 0 {
		why = append(why, fmt.Sprintf("retention deleted %d of %d acked records before the observer read %s", n.Expired, n.Acked, agree(n.Expired, "it", "them")))
	}
	// Records past where the observer stopped went unread: a duplicate there goes unseen.
	// Unread records already say the observer stopped short.
	if !drained && n.Unread == 0 {
		why = append(why, fmt.Sprintf("the observer didn't reach every partition's end within %v, so records past it went unchecked", bound))
	}
	switch {
	case n.Lost > 0 || n.Foreign > 0 && len(unknown) == 0 || n.OutOfOrder > 0:
		n.Status = "fail"
		n.Verdict = fmt.Sprintf("❌ No-loss failed: %d lost, %d duplicate or foreign, %d out of order (%d checked%s).",
			n.Lost, n.Foreign, n.OutOfOrder, n.Acked, c.clause)
	case n.Acked == 0:
		n.Status, n.Verdict = "inconclusive", "⚠️ No-loss: nothing was acked, so nothing was checked."
	case len(why) > 0:
		n.Status = "inconclusive"
		n.Verdict = fmt.Sprintf("⚠️ No-loss: %s. No record was found lost or out of order (%d acked%s).", strings.Join(why, "; "), n.Acked, c.clause)
	default:
		n.Status = "pass"
		n.Verdict = fmt.Sprintf("✅ No records lost, duplicated or out of order within a partition (%d checked%s).", n.Acked, c.clause)
	}
	return n
}

// agree is the word that goes with a count of n: one for 1, else many.
func agree(n int64, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// drain polls readTo every poll until the observer has read each partition in to up to its
// offset, or bound passes, or ctx ends. start is where the observer began.
func drain(ctx context.Context, readTo func() map[string]map[int32]int64, start, to map[string]map[int32]int64, bound, poll time.Duration) bool {
	for end := time.Now().Add(bound); ; {
		at := readTo()
		behind := false
		for t, ps := range to {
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
		select {
		case <-ctx.Done():
			return false
		case <-time.After(poll):
		}
	}
}

// maxEnds is, for every partition in a or b, the higher of its two offsets.
func maxEnds(a, b map[string]map[int32]int64) map[string]map[int32]int64 {
	out := map[string]map[int32]int64{}
	for _, m := range []map[string]map[int32]int64{a, b} {
		for t, ps := range m {
			if out[t] == nil {
				out[t] = map[int32]int64{}
			}
			for p, off := range ps {
				out[t][p] = max(out[t][p], off)
			}
		}
	}
	return out
}

// targetMoved refuses no-loss, whose replayAs partitions moved.
func targetMoved(moved []string) error {
	return fmt.Errorf("no-loss: the replayAs end offsets moved in %v (%s): something else writes to them; stop it, or, on a run, leave no-loss out (don't name it, or set enabled: false)",
		noLossStill, strings.Join(moved, ", "))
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
