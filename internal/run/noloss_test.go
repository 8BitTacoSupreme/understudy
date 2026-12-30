package run

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// No-loss fails on anything lost, duplicated or reordered. It is inconclusive when it can't
// tell: records the observer never reached, records retention deleted before it read them,
// an observer that didn't reach every partition's end (a duplicate past it goes unseen),
// or nothing acked. A read with no ack is a duplicate only when every send's outcome is
// known: if the final flush didn't finish or a send failed, it may be Understudy's own
// record whose ack never came. Failed sends and records left unsent at a step end are
// reported but are not losses.
func TestJudgeNoLoss(t *testing.T) {
	type in struct {
		l                replay.Ledger
		failed           int64
		drained, flushed bool
	}
	ok := func(l replay.Ledger) in { return in{l: l, drained: true, flushed: true} }
	const tail = " No record was found lost or out of order"
	for _, c := range []struct {
		name         string
		in           in
		status, want string
	}{
		{"clean", ok(replay.Ledger{Matched: 5}), "pass", "✅ No records lost, duplicated or out of order within a partition (5 checked)."},
		{"clean, with failed sends", in{replay.Ledger{Matched: 5}, 7, true, true}, "pass", "✅ No records lost, duplicated or out of order within a partition (5 checked)."},
		{"lost", ok(replay.Ledger{Matched: 4, Lost: 1}), "fail", "❌ No-loss failed: 1 lost, 0 duplicate or foreign, 0 out of order (5 checked)."},
		{"lost, flush unfinished", in{replay.Ledger{Matched: 4, Lost: 1}, 0, true, false}, "fail", "❌ No-loss failed: 1 lost, 0 duplicate or foreign, 0 out of order (5 checked)."},
		{"duplicate", ok(replay.Ledger{Matched: 5, Foreign: 1}), "fail", "❌ No-loss failed: 0 lost, 1 duplicate or foreign, 0 out of order (5 checked)."},
		{"reordered", ok(replay.Ledger{Matched: 5, OutOfOrder: 2}), "fail", "❌ No-loss failed: 0 lost, 0 duplicate or foreign, 2 out of order (5 checked)."},
		{"read without ack, flush unfinished", in{replay.Ledger{Matched: 5, Foreign: 1}, 0, true, false}, "inconclusive",
			"⚠️ No-loss: 1 read with no ack may be Understudy's own record (the final flush didn't finish)." + tail + " (5 acked)."},
		{"read without ack, sends failed", in{replay.Ledger{Matched: 5, Foreign: 1}, 7, true, true}, "inconclusive",
			"⚠️ No-loss: 1 read with no ack may be Understudy's own record (7 sends failed)." + tail + " (5 acked)."},
		{"reads without ack, one send failed", in{replay.Ledger{Matched: 5, Foreign: 3}, 1, true, true}, "inconclusive",
			"⚠️ No-loss: 3 read with no ack may be Understudy's own records (1 send failed)." + tail + " (5 acked)."},
		{"one unread", ok(replay.Ledger{Matched: 4, Unread: 1}), "inconclusive",
			"⚠️ No-loss: 1 of 5 acked records was not read back within 30s of the end." + tail + " (5 acked)."},
		{"one expired", ok(replay.Ledger{Matched: 4, Expired: 1}), "inconclusive",
			"⚠️ No-loss: retention deleted 1 of 5 acked records before the observer read it." + tail + " (5 acked)."},
		{"unread", ok(replay.Ledger{Matched: 3, Unread: 2}), "inconclusive",
			"⚠️ No-loss: 2 of 5 acked records were not read back within 30s of the end." + tail + " (5 acked)."},
		{"unread, not drained", in{replay.Ledger{Matched: 3, Unread: 2}, 0, false, true}, "inconclusive",
			"⚠️ No-loss: 2 of 5 acked records were not read back within 30s of the end." + tail + " (5 acked)."},
		{"expired", ok(replay.Ledger{Matched: 3, Expired: 2}), "inconclusive",
			"⚠️ No-loss: retention deleted 2 of 5 acked records before the observer read them." + tail + " (5 acked)."},
		{"not drained", in{replay.Ledger{Matched: 5}, 0, false, true}, "inconclusive",
			"⚠️ No-loss: the observer didn't reach every partition's end within 30s, so records past it went unchecked." + tail + " (5 acked)."},
		{"unread and expired", ok(replay.Ledger{Matched: 1, Unread: 2, Expired: 3}), "inconclusive",
			"⚠️ No-loss: 2 of 6 acked records were not read back within 30s of the end; retention deleted 3 of 6 acked records before the observer read them." + tail + " (6 acked)."},
		{"nothing acked", ok(replay.Ledger{}), "inconclusive", "⚠️ No-loss: nothing was acked, so nothing was checked."},
	} {
		n := newNoLoss(c.in.l, c.in.failed, 9, 0, 30*time.Second, c.in.drained, c.in.flushed, noLossCover{})
		if n.Status != c.status || n.Verdict != c.want {
			t.Errorf("%s: %s %q; want %s %q", c.name, n.Status, n.Verdict, c.status, c.want)
		}
		if l := c.in.l; n.Acked != l.Matched+l.Lost+l.Unread+l.Expired || n.Read != l.Matched || n.Expired != l.Expired ||
			n.FailedSends != c.in.failed || n.PastStepEnd != 9 {
			t.Errorf("%s: counts %+v from ledger %+v", c.name, n, l)
		}
	}
}

// Without a ladder no-loss's line says how little it checked: 1x traffic only, and how much of it
// was acked after the broker left. With none of it from then it can't pass, and its reason says
// which it was: broker-loss ran and nothing was acked after the leave, or it didn't run. A fail
// stays a fail. Failed sends are named beside the count, as broker-loss counts them too. After a
// ladder the line says what it always did, whatever broker-loss did.
func TestNoLossWithoutALadder(t *testing.T) {
	const (
		pass      = "✅ No records lost, duplicated or out of order within a partition "
		fail      = "❌ No-loss failed: 3 lost, 0 duplicate or foreign, 0 out of order "
		noAcks    = "⚠️ No-loss: no record was acked after broker 12 left. No record was found lost or out of order "
		unchecked = "⚠️ No-loss: no broker loss was checked. No record was found lost or out of order "
		after     = " at 1× traffic only, 240 of them after broker 12 left"
		none      = " at 1× traffic only, none of them after broker 12 left"
		notRun    = " at 1× traffic only; broker-loss didn't run"
	)
	event := func(status string, acked int64) *BrokerLoss {
		return &BrokerLoss{Status: status, LeftBroker: ptr(12), Sends: BrokerLossSends{Acked: acked}}
	}
	ran, quiet, skipped := event("pass", 240), event("inconclusive", 0), &BrokerLoss{Status: "not run"}
	clean, lost := replay.Ledger{Matched: 1200}, replay.Ledger{Matched: 1200, Lost: 3}
	ladder := &KeepUp{}
	for _, c := range []struct {
		name         string
		keepUp       *KeepUp
		bl           *BrokerLoss
		l            replay.Ledger
		failed       int64
		status, want string
	}{
		{"ran", nil, ran, clean, 0, "pass", pass + "(1200 checked" + after + ")."},
		{"ran, sends failed", nil, ran, clean, 50, "pass", pass + "(1200 checked" + after + "; 50 failed sends aren't counted)."},
		{"ran, one send failed", nil, ran, clean, 1, "pass", pass + "(1200 checked" + after + "; 1 failed send isn't counted)."},
		{"ran, records lost", nil, ran, lost, 0, "fail", fail + "(1203 checked" + after + ")."},
		{"nothing acked after the leave", nil, quiet, clean, 0, "inconclusive", noAcks + "(1200 acked" + none + ")."},
		{"nothing acked after the leave, sends failed", nil, quiet, clean, 50, "inconclusive", noAcks + "(1200 acked" + none + "; 50 failed sends aren't counted)."},
		{"nothing acked after the leave, records lost", nil, quiet, lost, 0, "fail", fail + "(1203 checked" + none + ")."},
		{"not run", nil, skipped, clean, 0, "inconclusive", unchecked + "(1200 acked" + notRun + ")."},
		{"not run, records lost", nil, skipped, lost, 0, "fail", fail + "(1203 checked" + notRun + ")."},
		// Declined at the prompt with a broker out: acks were counted after it left all the same.
		{"not run, with a broker out", nil, event("not run", 240), clean, 0, "inconclusive", unchecked + "(1200 acked" + notRun + ")."},
		{"not run, records unread", nil, skipped, replay.Ledger{Matched: 1200, Unread: 5}, 0, "inconclusive",
			"⚠️ No-loss: no broker loss was checked; 5 of 1205 acked records were not read back within 30s of the end. No record was found lost or out of order (1205 acked" + notRun + ")."},
		{"not run, nothing sent", nil, skipped, replay.Ledger{}, 0, "inconclusive", "⚠️ No-loss: nothing was acked, so nothing was checked."},

		{"a ladder", ladder, ran, clean, 0, "pass", pass + "(1200 checked)."},
		{"a ladder, sends failed", ladder, ran, clean, 50, "pass", pass + "(1200 checked)."},
		{"a ladder, nothing acked after the leave", ladder, quiet, clean, 0, "pass", pass + "(1200 checked)."},
		{"a ladder, not run", ladder, skipped, clean, 0, "pass", pass + "(1200 checked)."},
		{"a ladder, broker-loss off", ladder, nil, clean, 0, "pass", pass + "(1200 checked)."},
	} {
		t.Run(c.name, func(t *testing.T) {
			n := newNoLoss(c.l, c.failed, 0, 0, 30*time.Second, true, true, noLossCovers(&Result{KeepUp: c.keepUp, BrokerLoss: c.bl}))
			if n.Status != c.status || n.Verdict != c.want {
				t.Errorf("%s: %s\nwant %s: %s", n.Status, n.Verdict, c.status, c.want)
			}
		})
	}
}

// Records too large to send were never acked, so no-loss can't have checked them: its bracket says so
// last, after what it says of 1x traffic and failed sends, and the status is what it was without them.
func TestNoLossNamesWhatWasTooLarge(t *testing.T) {
	const (
		pass  = "✅ No records lost, duplicated or out of order within a partition "
		after = " at 1× traffic only, 240 of them after broker 12 left"
		one   = "; 1 record was too large to send and isn't counted"
		many  = "; 34 records were too large to send and aren't counted"
	)
	ladder := &Result{KeepUp: &KeepUp{}}
	alone := &Result{BrokerLoss: &BrokerLoss{Status: "pass", LeftBroker: ptr(12), Sends: BrokerLossSends{Acked: 240}}}
	clean := replay.Ledger{Matched: 18000}
	for _, c := range []struct {
		name             string
		r                *Result
		l                replay.Ledger
		failed, tooLarge int64
		status, want     string
	}{
		{"one", ladder, clean, 0, 1, "pass", pass + "(18000 checked" + one + ")."},
		{"many", ladder, clean, 0, 34, "pass", pass + "(18000 checked" + many + ")."},
		// No separators, like the count beside it.
		{"thousands", ladder, clean, 0, 3400, "pass", pass + "(18000 checked; 3400 records were too large to send and aren't counted)."},
		// A ladder's line doesn't name failed sends, and still doesn't.
		{"a ladder, sends failed", ladder, clean, 4, 1, "pass", pass + "(18000 checked" + one + ")."},
		{"no ladder", alone, clean, 0, 34, "pass", pass + "(18000 checked" + after + many + ")."},
		{"no ladder, sends failed", alone, clean, 4, 1, "pass", pass + "(18000 checked" + after + "; 4 failed sends aren't counted" + one + ")."},
		{"records lost", ladder, replay.Ledger{Matched: 17999, Lost: 1}, 0, 1, "fail",
			"❌ No-loss failed: 1 lost, 0 duplicate or foreign, 0 out of order (18000 checked" + one + ")."},
		{"records unread", ladder, replay.Ledger{Matched: 17998, Unread: 2}, 0, 34, "inconclusive",
			"⚠️ No-loss: 2 of 18000 acked records were not read back within 30s of the end. No record was found lost or out of order (18000 acked" + many + ")."},
		{"nothing acked", ladder, replay.Ledger{}, 0, 34, "inconclusive", "⚠️ No-loss: nothing was acked, so nothing was checked."},
	} {
		t.Run(c.name, func(t *testing.T) {
			count := func(tooLarge int64) *NoLoss {
				return newNoLoss(c.l, c.failed, 0, tooLarge, 30*time.Second, true, true, noLossCovers(c.r))
			}
			n, without := count(c.tooLarge), count(0)
			if n.Status != c.status || n.Verdict != c.want {
				t.Errorf("%s: %s\nwant %s: %s", n.Status, n.Verdict, c.status, c.want)
			}
			if without.Status != c.status || strings.Contains(without.Verdict, "too large") {
				t.Errorf("with none too large: %s: %s\nwant %s, and no word about it", without.Status, without.Verdict, c.status)
			}
		})
	}
}

// run.json names the retention count for what it is.
func TestNoLossJSONNamesTheExpiredCount(t *testing.T) {
	b, err := json.Marshal(&NoLoss{Expired: 3})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"expired_by_retention":3`) {
		t.Errorf("no_loss JSON = %s; want \"expired_by_retention\":3", b)
	}
}

// STATUS.md promises the observer up to 30 s, once every send is acked, to read up to the high
// watermarks. engine.noLoss passes noLossDrain to drain and to the verdict; it needs a cluster,
// so this pins the bound itself: a shorter one turns passes on a busy cluster into "N of M
// acked records were not read back".
func TestNoLossDrainIsThirtySeconds(t *testing.T) {
	if noLossDrain != 30*time.Second {
		t.Errorf("noLossDrain = %v; want the 30 s STATUS.md documents", noLossDrain)
	}
}

// A signal stops the drain at once, whatever its bound.
func TestDrainStopsOnASignal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := map[string]map[int32]int64{"t": {0: 10}}
	end := map[string]map[int32]int64{"t": {0: 20}}
	stuck := func() map[string]map[int32]int64 { return map[string]map[int32]int64{"t": {0: 19}} }
	t0 := time.Now()
	if drain(ctx, stuck, start, end, 10*time.Second, time.Millisecond) {
		t.Error("a cancelled drain reported drained")
	}
	if took := time.Since(t0); took > time.Second {
		t.Errorf("a cancelled drain took %v; want it to stop at once", took)
	}
}

// The drain waits for the higher of each partition's high watermark and one past its
// highest acked offset: with acks 1 the leader acks before its followers have the record,
// so the watermark can trail the acks.
func TestDrainTargetIsTheHigherOfWatermarkAndAcks(t *testing.T) {
	hwm := map[string]map[int32]int64{"t": {0: 10, 1: 5}}
	acked := map[string]map[int32]int64{"t": {0: 12, 1: 3}, "u": {0: 4}}
	got := maxEnds(hwm, acked)
	if len(got) != 2 || len(got["t"]) != 2 || got["t"][0] != 12 || got["t"][1] != 5 || got["u"][0] != 4 {
		t.Errorf("maxEnds = %v; want t[0]=12, t[1]=5, u[0]=4", got)
	}
	if hwm["t"][0] != 10 {
		t.Errorf("maxEnds changed its input: %v", hwm)
	}
}

// With no-loss on, a step's end evicts nothing: a record the observer reads more than a
// minute late still matches, and no-loss counts what was lost, unread or foreign once the
// observer has drained. Without it, a step's end evicts what is a minute old, so a lagging
// observer or another writer can't grow the joiner for the whole run.
func TestStepSweepLeavesTheCountToNoLoss(t *testing.T) {
	old := time.Now().Add(-5 * time.Minute)
	j := replay.NewJoiner(func(time.Time, time.Duration) {})
	j.Acked("t", 0, 5, old, replay.Source{})
	stepSweep(j, true)
	j.Read("t", 0, 5, time.Now())
	j.Sweep(time.Now(), 0)
	if got, want := j.Ledger(), (replay.Ledger{Matched: 1}); got != want {
		t.Errorf("no-loss on: ledger = %+v; want %+v (the late read matched)", got, want)
	}
	k := replay.NewJoiner(func(time.Time, time.Duration) {})
	k.Acked("t", 0, 5, old, replay.Source{})
	k.Read("t", 1, 0, old)
	stepSweep(k, false)
	if s, r := k.Pending(); s != 0 || r != 0 {
		t.Errorf("no-loss off: %d sends, %d reads still pending; want both evicted", s, r)
	}
}

// A mirror run whose session can't open (the target is unreachable here) still reports as
// a keep-up run, with its timing, not as an empty observe run.
func TestMirrorReportsKeepUpWhenTheSessionFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	r := &Result{}
	members, commitMs := 1, 5000 // the config defaults: mirror reads them before the session opens
	cfg := &config.Config{Target: config.Target{Consumers: config.Consumers{Members: &members, CommitIntervalMs: &commitMs}}}
	e := &engine{o: Options{Timing: Timing{Warmup: 2 * time.Second, Step: 5 * time.Second}}, r: r, cfg: cfg,
		conn: []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, topics: []string{"t"}}
	e.mirror(ctx)
	if r.Status != "failed" || r.KeepUp == nil {
		t.Fatalf("status %q, keep-up %+v; want failed with a keep-up section", r.Status, r.KeepUp)
	}
	if r.KeepUp.WarmupSeconds != 2 || r.KeepUp.StepSeconds != 5 {
		t.Errorf("keep-up timing %+v; want warmup 2 s, step 5 s", r.KeepUp)
	}
}

// A signal that comes while the session opens is an abort (exit 3), not a failed run.
func TestMirrorAbortsWhenASignalComesAsTheSessionOpens(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := &Result{}
	members, commitMs := 1, 5000 // the config defaults: mirror reads them before the session opens
	cfg := &config.Config{Target: config.Target{Consumers: config.Consumers{Members: &members, CommitIntervalMs: &commitMs}}}
	e := &engine{o: Options{Timing: Timing{Warmup: 2 * time.Second, Step: 5 * time.Second}}, r: r, cfg: cfg,
		conn: []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, topics: []string{"t"}}
	e.mirror(ctx)
	const prefix = "stopped by signal while the session opened: "
	if r.Status != "aborted" || !strings.HasPrefix(r.Reason, prefix) || r.Reason == prefix {
		t.Errorf("status %q (%s); want aborted, with a reason that starts %q and says what was stopped", r.Status, r.Reason, prefix)
	}
	if r.Finished.IsZero() || r.KeepUp == nil {
		t.Errorf("finished %v, keep-up %+v; want a finish time and a keep-up section", r.Finished, r.KeepUp)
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
	if !drain(context.Background(), readTo, start, hwm, time.Second, time.Millisecond) || polls != 3 {
		t.Errorf("drain stopped after %d polls; want drained on the third", polls)
	}
	stuck := func() map[string]map[int32]int64 { return map[string]map[int32]int64{"t": {0: 19}} }
	t0 := time.Now()
	if drain(context.Background(), stuck, start, hwm, 50*time.Millisecond, time.Millisecond) {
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
	// Tests named on the command line are on whatever the config says, so a flag alone won't do.
	const want = "no-loss: the replayAs end offsets moved in 3s (t[1] 5 -> 7, u[0] 1 -> 2): something else writes to them; stop it, or, on a run, leave no-loss out (don't name it, or set enabled: false)"
	if got := targetMoved([]string{"t[1] 5 -> 7", "u[0] 1 -> 2"}).Error(); got != want {
		t.Errorf("refused with %q; want %q", got, want)
	}
}
