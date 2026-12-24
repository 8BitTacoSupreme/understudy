//go:build integration

package run

// Catch-up against the M1 lab (make it-aio): Understudy's own group stops while a backlog
// builds at keep-up's highest passing multiple, rejoins with 1x still flowing, and times its
// committed lag back to the baseline.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// catchUpQuota is the known answer's quota on Understudy's consumer, bytes/s: between the
// 1x replay's R (200 records/s of about 1 KB) and 2R, so keep-up's 1x passes and the group
// drains the backlog at Q − R.
const catchUpQuota = 350_000

// catchUpSetup is the catch-up tests' lab: one member committing every second, a 6 s window
// replayed at 1x only, and a 1-minute backlog.
func catchUpSetup(name string, noLoss bool) mirrorSetup {
	return mirrorSetup{name: name, members: 1, commitMs: 1000, seed: 6 * time.Second, multiples: "[1]", refine: 0, backlog: 1, noLoss: noLoss}
}

// catchUpTiming keeps keep-up's step and catch-up's baseline short.
var catchUpTiming = Timing{Warmup: 5 * time.Second, Step: 20 * time.Second, Baseline: 20 * time.Second}

// setConsumerQuota sets consumer_byte_rate q on Understudy's consumer (client-id
// understudy-consumer), test setup only, and removes it in t.Cleanup, registered before the
// set so a set that fails halfway is removed too.
func setConsumerQuota(t *testing.T, adm *kadm.Client, q float64) {
	t.Helper()
	setClientQuota(t, adm, replay.GroupClientID, "consumer_byte_rate", q)
}

// setClientQuota is setConsumerQuota for any client-id and quota key.
func setClientQuota(t *testing.T, adm *kadm.Client, client, key string, q float64) {
	t.Helper()
	quota := func(ctx context.Context, remove bool) error {
		res, err := adm.AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{{
			Entity: kadm.ClientQuotaEntity{{Type: "client-id", Name: &client}},
			Ops:    []kadm.AlterClientQuotaOp{{Key: key, Value: q, Remove: remove}},
		}})
		if err != nil {
			return err
		}
		for _, r := range res {
			if r.Err != nil {
				return r.Err
			}
		}
		return nil
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := quota(ctx, true); err != nil {
			t.Errorf("cleanup: removing the %s quota: %v", client, err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := quota(ctx, false); err != nil {
		t.Fatal(err)
	}
}

// Known answer: a consumer_byte_rate quota Q on understudy-consumer, between the 1x replay's
// R and 2R bytes/s, lets keep-up's 1x pass and holds the drain to Q: past the rejoin the
// group reads Q bytes/s while R keeps landing, so the backlog drains to the baseline in
// (BacklogRecords − BaselineLag) × b ÷ (Q − R) seconds, and the verdict names the throttle.
func TestLiveCatchUpDrainMatchesAConsumerQuota(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, catchUpSetup("it-cu-quota", false))
	setConsumerQuota(t, adm, catchUpQuota)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery, Timing: catchUpTiming})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if !slices.ContainsFunc(r.Preflight.Checks, func(c Check) bool { return c.Name == "catch-up retention" && c.Status == "pass" }) {
		t.Errorf("preflight checks %+v: want catch-up retention to pass", r.Preflight.Checks)
	}
	cu := r.CatchUp
	if cu == nil || len(r.KeepUp.Steps) != 1 {
		t.Fatalf("catch_up %+v after %d keep-up steps: want catch-up after the one", cu, len(r.KeepUp.Steps))
	}
	t.Logf("catch-up: %s %q, reasons %q", cu.Status, cu.Verdict, cu.Reasons)
	if cu.Status != "pass" || !strings.HasPrefix(cu.Verdict, "✅ Clears ") ||
		!strings.Contains(cu.Verdict, "while a broker throttled Understudy's consumer for") {
		t.Errorf("catch-up %s %q: want a pass that names the throttle", cu.Status, cu.Verdict)
	}
	// 60 s of backlog at 200 records/s. Written so a NaN fails.
	if !cu.BacklogRecords.OK || !(math.Abs(cu.BacklogRecords.V-12_000) <= 1_200) {
		t.Errorf("backlog %+v records, want 12,000 ± 10%%", cu.BacklogRecords)
	}
	// As in 4.3, b and R_bytes come from what the observer read in keep-up's 1x window.
	one := r.KeepUp.Steps[0]
	a, z := fullSeconds(one.WindowStart, one.WindowEnd)
	if one.E2E.Records == 0 || z <= a {
		t.Fatalf("1x: %d records read over seconds [%d, %d): no known answer to compare the drain with", one.E2E.Records, a, z)
	}
	b := float64(one.E2E.WireBytes) / float64(one.E2E.Records)
	rBytes := float64(one.E2E.WireBytes) / float64(z-a)
	// The drain ends at the baseline, not at 0.
	want := cu.RejoinSeconds + (cu.BacklogRecords.V-cu.BaselineLag.V)*b/(catchUpQuota-rBytes)
	tol := 0.3*(want-cu.RejoinSeconds) + cu.ResolutionSeconds
	t.Logf("known answer: b %.1f B, R_bytes %.0f B/s, backlog %.0f records, baseline %+v records, rejoin %.1f s: drain %+v s, expected %.1f s (± %.1f s), off by %+.1f s",
		b, rBytes, cu.BacklogRecords.V, cu.BaselineLag, cu.RejoinSeconds, cu.DrainSeconds, want, tol, cu.DrainSeconds.V-want)
	// The own group's committed lag through the drain, so a drain off the expected value can
	// be read from its samples.
	rejoined := float64(cu.Rejoined.UnixNano()) / 1e9
	for _, pt := range r.Series {
		if pt.Source == "group:"+group && pt.Metric == "lag_records" && pt.Unix >= rejoined && pt.Unix <= float64(cu.Ended.UnixNano())/1e9 {
			t.Logf("drain lag at %+.1f s: %.0f records", pt.Unix-rejoined, pt.Value)
		}
	}
	if !cu.DrainSeconds.OK || !(math.Abs(cu.DrainSeconds.V-want) <= tol) {
		t.Errorf("drain %+v s, want %.1f ± %.1f s", cu.DrainSeconds, want, tol)
	}
	// Whatever the quota model, the group read the backlog down to the baseline, plus what
	// landed while it drained: (BacklogRecords − BaselineLag) + R × DrainSeconds over
	// [Rejoined, Ended]. Reads run ahead of commits by up to one fetch (franz-go's 1 MiB per
	// partition, on 3 partitions), and the reads after the drain end add R × (Ended − drain
	// end). A drain end declared early reads too few.
	span := cu.Ended.Sub(cu.Rejoined).Seconds()
	reads := cu.ReadPerSec * span
	wantReads := cu.BacklogRecords.V - cu.BaselineLag.V + cu.PeakRate*cu.DrainSeconds.V
	fetch := 3 << 20 / b
	readsTol := fetch + cu.PeakRate*(span-cu.DrainSeconds.V)
	t.Logf("reads over [rejoined, ended] (%.1f s): %.0f records, expected %.0f ± %.0f (one fetch %.0f + R %.0f/s × %.1f s after the drain end), off by %+.0f",
		span, reads, wantReads, readsTol, fetch, cu.PeakRate, span-cu.DrainSeconds.V, reads-wantReads)
	if !(math.Abs(reads-wantReads) <= readsTol) {
		t.Errorf("read %.0f records over the drain, want %.0f ± %.0f: the drain end doesn't match what the group read", reads, wantReads, readsTol)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// Unthrottled, the backlog drains within two resolutions of the rejoin. The phases come in
// order and label the time series, catch-up adds no keep-up step, and the drain step stops
// with the drain, not at its limit.
func TestLiveCatchUpWithoutAQuota(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, catchUpSetup("it-cu-free", false))
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery, Timing: catchUpTiming})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if len(r.KeepUp.Steps) != 1 {
		t.Errorf("%d keep-up steps, want 1: catch-up writes none", len(r.KeepUp.Steps))
	}
	cu := r.CatchUp
	if cu == nil {
		t.Fatal("no catch_up")
	}
	t.Logf("catch-up: %s %q; rejoin %.1f s, drain %+v s, resolution %.0f s, ended %.1f s after the rejoin",
		cu.Status, cu.Verdict, cu.RejoinSeconds, cu.DrainSeconds, cu.ResolutionSeconds, cu.Ended.Sub(cu.Rejoined).Seconds())
	if cu.Status != "pass" || !cu.DrainSeconds.OK || !(cu.DrainSeconds.V <= cu.RejoinSeconds+2*cu.ResolutionSeconds) {
		t.Errorf("catch-up %s %q, drain %+v s: want a pass within rejoin %.1f s + 2 × %.0f s",
			cu.Status, cu.Verdict, cu.DrainSeconds, cu.RejoinSeconds, cu.ResolutionSeconds)
	}
	if !cu.Stopped.Before(cu.Rejoined) || cu.Ready.Before(cu.Rejoined) {
		t.Errorf("stopped %v, rejoined %v, ready %v: want stopped < rejoined <= ready", cu.Stopped, cu.Rejoined, cu.Ready)
	}
	// One member, so the rejoin's own assignment is the only one: it lands before ready, and
	// rebalances count from ready.
	if cu.Rebalances != 0 {
		t.Errorf("%d rebalances after ready (reasons %q), want 0", cu.Rebalances, cu.Reasons)
	}
	// The drain step ends with the drain: a step left to its limit would end minutes later.
	if over := cu.Ended.Sub(cu.Rejoined).Seconds() - cu.DrainSeconds.V; !(over <= 15) {
		t.Errorf("catch-up ended %.1f s after the drain did, want at most 15 s", over)
	}
	seen := map[string]bool{}
	for _, pt := range r.Series {
		seen[pt.Phase] = true
	}
	for _, l := range []string{"catch-up:baseline", "catch-up:build", "catch-up:drain"} {
		if !seen[l] {
			t.Errorf("no %s point in the %d-point time series", l, len(r.Series))
		}
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// Retention deleting backlog the group hasn't read makes catch-up inconclusive, never a fast
// pass (anti-goal 1). While the group is stopped and the build is landing, DeleteRecords
// moves every partition's log start past the group's commit, as retention would. The
// rejoin's lag sample must count those records before the members, which reset to the log
// start, commit past them: once they have, no sample shows the gap.
func TestLiveCatchUpRetentionDeletingTheBacklogIsInconclusive(t *testing.T) {
	cfg, p, dst, adm := lagMirrorWith(t, catchUpSetup("it-cu-retention", false))
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	deleted := make(chan backlogDeletion, 1)
	var out *cancelOn
	// After "group stopped", not before: the group has committed and left, so its commits
	// hold still through the build, and records that land from here on are unread.
	out = &cancelOn{re: regexp.MustCompile(`catch-up: group stopped`), cancel: func() {
		go func() { deleted <- deleteBuiltBacklog(adm, dst, out.String()) }()
	}}
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTPQuery, Timing: catchUpTiming})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if !out.fired() {
		t.Fatal("the group-stopped line never printed, so nothing was deleted")
	}
	d := <-deleted
	if d.err != nil {
		t.Fatalf("deleting the backlog: %v", d.err)
	}
	if d.group != group {
		t.Fatalf("deleted against group %s's commits, but the run's group is %s", d.group, group)
	}
	cu := r.CatchUp
	if cu == nil {
		t.Fatal("no catch_up")
	}
	t.Logf("deleted %d records unread (%d landed after the stop); catch-up: %s %q, deleted unread %d, backlog %+v",
		d.unread, d.sinceStop, cu.Status, cu.Verdict, cu.DeletedUnread, cu.BacklogRecords)
	if r.Status != "complete" {
		t.Errorf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if d.unread < d.sinceStop || d.sinceStop < 1000 {
		t.Fatalf("deleted %d unread with %d landed after the stop: the deletion didn't reach past the commits", d.unread, d.sinceStop)
	}
	// The group stayed stopped and nothing else moved the log start, so the rejoin's sample
	// sees exactly the records deleted past its commits.
	want := fmt.Sprintf("⚠️ Catch-up: retention deleted %s records of the backlog before Understudy's consumer read them.", Thousands(d.unread))
	if cu.Status != "inconclusive" || cu.Verdict != want || cu.DeletedUnread != d.unread {
		t.Errorf("catch-up %s %q, deleted unread %d; want inconclusive %q", cu.Status, cu.Verdict, cu.DeletedUnread, want)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// backlogDeletion is what deleteBuiltBacklog did to the backlog of group: the records it
// deleted that the group hadn't read, and those of them that landed after the stop.
type backlogDeletion struct {
	group             string
	unread, sinceStop int64
	err               error
}

// deleteBuiltBacklog plays retention on the build's backlog, with the group (named in the
// run's output) stopped. It waits for at least 1,000 records to land on dst after the
// stop, some on every partition, then moves each partition's log start to its end offset
// then. A partition's end at the stop is at or past the group's commit, so every
// partition loses records the group never read.
func deleteBuiltBacklog(adm *kadm.Client, dst, output string) (d backlogDeletion) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	m := regexp.MustCompile(`consumer group\s+(\S+):`).FindStringSubmatch(output)
	if m == nil {
		d.err = errors.New("no consumer group in the run's output")
		return d
	}
	d.group = m[1]
	ends := func() (kadm.ListedOffsets, error) {
		l, err := adm.ListEndOffsets(ctx, dst)
		if err == nil {
			err = l.Error()
		}
		return l, err
	}
	stopped, err := ends()
	if err != nil {
		d.err = err
		return d
	}
	commits, err := adm.FetchOffsets(ctx, d.group)
	if err == nil {
		err = commits.Error()
	}
	if err != nil {
		d.err = err
		return d
	}
	var now kadm.ListedOffsets
	for {
		if now, err = ends(); err != nil {
			d.err = err
			return d
		}
		var landed int64
		every := true
		now.Each(func(o kadm.ListedOffset) {
			was, _ := stopped.Lookup(dst, o.Partition)
			landed += o.Offset - was.Offset
			every = every && o.Offset > was.Offset
		})
		if every && landed >= 1000 {
			d.sinceStop = landed
			break
		}
		select {
		case <-ctx.Done():
			d.err = fmt.Errorf("only %d records landed after the stop: %w", landed, ctx.Err())
			return d
		case <-time.After(250 * time.Millisecond):
		}
	}
	// The observer keeps up: give it a second to read past these offsets, so only the
	// stopped group is left behind them.
	time.Sleep(time.Second)
	var del kadm.Offsets
	now.Each(func(o kadm.ListedOffset) {
		del.AddOffset(dst, o.Partition, o.Offset, -1)
		if c, ok := commits.Lookup(dst, o.Partition); ok && o.Offset > c.At {
			d.unread += o.Offset - c.At
		}
	})
	res, err := adm.DeleteRecords(ctx, del)
	if err == nil {
		err = res.Error()
	}
	d.err = err
	return d
}

// A signal once the group has rejoined: the run is aborted, catch-up is inconclusive,
// no-loss doesn't run, and the session still deletes the group (Review Focus 1).
func TestLiveSignalDuringCatchUpAbortsTheRun(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, catchUpSetup("it-cu-signal", true))
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	out := &cancelOn{re: regexp.MustCompile(`catch-up: rejoined`), cancel: stop}
	r, err := Execute(rctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTPQuery, Timing: catchUpTiming})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if !out.fired() {
		t.Fatal("the rejoin line never printed, so no signal was sent")
	}
	if want := "stopped by signal during catch-up; its verdict is not judged"; r.Status != "aborted" || r.Reason != want {
		t.Errorf("status %q (%s), want aborted (%s)", r.Status, r.Reason, want)
	}
	want := "⚠️ Catch-up: stopped by signal before the drain finished."
	if cu := r.CatchUp; cu == nil || cu.Status != "inconclusive" || cu.Verdict != want {
		t.Errorf("catch_up %+v, want inconclusive: %q", cu, want)
	}
	if r.NoLoss != nil {
		t.Errorf("no-loss ran after the signal: %+v", r.NoLoss)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the aborted run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// A signal once the group has stopped, during the build: with no-loss off, the run is still
// aborted for catch-up, catch-up is inconclusive with no rejoin, and the session deletes
// the stopped group (Review Focus 1's build half).
func TestLiveSignalDuringTheBuildAbortsTheRun(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, catchUpSetup("it-cu-build-signal", false))
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	out := &cancelOn{re: regexp.MustCompile(`catch-up: group stopped`), cancel: stop}
	r, err := Execute(rctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTPQuery, Timing: catchUpTiming})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if !out.fired() {
		t.Fatal("the group-stopped line never printed, so no signal was sent")
	}
	if want := "stopped by signal during catch-up; its verdict is not judged"; r.Status != "aborted" || r.Reason != want {
		t.Errorf("status %q (%s), want aborted (%s)", r.Status, r.Reason, want)
	}
	want := "⚠️ Catch-up: stopped by signal before the drain finished."
	if cu := r.CatchUp; cu == nil || cu.Status != "inconclusive" || cu.Verdict != want || cu.Stopped.IsZero() || !cu.Rejoined.IsZero() {
		t.Errorf("catch_up %+v, want inconclusive: %q, stopped and never rejoined", cu, want)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the aborted run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// A signal during keep-up's step aborts the run as before: catch-up doesn't start.
func TestLiveSignalDuringKeepUpSkipsCatchUp(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, catchUpSetup("it-cu-ku-signal", false))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	// The step's start line, not its verdict line: the signal lands inside the step.
	out := &cancelOn{re: regexp.MustCompile(`step 0: 1x\n`), cancel: stop}
	r, err := Execute(rctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTPQuery, Timing: catchUpTiming})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if !out.fired() {
		t.Fatal("the step's start line never printed, so no signal was sent")
	}
	if want := "stopped by signal; the last step is not judged"; r.Status != "aborted" || r.Reason != want {
		t.Errorf("status %q (%s), want aborted (%s)", r.Status, r.Reason, want)
	}
	if r.CatchUp != nil {
		t.Errorf("catch-up ran after keep-up was stopped: %+v", r.CatchUp)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the aborted run, group %s is %q, want Dead (deleted)", group, s)
	}
}
