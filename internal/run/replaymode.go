package run

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hostload"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/kconn"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// KeepUp is the keep-up test in mirror mode: its steps, the capacity range they bracket,
// and the verdict in one sentence.
type KeepUp struct {
	WarmupSeconds float64 `json:"warmup_seconds"`
	StepSeconds   float64 `json:"step_seconds"`
	Steps         []Step  `json:"steps"`
	// CapacityLow is the highest multiple that passed and CapacityHigh the lowest that
	// failed; 0 means none.
	CapacityLow  float64 `json:"capacity_low"`
	CapacityHigh float64 `json:"capacity_high"`
	Verdict      string  `json:"verdict"`
	Seed         *uint64 `json:"seed,omitempty"` // the jitter seed: present only when jitterMs > 0 (R8, R15)
}

// ReplayInfo is what the replay read and where it wrote.
type ReplayInfo struct {
	Mode            string `json:"mode"` // mirror or shadow
	SourceCluster   string `json:"source_cluster"`
	SourceClusterID string `json:"source_cluster_id"`
	// SourceTopicIDs is each source topic's ID as preflight described it (mirror, schema 13):
	// a rerun refuses a topic whose ID changed, since its offsets then hold other records.
	SourceTopicIDs  map[string]string `json:"source_topic_ids,omitempty"`
	TargetClusterID string            `json:"target_cluster_id"`
	// SameCluster: the source topics are on the target, so reading them is load on the
	// cluster under test (ADR-0004).
	SameCluster bool `json:"same_cluster"`
	// Production is the target's clusters.<key>.production. ConfirmedBy is how the run was
	// let send to it: prompt, flag (--confirm-target) or not needed; empty for a preflight.
	Production    bool           `json:"production"`
	ConfirmedBy   string         `json:"confirmed_by,omitempty"`
	Routes        []replay.Route `json:"routes"`
	WindowOffsets replay.Ranges  `json:"window_offsets,omitempty"` // mirror only (S3)
	WindowRecords int64          `json:"window_records,omitempty"` // mirror only (S3)
	// Shadow's: the tail's client.rack, source.quotaPercent and preflight's 10 s arrival sample.
	Rack          string            `json:"rack,omitempty"`
	QuotaPercent  *float64          `json:"quota_percent,omitempty"`
	ArrivalPerSec *float64          `json:"arrival_per_sec,omitempty"`
	Producer      map[string]string `json:"producer"`
	Reader        map[string]string `json:"reader"`
	// Records the matcher couldn't pair: reads with no send (someone else writes to a
	// replayAs topic), sends never read, and reads timed before their send (a bug).
	Foreign    int `json:"foreign"`
	Missed     int `json:"missed"`
	Impossible int `json:"impossible"`
	// TooLarge is the whole run's records that target.producer.batchBytes can't hold (schema 14):
	// the warmups, catch-up and broker-loss send too. No test counts them. Nil when there were none.
	TooLarge *replay.TooLarge `json:"too_large,omitempty"`
}

// replayPlan is what preflight approved for the replay.
type replayPlan struct {
	approved *replay.Approved
	ranges   replay.Ranges
	srcConn  []kgo.Opt // reaches the source cluster (kconn.Opts)
	window   replay.Schedule
	shape    shape // source.conditions, for keep-up's steps only (R1)
	// partitions is shadow's: the source partitions preflight described, per topic. Nil in mirror.
	partitions map[string][]int32
}

// missingTopics lists topics the cluster doesn't have. A failed listing returns none:
// Describe reports the error next.
func missingTopics(ctx context.Context, adm *kadm.Client, topics []string) []string {
	td, err := adm.ListTopics(ctx, topics...)
	if err != nil {
		return nil
	}
	var out []string
	for _, t := range topics {
		if d, ok := td[t]; !ok || d.Err != nil {
			out = append(out, t)
		}
	}
	return out
}

// preflightReplay runs the replay's own checks: the source topics, the guards
// (ADR-0004), the window's offsets, whether every step fits in the window, and
// source.conditions against the run's timing. Without keep-up the last two give way to the
// minute the check at 1x judges (preflightBaseline).
func (e *engine) preflightReplay(ctx context.Context, adm *kadm.Client, dst *kadmin.Cluster) error {
	cfg := e.cfg
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	srcKey := cfg.SourceCluster()
	srcConn, srcAdm := e.conn, adm
	if srcKey != cfg.Target.Cluster {
		conn, err := kconn.Opts(cfg.Clusters[srcKey], os.Getenv)
		if err != nil {
			err = fmt.Errorf("clusters.%s.%w", srcKey, err)
			e.check("source", "fail", "%v", err)
			return err
		}
		srcConn = conn
		kc, err := kgo.NewClient(slices.Concat(srcConn, []kgo.Opt{kgo.ClientID("understudy-preflight")})...)
		if err != nil {
			e.check("source", "fail", "%v", err)
			return err
		}
		defer kc.Close()
		srcAdm = kadm.NewClient(kc)
	}
	var names []string
	for _, t := range cfg.Source.Topics {
		names = append(names, t.Name)
	}
	src, err := kadmin.Describe(ctx, srcAdm, names)
	if err != nil {
		e.check("source topics", "fail", "cannot describe %v on cluster %s: %v", names, srcKey, err)
		return fmt.Errorf("source: %v", err)
	}
	rr := e.o.Rerun // nil on a run
	if rr != nil {
		if err := recordedSource(rr.Replay, srcKey, src); err != nil {
			e.check("rerun", "fail", "%v", err)
			return err
		}
	}
	a, err := replay.Guard(cfg, src, dst)
	if err != nil {
		e.check("replay guard", "fail", "%v", err)
		return err
	}
	e.check("replay guard", "pass", "target cluster %s is in allowClusterIds; %d topics to replay", a.ClusterID(), len(a.Routes()))
	if *cfg.Tests.NoLoss.Enabled {
		if err := e.checkTargetStill(ctx, adm); err != nil {
			return err
		}
	}
	for _, n := range a.Notes() {
		e.check("route", "warn", "%s", n)
	}
	if cfg.Source.Mode == "shadow" {
		return e.preflightTail(ctx, srcAdm, srcConn, srcKey, src, dst, a)
	}
	from, _ := time.Parse(time.RFC3339Nano, cfg.Source.Window.From) // Load checked both
	to, _ := time.Parse(time.RFC3339Nano, cfg.Source.Window.To)
	ranges, err := e.windowRanges(ctx, srcAdm, names, from, to)
	if err != nil {
		return err
	}
	if ranges.Offsets() == 0 {
		e.check("window", "fail", "no records between %s and %s in %v", cfg.Source.Window.From, cfg.Source.Window.To, names)
		return fmt.Errorf("the window holds no records")
	}
	e.check("window", "pass", "%d records between %s and %s", ranges.Offsets(), cfg.Source.Window.From, cfg.Source.Window.To)

	// Catch-up and broker-loss replay this plain looped window; keep-up's steps add
	// source.conditions per call (Ruling R1).
	sched := sessionWindow(from, to)
	tm := e.timing()
	// Every step must replay the whole window at least once, so each multiple sees the same
	// traffic. Without a ladder there are no steps to compare: broker-loss's baseline minute must
	// hold records.
	if !cfg.KeepUpOn() {
		err := e.preflightBaseline(ranges, sched, func(from, to time.Time) (replay.Ranges, error) {
			rs, _, err := replay.WindowOffsets(ctx, srcAdm, names, from, to) // retention's notes are windowRanges' to give
			return rs, err
		})
		if err != nil {
			return err
		}
	} else if err := sched.CheckSameTraffic(tm.Step, slices.Min(cfg.Tests.KeepUp.Multiples)); err != nil {
		e.check("window length", "fail", "%v", err)
		return err
	}
	sh, err := e.preflightConditions(ranges.Offsets(), to.Sub(from))
	if err != nil {
		return err
	}
	same := src.ClusterID == dst.ClusterID
	if same {
		e.check("replay read load", "warn", "the source topics are on the target cluster: reading them adds outbound load equal to the replay rate (ADR-0004)")
	}
	if rr != nil {
		for _, n := range rerunNotes(rr, cfg, e.r.ClusterHash, src.ClusterID, dst.ClusterID, a.Routes()) {
			e.check("rerun", "warn", "%s", n)
		}
	}
	e.replay = &replayPlan{approved: a, ranges: ranges, srcConn: srcConn, window: sched, shape: sh}
	e.r.Replay = &ReplayInfo{Mode: "mirror", SourceCluster: srcKey, SourceClusterID: src.ClusterID, TargetClusterID: dst.ClusterID,
		SourceTopicIDs: topicIDs(src),
		SameCluster:    same, Routes: a.Routes(), WindowOffsets: ranges, WindowRecords: ranges.Offsets(),
		Producer: replay.ProducerSettings(cfg.Target.Producer, cfg.Target.Timestamps), Reader: replay.ReaderSettings()}
	return nil
}

// preflightBaseline checks what broker-loss's 1x step sends when there is no ladder: how much of
// the window w is certain to be replayed, and the records in the minute that the check at 1x judges
// (baselineHealth). That is always the same recorded minute, the one after the warmup in the looped
// window. ranges are the window's offsets, and offsets resolves a part of it.
func (e *engine) preflightBaseline(ranges replay.Ranges, w replay.Schedule, offsets func(from, to time.Time) (replay.Ranges, error)) error {
	warmup, base := e.timing().Warmup, e.baseline()
	if sure := warmup + base; w.Length > sure {
		e.check("window length", "warn", "the window is %s long, and without keep-up broker-loss replays it from its start: only its first %s is certain to be replayed, so a later peak may never be sent (a new run can start its window at the peak)", Span(w.Length), Span(sure))
	}
	passes, parts := loopedParts(warmup, base, w.Length)
	n := passes * ranges.Offsets()
	for _, p := range parts {
		rs, err := offsets(w.From.Add(p.from), w.From.Add(p.to))
		if err != nil {
			e.check("baseline", "fail", "%v", err)
			return err
		}
		n += within(rs, ranges)
	}
	if n == 0 {
		err := fmt.Errorf("the window has no records in the %s after the %s warmup, which the check at 1× judges: no run could pass it", Span(base), Span(warmup))
		e.check("baseline", "fail", "%v", err)
		return err
	}
	e.check("baseline", "pass", "%s in the %s after the %s warmup, which the check at 1× judges; the window averages %s",
		recordRate(n, base), Span(base), Span(warmup), recordRate(ranges.Offsets(), w.Length))
	return nil
}

// recordRate is n records over d. A few in a long time aren't 0.0, which would read as none.
func recordRate(n int64, d time.Duration) string {
	r := float64(n) / d.Seconds()
	if r > 0 && r < 0.05 {
		return "under 0.1 records/s"
	}
	return fmt.Sprintf("%.1f records/s", r)
}

// loopPart is a part of the window, from its start.
type loopPart struct{ from, to time.Duration }

// loopedParts is what a window of length, replayed at 1x and looped, sends in [after, after+dur)
// of its replay: whole passes, and the parts of the window that make up the rest.
func loopedParts(after, dur, length time.Duration) (passes int64, parts []loopPart) {
	at, rest := after%length, dur%length
	if end := at + rest; end > length {
		parts = []loopPart{{at, length}, {0, end - length}}
	} else if rest > 0 {
		parts = []loopPart{{at, end}}
	}
	return int64(dur / length), parts
}

// within counts the offsets of rs that are in window: a rerun's window is the recorded one, and
// the topic's timestamps may resolve to other offsets now.
func within(rs, window replay.Ranges) (n int64) {
	for t, ps := range rs {
		for p, r := range ps {
			w := window[t][p]
			n += max(0, min(r.End, w.End)-max(r.Start, w.Start))
		}
	}
	return n
}

// windowRanges is the window's offsets: on a run, resolved from source.window's timestamps,
// with the retention notes as warnings; on a rerun, the recorded offsets once CheckRanges
// passes, with no notes (D5).
func (e *engine) windowRanges(ctx context.Context, srcAdm *kadm.Client, names []string, from, to time.Time) (replay.Ranges, error) {
	if rr := e.o.Rerun; rr != nil {
		rs := rr.Replay.WindowOffsets
		if err := replay.CheckRanges(ctx, srcAdm, rs); err != nil {
			e.check("window", "fail", "%v", err)
			return nil, err
		}
		e.check("rerun", "pass", "the source still holds run %s's window: %d records at its recorded offsets", rr.Of.RunID, rs.Offsets())
		return rs, nil
	}
	ranges, notes, err := replay.WindowOffsets(ctx, srcAdm, names, from, to)
	if err != nil {
		e.check("window", "fail", "%v", err)
		return nil, err
	}
	for _, n := range notes {
		e.check("window", "warn", "%s", n)
	}
	return ranges, nil
}

// mirrorOrder is mirror's sequence after keep-up: which tests are on, and which a signal
// stopped. A test runs when it is on and no test before it was stopped; the first stop is
// the run's aborted reason.
type mirrorOrder struct {
	catchUpOn, brokerLossOn, noLossOn                               bool
	keepUpStopped, catchUpStopped, brokerLossStopped, noLossStopped bool
}

func (m mirrorOrder) catchUp() bool { return m.catchUpOn && !m.keepUpStopped }

func (m mirrorOrder) brokerLoss() bool {
	return m.brokerLossOn && !m.keepUpStopped && !m.catchUpStopped
}

func (m mirrorOrder) noLoss() bool {
	return m.noLossOn && !m.keepUpStopped && !m.catchUpStopped && !m.brokerLossStopped
}

// notes is what mirror's order adds to the run's notes: no-loss's broker note when no-loss ran
// after a broker-loss whose broker was still out.
func (m mirrorOrder) notes(bl *BrokerLoss) []string {
	if note := noLossBrokerNote(bl); m.noLoss() && note != "" {
		return []string{note}
	}
	return nil
}

// abortReason is the run's reason when a signal stopped one of its tests, or "".
func (m mirrorOrder) abortReason() string {
	switch {
	case m.keepUpStopped:
		return "stopped by signal; the last step is not judged"
	case m.catchUpStopped:
		return "stopped by signal during catch-up; its verdict is not judged"
	case m.brokerLossStopped:
		return "stopped by signal during broker-loss; its verdict is not judged"
	case m.noLossStopped:
		return "stopped by signal during no-loss; its verdict is not judged"
	}
	return ""
}

// mirror runs the replay modes, mirror and shadow: the enabled tests in order on one session,
// keep-up, catch-up, broker-loss, then no-loss. With keep-up off there is no ladder: broker-loss
// is on and sends all there is, and no-loss, when it is on too, counts that (noLossCovers).
func (e *engine) mirror(ctx context.Context) {
	r := e.r
	r.E2E.Clock = r.Preflight.Clock
	// Before the session opens, so a run that can't open one still reports as keep-up. Without
	// a ladder it leaves a broker-loss that wasn't run instead.
	tm := e.timing()
	ladder := e.cfg.KeepUpOn()
	if ladder {
		r.KeepUp = &KeepUp{WarmupSeconds: tm.Warmup.Seconds(), StepSeconds: tm.Step.Seconds()}
	}
	c := e.cfg.Target.Consumers
	r.Consumer = &ConsumerInfo{Group: ownGroup(e.cfg, r.RunID), Members: *c.Members, MaxHeld: groupCap(*c.Members), CommitIntervalMs: *c.CommitIntervalMs}
	s, err := openSession(e, ctx)
	if err != nil {
		r.Status, r.Reason, r.Finished = "failed", err.Error(), time.Now().UTC()
		if ctx.Err() != nil {
			r.Status, r.Reason = "aborted", "stopped by signal while the session opened: "+err.Error()
		}
		if !ladder {
			bl, f := e.newBrokerLoss()
			f.NotRun = "the session didn't open: " + err.Error()
			bl.Status, bl.Verdict, bl.Reasons = judgeBrokerLoss(f)
			r.BrokerLoss = bl
		}
		return
	}
	t := e.cfg.Tests
	m := mirrorOrder{catchUpOn: *t.CatchUp.Enabled, brokerLossOn: *t.BrokerLoss.Enabled, noLossOn: *t.NoLoss.Enabled}
	if ladder {
		m.keepUpStopped = e.keepUp(ctx, s)
	}
	if m.catchUp() {
		m.catchUpStopped = e.catchUp(ctx, s)
	}
	if m.brokerLoss() {
		m.brokerLossStopped = e.brokerLoss(ctx, s)
	}
	if m.noLoss() {
		r.NoLoss = countNoLoss(e, ctx, s, noLossCovers(r))
		m.noLossStopped = ctx.Err() != nil
	}
	r.Notes = append(r.Notes, m.notes(r.BrokerLoss)...)
	s.close(r)

	r.Finished = time.Now().UTC()
	r.Status = "complete"
	if why := m.abortReason(); why != "" {
		r.Status, r.Reason = "aborted", why
	}
	if m.noLossStopped {
		r.NoLoss.Status, r.NoLoss.Verdict = "inconclusive", "⚠️ No-loss: stopped by signal before the check finished."
	}
	var steps []Step
	if ladder {
		steps = r.KeepUp.Steps
	}
	r.Series = series(s.sc.ticks(), e.jmx, e.node, r.Preflight.JMXBroker, s.obs.Seconds(), s.stats.Seconds(), stepPhase(steps, r.CatchUp, r.BrokerLoss), e.topics)
	const totalTime = "Broker TotalTimeMs is rounded to whole ms per request by Kafka (RequestChannel.scala), so sub-ms requests count as 0."
	if !ladder {
		if !r.WindowEnd.IsZero() { // set by measured: the note describes that window
			r.Notes = append(r.Notes, noLadderNote)
		}
		r.Notes = append(r.Notes, totalTime)
		return
	}
	lagNote := fmt.Sprintf("Consumer lag: Understudy's own consumer group (%s) reads the replayAs topics through every step and drops what it reads, committing every target.consumers.commitIntervalMs, so it measures how well the cluster serves fetches, not how fast an application processes. Each scrape tick samples its committed lag (end offset minus commit, summed over partitions). A step's lag grew when the least-squares slope over the window is above thresholds.maxLagGrowthPerMin (records per minute) and the last sample is above what one commit interval explains (the landed rate times the commit interval). That fails the step when another check failed or a broker throttled Understudy's consumer for at least 5%% of the window; otherwise the step is inconclusive, since Understudy's consumer may be the limit. Each step starts the group at the topics' end; a rebalance in the window makes the lag check inconclusive. Groups in target.observeGroups are sampled the same way and reported, never judged.", r.Consumer.Group)
	if r.Consumer.Group == "" {
		lagNote = "Understudy's consumer group was off (target.consumers.members: 0): consumer lag was not judged."
	}
	r.Notes = append(r.Notes,
		modeNote(e.cfg.Source.Mode),
		"A step passes when Understudy kept the schedule, E2E p99 stayed under the threshold, no produce failed, every broker's request handlers were at least 20% idle, and no partition was under-replicated or shrank its ISR. Host steal over 5%, a missing measurement, or Understudy itself falling behind make a step inconclusive. A step that fell behind while a broker returned throttle time for at least 5% of the window fails instead: a client quota or a cluster limit held it back. A record too large for target.producer.batchBytes is never sent, and makes a step inconclusive.",
		bytesNote(*e.cfg.Thresholds.P99Ms, e.judgedAfter()),
		lagNote,
		totalTime,
	)
}

// noLadderNote is the run's note on its load when there was no ladder and broker-loss's baseline
// minute was measured.
const noLadderNote = "There was no keep-up ladder: Understudy replayed the window at 1× its recorded rate, from its start and looped, until broker-loss was over. This report's measured window is the minute after the warmup: the run asks for the restart only if that minute passes the checks keep-up makes of a step. Where the Broker loss section has a table, its baseline and peak are the worst single second's p99, so they differ from the whole minute's p99. E2E is send to read, matched by partition and offset on Understudy's own clock (ADR-0004), so it includes the producer's linger and batching."

// stepSweep ends a step's matching. With no-loss on it evicts nothing: no-loss decides what
// was lost, unread, expired or foreign once the observer has drained, so a record read more
// than a minute late still matches. Without it, it evicts what is a minute old, so a lagging
// observer or another writer can't grow the joiner for the whole run; the evictions are
// only notes then.
func stepSweep(j *replay.Joiner, noLoss bool) {
	if !noLoss {
		j.Sweep(time.Now(), time.Minute)
	}
}

// judgedAfter is how long after its window's end a keep-up step is judged: the window's last scrape,
// acks and reads have landed by then.
func (e *engine) judgedAfter() time.Duration { return e.scrapeTimeout() + 200*time.Millisecond }

// keepUp runs the keep-up ladder: each step replays the window at a multiple of its
// recorded rate for a warmup and a measured window, and is judged before the next. aborted
// is true when a signal stopped it.
func (e *engine) keepUp(ctx context.Context, s *session) (aborted bool) {
	r, cfg, p := e.r, e.cfg, e.replay
	tm := e.timing()
	if cfg.Source.Mode == "shadow" {
		e.logf("keep-up: the source topics receive %.0f records/s (10 s sample); %s; scrape every %v (Ctrl-C stops and writes a partial report)", *r.Replay.ArrivalPerSec, p.shape.steps(tm), e.interval())
	} else {
		e.logf("keep-up: %d records in the window; %s; scrape every %v (Ctrl-C stops and writes a partial report)",
			p.ranges.Offsets(), p.shape.steps(tm), e.interval())
	}
	r.KeepUp.Seed = p.shape.runSeed()
	if line := conditionsLine(cfg.KeepUpConditions(), r.KeepUp.Seed); line != "" {
		e.logf("%s", line)
	}
	ku := cfg.Tests.KeepUp
	for i := 0; ; i++ {
		m, refine, ok := nextMultiple(ku.Multiples, *ku.RefineSteps, r.KeepUp.Steps)
		if !ok {
			break
		}
		// Before the step's clock starts, so the reset doesn't eat its warmup.
		rerr := s.resetGroup(ctx, e.topics)
		st := Step{Index: i, Multiple: m, Refine: refine, Started: time.Now().UTC()}
		e.logf("  step %d: %gx%s", i, m, map[bool]string{true: " (narrowing the range)"}[refine])
		// Time the group's reads for this step only, after the reset. An ack still in flight
		// from the last step is never timed: the joiner skips acks of records sent before this.
		if s.group != nil {
			s.j.StartGroupTiming()
		}
		connects := s.rp.ReaderConnects()
		serr := keepUpStep(ctx, s.rp, p.shape, &st, m, tm)
		st.ReaderConnections = s.rp.ReaderConnects() - connects
		select {
		case <-ctx.Done():
		case <-time.After(time.Until(st.WindowEnd.Add(e.judgedAfter()))):
		}
		gt := s.j.StopGroupTiming() // a signal stops timing too
		if ctx.Err() != nil {
			aborted = true
			break
		}
		stepSweep(s.j, *cfg.Tests.NoLoss.Enabled)
		e.analyzeStep(&st, s.sc.ticks(), s.obs.Seconds(), s.stats, s.group)
		st.Tail = stepTail(s.tail, &st, serr)
		gsecs := s.groupSeconds()
		st.GroupE2E = stepGroupE2E(*cfg.Target.Consumers.Members, gsecs, st.WindowStart, st.WindowEnd, gt)
		st.Verdict = stepVerdict(serr, rerr, judge(st, *cfg.Thresholds.P99Ms, lagRule{On: s.group != nil, MaxGrowthPerMin: *cfg.Thresholds.MaxLagGrowthPerMin}))
		st.Verdict, st.Tail = unmeasuredTail(st.Verdict, st.Tail)
		st.Verdict = flushReason(st.Verdict, p.shape.events, st.Events, st.Send.Delay)
		st.Verdict = tailReason(st.Verdict, st.Tail)
		r.KeepUp.Steps = append(r.KeepUp.Steps, st)
		e.logf("  step %d: %gx %s, landed %d / sent %d / scheduled %d, ack p99 %.1f ms, E2E p99 %s%s%s%s", i, m, st.Verdict.Status,
			st.Send.Acked, st.Send.Sent, st.Send.Scheduled, st.Send.Ack.P99, p99String(st.E2E.E2E), groupProgress(st.GroupE2E), tailProgress(st.Tail), reasonsString(st.Verdict.Reasons))
	}
	steps := r.KeepUp.Steps
	r.KeepUp.CapacityLow, r.KeepUp.CapacityHigh = capacity(steps)
	r.KeepUp.Verdict = keepUpVerdict(steps, cfg.KeepUpConditions())
	if s.tail != nil {
		r.KeepUp.Verdict = liveRate(r.KeepUp.Verdict)
	}
	if len(steps) > 0 {
		r.WindowStart, r.WindowEnd = steps[0].WindowStart, steps[len(steps)-1].WindowEnd
	}
	return aborted
}

// stepVerdict is a step's verdict. A replay error (serr) makes it inconclusive; so, after
// that, does a failed reset of Understudy's group (rerr), as the step may have started in
// the last one's backlog. With neither, it is the judge's verdict, judged.
func stepVerdict(serr, rerr error, judged StepVerdict) StepVerdict {
	switch {
	case serr != nil:
		return StepVerdict{Status: "inconclusive", Reasons: []string{"replay error: " + serr.Error()}}
	case rerr != nil:
		return StepVerdict{Status: "inconclusive", Reasons: []string{"Understudy's consumer group couldn't start the step at the topics' end: " + rerr.Error()}}
	}
	return judged
}

// analyzeStep fills a step's measurements from its window [WindowStart, WindowEnd]. g is
// Understudy's own consumer group, nil when it is off.
func (e *engine) analyzeStep(st *Step, ticks []tick, secs []consume.Second, stats *replay.Stats, g *replay.Group) {
	in := func(t tick) bool { return !t.At.Before(st.WindowStart) && !t.At.After(st.WindowEnd) }
	var first, last time.Time
	n := 0
	var hostSamples []hostload.Sample
	for _, t := range ticks {
		if in(t) {
			if n == 0 {
				first = t.At
			}
			last, n = t.At, n+1
			hostSamples = append(hostSamples, t.Host)
		}
	}
	st.Host = window.Host(hostSamples, runtime.NumCPU())
	for i, ep := range e.jmx {
		snaps, cov := snapsWhere(ticks, i, in)
		st.Brokers = append(st.Brokers, EndpointBroker{Endpoint: ep, Coverage: cov, Window: window.BrokerWindow(snaps, e.topics)})
	}
	for i, ep := range e.node {
		snaps, cov := snapsWhere(ticks, len(e.jmx)+i, in)
		st.Nodes = append(st.Nodes, EndpointNode{Endpoint: ep, Coverage: cov, Window: window.NodeWindow(snaps)})
	}
	a, z := fullSeconds(st.WindowStart, st.WindowEnd)
	st.E2E = consume.Summarize(secs, a, z)
	st.Send = sendSummary(stats.Window(a, z), z-a, stats.LastError(), e.cfg.Target.Producer.Acks)
	st.Volume = stats.Volume(a, z, time.Now())
	behind := stats.Behind(z)
	st.Send.BehindMs, st.Send.BehindTopic, st.Send.OneSize = float64(behind.By.Milliseconds()), behind.Topic, behind.OneSize
	if g == nil {
		st.Consumer = stepConsumer(false, nil, 0, 0, 0)
	} else {
		commit := time.Duration(*e.cfg.Target.Consumers.CommitIntervalMs) * time.Millisecond
		st.Consumer = stepConsumer(true, groupPoints(ticks, g.Name(), in), commit, g.Throttle(a, z), g.Rebalances(st.WindowStart, st.WindowEnd))
	}
	st.ObservedGroups = observedGroups(ticks, e.cfg.Target.ObserveGroups, in)
	if n >= 2 {
		st.Reconcile = reconcile(st.Brokers, e.topics, secs, first, last)
	} else {
		st.Reconcile = Reconciliation{Detail: "fewer than two scrapes in the window"}
	}
}

// sendSummary is a step's SendSummary from what the producer did in its window, which
// lasted seconds. lastErr is kept only if a send failed in it. acks is the producer's
// acks setting: under "0" no produce response comes back, and a throttle is reported only
// from a response, so the throttle time is unknown there, not 0.
func sendSummary(w replay.SendWindow, seconds int64, lastErr, acks string) SendSummary {
	s := SendSummary{Scheduled: w.Scheduled, Sent: w.Sent, Acked: w.Acked, Failed: w.Failed, Delay: w.Delay, Ack: w.Ack,
		ThrottledMs: window.Value{V: float64(w.Throttle.Milliseconds()), OK: true}}
	if acks == "0" {
		s.ThrottledMs = window.Value{Why: "acks=0: no produce response carries a throttle"}
	}
	if seconds > 0 {
		s.BytesPerSec = float64(w.Bytes) / float64(seconds)
	}
	if s.Failed > 0 {
		s.LastError = lastErr
	}
	if w.TooLarge.Records > 0 {
		s.TooLarge = &w.TooLarge
	}
	return s
}

// stepPhase labels a time by the step it falls in ("step 2 warmup", "step 2 window"), or
// after the steps by catch-up's phase: catch-up:baseline from its start to the stop,
// catch-up:build to the rejoin, catch-up:drain to the end. Then broker-loss's: baseline to
// the confirmation, wait to the leave, event to the tail, tail to the end. A phase an error
// or a signal cut short ends at Ended (EndedAt); one that never started labels nothing.
func stepPhase(steps []Step, cu *CatchUp, bl *BrokerLoss) func(at float64) string {
	return func(at float64) string {
		t := time.Unix(0, int64(at*1e9))
		for _, s := range steps {
			switch {
			case !t.Before(s.Started) && t.Before(s.WindowStart):
				return fmt.Sprintf("step %d warmup", s.Index)
			case !t.Before(s.WindowStart) && !t.After(s.WindowEnd):
				return fmt.Sprintf("step %d window", s.Index)
			}
		}
		if cu != nil {
			switch {
			case !cu.BaselineStarted.IsZero() && !t.Before(cu.BaselineStarted) && t.Before(cmp.Or(cu.Stopped, cu.Ended)):
				return "catch-up:baseline"
			case !cu.Stopped.IsZero() && !t.Before(cu.Stopped) && t.Before(cmp.Or(cu.Rejoined, cu.Ended)):
				return "catch-up:build"
			case !cu.Rejoined.IsZero() && !t.Before(cu.Rejoined) && !t.After(cu.Ended):
				return "catch-up:drain"
			}
		}
		if bl != nil {
			// Event and tail come first: LeftAt may precede ConfirmedAt (the operator restarted
			// the broker before answering), and then the wait is empty.
			switch {
			case !bl.TailStarted.IsZero() && !t.Before(bl.TailStarted) && !t.After(bl.EndedAt):
				return "broker-loss:tail"
			case !bl.LeftAt.IsZero() && !t.Before(bl.LeftAt) && t.Before(cmp.Or(bl.TailStarted, bl.EndedAt)):
				return "broker-loss:event"
			case !bl.BaselineStarted.IsZero() && !t.Before(bl.BaselineStarted) && t.Before(cmp.Or(bl.ConfirmedAt, bl.EndedAt)):
				return "broker-loss:baseline"
			case !bl.ConfirmedAt.IsZero() && !t.Before(bl.ConfirmedAt) && t.Before(cmp.Or(bl.LeftAt, bl.EndedAt)):
				return "broker-loss:wait"
			}
		}
		return "between steps"
	}
}

func p99String(l consume.Latency) string {
	if !l.OK {
		return "n/a"
	}
	return fmt.Sprintf("%.2f ms", l.P99)
}

func reasonsString(reasons []string) string {
	if len(reasons) == 0 {
		return ""
	}
	return ": " + reasons[0]
}

// scraper scrapes every endpoint on a fixed grid in the background.
type scraper struct {
	mu     sync.Mutex
	got    []tick
	cancel context.CancelFunc
	done   chan struct{}
}

// gridStart is a scrape grid's first tick: the next whole second after now. Every tick then
// falls on a whole second (ScrapeInterval is whole), as the observer's seconds do, so
// reconcile's observer span, whole seconds from the first window tick to the last, is the
// brokers' span (RS-T8a). Observe's window starts up to a second later for it.
func gridStart(now time.Time) time.Time { return now.Truncate(time.Second).Add(time.Second) }

func (e *engine) startScraper(parent context.Context, start time.Time, lag func(context.Context) map[string]lagSample) *scraper {
	ctx, cancel := context.WithCancel(parent)
	s := &scraper{cancel: cancel, done: make(chan struct{})}
	endpoints := append(append([]string{}, e.jmx...), e.node...)
	go func() {
		defer close(s.done)
		for k := 0; ; k++ {
			at := start.Add(time.Duration(k) * e.interval())
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(at)):
			}
			host := hostload.Read()
			snaps, sample := e.sampleTick(ctx, endpoints, lag)
			s.mu.Lock()
			s.got = append(s.got, tick{At: at, Snaps: snaps, Lag: sample, Host: host})
			s.mu.Unlock()
		}
	}()
	return s
}

func (s *scraper) ticks() []tick {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]tick(nil), s.got...)
}

func (s *scraper) stop() {
	s.cancel()
	<-s.done
}
