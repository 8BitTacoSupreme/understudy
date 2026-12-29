package run

import (
	"context"
	"fmt"
	"maps"
	"math"
	"net"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hostload"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

const (
	// brokerLossPoll is the metadata poll interval during broker-loss, and each poll's timeout.
	brokerLossPoll = time.Second
	// isrDropLookback is how far before a broker leaves the list its drop out of every ISR
	// may be, and still start the clock (controlled shutdown leaves the ISRs first).
	isrDropLookback = 30 * time.Second
	// maxPollGap is the longest gap between good polls in the event that still judges it.
	maxPollGap = 5 * time.Second
	// brokerLossAnswerWait is how long the typed prompt waits for an answer.
	brokerLossAnswerWait = 5 * time.Minute
)

// brokerLossPre is what preflight knows for the broker-loss check.
type brokerLossPre struct {
	Terminal, Flag bool
	PreflightOnly  bool // a preflight alone never prompts: it reports what a run would do
	NoLadder       bool // keep-up is off: only broker-loss would send traffic
	NoLoss         bool // no-loss is on
	Broker         *int32
	Brokers        []int32 // preflight's broker list
	Bootstrap      []string
	Topics         []kadmin.Topic  // replayAs
	Tunings        []kadmin.Tuning // min.insync.replicas per topic
}

// newBrokerLossPre is what preflight knows of a target with these brokers and replayAs topics.
func (e *engine) newBrokerLossPre(brokers []int32, topics []kadmin.Topic) brokerLossPre {
	return brokerLossPre{Terminal: e.o.Prompt != nil, Flag: e.o.ConfirmBrokerLoss, PreflightOnly: e.o.PreflightOnly,
		NoLadder: !e.cfg.KeepUpOn(), NoLoss: *e.cfg.Tests.NoLoss.Enabled, Broker: e.brokerLossBroker(),
		Brokers: brokers, Bootstrap: e.cluster.Brokers, Topics: topics, Tunings: e.r.Tunings}
}

// brokerLossCheck is preflight's broker-loss check: the first outcome that applies. A run
// that won't do broker-loss has nothing to confirm, so its warn comes before the fails. Without
// a ladder that is a fail too: nothing would be sent.
func brokerLossCheck(c brokerLossPre) (status, detail string) {
	if r := brokerLossTargetReason(c.Bootstrap, len(c.Brokers)); r != "" {
		if c.NoLadder {
			d := "keep-up is off, so only broker-loss would send traffic, and a run can't do it: " + r
			if c.NoLoss {
				d += "; to check no-loss there, on a run, name it without broker-loss: keep-up's ladder comes with it"
			}
			return "fail", d
		}
		return "warn", "a run won't do broker-loss: " + r
	}
	if !c.Terminal && !c.Flag && !c.PreflightOnly {
		return "fail", "there is no terminal to ask on: pass --confirm broker-loss to confirm the event ahead, or, on a run, leave broker-loss out (don't name it, or set enabled: false)"
	}
	if c.Broker != nil && !slices.Contains(c.Brokers, *c.Broker) {
		ids := make([]string, len(c.Brokers))
		for i, id := range c.Brokers {
			ids[i] = fmt.Sprint(id)
		}
		return "fail", fmt.Sprintf("tests.brokerLoss.broker %d isn't in the cluster's broker list (%s)", *c.Broker, strings.Join(ids, ", "))
	}
	var risky []string
	for _, t := range c.Topics {
		n := len(risky)
		for _, tu := range c.Tunings {
			if tu.Scope != "topic" || tu.Resource != t.Name || tu.Key != "min.insync.replicas" {
				continue
			}
			var m int
			if _, err := fmt.Sscan(tu.Value, &m); err != nil {
				break
			}
			if rf := t.ReplicationFactor; rf-1 < m {
				risky = append(risky, fmt.Sprintf("%s: replication factor %d, min.insync.replicas %d: losing a broker stops writes to the partitions it holds, so expect broker-loss to fail", t.Name, rf, m))
			}
			break
		}
		// The RF is known from metadata alone: RF 1 warns even when min.insync.replicas isn't
		// (DescribeConfigs denied), as PF24 relies on.
		if len(risky) == n && t.ReplicationFactor < 2 {
			risky = append(risky, fmt.Sprintf("%s: replication factor %d: losing a broker stops writes to the partitions it holds, so expect broker-loss to fail", t.Name, t.ReplicationFactor))
		}
	}
	if len(risky) > 0 {
		return "warn", strings.Join(risky, "; ")
	}
	how := "a run asks you to type broker-loss"
	if c.Flag {
		how = "--confirm broker-loss given"
	}
	who := "the first broker to leave"
	if c.Broker != nil {
		who = fmt.Sprintf("broker %d", *c.Broker)
	}
	return "pass", how + "; it watches " + who
}

// partitionISR is one partition of a replayAs topic in a metadata poll.
type partitionISR struct {
	Topic     string
	Partition int32
	Replicas  []int32
	ISR       []int32
}

// brokerPoll is one uncached metadata read during broker-loss.
type brokerPoll struct {
	At         time.Time
	Err        error          // a failed poll: never read as absent, present, short or full
	Brokers    []int32        // the Metadata broker list
	Partitions []partitionISR // every partition of the replayAs topics
}

// pollOf reads a Metadata response for topics. A request error, or a topic that is
// missing, carries a topic error or has no partitions, or a partition with no replicas,
// makes the poll a failed one.
func pollOf(at time.Time, resp *kmsg.MetadataResponse, err error, topics []string) brokerPoll {
	p := brokerPoll{At: at}
	if err != nil {
		p.Err = fmt.Errorf("metadata: %w", err)
		return p
	}
	for _, b := range resp.Brokers {
		p.Brokers = append(p.Brokers, b.NodeID)
	}
	byName := make(map[string]kmsg.MetadataResponseTopic, len(resp.Topics))
	for _, t := range resp.Topics {
		if t.Topic != nil {
			byName[*t.Topic] = t
		}
	}
	for _, name := range topics {
		t, ok := byName[name]
		switch {
		case !ok:
			p.Err = fmt.Errorf("metadata: topic %s missing from the response", name)
		case t.ErrorCode != 0:
			p.Err = fmt.Errorf("metadata: topic %s: %w", name, kerr.ErrorForCode(t.ErrorCode))
		case len(t.Partitions) == 0:
			p.Err = fmt.Errorf("metadata: topic %s has no partitions", name)
		}
		if p.Err != nil {
			return p
		}
		for _, mp := range t.Partitions {
			// No replicas would read an empty ISR as the full set (sameSet of two empties).
			if len(mp.Replicas) == 0 {
				return brokerPoll{At: at, Err: fmt.Errorf("metadata: topic %s partition %d has no replicas", name, mp.Partition)}
			}
			p.Partitions = append(p.Partitions, partitionISR{Topic: name, Partition: mp.Partition, Replicas: mp.Replicas, ISR: mp.ISR})
		}
	}
	return p
}

// metadataPoller returns a function that reads topics' metadata afresh on every call. It
// sends a Metadata request through Client.Request, which goes to a broker each time: kadm's
// Metadata and BrokerMetadata, and RequestCachedMetadata, can answer from a cache up to 5
// seconds old, too stale to time a broker leaving. Each poll has a brokerLossPoll timeout.
func metadataPoller(cl *kgo.Client, topics []string) func(ctx context.Context) brokerPoll {
	return func(ctx context.Context) brokerPoll {
		req := kmsg.NewPtrMetadataRequest()
		for _, t := range topics {
			rt := kmsg.NewMetadataRequestTopic()
			rt.Topic = kmsg.StringPtr(t)
			req.Topics = append(req.Topics, rt)
		}
		pctx, cancel := context.WithTimeout(ctx, brokerLossPoll)
		defer cancel()
		resp, err := req.RequestWith(pctx, cl)
		return pollOf(time.Now(), resp, err, topics)
	}
}

func (p brokerPoll) listed(id int32) bool { return slices.Contains(p.Brokers, id) }

// sameSet reports whether a and b hold the same broker ids, in any order.
func sameSet(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for _, id := range a {
		if !slices.Contains(b, id) {
			return false
		}
	}
	return true
}

// short counts the partitions whose ISR is not every replica.
func (p brokerPoll) short() int {
	n := 0
	for _, pt := range p.Partitions {
		if !sameSet(pt.ISR, pt.Replicas) {
			n++
		}
	}
	return n
}

// full: a good poll with ISR == replicas on every partition.
func (p brokerPoll) full() bool { return p.Err == nil && p.short() == 0 }

// outOfEveryISR: id replicates at least one partition and is in none of those ISRs.
func (p brokerPoll) outOfEveryISR(id int32) bool {
	replicates := false
	for _, pt := range p.Partitions {
		if !slices.Contains(pt.Replicas, id) {
			continue
		}
		replicates = true
		if slices.Contains(pt.ISR, id) {
			return false
		}
	}
	return replicates
}

// watch folds metadata polls into the broker-loss event's times.
type watch struct {
	// set by newWatch
	want    *int32        // tests.brokerLoss.broker; nil: the first broker to leave
	initial []int32       // preflight's broker list
	limit   time.Duration // 2 × K, counted from LeftAt
	// results
	Watched                                                 int32
	Left, WrongBroker                                       bool
	GoneAtStart                                             bool    // no good poll before the leave saw Watched listed and in its ISRs (PF33)
	OtherLeft                                               []int32 // other initial brokers absent after the leave
	IsrDroppedAt, DetectedAt, LeftAt, ReturnedAt, IsrFullAt time.Time
	PollErrors, Short                                       int           // Short: at the last good poll
	LongestGap                                              time.Duration // between good polls from the last that saw Watched listed and in its ISRs

	dropAt   map[int32]time.Time     // before the leave: first poll each listed broker was out of every ISR
	seen     map[int32]time.Duration // before the leave: per broker seen listed and in its ISRs, the longest gap between good polls since
	lastGood time.Time               // the last good poll
}

func newWatch(want *int32, initial []int32, limit time.Duration) *watch {
	return &watch{want: want, initial: initial, limit: limit, dropAt: map[int32]time.Time{}, seen: map[int32]time.Duration{}}
}

// absent lists the initial brokers missing from p's broker list, lowest first.
func (w *watch) absent(p brokerPoll) []int32 {
	var ids []int32
	for _, id := range w.initial {
		if !p.listed(id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (w *watch) add(p brokerPoll) {
	if p.Err != nil {
		w.PollErrors++
		return
	}
	if !w.Left {
		w.noteSeen(p)
		if gone := w.absent(p); len(gone) > 0 {
			w.leave(p, gone)
		} else {
			w.noteDrops(p)
		}
		return
	}
	if gap := p.At.Sub(w.lastGood); gap > w.LongestGap {
		w.LongestGap = gap
	}
	w.lastGood = p.At
	w.Short = p.short()
	for _, id := range w.absent(p) {
		if id != w.Watched && !slices.Contains(w.OtherLeft, id) {
			w.OtherLeft = append(w.OtherLeft, id)
		}
	}
	listed := p.listed(w.Watched)
	if !listed {
		w.ReturnedAt = time.Time{}
		w.IsrFullAt = time.Time{}
	} else if w.ReturnedAt.IsZero() {
		w.ReturnedAt = p.At
	}
	if listed && p.full() && w.IsrFullAt.IsZero() {
		w.IsrFullAt = p.At
	}
}

// noteSeen keeps, before the leave, for each initial broker seen listed and in its ISRs at a
// good poll, the longest gap between good polls since it last was (PF33): its leave's first sign
// came after that poll, so failed polls in between leave its time open by up to that gap.
func (w *watch) noteSeen(p brokerPoll) {
	gap := p.At.Sub(w.lastGood)
	w.lastGood = p.At
	for _, id := range w.initial {
		if p.listed(id) && !p.outOfEveryISR(id) {
			w.seen[id] = 0
		} else if g, ok := w.seen[id]; ok {
			w.seen[id] = max(g, gap)
		}
	}
}

// noteDrops keeps, before the leave, the first poll in which each listed initial broker
// was out of every ISR it replicates. A full poll forgets them.
func (w *watch) noteDrops(p brokerPoll) {
	if p.full() {
		clear(w.dropAt)
		return
	}
	for _, id := range w.initial {
		if _, seen := w.dropAt[id]; !seen && p.outOfEveryISR(id) {
			w.dropAt[id] = p.At
		}
	}
}

// leave records the first poll with an initial broker absent (R2 picks which one).
func (w *watch) leave(p brokerPoll, gone []int32) {
	w.Left = true
	w.DetectedAt, w.LeftAt = p.At, p.At
	w.Short = p.short()
	w.Watched = gone[0]
	if w.want != nil {
		if slices.Contains(gone, *w.want) {
			w.Watched = *w.want
		} else {
			w.WrongBroker = true
		}
	}
	for _, id := range gone {
		if id != w.Watched {
			w.OtherLeft = append(w.OtherLeft, id)
		}
	}
	if drop, ok := w.dropAt[w.Watched]; ok && w.DetectedAt.Sub(drop) <= isrDropLookback {
		w.IsrDroppedAt = drop
		w.LeftAt = drop
	}
	// With no good poll that saw it listed and in its ISRs, it was gone before the watch began.
	if g, ok := w.seen[w.Watched]; ok {
		w.LongestGap = g
	} else {
		w.GoneAtStart = true
	}
}

// leaveLine is what the prompt says once a broker has left, in place of its question. It asks for
// broker-loss only when typing it can still measure this leave, as of the newest poll, at last: not
// when the broker was gone at the start or isn't the one asked for, and not once another broker is
// out too or there was no good poll for over maxPollGap, which can come later. judgeBrokerLoss
// judges none of the four, and none of them is ever undone.
func (w *watch) leaveLine(last time.Time) string {
	switch {
	case w.GoneAtStart: // first: "has left" isn't known of it
		return fmt.Sprintf("broker-loss: broker %d was already out: don't restart another; this run can't measure it", w.Watched)
	case w.WrongBroker:
		return fmt.Sprintf("broker-loss: broker %d has left, not broker %d: don't restart another; this run can't measure it", w.Watched, *w.want)
	case len(w.OtherLeft) > 0, max(w.LongestGap, last.Sub(w.lastGood)) > maxPollGap:
		return fmt.Sprintf("broker-loss: broker %d has left: don't restart another; this run can't measure it", w.Watched)
	}
	return fmt.Sprintf("broker-loss: broker %d has left: don't restart another; type broker-loss if this is the restart to measure", w.Watched)
}

// notWhole is why p, a good poll before any leave, isn't of a whole cluster, or "". Every broker
// preflight listed has to be in it: the watch counts a leave against that list, so one of them out
// would be the leave at once. One that was out before preflight isn't on that list: the ISRs of the
// partitions it holds are short.
func (w *watch) notWhole(p brokerPoll) string {
	gone, short := w.absent(p), p.short()
	ids := make([]string, len(gone))
	for i, id := range gone {
		ids[i] = fmt.Sprint(id)
	}
	switch {
	case len(gone) == 1:
		return "broker " + ids[0] + " is out of the cluster"
	case len(gone) > 1:
		return "brokers " + strings.Join(ids, ", ") + " are out of the cluster"
	case short == 1:
		return "the ISR is short on 1 replayAs partition"
	case short > 1:
		return "the ISR is short on " + Thousands(int64(short)) + " replayAs partitions"
	}
	return ""
}

// recovered: the watched broker left, and one poll since found it listed with full ISR.
func (w *watch) recovered() bool { return w.Left && !w.IsrFullAt.IsZero() }

func (w *watch) overLimit(now time.Time) bool { return w.Left && now.Sub(w.LeftAt) >= w.limit }

// finish folds the gap from the last good poll to end into LongestGap.
func (w *watch) finish(end time.Time) {
	if w.Left {
		if gap := end.Sub(w.lastGood); gap > w.LongestGap {
			w.LongestGap = gap
		}
	}
}

// brokerLossBroker is tests.brokerLoss.broker as a broker id, nil when unset.
func (e *engine) brokerLossBroker() *int32 {
	b := e.cfg.Tests.BrokerLoss.Broker
	if b == nil {
		return nil
	}
	id := int32(*b)
	return &id
}

// newBrokerLoss is a broker-loss with what the config asks for, and the facts to judge it by.
func (e *engine) newBrokerLoss() (*BrokerLoss, brokerLossFacts) {
	th := e.cfg.Thresholds
	k := time.Duration(*th.RecoverySeconds) * time.Second
	f := brokerLossFacts{Want: e.brokerLossBroker(), Threshold: k, Limit: 2 * k, P99Ms: *th.P99Ms}
	return &BrokerLoss{Broker: f.Want, LimitSeconds: f.Limit.Seconds(), RecoveryThresholdSeconds: k.Seconds(),
		P99ThresholdMs: f.P99Ms, PollIntervalMs: int(brokerLossPoll.Milliseconds())}, f
}

// brokerLoss runs broker-loss on the run's session, after keep-up's ladder or without one, and
// fills e.r.BrokerLoss: a 1x baseline, checked when there was no ladder (baselineHealth), the
// operator's confirmation, the wait for a broker to leave, the event to full ISR or the limit, and a
// tail, all on one 1x step; then the verdict. stopped is true when a signal came before it was over:
// it may have ended only the wait for the step's sends, and then a not-run verdict keeps its reason.
func (e *engine) brokerLoss(ctx context.Context, s *session) (stopped bool) {
	r := e.r
	bl, f := e.newBrokerLoss()
	r.BrokerLoss = bl
	var brokers []int32 // preflight's
	if c := r.Preflight.Cluster; c != nil {
		for _, b := range c.Brokers {
			brokers = append(brokers, b.ID)
		}
	}
	w := newWatch(f.Want, brokers, f.Limit)
	low := 1.0 // without a ladder, baselineHealth is the check at 1x
	if r.KeepUp != nil {
		low = r.KeepUp.CapacityLow
	}
	if f.NotRun = brokerLossGate(e.cluster.Brokers, len(brokers), low); f.NotRun == "" {
		e.brokerLossPhases(ctx, s, bl, &f, w)
	}
	f.fromWatch(w)
	if w.Left {
		// Let the tail's last scrape, acks and reads land, as keep-up waits out a step's.
		select {
		case <-ctx.Done():
		case <-time.After(time.Until(bl.EndedAt.Add(e.scrapeTimeout() + 200*time.Millisecond))):
		}
		f.Signal = f.Signal || ctx.Err() != nil
		eventFacts(&f, w, bl, s.stats.Window, s.stats.FirstErrorSinceMark, s.obs.Seconds(), s.stats.Seconds())
		bl.Host, bl.UrpPeak = eventTicks(s.sc.ticks(), len(e.jmx), w, bl)
	}
	bl.Status, bl.Verdict, bl.Reasons = judgeBrokerLoss(f)
	bl.record(f, w)
	e.logf("broker-loss: %s", bl.Verdict)
	return f.Signal || ctx.Err() != nil
}

// brokerLossPhases runs the baseline, then the prompt, wait and event (watchBrokerLoss), then
// the tail, on one 1x step that it ends and waits for on every way out. Without a ladder the
// baseline has to pass keep-up's check first (baselineHealth), and the cluster has to be whole
// right before the prompt (clusterWhole). A signal before the
// tail sets f.Signal (brokerLoss reads one in the tail from ctx), a replay error f.Err, and a
// reason not to run f.NotRun.
func (e *engine) brokerLossPhases(ctx context.Context, s *session, bl *BrokerLoss, f *brokerLossFacts, w *watch) {
	cl, err := kgo.NewClient(slices.Concat(e.conn, []kgo.Opt{kgo.ClientID("understudy-brokerloss")})...)
	if err != nil {
		f.NotRun = "Understudy's metadata client didn't start: " + err.Error()
		return
	}
	defer cl.Close()

	// Baseline: 1x from the topics' end; its p99 over the last baseline().
	length := e.timing().Warmup + e.baseline()
	began := time.Now().UTC()
	s.stats.MarkErrors()
	if err := s.resetGroup(ctx, e.topics); err != nil && ctx.Err() == nil {
		if e.r.KeepUp == nil {
			f.NotRun = notHealthy(stepVerdict(nil, err, StepVerdict{}))
			return
		}
		f.Err = phaseFailed[phaseReset] + err.Error()
	}
	bl.BaselineStarted = began
	f.Baseline = window.Value{Why: "stopped during the baseline"}
	until, endStep := context.WithCancel(context.Background())
	stepDone := make(chan error, 1)
	start := time.Now()
	go func() {
		stepDone <- s.rp.StepUntil(ctx, until, 1, length+brokerLossAnswerWait+e.leaveWait()+f.Limit+e.interval()+time.Minute)
	}()
	// Every way out ends the step and waits for it, so its 1x never runs on into no-loss.
	defer func() {
		endStep()
		if err := e.awaitStep(ctx, stepDone, s.stats.Window, bl.BaselineStarted, brokerLossStepGrace, brokerLossWaitLog); err != nil && ctx.Err() == nil && f.Err == "" {
			f.Err = "replay error during broker-loss: " + err.Error()
		}
		bl.EndedAt = time.Now().UTC()
	}()
	e.logf("broker-loss: baseline at 1x for %s", Span(length))
	end := start.Add(length)
	select {
	case <-ctx.Done():
		f.Signal = true
		return
	case <-time.After(time.Until(end)):
	}
	f.Baseline = baselineP99(s.obs.Seconds(), end.Add(-e.baseline()), end)
	if e.r.KeepUp == nil {
		if f.NotRun = e.baselineHealth(ctx, s, stepDone, start, end); f.NotRun != "" {
			return
		}
	}

	// Prompt, wait and event, polled from the prompt on, or from the last check before it.
	polls, stopPolls := pollEvery(ctx, brokerLossPoller(cl, e.topics))
	defer stopPolls()
	if e.r.KeepUp == nil && !e.clusterWhole(ctx, stepDone, polls, f, w) {
		return
	}
	if !e.watchBrokerLoss(ctx, stepDone, polls, bl, f, w) {
		return
	}
	stopPolls()
	e.brokerLossTail(ctx, bl)
}

// brokerLossPoller is metadataPoller: a test replaces it to say what broker-loss's polls read.
var brokerLossPoller = metadataPoller

// judgeBaseline is judge: a test replaces it to give baselineHealth a verdict.
var judgeBaseline = judge

// notHealthy is why broker-loss doesn't run when its 1x baseline got v, or "" when v is a pass.
// Only a fail says something about the cluster.
func notHealthy(v StepVerdict) string {
	if v.Status == "pass" {
		return ""
	}
	why := "the check at 1× couldn't judge the cluster: "
	if v.Status == "fail" {
		why = "the cluster didn't pass the check at 1×: "
	}
	return why + v.Reasons[0]
}

// baselineHealth is the check that stands in for keep-up's 1x step when there is no ladder: the
// operator isn't asked to restart a broker of a cluster that isn't healthy at 1x. It waits for the
// baseline minute's last scrape, makes the minute the run's measured window, and judges it as
// keep-up judges a step, with step, the 1x step's result, as the step's error. It returns why
// broker-loss doesn't run, or "". A signal ends its wait, with "": clusterWhole reads the signal
// before anything is asked.
func (e *engine) baselineHealth(ctx context.Context, s *session, step chan error, started, end time.Time) (notRun string) {
	select {
	case <-ctx.Done():
		return ""
	case <-time.After(time.Until(end.Add(e.scrapeTimeout() + 200*time.Millisecond))):
	}
	// Read before ctx: a step that a signal ended is then always seen with the signal.
	_, serr := stepEnded(step)
	if ctx.Err() != nil { // it ends the step too, which would read as a replay error
		return ""
	}
	stepSweep(s.j, *e.cfg.Tests.NoLoss.Enabled)
	st := Step{Multiple: 1, Started: started.UTC(), WindowStart: end.Add(-e.baseline()).UTC(), WindowEnd: end.UTC()}
	e.analyzeStep(&st, s.sc.ticks(), s.obs.Seconds(), s.stats, s.group)
	e.r.measured(st)
	v := stepVerdict(serr, nil, judgeBaseline(st, *e.cfg.Thresholds.P99Ms, lagRule{On: s.group != nil, MaxGrowthPerMin: *e.cfg.Thresholds.MaxLagGrowthPerMin}))
	e.logf("broker-loss: baseline %s, landed %d / sent %d / scheduled %d, ack p99 %.1f ms, E2E p99 %s%s", v.Status,
		st.Send.Acked, st.Send.Sent, st.Send.Scheduled, st.Send.Ack.P99, p99String(st.E2E.E2E), reasonsString(v.Reasons))
	return notHealthy(v)
}

// clusterWhole is the last check before broker-loss, without a ladder, asks for a restart, or waits
// for one that was confirmed ahead: the last scrape the baseline was judged by is seconds old by
// then, and with a broker out already a restart takes a second one down. It reads polls until a good
// one, which has to be of a whole cluster (notWhole) and is then the watch's first. If it isn't, or
// none comes within maxPollGap, it returns false with f.NotRun, which it logs at once, as stuck sends
// can hold the verdict back; also when mayAsk says that broker-loss is over.
func (e *engine) clusterWhole(ctx context.Context, step chan error, polls <-chan brokerPoll, f *brokerLossFacts, w *watch) bool {
	for began := time.Now(); ; {
		var p brokerPoll
		select {
		case <-ctx.Done():
		case err := <-step:
			step <- err // for mayAsk
		case p = <-polls:
		}
		if !e.mayAsk(ctx, step, f) {
			return false
		}
		if p.Err == nil {
			if f.NotRun = w.notWhole(p); f.NotRun != "" {
				e.logf("broker-loss: don't restart a broker: %s", f.NotRun)
				return false
			}
			w.add(p)
			return true
		}
		w.add(p) // only counted
		if p.At.Sub(began) >= maxPollGap {
			f.NotRun = fmt.Sprintf("no metadata read succeeded in %s: %v", Span(maxPollGap), p.Err)
			e.logf("broker-loss: don't restart a broker: %s", f.NotRun)
			return false
		}
	}
}

// mayAsk is false, and broker-loss is over, once a signal came (f.Signal) or the 1x load is gone
// (f.NotRun): nothing is asked of the operator then. It reads step before ctx, as baselineHealth
// does: a step that a signal ended is then always seen with the signal.
func (e *engine) mayAsk(ctx context.Context, step chan error, f *brokerLossFacts) bool {
	ended, err := stepEnded(step)
	if ctx.Err() != nil {
		f.Signal = true
		return false
	}
	if ended {
		return e.loadLost(f, err)
	}
	return true
}

// loadLost ends broker-loss, with false: the 1x step is over, with err, and no broker has left.
func (e *engine) loadLost(f *brokerLossFacts, err error) bool {
	f.NotRun = "the 1× load stopped before a broker left"
	if err != nil {
		f.NotRun += ": " + err.Error()
	}
	e.logf("broker-loss: the 1x load has stopped: don't restart a broker")
	return false
}

// measured makes st's window the run's measured window, as observe's is.
func (r *Result) measured(st Step) {
	r.WindowStart, r.WindowEnd = st.WindowStart, st.WindowEnd
	a, z := fullSeconds(st.WindowStart, st.WindowEnd)
	r.E2E.Window, r.E2E.Seconds = st.E2E, max(0, z-a)
	r.E2E.RecordsPerSec = window.Value{Why: "window shorter than one whole second"}
	if z > a {
		r.E2E.RecordsPerSec = window.Value{V: float64(st.E2E.Records) / float64(z-a), OK: true}
	}
	if len(r.Preflight.RTTFloorMs) > 0 {
		r.E2E.MinRTTFloorMs = slices.Min(slices.Collect(maps.Values(r.Preflight.RTTFloorMs)))
	}
	r.Brokers, r.Nodes, r.ObservedGroups, r.Reconcile = st.Brokers, st.Nodes, st.ObservedGroups, st.Reconcile
}

// brokerLossTail is the tail: one scrape interval, so the scrape catches the state the event
// ended in. It says so as it starts, as each phase does, and a signal ends it at once. It runs
// only after a leave, so brokerLoss reads that signal from ctx once the tail's last scrape has
// had time to land.
func (e *engine) brokerLossTail(ctx context.Context, bl *BrokerLoss) {
	bl.TailStarted = time.Now().UTC()
	e.logf("broker-loss: tail for %s (one scrape interval)", Span(e.interval()))
	select {
	case <-ctx.Done():
	case <-time.After(e.interval()):
	}
}

// brokerLossWaitLog is how often broker-loss says it is still waiting: for the leave, and for a
// step that hasn't ended (awaitStep).
const brokerLossWaitLog = 30 * time.Second

// brokerLossStepGrace is how long the step has to end once it is told to before awaitStep
// says what it is waiting for.
const brokerLossStepGrace = 5 * time.Second

// awaitStep waits for broker-loss's step to end (done) after its until was cancelled, and
// returns its error. With the watched broker still out and a partition that can't take writes
// (RF 1, or below min.insync.replicas), the step's senders wait in Produce, under the run's
// ctx, for acks that don't come, so the step doesn't end (PF24). So once grace has passed, it
// says every `every` how many records sent since `since` are still waiting for an ack, until
// the step ends or ctx does; either way it waits for the step.
func (e *engine) awaitStep(ctx context.Context, done <-chan error, sends func(from, to int64) replay.SendWindow, since time.Time, grace, every time.Duration) error {
	t := time.NewTimer(grace)
	defer t.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return <-done
		case <-t.C:
			w := sends(since.Unix(), time.Now().Unix()+1)
			e.logf("broker-loss: %s records still waiting for an ack; the run waits for them (Ctrl-C ends it)", Thousands(w.Sent-w.Acked-w.Failed))
			t.Reset(every)
		}
	}
}

// stepEnded says whether broker-loss's 1x step is over, and its error, which it leaves in step
// for awaitStep.
func stepEnded(step chan error) (ended bool, err error) {
	select {
	case err = <-step:
		step <- err
		return true, err
	default:
		return false, nil
	}
}

// pollEvery calls poll at once, then every brokerLossPoll, and sends each result on polls.
// stop cancels a poll in flight and waits for the poller to end; calling it again is a no-op.
func pollEvery(ctx context.Context, poll func(context.Context) brokerPoll) (polls <-chan brokerPoll, stop func()) {
	pctx, cancel := context.WithCancel(ctx)
	out := make(chan brokerPoll)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(brokerLossPoll)
		defer tick.Stop()
		for {
			select {
			case out <- poll(pctx):
			case <-pctx.Done():
				return
			}
			select {
			case <-tick.C:
			case <-pctx.Done():
				return
			}
		}
	}()
	return out, func() { cancel(); <-done }
}

// watchBrokerLoss runs broker-loss's prompt, wait and event, folding every poll into w from
// the prompt on, so a broker gone before the confirmation is seen at its first sign. A poll's
// time is the wait's and the event's clock: a poll, good or failed, comes every brokerLossPoll.
// step is the 1x step's result, or nil: until a broker leaves, its end stops broker-loss, with
// the prompt withdrawn, so nobody is asked to restart a broker while no load is running. It
// stays in step for awaitStep. A leave while the prompt is up goes to the prompt, which says so
// at once, as it still asks for a restart, and again when what it says of the leave changes.
// It returns true when the event ended (full ISR or the limit); false when a signal stopped it
// (f.Signal) or there was nothing to watch (f.NotRun).
func (e *engine) watchBrokerLoss(ctx context.Context, step chan error, polls <-chan brokerPoll, bl *BrokerLoss, f *brokerLossFacts, w *watch) bool {
	var last time.Time // the newest poll's
	good := false      // a good poll was read
	var op func(context.Context)
	// operate calls the operator hook once the wait has begun and a good poll was read (PF33): a
	// restart before the first good poll would read as a broker gone at the start.
	operate := func() {
		if op != nil && good {
			go op(ctx)
			op = nil
		}
	}
	add := func(p brokerPoll) {
		w.add(p)
		last, good = p.At, good || p.Err == nil
		operate()
	}

	if !e.mayAsk(ctx, step, f) {
		return false
	}

	// Prompt.
	pctx, withdraw := context.WithCancel(ctx)
	defer withdraw()
	type answer struct {
		by, notRun string
		err        error
	}
	answered := make(chan answer, 1)
	left := make(chan string, 1) // one line, the newest: the prompt may be busy, or over
	go func() {
		by, notRun, err := confirmBrokerLoss(pctx, e.o.Out, e.o.Prompt, e.r.Cluster, f.Want, left, e.o.ConfirmBrokerLoss, brokerLossAnswerWait)
		answered <- answer{by, notRun, err}
	}()
	var a answer
	said := "" // the last line sent on left
	for asked := true; asked; {
		select {
		case p := <-polls:
			add(p)
		case a = <-answered:
			asked = false
		case err := <-step:
			step <- err // for awaitStep
			if w.Left {
				step = nil // ended after the leave: awaitStep reports it
				continue
			}
			withdraw()
			<-answered // so nothing is asked after loadLost's line
			if ctx.Err() != nil {
				f.Signal = true
				return false
			}
			return e.loadLost(f, err)
		}
		// The prompt says it, not this loop: written from here, it could come before the question.
		if w.Left {
			if line := w.leaveLine(last); line != said {
				select {
				case <-left: // not read yet, and no longer true
				default:
				}
				left <- line // never blocks: only this loop sends
				said = line
			}
		}
	}
	if a.err != nil || ctx.Err() != nil {
		f.Signal = true
		return false
	}
	if a.notRun != "" {
		f.NotRun = a.notRun
		if w.Left {
			f.NotRun += fmt.Sprintf("; broker %d was out of the cluster", w.Watched)
		}
		return false
	}
	bl.ConfirmedAt, bl.ConfirmedBy = time.Now().UTC(), a.by

	// Wait: a leave read before the confirmation counts. The line is the cue to restart a broker,
	// so it isn't printed with one out.
	wait := e.leaveWait()
	if !w.Left {
		e.logf("broker-loss: waiting up to %s for a broker to leave", Span(wait))
	}
	op = e.o.BrokerLossOperator
	operate()
	for logged := bl.ConfirmedAt; !w.Left; {
		select {
		case <-ctx.Done():
			f.Signal = true
			return false
		case p := <-polls:
			add(p)
		case err := <-step:
			step <- err // for awaitStep
			if ctx.Err() != nil {
				f.Signal = true
				return false
			}
			return e.loadLost(f, err)
		}
		if w.Left {
			break
		}
		waited := last.Sub(bl.ConfirmedAt)
		if waited >= wait {
			f.NotRun = fmt.Sprintf("no broker left within %s of the confirmation", Span(wait))
			return false
		}
		if last.Sub(logged) >= brokerLossWaitLog {
			e.logf("broker-loss: still waiting, %s left", Span(wait-waited))
			logged = last
		}
	}

	// Event: until the broker is back with every ISR full, or the limit.
	from := "the broker list"
	if !w.IsrDroppedAt.IsZero() {
		from = "isr drop"
	}
	e.logf("broker-loss: broker %d left (clock from %s, detected %.1f s later)", w.Watched, from, w.DetectedAt.Sub(w.LeftAt).Seconds())
	var back time.Time // the return last logged
	for {
		if r := w.ReturnedAt; !r.IsZero() && !r.Equal(back) {
			e.logf("broker-loss: broker %d back after %.1f s", w.Watched, r.Sub(w.DetectedAt).Seconds())
			back = r
		}
		if w.recovered() || w.overLimit(last) {
			break
		}
		select {
		case <-ctx.Done():
			f.Signal = true
			w.finish(time.Now())
			return false
		case p := <-polls:
			add(p)
		}
	}
	if w.recovered() {
		e.logf("broker-loss: every replayAs partition has its full ISR, %.1f s after the leave", w.IsrFullAt.Sub(w.LeftAt).Seconds())
	}
	// The event's polls end here; the tail is for the scrape.
	w.finish(last)
	return true
}

// eventWindow is the window the event's latency, sends, host load and URP peak read (PF2): the
// leave to the end of the tail, [LeftAt, EndedAt). The "event" phase label stops at the tail.
func eventWindow(w *watch, bl *BrokerLoss) (from, to time.Time) { return w.LeftAt, bl.EndedAt }

// eventFacts fills f's sends, latency and behind from the event window (eventWindow). sends is
// the producer's sends over whole seconds, firstErr the first produce error since the baseline
// began.
func eventFacts(f *brokerLossFacts, w *watch, bl *BrokerLoss, sends func(from, to int64) replay.SendWindow, firstErr func() string, secs []consume.Second, sendSecs []replay.SendSecond) {
	from, to := eventWindow(w, bl)
	f.Sends = sends(fullSeconds(from, to))
	if f.Sends.Failed > 0 {
		f.FirstErr = firstErr()
	}
	f.Peak, f.Over, f.Stall = eventLatency(secs, sendSecs, from, to, f.P99Ms)
	f.Behind = understudyBehind(f.Sends, to.Sub(from), f.P99Ms)
}

// eventTicks is the host load over the ticks in the event window (eventWindow), and the highest
// per-tick sum over the jmx endpoints (each tick's first jmx snapshots) of the scraped
// UnderReplicatedPartitions, nil when no tick in the window has it.
func eventTicks(ticks []tick, jmx int, w *watch, bl *BrokerLoss) (window.HostWindow, *float64) {
	from, to := eventWindow(w, bl)
	var host []hostload.Sample
	var peak *float64
	for _, t := range ticks {
		if t.At.Before(from) || !t.At.Before(to) {
			continue
		}
		host = append(host, t.Host)
		sum, found := 0.0, false
		for _, s := range t.Snaps[:jmx] { // a failed scrape has no series
			if v, ok := window.UnderReplicated(s); ok {
				sum, found = sum+v, true
			}
		}
		if found && (peak == nil || sum > *peak) {
			peak = &sum
		}
	}
	return window.Host(host, runtime.NumCPU()), peak
}

// fromWatch sets f's event facts from w.
func (f *brokerLossFacts) fromWatch(w *watch) {
	f.Watched, f.Left, f.WrongBroker, f.OtherLeft = w.Watched, w.Left, w.WrongBroker, w.OtherLeft
	f.GoneAtStart = w.GoneAtStart
	f.Returned, f.Full = w.Left && !w.ReturnedAt.IsZero(), w.recovered()
	if f.Full {
		f.Recovery = w.IsrFullAt.Sub(w.LeftAt)
	}
	f.Short, f.Gap = w.Short, w.LongestGap
}

// record fills bl's measurements from the watch and the facts: the event's times when a broker
// left, the latency, the sends and the polls.
func (bl *BrokerLoss) record(f brokerLossFacts, w *watch) {
	if w.Left {
		id := w.Watched
		bl.LeftBroker = &id
		bl.DetectedAt, bl.LeftAt = w.DetectedAt.UTC(), w.LeftAt.UTC()
		if !w.IsrDroppedAt.IsZero() {
			drop := w.IsrDroppedAt.UTC()
			bl.IsrDroppedAt = &drop
		}
		if !w.ReturnedAt.IsZero() {
			bl.ReturnedAt = w.ReturnedAt.UTC()
			out := w.ReturnedAt.Sub(w.DetectedAt).Seconds()
			bl.OutSeconds = &out
		}
		if f.Full {
			bl.IsrFullAt = w.IsrFullAt.UTC()
			rec := f.Recovery.Seconds()
			bl.RecoverySeconds = &rec
		}
	}
	bl.BaselineP99Ms, bl.PeakP99Ms, bl.SecondsOverP99, bl.LongestNoReadSeconds = f.Baseline, f.Peak, f.Over, f.Stall
	bl.Sends = BrokerLossSends{Scheduled: f.Sends.Scheduled, Sent: f.Sends.Sent, Acked: f.Sends.Acked, Failed: f.Sends.Failed,
		FirstError: f.FirstErr, Behind: f.Behind}
	if f.Behind {
		bl.Sends.BehindWhy = behindReason(f.Sends)
	}
	bl.PartitionsShort, bl.PollErrors, bl.LongestPollGapSeconds, bl.OtherBrokersLeft = w.Short, w.PollErrors, w.LongestGap.Seconds(), w.OtherLeft
}

// managedHost is the first bootstrap host on Confluent Cloud (its name, port stripped,
// ends in .confluent.cloud, any case), or "".
func managedHost(bootstrap []string) string {
	for _, b := range bootstrap {
		name := b
		if h, _, err := net.SplitHostPort(b); err == nil {
			name = h
		}
		if strings.HasSuffix(strings.ToLower(name), ".confluent.cloud") {
			return name
		}
	}
	return ""
}

// brokerLossTargetReason is the not-run reason that depends on the target alone (a managed
// host, one broker), or "". The gate and preflight's check share it.
func brokerLossTargetReason(bootstrap []string, brokers int) string {
	if h := managedHost(bootstrap); h != "" {
		return fmt.Sprintf("the target is Confluent Cloud (%s), whose brokers you can't restart", h)
	}
	if brokers < 2 {
		return "the cluster has one broker"
	}
	return ""
}

// brokerLossGate is why broker-loss doesn't run, or "" when it does. brokers is the
// cluster's broker count at preflight, capacityLow keep-up's highest passed multiple.
func brokerLossGate(bootstrap []string, brokers int, capacityLow float64) string {
	if r := brokerLossTargetReason(bootstrap, brokers); r != "" {
		return r
	}
	if capacityLow < 1 {
		return "no keep-up step at 1× or above passed"
	}
	return ""
}

// inSeconds: the second unix is in [from, to), counted in whole seconds.
func inSeconds(unix int64, from, to time.Time) bool {
	return unix >= from.Unix() && unix < to.Unix()
}

// baselineP99 is the highest per-second E2E p99 the observer read in [from, to).
func baselineP99(secs []consume.Second, from, to time.Time) window.Value {
	best := window.Value{Why: "the observer read nothing in the baseline minute"}
	for _, s := range secs {
		if l := s.Latency(); inSeconds(s.Unix, from, to) && l.OK && (!best.OK || l.P99 > best.V) {
			best = window.Value{V: l.P99, OK: true}
		}
	}
	return best
}

// eventLatency reads each second in [from, to): one whose p99 is over p99Ms, or in which
// Understudy sent records and the observer read none (a stall, the worst latency), counts in
// over; a second with nothing sent and nothing read counts in neither. stall is the longest
// run of stall seconds, and peak the highest readable p99.
func eventLatency(secs []consume.Second, sends []replay.SendSecond, from, to time.Time, p99Ms float64) (peak window.Value, over, stall int) {
	peak = window.Value{Why: "no reads in the event"}
	read := map[int64]consume.Latency{}
	for _, s := range secs {
		if inSeconds(s.Unix, from, to) {
			read[s.Unix] = s.Latency()
		}
	}
	sent := map[int64]int64{}
	for _, s := range sends {
		sent[s.Unix] += s.Sent
	}
	run := 0
	for sec := from.Unix(); sec < to.Unix(); sec++ {
		switch l := read[sec]; {
		case l.OK:
			run = 0
			if !peak.OK || l.P99 > peak.V {
				peak = window.Value{V: l.P99, OK: true}
			}
			if l.P99 > p99Ms {
				over++
			}
		case sent[sec] > 0:
			over++
			run++
			stall = max(stall, run)
		default:
			run = 0 // nothing sent: not a stall, and the end of one
		}
	}
	return peak, over, stall
}

// understudyBehind is keep-up's split (judge, keepup.go) over the event: Understudy fell
// behind its schedule while the acks were fast and no broker held its sends back. Behind
// with slow acks, or held back by throttle, is the cluster's doing, which the p99 and the
// recovery judge. The throttle is w.Throttle, the producer's own throttle hook's, as in
// keep-up: keep-up reads it through SendSummary.ThrottledMs, which wraps the same number in
// a Value only so acks=0 can say it is unknown; here, under acks=0, it is 0 and holds
// nothing back.
func understudyBehind(w replay.SendWindow, event time.Duration, p99Ms float64) bool {
	sentOK := float64(w.Sent) >= keptSchedule*float64(w.Scheduled) && w.Delay.P99 <= maxSendDelayMs
	ackSlow := w.Ack.P99 > p99Ms
	heldBack := float64(w.Throttle) >= minThrottledShare*float64(event)
	return !sentOK && !ackSlow && !heldBack
}

// behindReason is the verdict's text for Understudy falling behind over sends, and the
// result's sends.behind_why.
func behindReason(sends replay.SendWindow) string {
	return fmt.Sprintf("Understudy fell behind its own schedule during the event (sent %s of %s scheduled, ack p99 %.0f ms); not judged.",
		Thousands(sends.Sent), Thousands(sends.Scheduled), sends.Ack.P99)
}

// brokerLossFacts is everything the broker-loss verdict reads.
type brokerLossFacts struct {
	NotRun               string // a gate or prompt reason
	Want                 *int32
	Watched              int32
	Left, Returned, Full bool
	WrongBroker          bool
	GoneAtStart          bool
	OtherLeft            []int32
	Recovery             time.Duration // IsrFullAt − LeftAt when Full
	Threshold, Limit     time.Duration // K and 2K
	Short                int
	Signal               bool
	Err                  string        // a replay error during broker-loss
	Gap                  time.Duration // watch.LongestGap
	Baseline, Peak       window.Value
	P99Ms                float64
	Over, Stall          int
	Sends                replay.SendWindow
	FirstErr             string
	Behind               bool // understudyBehind
}

// judgeBrokerLoss gives the status and verdict line of the first row that matches, and the
// text of every other row that matches, apart from not run, degraded and pass. A not-run
// test has no event, so nothing else about it is judged. Seconds round up, so a recovery is
// never shown faster than it was.
func judgeBrokerLoss(f brokerLossFacts) (status, verdict string, reasons []string) {
	if f.NotRun != "" {
		return "not run", "⚠️ Broker loss: not run: " + f.NotRun + ".", nil
	}
	secs := func(d time.Duration) int64 { return int64(math.Ceil(d.Seconds())) }
	partitions := "partitions"
	if f.Short == 1 {
		partitions = "partition"
	}
	failed := Thousands(f.Sends.Failed) + " sends failed during the event"
	if f.Sends.Failed == 1 {
		failed = "1 send failed during the event"
	}
	if f.FirstErr != "" {
		failed += " (" + f.FirstErr + ")"
	}
	// The order is the precedence: the event couldn't be read, then a recovery or send fail
	// (metadata, not Understudy's sending, says it), then Understudy's own trouble. Event rows
	// judge the event, so they apply only once a broker left.
	rows := []struct {
		on     bool
		event  bool
		status string
		text   func() string
	}{
		{f.WrongBroker, false, "inconclusive", func() string {
			return fmt.Sprintf("broker %d left, not broker %d (tests.brokerLoss.broker); not judged.", f.Watched, *f.Want)
		}},
		{len(f.OtherLeft) > 0, false, "inconclusive", func() string {
			ids := make([]string, len(f.OtherLeft))
			for i, id := range f.OtherLeft {
				ids[i] = fmt.Sprint(id)
			}
			return fmt.Sprintf("broker %s also left during the event; not judged.", strings.Join(ids, ", "))
		}},
		{f.Signal, false, "inconclusive", func() string { return "stopped by signal before the event finished." }},
		{f.GoneAtStart, false, "inconclusive", func() string {
			return fmt.Sprintf("broker %d was already gone at the first metadata poll, so when it left is unknown; not judged.", f.Watched)
		}},
		{f.Gap > maxPollGap, false, "inconclusive", func() string {
			return fmt.Sprintf("metadata unreadable for %d s during the event; not judged.", secs(f.Gap))
		}},
		{!f.Returned, true, "fail", func() string { return fmt.Sprintf("broker %d never returned within %d s.", f.Watched, secs(f.Limit)) }},
		// Short only says something once the broker is back, or when it names partitions.
		{!f.Full && (f.Returned || f.Short > 0), true, "fail", func() string {
			return fmt.Sprintf("ISR still short on %s %s %d s after broker %d left.", Thousands(int64(f.Short)), partitions, secs(f.Limit), f.Watched)
		}},
		{f.Recovery > f.Threshold, true, "fail", func() string {
			return fmt.Sprintf("broker %d left; ISR was full again after %d s, over the %d s limit.", f.Watched, secs(f.Recovery), secs(f.Threshold))
		}},
		{f.Sends.Failed > 0, true, "fail", func() string { return failed + "." }},
		{f.Err != "", false, "inconclusive", func() string { return f.Err + "." }},
		{f.Behind, true, "inconclusive", func() string { return behindReason(f.Sends) }},
		{!f.Baseline.OK, false, "inconclusive", func() string { return fmt.Sprintf("no baseline p99 (%s); not judged.", f.Baseline.Why) }},
		// No per-second p99 and no stall in the event: nothing was due and nothing was read, so no
		// latency was measured (PF34). A stall is measured: degraded below (PF38).
		{!f.Peak.OK && f.Stall == 0, true, "inconclusive", func() string { return "no end-to-end latency was measured during the event; not judged." }},
	}
	for _, r := range rows {
		if !r.on || r.event && !f.Left {
			continue
		}
		if status == "" {
			status, verdict = r.status, r.text()
			continue
		}
		reasons = append(reasons, r.text())
	}
	switch emoji := "⚠️"; {
	case status == "fail":
		verdict = "❌ Broker loss: " + verdict
	case status != "":
		verdict = emoji + " Broker loss: " + verdict
	case !f.Left: // a not-run reason belongs here; never a pass without an event
		status, verdict = "inconclusive", emoji+" Broker loss: no broker left; not judged."
	case f.Over > 0:
		status = "degraded"
		hit := fmt.Sprintf("p99 hit %.0f ms", f.Peak.V)
		stalled := fmt.Sprintf("the observer read nothing for %d s", f.Stall)
		switch overP := f.Peak.OK && f.Peak.V > f.P99Ms; {
		case overP && f.Stall > 0:
			hit += " and " + stalled
		case !overP:
			hit = stalled
		}
		verdict = fmt.Sprintf("%s Broker loss: recovered in %d s, but %s during the event.", emoji, secs(f.Recovery), hit)
	default:
		status = "pass"
		verdict = fmt.Sprintf("✅ Broker loss: broker %d recovered in %d s; p99 stayed under %g ms (peak %.0f ms).", f.Watched, secs(f.Recovery), f.P99Ms, f.Peak.V)
	}
	return status, verdict, reasons
}
