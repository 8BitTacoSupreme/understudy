package run

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// arrivalSample is how long preflight watches the source topics' end offsets (goal 11).
const arrivalSample = 10 * time.Second

// preflightTail is preflight's shadow half (goal 11, S3): the arrival sample, the rack
// check, the conditions against the step window, and the plan. srcAdm reaches the source.
func (e *engine) preflightTail(ctx context.Context, srcAdm *kadm.Client, srcConn []kgo.Opt, srcKey string, src, dst *kadmin.Cluster, a *replay.Approved) error {
	cfg := e.cfg
	names := make([]string, 0, len(cfg.Source.Topics))
	for _, t := range cfg.Source.Topics {
		names = append(names, t.Name)
	}
	partitions := map[string][]int32{}
	for _, t := range src.Topics {
		partitions[t.Name] = t.Partitions
	}

	rate, err := e.sampleArrivals(ctx, srcAdm, names)
	if err != nil {
		e.check("arrival", "fail", "cannot read the source topics' end offsets: %v", err)
		return err
	}
	if rate == 0 {
		e.check("arrival", "warn", "the source topics received nothing in 10 s: steps may have nothing to send")
	} else {
		e.check("arrival", "pass", "the source topics received %.0f records/s over a 10 s sample", rate)
	}

	rack := tailRack(cfg)
	if rack != "" {
		var selectors map[int32]string // nil stays nil when the brokers' configs can't be read
		if rcs, err := srcAdm.DescribeBrokerConfigs(ctx, brokerIDs(src.Brokers)...); err == nil {
			selectors = selectorClasses(rcs)
		}
		status, detail := rackCheck(rack, src.Brokers, selectors)
		e.check("rack", status, "%s", detail)
	}

	sh, err := e.shadowConditions(rate)
	if err != nil {
		return err
	}
	if src.ClusterID == dst.ClusterID {
		e.check("replay read load", "warn", "the source topics are on the target cluster: tailing them adds outbound load equal to their arrival rate (ADR-0004)")
	}
	e.replay = &replayPlan{approved: a, srcConn: srcConn, shape: sh, partitions: partitions}
	e.r.Replay = shadowReplay(cfg, srcKey, src, dst, a, rack, rate)
	return nil
}

// shadowConditions is preflightConditions on the live tail: a step's window at 1x holds what
// arrives over one step at the sampled rate.
func (e *engine) shadowConditions(rate float64) (shape, error) {
	tm := e.timing()
	return e.preflightConditions(int64(rate*tm.Step.Seconds()), tm.Step)
}

// shadowReplay is run.json's replay block for a shadow run (schema 11).
func shadowReplay(cfg *config.Config, srcKey string, src, dst *kadmin.Cluster, a *replay.Approved, rack string, rate float64) *ReplayInfo {
	q := *cfg.Source.QuotaPercent
	return &ReplayInfo{Mode: "shadow", SourceCluster: srcKey, SourceClusterID: src.ClusterID, TargetClusterID: dst.ClusterID,
		SameCluster: src.ClusterID == dst.ClusterID, Routes: a.Routes(), Rack: rack, QuotaPercent: &q, ArrivalPerSec: &rate,
		Producer: replay.ProducerSettings(cfg.Target.Producer, cfg.Target.Timestamps), Reader: replay.TailSettings(rack, q)}
}

// sampleArrivals reads the source topics' end offsets twice, arrivalSample apart, and gives
// the arrival rate between the two reads' returns.
func (e *engine) sampleArrivals(ctx context.Context, srcAdm *kadm.Client, names []string) (float64, error) {
	before, err := srcAdm.ListEndOffsets(ctx, names...)
	if err != nil {
		return 0, err
	}
	t0 := time.Now()
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-time.After(arrivalSample):
	}
	after, err := srcAdm.ListEndOffsets(ctx, names...)
	if err != nil {
		return 0, err
	}
	return arrivalRate(before, after, time.Since(t0))
}

// arrivalRate is the end offsets' growth over over, summed over partitions, per second.
// A partition with an error, or missing from after, is an error naming it ("t[1]: …").
// A partition whose end fell (the log was truncated) arrived nothing.
func arrivalRate(before, after kadm.ListedOffsets, over time.Duration) (float64, error) {
	var grown int64
	topics := make([]string, 0, len(before))
	for t := range before {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		parts := make([]int32, 0, len(before[t]))
		for p := range before[t] {
			parts = append(parts, p)
		}
		slices.Sort(parts)
		for _, p := range parts {
			b := before[t][p]
			if b.Err != nil {
				return 0, fmt.Errorf("%s[%d]: %w", t, p, b.Err)
			}
			a, ok := after.Lookup(t, p)
			switch {
			case !ok:
				return 0, fmt.Errorf("%s[%d]: missing from the second read", t, p)
			case a.Err != nil:
				return 0, fmt.Errorf("%s[%d]: %w", t, p, a.Err)
			}
			grown += max(0, a.Offset-b.Offset)
		}
	}
	return float64(grown) / over.Seconds(), nil
}

// brokerIDs are the brokers' ids, in order.
func brokerIDs(brokers []kadmin.Broker) []int32 {
	ids := make([]int32, 0, len(brokers))
	for _, b := range brokers {
		ids = append(ids, b.ID)
	}
	return ids
}

// selectorClasses is each described broker's replica.selector.class: "" when it is unset.
// A broker whose config didn't load is left out.
func selectorClasses(rcs kadm.ResourceConfigs) map[int32]string {
	out := map[int32]string{}
	for _, rc := range rcs {
		id, err := strconv.ParseInt(rc.Name, 10, 32)
		if err != nil || rc.Err != nil {
			continue
		}
		out[int32(id)] = ""
		for _, c := range rc.Configs {
			if c.Key == "replica.selector.class" {
				out[int32(id)] = c.MaybeValue()
			}
		}
	}
	return out
}

// rackCheck is the rack check (goal 7): ("", "") when rack is "". selectors maps a broker
// to its replica.selector.class ("" or "(null)" when unset; a nil map when unreadable).
// The selector is reported, not judged.
func rackCheck(rack string, brokers []kadmin.Broker, selectors map[int32]string) (status, detail string) {
	if rack == "" {
		return "", ""
	}
	var in []int32
	racks := map[string]bool{}
	for _, b := range brokers {
		if b.Rack == rack {
			in = append(in, b.ID)
		}
		if b.Rack != "" {
			racks[b.Rack] = true
		}
	}
	if len(in) == 0 {
		known := make([]string, 0, len(racks))
		for r := range racks {
			known = append(known, r)
		}
		sort.Strings(known)
		return "warn", fmt.Sprintf("no source broker reports rack %q (racks %v): each partition's leader serves the tail", rack, known)
	}
	slices.Sort(in)
	detail = fmt.Sprintf("brokers %v are in rack %q", in, rack)
	groups := map[string][]int32{}
	for _, b := range brokers {
		if class, ok := selectors[b.ID]; ok {
			if class == "" || class == "(null)" {
				class = "unset"
			}
			groups[class] = append(groups[class], b.ID)
		}
	}
	classes := make([]string, 0, len(groups))
	for c := range groups {
		classes = append(classes, c)
	}
	sort.Strings(classes)
	for _, c := range classes {
		slices.Sort(groups[c])
		detail += fmt.Sprintf("; replica.selector.class %s on brokers %v", c, groups[c])
	}
	return "pass", detail
}

// tailRack is the rack of the cluster the tail reads: source.cluster's, or the target's when
// the source defaults to it.
func tailRack(cfg *config.Config) string {
	return cfg.Clusters[cfg.SourceCluster()].Rack
}

// tailBudget, when set (tests only), is the shadow tail's memory budget; 0 is replay's 256 MiB.
var tailBudget int64

// tailOpts, when set (tests only), follow srcConn in the shadow tail's client options: a hook
// there sees the tail's own requests. Unset, the tail gets srcConn itself.
var tailOpts []kgo.Opt

// newReplayer is the session's replay for e.replay: in shadow a Tail (srcConn, and tailOpts
// when set, tailRack, the plan's partitions and routes, source.quotaPercent, prod,
// tailBudget). Otherwise it is mirror's Replayer. The Tail is also returned on its own, nil
// in mirror.
func (e *engine) newReplayer(prod *replay.Producer) (replayer, *replay.Tail) {
	p := e.replay
	if e.cfg.Source.Mode == "shadow" {
		src := p.srcConn
		if tailOpts != nil {
			src = slices.Concat(p.srcConn, tailOpts)
		}
		t := replay.NewTail(src, tailRack(e.cfg), p.partitions, p.approved.Routes(), *e.cfg.Source.QuotaPercent, prod, tailBudget)
		return t, t
	}
	return &replay.Replayer{Source: p.srcConn, Ranges: p.ranges, Routes: p.approved.Routes(), Window: p.window, Producer: prod}, nil
}

// stepTail is a keep-up step's tail: the tail over st's window. It is nil in mirror (no tail)
// and when the step's call failed (serr): that call measured no window of its own.
func stepTail(tail *replay.Tail, st *Step, serr error) *replay.TailWindow {
	if tail == nil || serr != nil {
		return nil
	}
	w := tail.Window(fullSeconds(st.WindowStart, st.WindowEnd))
	return &w
}

// unmeasuredTail is a keep-up step's verdict and tail once its tail is checked for a sample
// at each end of the window (RS-F1, RS-F4). Without the end's, the step's Scheduled lacks M ×
// the lag's growth since the last sample; without the start's, it carries the growth since
// the sample before the window, which under-counts it when the lag fell there. Either way the
// judge's verdict can't stand, and a pass could hide a tail that fell behind: the step is
// inconclusive, naming the missing samples, and records no tail (its lag and arrived would be
// an earlier tick's). Otherwise both are unchanged.
func unmeasuredTail(v StepVerdict, tw *replay.TailWindow) (StepVerdict, *replay.TailWindow) {
	if tw == nil || (tw.MissingFrom == 0 && tw.MissingTo == 0) {
		return v, tw
	}
	var edges, at []string
	for _, m := range []struct {
		edge string
		sec  int64
	}{{"start", tw.MissingFrom}, {"end", tw.MissingTo}} {
		if m.sec != 0 {
			edges, at = append(edges, m.edge), append(at, time.Unix(m.sec, 0).UTC().Format(time.RFC3339))
		}
	}
	reads := "read"
	if len(at) > 1 {
		reads = "reads"
	}
	return StepVerdict{Status: "inconclusive", Reasons: []string{fmt.Sprintf(
		"Understudy's tail didn't measure its lag at the window's %s, so the step's scheduled count isn't the window's: its %s of the source's end offsets at %s failed or timed out",
		strings.Join(edges, " and "), reads, strings.Join(at, " and "))}}, nil
}

// liveRate is a keep-up verdict as shadow says it: "the recorded window's rate" becomes
// "the live topics' rate" (goal 13). Mirror's verdictLine doesn't change.
func liveRate(verdict string) string {
	return strings.ReplaceAll(verdict, "the recorded window's rate", "the live topics' rate")
}

// tailReason appends, to a step that fell behind schedule (a reason starting "fell behind
// schedule"), one last reason naming the tail's own pauses and throttle (S4): attribution,
// never a status change. A step whose shortfall is unacked records gets none: the tail kept up.
func tailReason(v StepVerdict, tw *replay.TailWindow) StepVerdict {
	behind := func(r string) bool { return strings.HasPrefix(r, "fell behind schedule") }
	if tw == nil || v.Status == "pass" || !slices.ContainsFunc(v.Reasons, behind) {
		return v
	}
	var paused, parts []string
	if tw.BudgetPausedSeconds > 0 {
		paused = append(paused, fmt.Sprintf("%d s at its memory share", tw.BudgetPausedSeconds))
	}
	if tw.CapPausedSeconds > 0 {
		paused = append(paused, fmt.Sprintf("%d s by its fetch cap (source.quotaPercent)", tw.CapPausedSeconds))
	}
	if len(paused) > 0 {
		parts = append(parts, "paused "+strings.Join(paused, " and "))
	}
	if tw.SourceThrottledMs > 0 {
		parts = append(parts, "throttled "+throttleAmount(float64(tw.SourceThrottledMs))+" by the source's brokers")
	}
	if len(parts) > 0 {
		v.Reasons = append(v.Reasons, "Understudy's tail was "+strings.Join(parts, ", and "))
	}
	return v
}

// tailProgress is a step's progress line's part about the tail, nil in mirror.
func tailProgress(tw *replay.TailWindow) string {
	if tw == nil {
		return ""
	}
	return fmt.Sprintf(", tail lag %d at the window's end", tw.LagEnd)
}

// modeNote is the run's first note: mirror's, or shadow's.
func modeNote(mode string) string {
	if mode == "shadow" {
		return "Shadow mode: each step tails the source topics from their end, read-only, and sends every record that arrives a multiple of times: copies, all counted by no-loss, with a fractional multiple adding one more copy to a fixed share of records. A step's scheduled count is the copies it fetched, without those too large to send, plus the multiple times the growth of the tail's lag behind the source, so a tail that fell behind can't pass. E2E is send to read, matched by partition and offset on Understudy's own clock (ADR-0004), so it includes the producer's linger and batching. The tail reads the partitions preflight described: a partition added during the run isn't read."
	}
	return "Mirror mode: each step replays the window at a multiple of its recorded rate. E2E is send to read, matched by partition and offset on Understudy's own clock (ADR-0004), so it includes the producer's linger and batching."
}

// catchUpRate is catch-up's peak rate. In mirror it is the window's records over its length.
// In shadow it is the live topics' mean arrival rate over keep-up's measured windows: Σ
// steps' tail.arrived over Σ their window seconds (D10). It is 0 with no tails.
func catchUpRate(r *Result, window time.Duration) float64 {
	if r.Replay.Mode != "shadow" {
		return float64(r.Replay.WindowRecords) / window.Seconds()
	}
	var arrived, secs int64
	for _, st := range r.KeepUp.Steps {
		if st.Tail == nil {
			continue
		}
		a, z := fullSeconds(st.WindowStart, st.WindowEnd)
		arrived, secs = arrived+st.Tail.Arrived, secs+z-a
	}
	if secs == 0 {
		return 0
	}
	return float64(arrived) / float64(secs)
}
