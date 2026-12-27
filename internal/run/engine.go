// Package run is the observe engine: preflight, warmup, one measurement window, finalize.
// It never produces to the cluster or changes it; the load comes from outside.
package run

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/clock"
	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/fingerprint"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/kconn"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// Options configure one run.
type Options struct {
	// Config is a loaded understudy.yaml, already pointed at its cluster (WithCluster).
	Config     *config.Config
	ConfigPath string
	Version    string
	Out        io.Writer // progress lines
	NTPQuery   clock.Query
	// Timing replaces the config's warmup and step lengths when set. Tests use seconds,
	// where the schema's minimum is 5 minutes; the result records what was used.
	Timing Timing
	// Seed replaces the jitter seed preflight draws (Ruling R8); tests and rerun (6.2) set it. 0 draws one.
	Seed uint64
	// Rerun makes this run a rerun of the run it names (6.2). Nil for a run.
	Rerun *Rerun
	// Tests are the tests named on the command line; empty when none were. Config already has
	// them on (WithTests): this only makes preflight say so.
	Tests []string
	// PreflightOnly stops after the checks: nothing is consumed or measured.
	PreflightOnly bool
	// ConfirmTarget is --confirm-target: the target cluster's key, given ahead for a run
	// against a production target without a terminal. Any other key refuses the run.
	ConfirmTarget string
	// Prompt is where the operator types the target's key when it is marked production; nil
	// when there is no terminal to ask on.
	Prompt io.Reader
	// ConfirmBrokerLoss is --confirm broker-loss: the operator confirms the broker-loss
	// event ahead, so the run asks nothing.
	ConfirmBrokerLoss bool
	// BrokerLossOperator is a test hook, called once in its own goroutine when the wait for
	// the leave has begun and a good metadata poll was read (PF33). Nil in the product.
	BrokerLossOperator func(ctx context.Context)
}

// Rerun is what a rerun repeats (understudy rerun, 6.2), from the original's run.json.
// Mirror's preflight checks the source against it, replays Replay.WindowOffsets in place of
// resolving source.window's timestamps, and reports what changed as rerun warnings.
type Rerun struct {
	Of          RerunOf     // recorded as this run's rerun_of
	Cluster     string      // the original's cluster key
	ClusterHash string      // the original's cluster_hash
	Replay      *ReplayInfo // the original's replay: source key and ID, topic IDs, window, routes
}

// maxScrapeBytes caps one exporter response. The curated rules give ~80 KB per broker.
const maxScrapeBytes = 32 << 20

// ErrPreflight marks a run that stopped before measuring.
var ErrPreflight = errors.New("preflight failed")

// Execute runs the config's test against its target cluster. It always returns a Result
// for a runnable config, including for failed and aborted runs, so a report can say what
// happened.
func Execute(ctx context.Context, o Options) (*Result, error) {
	if o.Out == nil {
		o.Out = io.Discard
	}
	if o.NTPQuery == nil {
		o.NTPQuery = clock.DefaultQuery
	}
	cfg := o.Config
	if u := cfg.Unsupported(); len(u) > 0 {
		return nil, fmt.Errorf("%s: this build can't run it:\n  %s", o.ConfigPath, strings.Join(u, "\n  "))
	}
	cluster := cfg.TargetCluster()
	now := time.Now().UTC()
	r := &Result{
		SchemaVersion: ResultSchemaVersion,
		RunID:         now.Format("20060102T150405Z") + "-" + cfg.Name + "-" + cfg.Target.Cluster,
		Tool:          Tool{Version: o.Version, Go: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH},
		Config:        cfg, ConfigPath: o.ConfigPath, TestHash: cfg.Hash(),
		Cluster: cfg.Target.Cluster, ClusterHash: cluster.Hash(),
		Started:  now,
		Observer: maps.Clone(consume.Settings),
	}
	if o.Rerun != nil {
		r.RerunOf = &o.Rerun.Of
	}
	if g := cfg.Source.Generator; g != nil && g.ConfigPath != "" {
		r.Generator = generatorKeys(g.ConfigPath)
		r.GeneratorFile = g.Config
	}
	e := &engine{o: o, r: r, cfg: cfg, cluster: cluster, http: &http.Client{}}
	if err := e.preflight(ctx); err != nil {
		r.Status, r.Reason, r.Finished = "failed", err.Error(), time.Now().UTC()
		return r, fmt.Errorf("%w: %v", ErrPreflight, err)
	}
	if o.PreflightOnly {
		r.Status, r.Finished = "preflight-passed", time.Now().UTC()
		return r, nil
	}
	if cfg.Source.Mode != "observe" {
		e.mirror(ctx)
	} else {
		e.measure(ctx)
	}
	return r, nil
}

// Timing is a warmup and a step length, how long catch-up's baseline measures after
// its warmup (0: a minute), and how long broker-loss waits for a broker to leave after
// the operator confirms (0: 5 minutes).
type Timing struct{ Warmup, Step, Baseline, LeaveWait time.Duration }

// timing is Options.Timing when set, else the config's minutes.
func (e *engine) timing() Timing {
	if t := e.o.Timing; t.Step > 0 {
		return t
	}
	ku := e.cfg.Tests.KeepUp
	return Timing{Warmup: time.Duration(*ku.WarmupMinutes) * time.Minute, Step: time.Duration(*ku.StepMinutes) * time.Minute}
}

// baseline is how long catch-up's baseline measures after its warmup: timing's Baseline
// when set, else a minute.
func (e *engine) baseline() time.Duration { return cmp.Or(e.timing().Baseline, time.Minute) }

// leaveWait is how long broker-loss waits, from the confirmation, for a broker to leave
// the metadata list: timing's LeaveWait when set, else 5 minutes.
func (e *engine) leaveWait() time.Duration { return cmp.Or(e.timing().LeaveWait, 5*time.Minute) }

type engine struct {
	o       Options
	r       *Result
	cfg     *config.Config
	cluster *config.Cluster
	http    *http.Client
	conn    []kgo.Opt   // reaches the target cluster (kconn.Opts); every client starts from it
	replay  *replayPlan // mirror mode: what preflight approved
	cl      *kgo.Client
	topics  []string
	jmx     []string
	node    []string
}

func (e *engine) logf(format string, a ...any) { fmt.Fprintf(e.o.Out, format+"\n", a...) }

func (e *engine) check(name, status, format string, a ...any) {
	c := Check{Name: name, Status: status, Detail: fmt.Sprintf(format, a...)}
	e.r.Preflight.Checks = append(e.r.Preflight.Checks, c)
	e.logf("  %-4s %-22s %s", strings.ToUpper(status), name, c.Detail)
}

func (e *engine) preflight(ctx context.Context) error {
	pf := &e.r.Preflight
	cl := e.cluster
	mirror := e.cfg.Source.Mode != "observe" // mirror and shadow: Understudy replays
	// The observer reads, and the broker metrics are for, the topics records land on: the
	// source topics in observe mode, the replayAs topics in mirror mode.
	for _, t := range e.cfg.Source.Topics {
		if mirror {
			e.topics = append(e.topics, t.ReplayAs)
		} else {
			e.topics = append(e.topics, t.Name)
		}
	}
	e.jmx, e.node = cl.Metrics.Prometheus, cl.Metrics.Node
	e.logf("preflight: test %s (%s…) against cluster %s (%s…)", e.cfg.Name, e.r.TestHash[:12], e.r.Cluster, e.r.ClusterHash[:12])
	e.logf("  bootstrap %v, jmx %v, node %v", cl.Brokers, e.jmx, e.node)

	if len(e.o.Tests) > 0 {
		e.check("tests", "pass", "%s", testsDetail(e.cfg.Tests.Names(), e.o.Tests))
	}

	pf.Observer = fingerprint.Self(e.o.Version)
	e.check("observer", "pass", "%s %s/%s, %d CPUs, container=%v", pf.Observer.Hostname, pf.Observer.GOOS, pf.Observer.GOARCH, pf.Observer.NumCPU, pf.Observer.InContainer)

	conn, err := kconn.Opts(cl, os.Getenv)
	if err != nil {
		err = fmt.Errorf("clusters.%s.%w", e.r.Cluster, err)
		e.check("kafka", "fail", "%v", err)
		return err
	}
	e.conn = conn
	kc, err := kgo.NewClient(slices.Concat(e.conn, []kgo.Opt{kgo.ClientID("understudy-preflight")})...)
	if err != nil {
		e.check("kafka", "fail", "%v", err)
		return err
	}
	e.cl = kc
	defer func() { e.cl.Close() }()
	adm := kadm.NewClient(kc)
	mctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if mirror {
		if missing := missingTopics(mctx, adm, e.topics); len(missing) > 0 {
			e.check("replayAs topics", "fail", "%v don't exist on the target cluster: create them first (Understudy never changes a cluster)", missing)
			return fmt.Errorf("replayAs topics %v don't exist", missing)
		}
	}
	cluster, err := kadmin.Describe(mctx, adm, e.topics)
	if err != nil {
		e.check("kafka", "fail", "cannot describe %v via %v: %v", e.topics, cl.Brokers, err)
		return fmt.Errorf("kafka: %v", err)
	}
	pf.Cluster = cluster
	var ids []int32
	for _, b := range cluster.Brokers {
		ids = append(ids, b.ID)
	}
	e.check("kafka", "pass", "cluster %s, brokers %v, controller %d", cluster.ClusterID, ids, cluster.Controller)
	user := ""
	if cl.Security.SASL != nil {
		user = cl.Security.SASL.Username
	}
	e.checkQuotas(mctx, func(ctx context.Context) (kadm.DescribedClientQuotas, error) {
		return adm.DescribeClientQuotas(ctx, false, nil)
	}, user, mirror, ownGroup(e.cfg, e.r.RunID) != "")
	if mirror {
		e.checkOwnGroup()
	}
	e.checkObservedGroups(mctx, adm.DescribeGroups, adm.FetchOffsets)
	for _, t := range cluster.Topics {
		e.check("topic "+t.Name, "pass", "%d partitions, RF %d, leaders %v", len(t.Partitions), t.ReplicationFactor, t.Leaders)
	}

	brc, err := adm.DescribeBrokerConfigs(mctx, ids...)
	if err == nil {
		var tb, tt []kadmin.Tuning
		tb, err = kadmin.Tunings("broker", brc)
		if err == nil {
			var trc kadm.ResourceConfigs
			trc, err = adm.DescribeTopicConfigs(mctx, e.topics...)
			if err == nil {
				tt, err = kadmin.Tunings("topic", trc)
			}
		}
		e.r.Tunings = append(tb, tt...)
	}
	if err != nil {
		// Without Cluster Describe the effective configs are unknown; the run is still
		// valid as an observation, but the report must say tunings are missing.
		e.check("configs", "warn", "DescribeConfigs failed, tunings will be missing: %v", err)
	} else {
		e.check("configs", "pass", "%d effective broker and topic configs with source", len(e.r.Tunings))
	}
	if mirror && *e.cfg.Tests.CatchUp.Enabled {
		st, d := catchUpRetention(e.r.Tunings, e.topics, *e.cfg.Tests.CatchUp.BacklogMinutes, err == nil)
		e.check("catch-up retention", st, "%s", d)
	}
	alone := mirror && !e.cfg.KeepUpOn() // broker-loss is the only test on (Config.Unsupported)
	if mirror && *e.cfg.Tests.BrokerLoss.Enabled {
		st, d := brokerLossCheck(brokerLossPre{Terminal: e.o.Prompt != nil, PreflightOnly: e.o.PreflightOnly, Alone: alone, Flag: e.o.ConfirmBrokerLoss, Broker: e.brokerLossBroker(),
			Brokers: ids, Bootstrap: e.cluster.Brokers, Topics: cluster.Topics, Tunings: e.r.Tunings})
		e.check("broker-loss", st, "%s", d)
		// A fail refuses the run here, before anything is sent: with no terminal and no flag,
		// broker-loss's prompt would have nothing to read.
		if st == "fail" {
			return fmt.Errorf("broker-loss: %s", d)
		}
	}
	for _, t := range e.r.Tunings {
		if t.Scope == "topic" && t.Key == "message.timestamp.type" && t.Value == "LogAppendTime" {
			e.check("timestamps "+t.Resource, "warn", "topic uses LogAppendTime: records carry broker append time, so no producer E2E")
		}
	}

	pf.RTTFloorMs = map[int32]float64{}
	for _, id := range ids {
		d, err := kadmin.RTTFloor(mctx, kc, id, 20)
		if err != nil {
			e.check(fmt.Sprintf("rtt broker %d", id), "fail", "%v", err)
			return err
		}
		pf.RTTFloorMs[id] = float64(d) / float64(time.Millisecond)
		e.check(fmt.Sprintf("rtt broker %d", id), "pass", "floor %.3f ms (min of 20 ApiVersions)", pf.RTTFloorMs[id])
	}

	// Every endpoint must answer now: a run that starts blind can't be trusted to notice.
	pf.JMXBroker = map[string]string{}
	var nodes []window.Node
	var failed, blind []string
	for _, ep := range e.jmx {
		s := scrape.Fetch(ctx, e.http, ep, e.scrapeTimeout(), maxScrapeBytes)
		if s.Err != "" {
			e.check("jmx "+ep, "fail", "%s", s.Err)
			failed = append(failed, ep)
			continue
		}
		w := window.BrokerWindow([]*scrape.Snapshot{s}, nil)
		pf.JMXBroker[ep] = w.ID
		// Missing metrics don't fail a run with a ladder: their panels are empty and say why.
		// The endpoint answering at all is what this check requires. Broker-loss alone also
		// needs the metrics its check at 1x judges, since without them it never asks.
		found, missing := window.BrokerCoverage(s, e.topics)
		pf.BrokerMetrics = append(pf.BrokerMetrics, MetricCoverage{Endpoint: ep, Found: found, Missing: missing})
		lack := window.Judged(missing)
		switch {
		case alone && len(lack) > 0:
			blind = append(blind, ep)
			e.check("jmx "+ep, "fail", "%s", lackDetail(w.ID, lack))
		case len(missing) == 0:
			e.check("jmx "+ep, "pass", "broker %s, all %d broker metrics found, %s", w.ID, len(found), w.JVM)
		case len(found) == 0:
			e.check("jmx "+ep, "warn", "answers, but none of the %d broker metrics Understudy reads are there: "+
				"exported with other rules than telemetry/kafka-broker-rules.yaml? Their panels will be empty", len(missing))
		default:
			e.check("jmx "+ep, "warn", "broker %s, %d of %d broker metrics found; missing (panels will be empty): %s",
				w.ID, len(found), len(found)+len(missing), strings.Join(missing, "; "))
		}
	}
	for _, id := range ids {
		found := false
		for _, b := range pf.JMXBroker {
			found = found || b == fmt.Sprint(id)
		}
		if !found {
			e.check(fmt.Sprintf("jmx broker %d", id), "warn", "no jmx endpoint reports broker %d: its capacity can't be judged", id)
		}
	}
	for _, ep := range e.node {
		s := scrape.Fetch(ctx, e.http, ep, e.scrapeTimeout(), maxScrapeBytes)
		if s.Err != "" {
			e.check("node "+ep, "fail", "%s", s.Err)
			failed = append(failed, ep)
			continue
		}
		n := window.NodeWindow([]*scrape.Snapshot{s})
		nodes = append(nodes, n)
		e.check("node "+ep, "pass", "%s %s, %d CPUs, %s", n.Nodename, n.Machine, n.CPUs, n.OS)
	}
	if len(failed) > 0 {
		return fmt.Errorf("endpoints not answering: %v", failed)
	}
	if len(blind) > 0 {
		return fmt.Errorf("endpoints without the broker metrics broker-loss's check needs: %v", blind)
	}

	pf.NTP = clock.MeasureNTP(cl.NTPServer, 5, e.o.NTPQuery)
	if pf.NTP.Err != "" {
		e.check("ntp", "warn", "%s", pf.NTP.Err)
	} else {
		e.check("ntp", "pass", "observer offset %+.3f ± %.3f ms vs %s (stratum %d)", pf.NTP.OffsetMs, pf.NTP.ErrorBoundMs, pf.NTP.Server, pf.NTP.Stratum)
	}
	if mirror {
		pf.Clock = clock.E2E{Status: "single-clock", Gateable: true,
			Detail: "replay: each record's send and read are matched by partition and offset on Understudy's own monotonic clock (ADR-0004)"}
	} else {
		pf.Clock = clock.Assess(cl.Placement.Generator, pf.NTP, config.MaxNTPSkewMs)
	}
	status := "pass"
	if !pf.Clock.Gateable {
		status = "warn"
	}
	e.check("e2e clock", status, "%s: %s", pf.Clock.Status, pf.Clock.Detail)

	pf.Isolation = fingerprint.AssessIsolation(cl.Placement.Observer, pf.Observer, nodes)
	status = "pass"
	if pf.Isolation.Tag != "isolated" {
		status = "warn"
	}
	e.check("isolation", status, "%s: %s", pf.Isolation.Tag, pf.Isolation.Detail)
	if mirror {
		if err := e.preflightReplay(ctx, adm, cluster); err != nil {
			return err
		}
		// Last, once every other check has passed: the operator isn't asked and then failed.
		return e.confirmTarget(ctx, cluster.ClusterID)
	}
	return nil
}

// lackDetail refuses broker-loss alone on a broker that doesn't export the metrics in lack. id is
// "" when the endpoint doesn't say which broker it is.
func lackDetail(id string, lack []string) string {
	broker := "the broker"
	if id != "" {
		broker = "broker " + id
	}
	return fmt.Sprintf("%s doesn't export %s: broker-loss alone checks the cluster by them before it asks for the restart (export them with telemetry/kafka-broker-rules.yaml)",
		broker, strings.Join(lack, "; "))
}

// testsDetail is the tests check: the tests that are on, and which of the named ones turned
// keep-up on.
func testsDetail(on, named []string) string {
	d := "tests on: " + strings.Join(on, ", ")
	if slices.Contains(on, "keep-up") && !slices.Contains(named, "keep-up") {
		var by []string
		for _, n := range on {
			if n == "catch-up" || n == "no-loss" {
				by = append(by, n)
			}
		}
		need := "needs"
		if len(by) > 1 {
			need = "need"
		}
		d += fmt.Sprintf("; keep-up wasn't named, but %s %s its ladder", strings.Join(by, " and "), need)
	}
	return d
}

func (e *engine) interval() time.Duration { return config.ScrapeInterval }

// scrapeAll scrapes every endpoint once, in parallel, and keeps only the series the
// analysis reads: a run holds every scrape until it ends, and a whole JMX scrape grows with
// the cluster's topic count (942 topics: 3.1 MB a scrape, and a ladder ran out of memory).
func (e *engine) scrapeAll(ctx context.Context, endpoints []string) []*scrape.Snapshot {
	keep := window.Needed(e.topics)
	snaps := make([]*scrape.Snapshot, len(endpoints))
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		wg.Add(1)
		go func(i int, ep string) {
			defer wg.Done()
			snaps[i] = scrape.Fetch(ctx, e.http, ep, e.scrapeTimeout(), maxScrapeBytes).Keep(keep)
		}(i, ep)
	}
	wg.Wait()
	return snaps
}

// scrapeTimeout is shorter than the interval so a slow endpoint can't stack scrapes.
func (e *engine) scrapeTimeout() time.Duration {
	t := e.interval() * 8 / 10
	if t > 10*time.Second {
		t = 10 * time.Second
	}
	return t
}

func (e *engine) measure(ctx context.Context) {
	r := e.r
	lag, closeLag, lerr := e.lagSampler(e.lagGroups())
	if lerr != nil {
		r.Status, r.Reason, r.Finished = "failed", "lag sampler: "+lerr.Error(), time.Now().UTC()
		return
	}
	defer closeLag()
	obs := consume.NewObserver()
	cctx, stopConsumer := context.WithCancel(context.Background())
	var cerr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		cerr = consume.Run(cctx, e.conn, e.topics, obs)
	}()

	interval := e.interval()
	tm := e.timing()
	warmup, step := tm.Warmup, tm.Step
	start := gridStart(time.Now())
	warmupEnd := start.Add(warmup)
	windowEnd := warmupEnd.Add(step)
	r.WindowStart = warmupEnd.UTC()
	e.logf("measuring: warmup %v, window %v, scrape every %v (Ctrl-C stops and writes a partial report)", warmup, step, interval)

	endpoints := append(append([]string{}, e.jmx...), e.node...)
	var ticks []tick
	aborted := false
	for k := 0; ; k++ {
		at := start.Add(time.Duration(k) * interval)
		if at.After(windowEnd) {
			break
		}
		select {
		case <-ctx.Done():
			aborted = true
		case <-time.After(time.Until(at)):
		}
		if aborted {
			break
		}
		phase := "warmup"
		if !at.Before(warmupEnd) {
			phase = "window"
		}
		snaps, sample := e.sampleTick(ctx, endpoints, lag)
		ticks = append(ticks, tick{At: at, Phase: phase, Snaps: snaps, Lag: sample})
		if k%max(1, int(10*time.Second/interval)) == 0 {
			e.progress(start, phase, ticks, obs)
		}
	}
	stopConsumer()
	wg.Wait()

	r.Finished = time.Now().UTC()
	r.Status = "complete"
	if aborted {
		r.Status, r.Reason = "aborted", "stopped by signal; window is partial"
	}
	if cerr != nil {
		r.Notes = append(r.Notes, "consumer stopped with error: "+cerr.Error())
	}
	e.finalize(ticks, obs, warmupEnd)
}

func (e *engine) progress(start time.Time, phase string, ticks []tick, obs *consume.Observer) {
	secs := obs.Seconds()
	now := time.Now().Unix()
	s := consume.Summarize(secs, now-10, now)
	last := ticks[len(ticks)-1]
	okN := 0
	for _, sn := range last.Snaps {
		if sn.Err == "" {
			okN++
		}
	}
	p99 := "n/a"
	if s.E2E.OK {
		p99 = fmt.Sprintf("%.2f ms", s.E2E.P99)
	}
	e.logf("  [%4.0fs %-6s] %6.0f rec/s, E2E p99 %s (last 10 s), scrapes %d/%d ok",
		time.Since(start).Seconds(), phase, float64(s.Records)/10, p99, okN, len(last.Snaps))
}

func (e *engine) finalize(ticks []tick, obs *consume.Observer, warmupEnd time.Time) {
	r := e.r
	secs := obs.Seconds()
	first, last, have := windowTicks(ticks)
	if have {
		r.WindowStart, r.WindowEnd = first.UTC(), last.UTC()
	} else {
		r.Notes = append(r.Notes, "no measurement window: the run stopped before two window scrapes")
		r.WindowEnd = r.WindowStart
	}
	for i, ep := range e.jmx {
		snaps, cov := windowSnaps(ticks, i)
		r.Brokers = append(r.Brokers, EndpointBroker{Endpoint: ep, Coverage: cov, Window: window.BrokerWindow(snaps, e.topics)})
	}
	for i, ep := range e.node {
		snaps, cov := windowSnaps(ticks, len(e.jmx)+i)
		r.Nodes = append(r.Nodes, EndpointNode{Endpoint: ep, Coverage: cov, Window: window.NodeWindow(snaps)})
	}
	for _, b := range append([]EndpointBroker{}, r.Brokers...) {
		if b.Coverage.Attempted > 0 && b.Coverage.OK < b.Coverage.Attempted {
			r.Notes = append(r.Notes, fmt.Sprintf("%s: %d of %d window scrapes failed (gaps listed; values span the successful ones)",
				b.Endpoint, b.Coverage.Attempted-b.Coverage.OK, b.Coverage.Attempted))
		}
	}
	for _, n := range r.Nodes {
		if n.Coverage.Attempted > 0 && n.Coverage.OK < n.Coverage.Attempted {
			r.Notes = append(r.Notes, fmt.Sprintf("%s: %d of %d window scrapes failed", n.Endpoint, n.Coverage.Attempted-n.Coverage.OK, n.Coverage.Attempted))
		}
	}

	a, z := fullSeconds(r.WindowStart, r.WindowEnd)
	r.E2E.Window = consume.Summarize(secs, a, z)
	r.E2E.Seconds = max(0, z-a)
	if z > a {
		r.E2E.RecordsPerSec = window.Value{V: float64(r.E2E.Window.Records) / float64(z-a), OK: true}
	} else {
		r.E2E.RecordsPerSec = window.Value{Why: "window shorter than one whole second"}
	}
	r.E2E.MinRTTFloorMs = math.Inf(1)
	for _, v := range r.Preflight.RTTFloorMs {
		r.E2E.MinRTTFloorMs = math.Min(r.E2E.MinRTTFloorMs, v)
	}
	r.E2E.Clock = r.Preflight.Clock
	if r.E2E.Window.E2E.OK {
		r.E2E.Clock = clock.InBand(r.E2E.Clock, r.E2E.Window.E2E.Min, r.E2E.Window.Negatives, r.E2E.MinRTTFloorMs)
	} else if r.E2E.Window.Negatives > 0 {
		r.E2E.Clock = clock.InBand(r.E2E.Clock, 0, r.E2E.Window.Negatives, r.E2E.MinRTTFloorMs)
	}
	if r.E2E.Window.Records == 0 {
		r.Notes = append(r.Notes, "the observer read no records in the window: is the generator running?")
	}
	if e := obs.LastError(); e != "" {
		r.Notes = append(r.Notes, "last fetch error: "+e)
	}
	if have {
		r.Reconcile = reconcile(r.Brokers, e.topics, secs, first, last)
	} else {
		r.Reconcile = Reconciliation{Detail: "no window"}
	}
	r.ObservedGroups = observedGroups(ticks, e.cfg.Target.ObserveGroups, func(t tick) bool { return t.Phase == "window" })

	ids := r.Preflight.JMXBroker
	r.Series = series(ticks, e.jmx, e.node, ids, secs, nil, warmupThen(warmupEnd), e.topics)
	r.Notes = append(r.Notes,
		"Broker TotalTimeMs is rounded to whole ms per request by Kafka (RequestChannel.scala), so sub-ms requests count as 0.",
		"E2E is measured when franz-go has decoded a fetch response (OnFetchRecordBuffered); CreateTime has 1 ms resolution.",
		"E2E percentiles are HDR bucket tops (3 significant figures): at most 0.1% above the recorded value.",
		"Observe mode: one window at the offered load. Headroom only; no capacity or knee claim.",
		"Request-handler idle is credited when each handler's 300 ms queue poll returns (KafkaRequestHandler.scala), so a window's value is good to ± 0.3 s / window length; just over 100% at idle is that error.",
		"FetchConsumer TotalTimeMs includes the time a fetch waits for data (up to fetch.max.wait.ms), so at low load it measures waiting, not service time.",
		"The RTT floor (ApiVersions) includes the broker request-queue handoffs, so the minimum E2E can be below it; the single-clock check uses RTT/2.",
	)
}

// generatorKeys flattens the archived generator config for tunings.csv. A file that
// isn't a JSON object is kept whole under one key.
func generatorKeys(path string) map[string]string {
	b, err := os.ReadFile(path)
	if err != nil {
		return map[string]string{"(error)": err.Error()}
	}
	var m map[string]any
	if json.Unmarshal(b, &m) != nil {
		return map[string]string{"(file)": string(b)}
	}
	out := map[string]string{}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out[k] = fmt.Sprint(m[k])
	}
	return out
}
