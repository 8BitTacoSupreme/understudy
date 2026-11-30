// Package run is the observe engine: preflight, warmup, one measurement window, finalize.
// It never produces to the cluster or changes it; the load comes from outside.
package run

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"runtime"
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
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// Options configure one run.
type Options struct {
	TestPath, TargetPath string
	Version              string
	Out                  io.Writer // progress lines
	LookupEnv            func(string) (string, bool)
	NTPQuery             clock.Query
	// PreflightOnly stops after the checks: nothing is consumed or measured.
	PreflightOnly bool
}

// maxScrapeBytes caps one exporter response. The curated rules give ~80 KB per broker.
const maxScrapeBytes = 32 << 20

// ErrPreflight marks a run that stopped before measuring.
var ErrPreflight = errors.New("preflight failed")

// Execute runs the test against the target. It always returns a Result when the configs
// load, including for failed and aborted runs, so a report can say what happened.
func Execute(ctx context.Context, o Options) (*Result, error) {
	if o.Out == nil {
		o.Out = io.Discard
	}
	if o.LookupEnv == nil {
		o.LookupEnv = os.LookupEnv
	}
	if o.NTPQuery == nil {
		o.NTPQuery = clock.DefaultQuery
	}
	test, err := config.LoadTest(o.TestPath)
	if err != nil {
		return nil, err
	}
	target, err := config.LoadTarget(o.TargetPath, o.LookupEnv)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	r := &Result{
		SchemaVersion: ResultSchemaVersion,
		RunID:         now.Format("20060102T150405Z") + "-" + test.Name + "-" + target.Name,
		Tool:          Tool{Version: o.Version, Go: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH},
		Test:          test, TestHash: test.Hash(), TestPath: o.TestPath,
		Target: target, TargetHash: target.Hash(), TargetPath: o.TargetPath,
		Started: now,
	}
	if p := test.TrafficSource.GeneratorConfigPath; p != "" {
		r.Generator = generatorKeys(p)
	}
	e := &engine{o: o, r: r, test: test, target: target, http: &http.Client{}}
	if err := e.preflight(ctx); err != nil {
		r.Status, r.Reason, r.Finished = "failed", err.Error(), time.Now().UTC()
		return r, fmt.Errorf("%w: %v", ErrPreflight, err)
	}
	if o.PreflightOnly {
		r.Status, r.Finished = "preflight-passed", time.Now().UTC()
		return r, nil
	}
	e.measure(ctx)
	return r, nil
}

type engine struct {
	o      Options
	r      *Result
	test   *config.Test
	target *config.Target
	http   *http.Client
	cl     *kgo.Client
	topics []string
	jmx    []string
	node   []string
}

func (e *engine) logf(format string, a ...any) { fmt.Fprintf(e.o.Out, format+"\n", a...) }

func (e *engine) check(name, status, format string, a ...any) {
	c := Check{Name: name, Status: status, Detail: fmt.Sprintf(format, a...)}
	e.r.Preflight.Checks = append(e.r.Preflight.Checks, c)
	e.logf("  %-4s %-22s %s", strings.ToUpper(status), name, c.Detail)
}

func (e *engine) preflight(ctx context.Context) error {
	pf := &e.r.Preflight
	ce := e.target.ClusterEndpoints
	for _, t := range e.test.TrafficSource.TargetTopics {
		e.topics = append(e.topics, t.Name)
	}
	e.jmx, e.node = ce.JMXEndpoints, ce.NodeExporterEndpoints
	e.logf("preflight: test %s (%s…) against target %s (%s…)", e.test.Name, e.r.TestHash[:12], e.target.Name, e.r.TargetHash[:12])
	e.logf("  bootstrap %v, jmx %v, node %v", ce.BootstrapServers, e.jmx, e.node)

	pf.Observer = fingerprint.Self(e.o.Version)
	e.check("observer", "pass", "%s %s/%s, %d CPUs, container=%v", pf.Observer.Hostname, pf.Observer.GOOS, pf.Observer.GOARCH, pf.Observer.NumCPU, pf.Observer.InContainer)

	cl, err := kgo.NewClient(kgo.SeedBrokers(ce.BootstrapServers...), kgo.ClientID("understudy-preflight"))
	if err != nil {
		e.check("kafka", "fail", "%v", err)
		return err
	}
	e.cl = cl
	defer func() { e.cl.Close() }()
	adm := kadm.NewClient(cl)
	mctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cluster, err := kadmin.Describe(mctx, adm, e.topics)
	if err != nil {
		e.check("kafka", "fail", "cannot describe %v via %v: %v", e.topics, ce.BootstrapServers, err)
		return fmt.Errorf("kafka: %v", err)
	}
	pf.Cluster = cluster
	var ids []int32
	for _, b := range cluster.Brokers {
		ids = append(ids, b.ID)
	}
	e.check("kafka", "pass", "cluster %s, brokers %v, controller %d", cluster.ClusterID, ids, cluster.Controller)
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
	for _, t := range e.r.Tunings {
		if t.Scope == "topic" && t.Key == "message.timestamp.type" && t.Value == "LogAppendTime" {
			e.check("timestamps "+t.Resource, "warn", "topic uses LogAppendTime: records carry broker append time, so no producer E2E")
		}
	}

	pf.RTTFloorMs = map[int32]float64{}
	for _, id := range ids {
		d, err := kadmin.RTTFloor(mctx, cl, id, 20)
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
	var failed []string
	for _, ep := range e.jmx {
		s := scrape.Fetch(ctx, e.http, ep, e.scrapeTimeout(), maxScrapeBytes)
		if s.Err != "" {
			e.check("jmx "+ep, "fail", "%s", s.Err)
			failed = append(failed, ep)
			continue
		}
		w := window.BrokerWindow([]*scrape.Snapshot{s}, nil)
		pf.JMXBroker[ep] = w.ID
		// Missing metrics never fail a run: their panels are empty and say why. The
		// endpoint answering at all is what this check requires.
		found, missing := window.BrokerCoverage(s, e.topics)
		pf.BrokerMetrics = append(pf.BrokerMetrics, MetricCoverage{Endpoint: ep, Found: found, Missing: missing})
		switch {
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

	pf.NTP = clock.MeasureNTP(e.target.Clock.NTPServer, 5, e.o.NTPQuery)
	if pf.NTP.Err != "" {
		e.check("ntp", "warn", "%s", pf.NTP.Err)
	} else {
		e.check("ntp", "pass", "observer offset %+.3f ± %.3f ms vs %s (stratum %d)", pf.NTP.OffsetMs, pf.NTP.ErrorBoundMs, pf.NTP.Server, pf.NTP.Stratum)
	}
	pm := e.test.TestModules.PassiveE2ELatency
	pf.Clock = clock.Assess(e.target.Placement.Generator, pf.NTP, pm.MaxNTPSkewMs)
	status := "pass"
	if !pf.Clock.Gateable {
		status = "warn"
	}
	e.check("e2e clock", status, "%s: %s", pf.Clock.Status, pf.Clock.Detail)

	pf.Isolation = fingerprint.AssessIsolation(e.target.Placement.Observer, pf.Observer, nodes)
	status = "pass"
	if pf.Isolation.Tag != "isolated" {
		status = "warn"
	}
	e.check("isolation", status, "%s: %s", pf.Isolation.Tag, pf.Isolation.Detail)
	return nil
}

func (e *engine) interval() time.Duration {
	return time.Duration(e.test.TestModules.JMXBrokerTelemetry.ScrapeIntervalMs) * time.Millisecond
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
	obs := consume.NewObserver()
	cctx, stopConsumer := context.WithCancel(context.Background())
	var cerr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		cerr = consume.Run(cctx, e.target.ClusterEndpoints.BootstrapServers, e.topics, obs)
	}()

	interval := e.interval()
	start := time.Now()
	warmupEnd := start.Add(time.Duration(e.test.WarmupSeconds) * time.Second)
	windowEnd := warmupEnd.Add(time.Duration(e.test.DurationSeconds) * time.Second)
	r.WindowStart = warmupEnd.UTC()
	e.logf("measuring: warmup %ds, window %ds, scrape every %v (Ctrl-C stops and writes a partial report)", e.test.WarmupSeconds, e.test.DurationSeconds, interval)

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
		snaps := make([]*scrape.Snapshot, len(endpoints))
		var sw sync.WaitGroup
		for i, ep := range endpoints {
			sw.Add(1)
			go func(i int, ep string) {
				defer sw.Done()
				snaps[i] = scrape.Fetch(ctx, e.http, ep, e.scrapeTimeout(), maxScrapeBytes)
			}(i, ep)
		}
		sw.Wait()
		ticks = append(ticks, tick{At: at, Phase: phase, Snaps: snaps})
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

	ids := r.Preflight.JMXBroker
	r.Series = series(ticks, e.jmx, e.node, ids, secs, warmupEnd, e.topics)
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
