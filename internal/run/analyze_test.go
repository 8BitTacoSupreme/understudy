package run

import (
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/hostload"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

var t0 = time.Unix(1_795_985_000, 0)

func ok(s string, at time.Time) *scrape.Snapshot {
	p, err := scrape.Parse(strings.NewReader(s))
	if err != nil {
		panic(err)
	}
	return scrape.NewSnapshot("u", at, at, p)
}

func failed(at time.Time) *scrape.Snapshot {
	return &scrape.Snapshot{URL: "u", Start: at, End: at, Err: "connection refused"}
}

func TestWindowSnapsSkipsWarmupAndRecordsGaps(t *testing.T) {
	ticks := []tick{
		{At: t0, Phase: "warmup", Snaps: []*scrape.Snapshot{ok("c 1\n", t0)}},
		{At: t0.Add(5 * time.Second), Phase: "window", Snaps: []*scrape.Snapshot{ok("c 2\n", t0.Add(5*time.Second))}},
		{At: t0.Add(10 * time.Second), Phase: "window", Snaps: []*scrape.Snapshot{failed(t0.Add(10 * time.Second))}},
		{At: t0.Add(15 * time.Second), Phase: "window", Snaps: []*scrape.Snapshot{ok("c 4\n", t0.Add(15*time.Second))}},
	}
	snaps, cov := windowSnaps(ticks, 0)
	if len(snaps) != 2 || cov.Attempted != 3 || cov.OK != 2 || len(cov.Gaps) != 1 {
		t.Fatalf("snaps=%d coverage=%+v", len(snaps), cov)
	}
	if !cov.Gaps[0].At.Equal(t0.Add(10*time.Second)) || cov.Gaps[0].Err != "connection refused" {
		t.Errorf("gap = %+v", cov.Gaps[0])
	}
	// The warmup scrape (c=1) must not be the window's first value.
	if v, _ := snaps[0].Get("c"); v != 2 {
		t.Errorf("first window snapshot c=%v, want 2", v)
	}
	first, last, have := windowTicks(ticks)
	if !have || !first.Equal(t0.Add(5*time.Second)) || !last.Equal(t0.Add(15*time.Second)) {
		t.Errorf("window ticks = %v %v %v", first, last, have)
	}
}

func TestFullSeconds(t *testing.T) {
	a, z := fullSeconds(t0.Add(500*time.Millisecond), t0.Add(10*time.Second+200*time.Millisecond))
	if a != t0.Unix()+1 || z != t0.Unix()+10 {
		t.Errorf("full seconds = [%d, %d), want [%d, %d)", a-t0.Unix(), z-t0.Unix(), 1, 10)
	}
	a, z = fullSeconds(t0, t0.Add(3*time.Second))
	if a != t0.Unix() || z != t0.Unix()+3 {
		t.Errorf("aligned bounds = [%d, %d)", a-t0.Unix(), z-t0.Unix())
	}
}

func broker(topic string, bytesPerSec float64, okv bool) EndpointBroker {
	return EndpointBroker{Window: window.Broker{ID: "1", Topics: map[string]window.Topic{
		topic: {BytesInPerSec: window.Value{V: bytesPerSec, OK: okv, Why: "gap"}},
	}}}
}

func TestReconcile(t *testing.T) {
	// 10 whole seconds of 1000 wire bytes each = 1000 B/s from the observer.
	var secs []consume.Second
	for i := int64(0); i < 12; i++ {
		secs = append(secs, consume.Second{Unix: t0.Unix() + i, WireBytes: 1000})
	}
	from, to := t0.Add(500*time.Millisecond), t0.Add(11*time.Second) // whole seconds 1..10
	r := reconcile([]EndpointBroker{broker("t", 1010, true)}, []string{"t"}, secs, from, to)
	// (1000 - 1010) / 1010 = -0.990%
	if !r.OK || !r.DiffPct.OK || r.DiffPct.V > -0.98 || r.DiffPct.V < -1.0 {
		t.Errorf("within tolerance: %+v", r)
	}
	r = reconcile([]EndpointBroker{broker("t", 1100, true)}, []string{"t"}, secs, from, to)
	if r.OK || !strings.Contains(r.Detail, "OUTSIDE") {
		t.Errorf("-9%% must fail the ±2%% check: %+v", r)
	}
	r = reconcile([]EndpointBroker{broker("t", 0, false)}, []string{"t"}, secs, from, to)
	if r.OK || r.BrokerBytesPerSec.OK {
		t.Errorf("missing broker value must not reconcile: %+v", r)
	}
	r = reconcile([]EndpointBroker{broker("t", 0, true)}, []string{"t"}, secs, from, to)
	if r.OK || r.DiffPct.OK {
		t.Errorf("zero broker traffic must not reconcile: %+v", r)
	}
}

func TestSeriesLabelsPhasesAndSources(t *testing.T) {
	jmx := []string{"http://b:9404/metrics"}
	ids := map[string]string{jmx[0]: "1"}
	b := func(c float64, at time.Duration) *scrape.Snapshot {
		return ok(`kafka_server_brokertopicmetrics_count{name="BytesInPerSec"} `+strconv.FormatFloat(c, 'f', -1, 64)+"\n", t0.Add(at))
	}
	ticks := []tick{
		{At: t0, Phase: "warmup", Snaps: []*scrape.Snapshot{b(0, 0)}},
		{At: t0.Add(5 * time.Second), Phase: "window", Snaps: []*scrape.Snapshot{b(500, 5*time.Second)}},
		{At: t0.Add(10 * time.Second), Phase: "window", Snaps: []*scrape.Snapshot{failed(t0.Add(10 * time.Second))}},
		{At: t0.Add(15 * time.Second), Phase: "window", Snaps: []*scrape.Snapshot{b(1500, 15*time.Second)}},
	}
	secs := []consume.Second{{Unix: t0.Unix(), Records: 7}, {Unix: t0.Unix() + 6, Records: 9}}
	pts := series(ticks, jmx, nil, ids, secs, nil, warmupThen(t0.Add(5*time.Second)), nil)
	phases := map[float64]string{}
	for _, p := range pts {
		if p.Source == "observer" && p.Metric == "records" {
			phases[p.Value] = p.Phase
		}
	}
	if phases[7] != "warmup" || phases[9] != "window" {
		t.Errorf("observer phases = %v; t0 is warmup, t0+6 is window", phases)
	}
	var got []Point
	for _, p := range pts {
		if p.Metric == "bytes_in_per_sec" {
			got = append(got, p)
		}
	}
	// 0->500 over 5 s = 100 B/s at t=5 (window); 500->1500 over the gap = 100 B/s at t=15.
	if len(got) != 2 || got[0].Value != 100 || got[1].Value != 100 || got[0].Source != "broker:1" {
		t.Fatalf("points = %+v", got)
	}
	if got[0].Phase != "window" || got[1].Phase != "window" {
		t.Errorf("phases = %s, %s", got[0].Phase, got[1].Phase)
	}
}

// A step's send figures are its window's: counts, bytes per second over the window, and
// send delay and time to ack as the window's distributions, each in its own place.
func TestSendSummaryIsTheWindows(t *testing.T) {
	w := replay.SendWindow{Scheduled: 1000, Sent: 990, Acked: 980, Failed: 2, Bytes: 50000, Throttle: 4200 * time.Millisecond,
		Delay: hdr.Latency{OK: true, N: 990, P50: 0.4, P90: 1.1, P99: 3, Max: 9},
		Ack:   hdr.Latency{OK: true, N: 980, P50: 5, P90: 8, P99: 12, Max: 40}}
	s := sendSummary(w, 20, "boom", "all")
	want := SendSummary{Scheduled: 1000, Sent: 990, Acked: 980, Failed: 2, BytesPerSec: 2500, ThrottledMs: window.Value{V: 4200, OK: true}, Delay: w.Delay, Ack: w.Ack, LastError: "boom"}
	if s != want {
		t.Errorf("summary = %+v\nwant %+v", s, want)
	}
	w.Failed = 0
	if s := sendSummary(w, 0, "an old error", "all"); s.LastError != "" || s.BytesPerSec != 0 {
		t.Errorf("no failure and no whole second: last error %q, %v B/s; want none, 0", s.LastError, s.BytesPerSec)
	}
	// Measured and not throttled is a real 0, not a missing value.
	if s := sendSummary(replay.SendWindow{}, 20, "", "1"); s.ThrottledMs != (window.Value{OK: true}) {
		t.Errorf("an unthrottled window's throttle = %+v, want a measured 0", s.ThrottledMs)
	}
}

// Under acks=0 no produce request gets a response, and franz-go reports a throttle only
// from a response: an unthrottled-looking window says nothing, so it is unknown, never 0.
func TestSendSummaryThrottleIsUnknownUnderAcksZero(t *testing.T) {
	s := sendSummary(replay.SendWindow{Throttle: 4200 * time.Millisecond}, 20, "", "0")
	want := window.Value{Why: "acks=0: no produce response carries a throttle"}
	if s.ThrottledMs != want {
		t.Errorf("throttle under acks=0 = %+v, want %+v", s.ThrottledMs, want)
	}
}

// analyzeStep reads the acks setting from the run's config.
func TestAnalyzeStepThreadsAcksToTheThrottle(t *testing.T) {
	e := &engine{cfg: &config.Config{}}
	e.cfg.Target.Producer.Acks = "0"
	st := &Step{}
	e.analyzeStep(st, nil, nil, replay.NewStats(), nil)
	if st.Send.ThrottledMs.OK {
		t.Errorf("acks 0 step throttle = %+v, want unknown", st.Send.ThrottledMs)
	}
}

// A step's host evidence is the host samples of the ticks inside its window: the load and
// CPU of the warmup and of other steps must not leak in.
func TestAnalyzeStepCutsHostToTheWindow(t *testing.T) {
	at := func(s int, cpu time.Duration, load float64) tick {
		return tick{At: t0.Add(time.Duration(s) * time.Second), Host: hostload.Sample{At: t0.Add(time.Duration(s) * time.Second), CPU: cpu, Load1: load}}
	}
	ticks := []tick{
		at(0, 0, 100),
		at(10, 10*time.Second, 2), at(11, 11*time.Second, 4), at(12, 13*time.Second, 6),
		at(20, 1000*time.Second, 100),
	}
	st := &Step{WindowStart: t0.Add(10 * time.Second), WindowEnd: t0.Add(12 * time.Second)}
	e := &engine{cfg: &config.Config{}}
	e.analyzeStep(st, ticks, nil, replay.NewStats(), nil)
	if !st.Host.Load1.OK || st.Host.Load1.V != 4 {
		t.Errorf("host load1 = %+v, want 4 (the in-window mean)", st.Host.Load1)
	}
	if !st.Host.Cores.OK || st.Host.Cores.V != 1.5 {
		t.Errorf("host cores = %+v, want 1.5 (3 CPU-seconds over 2 s)", st.Host.Cores)
	}
	if st.Host.CPUs != runtime.NumCPU() {
		t.Errorf("host CPUs = %d, want %d", st.Host.CPUs, runtime.NumCPU())
	}
}

// S1, S3: in shadow a second's scheduled count is adjusted by the growth of the tail's lag, so
// a second the tail caught up in can be below zero. The series keeps it as it is.
func TestShadowSeriesKeepsANegativeScheduled(t *testing.T) {
	sends := []replay.SendSecond{
		{Unix: t0.Unix(), Scheduled: 120},
		{Unix: t0.Unix() + 1, Scheduled: -40},
		{Unix: t0.Unix() + 2},
	}
	var got []float64
	for _, p := range series(nil, nil, nil, nil, nil, sends, warmupThen(t0), nil) {
		if p.Source == "replay" && p.Metric == "scheduled" {
			got = append(got, p.Value)
		}
	}
	if want := []float64{120, -40, 0}; !slices.Equal(got, want) {
		t.Errorf("replay/scheduled points = %v, want %v", got, want)
	}
}

// Mirror mode: the replay's own seconds are in the series too, so a run that fell behind
// shows when. A second with no sends or acks has counts but no latency points.
func TestSeriesHasTheReplaysSeconds(t *testing.T) {
	sends := []replay.SendSecond{
		{Unix: t0.Unix(), Scheduled: 100, Sent: 98, Acked: 95, Failed: 1, Bytes: 4900,
			Delay: hdr.Latency{OK: true, P50: 0.2, P99: 3.5, Max: 7},
			Ack:   hdr.Latency{OK: true, P50: 4, P99: 9, Max: 12}},
		{Unix: t0.Unix() + 1, Scheduled: 5},
	}
	pts := series(nil, nil, nil, nil, nil, sends, warmupThen(t0), nil)
	got := map[string]float64{}
	for _, p := range pts {
		if p.Source != "replay" || p.Phase != "window" {
			t.Errorf("point %+v: want source replay, phase window", p)
		}
		got[strconv.FormatInt(int64(p.Unix), 10)+" "+p.Metric] = p.Value
	}
	s0, s1 := strconv.FormatInt(t0.Unix(), 10)+" ", strconv.FormatInt(t0.Unix()+1, 10)+" "
	want := map[string]float64{
		s0 + "scheduled": 100, s0 + "sent": 98, s0 + "acked": 95, s0 + "failed": 1, s0 + "send_bytes": 4900,
		s0 + "send_delay_p50_ms": 0.2, s0 + "send_delay_p99_ms": 3.5, s0 + "send_delay_max_ms": 7,
		s0 + "ack_p50_ms": 4, s0 + "ack_p99_ms": 9, s0 + "ack_max_ms": 12,
		s1 + "scheduled": 5, s1 + "sent": 0, s1 + "acked": 0, s1 + "failed": 0, s1 + "send_bytes": 0,
	}
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s = %v (present %v), want %v", k, g, ok, v)
		}
	}
	if len(got) != len(want) {
		t.Errorf("%d points, want %d: %v", len(got), len(want), got)
	}
}
