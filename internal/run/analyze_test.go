package run

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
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
	pts := series(ticks, jmx, nil, ids, secs, warmupThen(t0.Add(5*time.Second)), nil)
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
