package report

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/clock"
	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/fingerprint"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// timedSample is a mirror run of all four tests with a time series: 1x, 2x and 3.5x passed, 5x
// failed, 10x never ran, and broker 12 was restarted. Every value is a formula of its second, and
// what steps.csv says is counted from the same points.
//
// Times are in tenths of a second from t0. Each part starts 0.4 s after a full second, so its first
// second has 60% of its rate and its last one 40%.
func timedSample() *run.Result {
	at := func(tenths int) time.Time { return t0.Add(time.Duration(tenths) * 100 * time.Millisecond) }
	type part struct {
		from, to int
		tenX     int // the multiple, times ten
		acked    int // of 1,000 due
		events   bool
	}
	steps := []part{{4, 254, 10, 998, true}, {284, 534, 20, 998, true}, {564, 814, 50, 620, true}, {844, 1094, 35, 998, true}}
	parts := append(slices.Clone(steps),
		// Catch-up's consumer stops 2 s after the steady traffic, at 1274, and so it is in a real run.
		part{1124, 1254, 10, 998, false}, part{1274, 1574, 35, 998, false}, part{1574, 1774, 10, 998, false},
		part{1774, 2704, 10, 998, false}) // broker loss, from 63 s before the leave
	const left = 2404

	// due is the records of p in second s, of which only the tenths from lo to hi count. In a step's
	// second 11 a pause holds them and in 12 it sends them. In second 17 a burst sends two seconds' worth.
	due := func(p part, s, lo, hi int) int {
		n := 80*p.tenX + (s*37%41-20)*p.tenX/10
		if p.events {
			switch s - p.from/10 {
			case 11:
				n = 0
			case 12, 17:
				n *= 2
			}
		}
		return n * max(0, min(hi, p.to, 10*s+10)-max(lo, p.from, 10*s)) / 10
	}
	p99 := func(s int) float64 {
		switch {
		case steps[2].from < 10*s+10 && 10*s < steps[2].to: // 5x is too much
			return float64(120 + s*5%7*10)
		case 244 <= s && s < 252: // the clients find the partitions' new leaders
			return float64(40 - (s-244)*4)
		}
		return 6 + float64(s*5%7)/4
	}
	slowest := func(s int) float64 { return p99(s) + 2 + float64(s*11%17)/2 }

	var pts []run.Point
	add := func(at float64, source, metric string, v float64) {
		pts = append(pts, run.Point{Unix: float64(t0.Unix()) + at, Phase: "window", Source: source, Metric: metric, Value: v})
	}
	for s := range 271 {
		sent, acked, any := 0, 0, false
		for _, p := range parts {
			if p.from < 10*s+10 && 10*s < p.to {
				n := due(p, s, 0, math.MaxInt)
				sent, acked, any = sent+n, acked+n*p.acked/1000, true
			}
		}
		if !any { // between two parts nothing is sent
			continue
		}
		if s != 242 && s != 243 { // no record was read
			add(float64(s), "observer", "e2e_p99_ms", p99(s))
			add(float64(s), "observer", "e2e_max_ms", slowest(s))
		}
		add(float64(s), "replay", "scheduled", float64(sent))
		add(float64(s), "replay", "acked", float64(acked))
		add(float64(s), "replay", "send_bytes", float64(100*sent))
	}
	const group, backlog = "understudy-r1", 84300
	for s := 0; s <= 270; s += 5 {
		lag := 240 + s/5*7%5*45
		switch {
		case 1274 <= 10*s && 10*s < 1574:
			lag = 300 + (10*s-1274)*280
		case 1574 <= 10*s:
			lag = max(lag, backlog-(10*s-1574)*560)
		}
		add(float64(s), "group:"+group, "lag_records", float64(lag))
	}
	for i, id := range []string{"1", "2", "12"} {
		for s := 5; s <= 270; s += 5 {
			tenX := 10
			for _, p := range parts {
				if p.from <= 10*s {
					tenX = p.tenX
				}
			}
			bytes, out := 80*tenX*33+(s/5*(2*i+3)%7-3)*400, 245 <= s && s <= 260
			switch {
			case id == "12" && out && s < 255: // its metrics can't be read
				continue
			case id == "12" && out:
				bytes = 0
			case id == "1" && out: // it leads broker 12's partitions
				bytes *= 2
			}
			add(float64(s)+0.05, "broker:"+id, "bytes_in_per_sec", float64(bytes))
		}
	}

	on, limit, growth := true, 100.0, 0.0
	one, four := 1, 4000
	r := keepUpSample()
	r.Config = &config.Config{Name: "orders",
		Source: config.Source{Mode: "mirror", Window: &config.Window{From: "2026-11-28T09:00:00Z", To: "2026-11-28T09:03:00Z"},
			Conditions: &config.Conditions{Loop: &on, Events: []config.Event{{At: "5.6s", Pause: "1s"}, {At: "11.6s", Burst: &config.Burst{Compress: "2s", Into: "1s"}}}}},
		Target:     config.Target{Cluster: "staging", Consumers: config.Consumers{Members: &one, CommitIntervalMs: &four}},
		Thresholds: config.Thresholds{P99Ms: &limit, MaxLagGrowthPerMin: &growth},
		Clusters:   map[string]*config.Cluster{"staging": {EnvironmentTag: "three brokers"}},
	}
	tests := &r.Config.Tests
	tests.KeepUp.Enabled, tests.CatchUp.Enabled, tests.BrokerLoss.Enabled, tests.NoLoss.Enabled = &on, &on, &on, &on
	tests.KeepUp.Multiples = []float64{1, 2, 5, 10}
	r.ConfigPath, r.Cluster = "understudy.yaml", "staging"
	r.Started, r.Finished = t0, at(2740)
	r.WindowStart, r.WindowEnd = at(steps[0].from+50), at(steps[3].to)
	r.Series = pts
	r.Consumer = &run.ConsumerInfo{Group: group, Members: one, CommitIntervalMs: four, MaxHeld: 1_000_000}
	r.Replay.SourceCluster, r.Replay.SameCluster, r.Replay.WindowRecords = "staging", true, 144000
	r.E2E = run.E2E{Clock: clock.E2E{Status: "single-clock", Gateable: true, Detail: "one clock"}}
	r.Preflight.Isolation = fingerprint.Isolation{Tag: "isolated", Detail: "no broker on this host"}
	r.Preflight.Checks = []run.Check{
		{Name: "kafka", Status: "pass", Detail: "brokers [1 2 12], controller 1"},
		{Name: "topic users.replay", Status: "pass", Detail: "3 partitions, RF 3, leaders [1 2 12]"},
		{Name: "ntp", Status: "warn", Detail: "no answer from the time server"}}
	r.Tunings = nil

	step := r.KeepUp.Steps[0]
	r.KeepUp.Steps = nil
	r.KeepUp.CapacityLow, r.KeepUp.CapacityHigh = 3.5, 5
	r.KeepUp.Verdict = "✅ Sustains 3.5x the recorded window's rate and fails at 5x. p99 7.5 ms at 3.5x."
	for i, p := range steps {
		s, from, first := step, p.from+50, p.from/10
		s.Index, s.Multiple, s.Refine = i, float64(p.tenX)/10, i == 3
		s.Started, s.WindowStart, s.WindowEnd = at(p.from), at(from), at(p.to)
		s.Send.Scheduled, s.Send.Acked, s.E2E.E2E.P99, s.E2E.E2E.Max = 0, 0, 7.5, 0
		busiest := 0
		for sec := from / 10; 10*sec < p.to; sec++ {
			n := due(p, sec, from, p.to)
			busiest = max(busiest, n)
			s.Send.Scheduled += int64(n)
			s.Send.Acked += int64(n * p.acked / 1000)
			s.E2E.E2E.Max = max(s.E2E.E2E.Max, slowest(sec))
		}
		s.Send.Sent, s.Send.BytesPerSec, s.Send.ThrottledMs = s.Send.Scheduled, float64(s.Send.Scheduled*100/20), ok(0)
		s.E2E.E2E.N = s.Send.Acked
		// One record in 25 is of 1,300 bytes and the others of 50, so 100 on average.
		of := func(perMille int, leftOut int64) replay.Count {
			n := s.Send.Sent * int64(perMille) / 1000
			return replay.Count{Records: n, Bytes: 100 * n, LeftOut: leftOut}
		}
		s.Volume = &replay.Volume{Sent: of(1000, 0), Acked: of(1000, 0), Read: of(1000, 0), InTime: of(p.acked, 1300), WithinP99: of(p.acked, 1300),
			BusiestSecond: int64(100 * busiest), Sizes: replay.Sizes{P50: 50, Largest: 1300}}
		s.Consumer = &run.StepConsumer{LagGrowthPerMin: ok(4), LagLast: ok(330), LagAllowance: float64(80 * p.tenX * four / 1000), ThrottledMs: ok(0)}
		s.Events = []replay.Realized{
			{Kind: "pause", Start: at(10*first + 110), End: at(10*first + 120), Records: int64(due(p, first+12, 0, math.MaxInt) / 2)},
			{Kind: "burst", Start: at(10*first + 170), End: at(10*first + 180), Records: int64(due(p, first+17, 0, math.MaxInt))}}
		s.Brokers = nil
		for _, id := range []string{"1", "2", "12"} {
			idle := 0.985 - float64(p.tenX)/1000
			if i == 2 && id == "12" {
				idle = 0.12
			}
			s.Brokers = append(s.Brokers, run.EndpointBroker{Endpoint: "http://b" + id + "/metrics", Coverage: run.Coverage{Attempted: 5, OK: 5},
				Window: window.Broker{ID: id, RequestHandlerIdle: ok(idle), NetworkProcessorIdle: ok(0.99), BytesInPerSec: ok(float64(80 * p.tenX * 33)), MessagesInPerSec: ok(float64(80*p.tenX) / 3),
					ProduceTotalTimeMs: ok(0.4), FetchConsumerTotalTimeMs: ok(120), UnderReplicatedMax: ok(0), ISRShrinks: ok(0), LeaderCountChange: ok(0), GCSecondsPerSec: ok(0.0006), JVM: "OpenJDK 21"}})
		}
		if i == 2 {
			s.E2E.E2E.P50, s.E2E.E2E.P90, s.E2E.E2E.P99 = 90, 140, 172
			s.Volume.WithinP99, s.Send.BehindMs, s.Send.BehindTopic = of(380, 1300), 4200, "users"
			s.Verdict = run.StepVerdict{Status: "fail", Reasons: []string{"E2E p99 172.0 ms is over the 100 ms threshold", "request handlers 12% idle on broker 12 (below 20%)",
				fmt.Sprintf("%d of %d records acked (below 99%%)", s.Send.Acked, s.Send.Scheduled)}}
		}
		s.GroupE2E = run.GroupE2E{Members: one, E2E: s.E2E.E2E}
		r.KeepUp.Steps = append(r.KeepUp.Steps, s)
	}

	r.CatchUp = catchUpSample()
	r.CatchUp.Verdict = "✅ Clears 30 s of peak backlog in 18 s."
	r.CatchUp.BacklogMinutes, r.CatchUp.BuildMultiple, r.CatchUp.PeakRate = 1, 3.5, 2800
	r.CatchUp.BacklogRecords, r.CatchUp.BaselineLag, r.CatchUp.ThrottledMs = ok(backlog), ok(330), ok(0)
	r.CatchUp.BaselineStarted, r.CatchUp.Stopped, r.CatchUp.Rejoined = at(1124), at(1274), at(1574)
	r.CatchUp.Ready, r.CatchUp.Ended, r.CatchUp.RejoinSeconds, r.CatchUp.Rebalances = at(1580), at(1774), 0.6, 0
	r.CatchUp.DrainSeconds, r.CatchUp.LimitSeconds, r.CatchUp.ResolutionSeconds, r.CatchUp.ReadPerSec = ok(17.6), 180, 5, 5600

	r.BrokerLoss = brokerLossSample()
	bl, gone, dropped, recovery, out := r.BrokerLoss, int32(12), at(left), 22.0, 15.6
	bl.Status, bl.Verdict = "pass", "✅ Broker loss: broker 12 recovered in 22 s; p99 stayed under 100 ms (peak 40 ms)."
	bl.Broker, bl.LeftBroker, bl.OtherBrokersLeft = &gone, &gone, nil
	// It starts a fraction of a millisecond after catch-up ended, as in a real run.
	bl.BaselineStarted, bl.ConfirmedAt, bl.IsrDroppedAt, bl.DetectedAt, bl.LeftAt = r.CatchUp.Ended.Add(133*time.Microsecond), at(2380), &dropped, at(2424), at(left)
	bl.ReturnedAt, bl.IsrFullAt, bl.TailStarted, bl.EndedAt = at(2580), at(2624), at(2624), at(2704)
	bl.RecoverySeconds, bl.OutSeconds, bl.BaselineP99Ms, bl.PeakP99Ms = &recovery, &out, ok(7.5), ok(40)
	bl.SecondsOverP99, bl.LongestNoReadSeconds, bl.PartitionsShort, bl.PollErrors, bl.LongestPollGapSeconds = 0, 2, 0, 0, 1
	bl.Sends = run.BrokerLossSends{Scheduled: 24000, Sent: 24000, Acked: 23950}

	acked := int64(0)
	for _, p := range pts {
		if p.Metric == "acked" {
			acked += int64(p.Value)
		}
	}
	r.NoLoss = &run.NoLoss{Status: "pass", Acked: acked, Read: acked, Drained: true,
		Verdict: fmt.Sprintf("✅ No records lost, duplicated or out of order within a partition (%d checked).", acked)}
	return r
}

// points is a line with those values, a second apart from t0 on.
func points(source, metric string, values ...float64) []run.Point {
	var out []run.Point
	for i, v := range values {
		out = append(out, run.Point{Unix: float64(t0.Unix() + int64(i)), Phase: "window", Source: source, Metric: metric, Value: v})
	}
	return out
}

func TestWholeSeconds(t *testing.T) {
	var pts []point
	for s := 10.0; s <= 20; s++ {
		pts = append(pts, point{s, 100 + s})
	}
	got := wholeSeconds(pts, []float64{12.4, 15})
	want := []point{{11, 111}, {13, 113}, {14, 114}, {15, 115}, {16, 116}, {17, 117}, {18, 118}, {19, 119}}
	if !slices.Equal(got, want) {
		t.Errorf("10 to 20 with edges at 12.4 and 15 leave %v, want %v", got, want)
	}
	if got := wholeSeconds(pts[:1], nil); len(got) != 0 {
		t.Errorf("one second alone is the first and the last, and stays: %v", got)
	}
}

// The engine keeps no point for a second in which nothing was due or acknowledged. Inside a part that is a 0,
// and not a gap. timedSample has its pauses as points of 0: without them the chart is the same.
func TestChartQuietSeconds(t *testing.T) {
	// asKept is timedSample as the engine keeps it, and without what was sent in some more seconds.
	asKept := func(quiet func(second int64) bool) *run.Result {
		r := timedSample()
		r.Series = slices.DeleteFunc(r.Series, func(p run.Point) bool {
			return p.Source == "replay" && (p.Value == 0 || quiet(int64(p.Unix)-t0.Unix()))
		})
		return r
	}
	// lowest is the lowest rate due and acknowledged in each part.
	lowest := func(r *run.Result) map[string][2]string {
		out := map[string][2]string{}
		for _, row := range numbersOf(pageOf(t, r), "over-time") {
			due, _, _ := strings.Cut(row[3], " to ")
			acked, _, _ := strings.Cut(row[4], " to ")
			out[row[0]] = [2]string{due, acked}
		}
		return out
	}
	// strokes is how many pieces the acknowledged rate has, and how many points.
	strokes := func(r *run.Result) (pieces, corners int) {
		for _, piece := range drawnIn(t, r, "over-time").lines("blue")[0] {
			pieces, corners = pieces+1, corners+len(piece)
		}
		return pieces, corners
	}
	usual := lowest(timedSample())
	usualPieces, usualPoints := strokes(timedSample())
	for _, c := range []struct {
		name     string
		from, to int64
		zero     []string // the parts that then start at 0, besides the steps' measured times with their pauses
		pieces   int      // more than usual
		points   int
	}{
		{"in the pauses", 0, -1, nil, 0, 0},
		{"for 7 s of a step's measured time", 38, 44, nil, 0, 0},
		// The border at 33.4 cuts no rate in two now, and the seconds before and after the gap are whole.
		{"from a step's warmup into its measured time", 32, 35, []string{"2x warmup"}, -1, 1},
		{"while the consumer was stopped", 140, 143, []string{"consumer stopped"}, 0, 0},
		// The first and the last second of a part's sending go too, when they aren't the part's: 23 and 181.
		{"from one step to the next", 24, 28, nil, 0, -2},
		{"until 4 s into the broker loss", 178, 180, nil, 0, -3},
	} {
		r := asKept(func(s int64) bool { return c.from <= s && s <= c.to })
		want := maps.Clone(usual)
		for _, part := range c.zero {
			want[part] = [2]string{"0", "0"}
		}
		if got := lowest(r); !maps.Equal(got, want) {
			t.Errorf("nothing sent %s: the parts start at\n%q, want\n%q", c.name, got, want)
		}
		if pieces, points := strokes(r); pieces != usualPieces+c.pieces || points != usualPoints+c.points {
			t.Errorf("nothing sent %s: the rate has %d points in %d pieces, want %d in %d", c.name, points, pieces, usualPoints+c.points, usualPieces+c.pieces)
		}
	}

	// Three seconds with records, a minute apart, and none of them whole: that isn't a rate of 0.
	few := asKept(func(s int64) bool { return s != 10 && s != 70 && s != 130 })
	if got, want := texts(pageOf(t, few).id("over-time").classed("empty")), []string{"Records per second: " + nothingMeasured, "Bytes sent per second: " + nothingMeasured}; !slices.Equal(got, want) {
		t.Errorf("with three records a minute apart, under the chart stands %q, want %q", got, want)
	}

	// Observe mode has no parts: all of the run is one.
	watched := quietObserve()
	watched.Series = slices.Delete(points("observer", "records", slices.Repeat([]float64{5}, 40)...), 20, 25)
	if says := drawnIn(t, watched, "over-time").svg.Attr["aria-label"]; !strings.Contains(says, "Records per second: read 0 to 5.") {
		t.Errorf("in observe mode, with 5 seconds in which nothing was read, the chart says %q, want read 0 to 5", says)
	}
	if pieces, points := strokes(watched); pieces != 1 || points != 38 {
		t.Errorf("in observe mode the rate has %d points in %d pieces, want the 38 whole seconds in one", points, pieces)
	}

	// A quiet day is one. More is a clock that was set during the run, or a time that somebody wrote: that
	// doesn't fill the memory with zeros.
	for _, c := range []struct {
		gap  float64
		want int
	}{{86400, 86401}, {86401, 2}, {1e17, 2}} {
		pts := []point{{0, 5}, {c.gap, 5}}
		if got := withZeros(pts, pts, nil); len(got) != c.want { // one by one: with the first wrong, the last has no end
			t.Fatalf("two points %g s apart become %d, want %d", c.gap, len(got), c.want)
		}
	}
	// After the last part nothing says what a missing second was.
	after := []point{{30, 5}, {40, 5}}
	if got := withZeros(after, after, []band{{Name: "1x", From: 10, To: 20}}); !slices.Equal(got, after) {
		t.Errorf("two points after the last part become %v", got)
	}
}

// The panel below the records is their bytes: drawn in the same seconds, and 0 in the same ones.
func TestChartBytes(t *testing.T) {
	const sent = "Bytes sent per second"
	// As the engine keeps it, without a point for a second in which nothing was due: a pause is a 0 again.
	kept := timedSample()
	kept.Series = slices.DeleteFunc(kept.Series, func(p run.Point) bool { return p.Source == "replay" && p.Value == 0 })
	shadow := timedSample()
	shadow.Config.Source.Mode = "shadow"
	watched := quietObserve()
	watched.Series = slices.Concat(slices.Delete(points("observer", "records", slices.Repeat([]float64{5}, 40)...), 20, 25),
		slices.Delete(points("observer", "wire_bytes", slices.Repeat([]float64{500}, 40)...), 20, 25))
	for _, c := range []struct {
		name  string
		r     *run.Result
		title string
		zeros int
	}{
		{"mirror", timedSample(), sent, 4},
		{"mirror, as the engine keeps it", kept, sent, 4},
		{"shadow", shadow, sent, 4},
		{"observe", watched, "Bytes read per second, compressed", 5},
	} {
		panels := runChart(c.r).Panels
		if got := panels[1]; got.Title != c.title || len(got.Lines) != 1 || got.Lines[0].Name != "" || got.Lines[0].Class != "blue" {
			t.Errorf("%s: the second panel is %q with %d lines, want %q with one blue line", c.name, got.Title, len(got.Lines), c.title)
			continue
		}
		// Every record has 100 bytes here, so each second has 100 times what the first line above has.
		var want []point
		zeros := 0
		for _, p := range panels[0].Lines[0].Points {
			want = append(want, point{p.T, 100 * p.V})
			if p.V == 0 {
				zeros++
			}
		}
		if got := panels[1].Lines[0].Points; !slices.Equal(got, want) || zeros != c.zeros {
			t.Errorf("%s: the bytes are %v, want %v, with %d seconds of 0", c.name, got, want, c.zeros)
		}
		if titles, _ := drawnIn(t, c.r, "over-time").texts("title"); len(titles) < 2 || titles[1] != c.title {
			t.Errorf("%s: the drawing has the titles %q, the second is to be %q", c.name, titles, c.title)
		}
	}
	// The numbers below the chart have them too.
	head := cellsOf(tableWith(pageOf(t, timedSample()).id("over-time"), "Part", "From"))[0]
	if want := []string{"Part", "From", "To", "Records per second: due", "Records per second: acknowledged", sent}; !slices.Equal(head[:len(want)], want) {
		t.Errorf("the numbers behind the chart start with %q, want %q", head, want)
	}

	// A folder that an older build wrote gets the panel, and its report.md stays as it is.
	old := filepath.Join("testdata", "schema-12", "mirror-every-test")
	dir := copyDir(t, old)
	editRunJSON(t, dir, func(r *run.Result) { r.Series = timedSample().Series })
	r, states, err := Rebuild(dir)
	if err != nil || r.SchemaVersion != 12 || !slices.Contains(states, FileState{"report.md", Same}) {
		t.Errorf("a folder of schema 12 with a time series: schema %d, %v (%v), want 12 and report.md the same", r.SchemaVersion, states, err)
	}
	sameBytes(t, []string{"report.md"}, old, dir)
	if titles, _ := drawnIn(t, r, "over-time").texts("title"); len(titles) < 2 || titles[1] != sent || !bytes.Contains(readFile(t, filepath.Join(dir, "report.html")), []byte(sent)) {
		t.Errorf("its chart has the titles %q, the second is to be %q, and so in report.html", titles, sent)
	}
}

func TestSplitAtGaps(t *testing.T) {
	after := func(spacings ...float64) []point {
		pts := []point{{T: 100, V: 1}}
		for i, d := range spacings {
			pts = append(pts, point{pts[i].T + d, float64(i)})
		}
		return pts
	}
	for _, c := range []struct {
		name string
		pts  []point
		want []int // the points in each piece
	}{
		{"a spacing of 1.5 times the usual one", after(5, 5, 5, 7.5, 5), []int{6}},
		{"a little more", after(5, 5, 5, 7.6, 5), []int{4, 2}},
		{"one between two gaps", after(5, 5, 5, 12, 12, 5, 5, 5), []int{4, 1, 4}},
		{"one point", after(), []int{1}},
		{"none", nil, nil},
	} {
		var got []int
		var all []point
		for _, piece := range splitAtGaps(c.pts) {
			got, all = append(got, len(piece)), append(all, piece...)
		}
		if !slices.Equal(got, c.want) || !slices.Equal(all, c.pts) {
			t.Errorf("%s: the pieces have %v of %d points, want %v and every point", c.name, got, len(c.pts), c.want)
		}
	}
}

func TestThin(t *testing.T) {
	var pts []point
	for i := range 10000 {
		pts = append(pts, point{1000 + float64(i), 50 + float64(i*7%11)})
	}
	pts[4321].V, pts[4330].V = 900, 1 // both in one of the columns, which has 33 points
	got := thin(pts, 1000, 10999, 300)
	if len(got) < 300 || len(got) > 600 {
		t.Errorf("%d points are left in 300 columns, want 300 to 600", len(got))
	}
	for _, want := range []point{pts[4321], pts[4330]} {
		if !slices.Contains(got, want) {
			t.Errorf("the extreme %v is gone", want)
		}
	}
	for i, p := range got {
		if !slices.Contains(pts, p) {
			t.Errorf("%v isn't one of the points measured", p)
		}
		if i > 0 && p.T <= got[i-1].T {
			t.Errorf("%v comes after %v", p, got[i-1])
		}
	}
	two := []point{{0, 5}, {0.1, 6}, {10, 7}}
	if got := thin(two, 0, 10, 10); !slices.Equal(got, two) {
		t.Errorf("a column with two points becomes %v, want both", got)
	}
	// Four alike in the last column: the line goes to the end of what was measured.
	flat := []point{{9, 3}, {9.2, 3}, {9.4, 3}, {10, 3}}
	if got := thin(flat, 0, 10, 10); !slices.Equal(got, []point{flat[0], flat[3]}) {
		t.Errorf("four equal points in a column become %v, want the first and the last", got)
	}
}

func TestAxis(t *testing.T) {
	for _, c := range []struct{ lo, hi, want float64 }{
		{0, 0.3, 0.1}, {0, 1, 0.5}, {0, 7, 5}, {0, 99, 50}, {0, 100, 50}, {0, 385513, 200000}, {0, 1.4e6, 500000}, {-3, 90, 50},
	} {
		if got := niceStep(c.lo, c.hi); got != c.want {
			t.Errorf("niceStep(%g, %g) = %g, want %g", c.lo, c.hi, got, c.want)
		}
	}
	tenth := 0.1 // 3 times it is 0.30000000000000004
	for v, want := range map[float64]string{0: "0", 0.5: "0.5", float64(3 * tenth): "0.3", 1000: "1,000", 385000: "385,000", 1.5e6: "1.5M", 2e9: "2,000M", -50: "-50"} {
		if got := axisNumber(v); got != want {
			t.Errorf("axisNumber(%g) = %q, want %q", v, got, want)
		}
	}
	const minute, hour = 60.0, 3600.0
	for _, c := range []struct{ span, want float64 }{
		{10, 2}, {90, 15}, {12 * minute, 2 * minute}, {94 * minute, 15 * minute}, {26 * hour, 6 * hour}, {200 * hour, 48 * hour}, {0, 1},
	} {
		if got := clockStep(c.span); got != c.want {
			t.Errorf("clockStep(%g s) = %g s, want %g", c.span, got, c.want)
		}
	}
	for v, want := range map[float64]string{12.345: "12.35", 7: "7.00", -0.001: "0.00", -1.5: "-1.50"} {
		if got := pos(v); got != want {
			t.Errorf("pos(%g) = %q, want %q", v, got, want)
		}
	}
}

// drawn is a chart as a test reads it from the page.
type drawn struct {
	*testing.T
	svg *node
}

// drawnIn is the one chart in a section of r's page. Without one the test ends.
func drawnIn(t *testing.T, r *run.Result, section string) drawn {
	t.Helper()
	b, err := page(r, render(r))
	if err != nil {
		t.Fatal(err)
	}
	if s := string(b); strings.Contains(s, "NaN") || strings.Contains(s, "Inf") {
		t.Errorf("the page has a NaN or an Inf")
	}
	figures := parsePage(t, b).id(section).all("figure")
	if len(figures) != 1 || len(figures[0].all("svg")) != 1 {
		t.Fatalf("the section %s has %d figures, want one with one drawing", section, len(figures))
	}
	return drawn{t, figures[0].all("svg")[0]}
}

// num is a number in the drawing.
func (d drawn) num(s string) float64 {
	d.Helper()
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		d.Fatalf("the drawing has %q for a number", s)
	}
	return v
}

// at is the place of an element that has one.
func (d drawn) at(n *node, x, y string) point {
	d.Helper()
	return point{d.num(n.Attr[x]), d.num(n.Attr[y])}
}

// texts is the texts of that class, with their places.
func (d drawn) texts(class string) (says []string, places []point) {
	d.Helper()
	for _, n := range d.svg.all("text") {
		if n.Attr["class"] == class {
			says, places = append(says, n.text()), append(places, d.at(n, "x", "y"))
		}
	}
	return says, places
}

var move = regexp.MustCompile(`([MLH])([-0-9.]+)(?: ([-0-9.]+))?`)

// strokes is the corners of every stroke of a path, each from an M to the next.
func (d drawn) strokes(path *node) [][]point {
	d.Helper()
	var out [][]point
	for _, m := range move.FindAllStringSubmatch(path.Attr["d"], -1) {
		switch m[1] {
		case "M":
			out = append(out, []point{{d.num(m[2]), d.num(m[3])}})
		case "L":
			out[len(out)-1] = append(out[len(out)-1], point{d.num(m[2]), d.num(m[3])})
		case "H":
			last := out[len(out)-1]
			out[len(out)-1] = append(last, point{d.num(m[2]), last[0].V})
		}
	}
	return out
}

// lines is the paths of that class, each as its strokes. A sample in a legend isn't one of them: it has
// the class sample too.
func (d drawn) lines(class string) [][][]point {
	d.Helper()
	var out [][][]point
	for _, n := range d.svg.all("path") {
		if n.Attr["class"] == class {
			out = append(out, d.strokes(n))
		}
	}
	return out
}

// scale is the gridlines' labels and their heights, the lowest first in each panel, which come one after
// the other.
func (d drawn) scale() (says []string, heights []float64) {
	d.Helper()
	var grid []float64
	for _, l := range d.lines("grid") {
		for _, stroke := range l {
			grid = append(grid, stroke[0].V)
		}
	}
	says, places := d.texts("scale")
	if len(grid) != len(says) {
		d.Fatalf("%d gridlines and %d labels", len(grid), len(says))
	}
	for i, p := range places { // a label stands beside its line
		if math.Abs(p.V-grid[i]) > 7 {
			d.Errorf("the label %q is at %g, its gridline at %g", says[i], p.V, grid[i])
		}
	}
	return says, grid
}

// dots is how many dots of that class there are.
func (d drawn) dots(class string) (places []point) {
	d.Helper()
	for _, n := range d.svg.all("circle") {
		if n.Attr["class"] == class {
			places = append(places, d.at(n, "cx", "cy"))
		}
	}
	return places
}

func TestChartOfZeros(t *testing.T) {
	r := quietSample()
	r.Consumer = &run.ConsumerInfo{Group: "own", Members: 1}
	r.Series = points("group:own", "lag_records", make([]float64, 40)...)
	d := drawnIn(t, r, "over-time")
	says, heights := d.scale()
	if want := []string{"0", "0.5", "1"}; !slices.Equal(says, want) {
		t.Errorf("a lag of 0 throughout has the gridlines %q, want %q", says, want)
	}
	lag := d.lines("blue")
	if len(lag) != 1 || len(lag[0]) != 1 {
		t.Fatalf("the lag is %v, want one line in one piece", lag)
	}
	for _, p := range lag[0][0] {
		if p.V != heights[0] {
			t.Errorf("a lag of 0 lies at %g, the gridline 0 at %g", p.V, heights[0])
		}
	}

	// One point: a dot on an axis that starts and ends at one time.
	r = quietSample()
	r.Series = points("observer", "e2e_p99_ms", 7)
	d = drawnIn(t, r, "over-time")
	dots, lines := d.dots("blue"), d.lines("blue")
	if len(dots) != 1 || len(lines) != 0 {
		t.Fatalf("one point is %d dots and %d lines, want one dot", len(dots), len(lines))
	}
	marks, places := d.texts("tick")
	if !slices.Equal(marks, []string{"21:00:00"}) || places[0].T != dots[0].T {
		t.Errorf("the axis has the marks %q at %v, want 21:00:00 below the dot at %v", marks, places, dots)
	}
	says, heights = d.scale()
	if !slices.Equal(says, []string{"0", "5", "10"}) || math.Abs(dots[0].V-(0.3*heights[0]+0.7*heights[2])) > 0.02 {
		t.Errorf("7 ms lies at %g between the gridlines %q at %v", dots[0].V, says, heights)
	}

	// Two clocks that differ make a latency below 0. The axis goes down to it.
	r = quietSample()
	r.Series = points("observer", "e2e_p99_ms", 80, -30, 80)
	d = drawnIn(t, r, "over-time")
	says, heights = d.scale()
	if !slices.Equal(says, []string{"-50", "0", "50", "100"}) {
		t.Fatalf("from -30 to 80 ms the gridlines are %q, want -50 to 100", says)
	}
	if dots := d.dots("blue"); len(dots) != 3 || math.Abs(dots[1].V-(0.6*heights[0]+0.4*heights[1])) > 0.02 {
		t.Errorf("80, -30 and 80 ms lie at %v, with the gridlines %q at %v", dots, says, heights)
	}
}

func TestChartClock(t *testing.T) {
	inZone(t, east)
	for _, c := range []struct {
		name         string
		from         time.Time
		seconds      int
		marks, dates []string // each date below the mark at that place, "" for none
	}{
		{"over New Year", time.Date(2026, 12, 31, 23, 58, 0, 0, time.UTC), 360,
			[]string{"23:58", "23:59", "00:00", "00:01", "00:02", "00:03", "00:04"}, []string{"31 December", "", "1 January", "", "", "", ""}},
		{"under a minute a mark", t0.Add(3 * time.Second), 89,
			[]string{"21:00:15", "21:00:30", "21:00:45", "21:01:00", "21:01:15", "21:01:30"}, []string{"29 November", "", "", "", "", ""}},
		{"a mark at the right end", t0, 90,
			[]string{"21:00:00", "21:00:15", "21:00:30", "21:00:45", "21:01:00", "21:01:15", "21:01:30"}, []string{"29 November", "", "", "", "", "", ""}},
		{"a date at the right end", time.Date(2026, 12, 31, 23, 54, 0, 0, time.UTC), 360,
			[]string{"23:54", "23:55", "23:56", "23:57", "23:58", "23:59", "00:00"}, []string{"31 December", "", "", "", "", "", "1 January"}},
	} {
		r := quietSample()
		r.Series = points("observer", "e2e_p99_ms", slices.Repeat([]float64{5}, c.seconds+1)...)
		for i := range r.Series {
			r.Series[i].Unix += float64(c.from.Unix() - t0.Unix())
		}
		d := drawnIn(t, r, "over-time")
		marks, places := d.texts("tick")
		days, below := d.texts("date")
		dates := make([]string, len(marks))
		for i, day := range days {
			// At the right end a long date is pulled further in than its mark, so that it ends in the drawing.
			at := slices.IndexFunc(places, func(p point) bool {
				return math.Abs(min(p.T, chartWidth-textWidth(day)/2-4)-below[i].T) < 0.02
			})
			if at < 0 || below[i].V <= places[at].V {
				t.Fatalf("%s: the date %q at %v is below no mark: %v", c.name, day, below[i], places)
			}
			dates[at] = day
		}
		if !slices.Equal(marks, c.marks) || !slices.Equal(dates, c.dates) {
			t.Errorf("%s: the marks are %q with the dates %q, want %q with %q", c.name, marks, dates, c.marks, c.dates)
		}
		for i, s := range slices.Concat(marks, days) { // each is centred on its place
			if x, half := slices.Concat(places, below)[i].T, textWidth(s)/2; x-half < 0 || x+half > chartWidth {
				t.Errorf("%s: %q reaches from %g to %g, outside the drawing", c.name, s, x-half, x+half)
			}
		}
	}

	d := drawnIn(t, timedSample(), "broker-loss")
	marks, places := d.texts("tick")
	if want := []string{"-60 s", "-45 s", "-30 s", "-15 s", "0 s", "15 s", "30 s"}; !slices.Equal(marks, want) {
		t.Fatalf("the marks around a leave are %q, want %q", marks, want)
	}
	if out := d.boxes("shade"); len(out) != 1 || math.Abs(out[0].T-places[4].T) > 0.02 {
		t.Errorf("the broker is out from %v on, its leave has the mark at %v", out, places[4])
	}
}

func TestChartLimit(t *testing.T) {
	const above = "The p99 limit, 100 ms, is above this chart."
	limit := 100.0
	to := func(highest float64, limit *float64, observe bool) *run.Result {
		r := quietSample()
		if observe {
			r = quietObserve()
		}
		r.Config.Thresholds.P99Ms = limit
		r.Series = points("observer", "e2e_p99_ms", 5, highest, 6)
		return r
	}
	for _, c := range []struct {
		name string
		r    *run.Result
		line bool
		text []string
	}{
		{"data to 90", to(90, &limit, false), true, nil},
		{"data to 150", to(150, &limit, false), true, nil},
		{"data to 7", to(7, &limit, false), false, []string{above}},
		{"no limit in the config", to(90, nil, false), false, nil},
		{"observe mode", to(90, &limit, true), false, nil},
		{"observe mode, data to 7", to(7, &limit, true), false, nil},
	} {
		d := drawnIn(t, c.r, "over-time")
		lines, says := d.lines("limit"), d.svg.text()
		if len(lines) == 1 != c.line || strings.Contains(says, "p99 limit, 100 ms") != (c.line || c.text != nil) {
			t.Errorf("%s: %d dashed lines, and the text %q", c.name, len(lines), says)
			continue
		}
		if c.line {
			marks, heights := d.scale()
			if at := slices.Index(marks, "100"); at < 0 || len(lines[0]) != 1 || lines[0][0][0].V != heights[at] {
				t.Errorf("%s: the dashed line is %v, the gridlines %q are at %v", c.name, lines, marks, heights)
			}
		}
		text, at := d.texts("above")
		_, titles := d.texts("title")
		if !slices.Equal(text, c.text) || len(text) > 0 && at[0].V != titles[0].V {
			t.Errorf("%s: %q at %v, want %q in the row of the title at %v", c.name, text, at, c.text, titles)
		}
	}
}

// boxes is the rectangles of that class, each as its left end and its width.
func (d drawn) boxes(class string) (out []point) {
	d.Helper()
	for _, n := range d.svg.all("rect") {
		if n.Attr["class"] == class {
			out = append(out, d.at(n, "x", "width"))
		}
	}
	return out
}

// seconds is what a length on a clock's axis stands for: its marks are at full minutes or seconds.
func (d drawn) seconds(width float64) float64 {
	d.Helper()
	marks, places := d.texts("tick")
	var times []time.Time
	for _, m := range marks {
		at, err := time.Parse(time.TimeOnly, (m + ":00")[:8])
		if err != nil {
			d.Fatal(err)
		}
		times = append(times, at)
	}
	last := len(marks) - 1
	return width * times[last].Sub(times[0]).Seconds() / (places[last].T - places[0].T)
}

const numbersLabel = "The numbers behind this chart"

// numbersOf is the folded table of the chart in that section, without its head.
func numbersOf(root *node, section string) [][]string {
	for _, fold := range root.id(section).all("details") {
		if fold.all("summary")[0].text() == numbersLabel {
			return cellsOf(fold)[1:]
		}
	}
	return nil
}

func TestChartBands(t *testing.T) {
	parts := func(r *run.Result, section string) (out []string) {
		for _, row := range numbersOf(pageOf(t, r), section) {
			out = append(out, strings.Join(row[:3], " "))
		}
		return out
	}
	steps := []string{"1x warmup 21:00:00 21:00:05", "1x 21:00:05 21:00:25", "2x warmup 21:00:28 21:00:33", "2x 21:00:33 21:00:53"}
	want := append(slices.Clone(steps), "5x warmup 21:00:56 21:01:01", "5x 21:01:01 21:01:21", "3.5x warmup 21:01:24 21:01:29", "3.5x 21:01:29 21:01:49",
		"steady 21:01:52 21:02:07", "consumer stopped 21:02:07 21:02:37", "clearing 21:02:37 21:02:57", "broker loss 21:02:57 21:04:30")
	if got := parts(timedSample(), "over-time"); !slices.Equal(got, want) {
		t.Errorf("the bands of the run are\n%q, want\n%q", got, want)
	}
	if got, want := parts(timedSample(), "broker-loss"), []string{"steady 1x -60.0 s 0.0 s", "broker 12 out 0.0 s 22.0 s", "broker 12 back 22.0 s 30.0 s"}; !slices.Equal(got, want) {
		t.Errorf("the bands of the broker loss are %q, want %q", got, want)
	}

	for baseline, want := range map[int]string{-90: "steady 1x -60.0 s 0.0 s", -30: "steady 1x -30.0 s 0.0 s"} {
		r := timedSample()
		r.BrokerLoss.BaselineStarted = r.BrokerLoss.LeftAt.Add(time.Duration(baseline) * time.Second)
		if got := parts(r, "broker-loss"); len(got) != 3 || got[0] != want {
			t.Errorf("with a baseline from %d s on, the bands of the broker loss are %q, the first is to be %q", baseline, got, want)
		}
	}
	// A part without its start or its end in run.json isn't one.
	r := timedSample()
	r.KeepUp.Steps[0].Started, r.CatchUp.Rejoined, r.CatchUp.Ended = time.Time{}, time.Time{}, time.Time{}
	some := slices.DeleteFunc(slices.Clone(want), func(s string) bool {
		return strings.HasPrefix(s, "1x warmup") || strings.HasPrefix(s, "consumer stopped") || strings.HasPrefix(s, "clearing")
	})
	if got := parts(r, "over-time"); !slices.Equal(got, some) {
		t.Errorf("without two of its times the bands of the run are\n%q, want\n%q", got, some)
	}
	// Catch-up's steady part and broker loss are then 50 s apart: what is between them parts them.
	if got := drawnIn(t, r, "over-time").boxes("split"); len(got) != 0 {
		t.Errorf("two shaded parts that don't touch have a gap drawn at %v", got)
	}

	// Where they are drawn: what is shaded, and the bars of each step's pause and burst.
	d := drawnIn(t, timedSample(), "over-time")
	drawnAt := func(class string) (out []point) {
		_, places := d.texts("tick") // the first is 21:00:00
		for _, b := range d.boxes(class) {
			out = append(out, point{math.Round(d.seconds(b.T-places[0].T)*10) / 10, math.Round(d.seconds(b.V)*10) / 10})
		}
		return out
	}
	if got, want := drawnAt("shade"), []point{{0.4, 5}, {28.4, 5}, {56.4, 5}, {84.4, 5}, {112.4, 15}, {127.4, 30}, {157.4, 20}, {177.4, 92.7}}; !slices.Equal(got, want) {
		t.Errorf("shaded are %v (start and length in seconds), want %v", got, want)
	}
	if got, want := drawnAt("event"), []point{{11, 1}, {17, 1}, {39, 1}, {45, 1}, {67, 1}, {73, 1}, {95, 1}, {101, 1}}; !slices.Equal(got, want) {
		t.Errorf("the bars of pauses and bursts are at %v, want %v", got, want)
	}
	// Catch-up's three parts and broker loss are shaded and touch: a gap of 2 px, centred on each border,
	// parts them.
	var borders []float64
	shades := d.boxes("shade")
	for _, b := range d.boxes("split") {
		if b.V != 2 {
			t.Errorf("a gap between two parts is %g px wide, want 2", b.V)
		}
		borders = append(borders, b.T+1)
	}
	starts := func(border float64, shade point) bool { return math.Abs(border-shade.T) <= 0.02 }
	if len(shades) != 8 || !slices.EqualFunc(borders, shades[5:], starts) {
		t.Errorf("the gaps are centred on %v, want them where the last three of these 8 parts start: %v", borders, shades)
	}
	// The name of a warmup of 5 s doesn't fit, nor do those of catch-up's parts, which then have one name
	// over all three, in the middle of them. The table keeps the three (above).
	says, places := d.texts("band")
	if !slices.Equal(says, []string{"1x", "2x", "5x", "3.5x", "catch-up", "broker loss"}) {
		t.Errorf("the names in the chart are %q", says)
	} else if middle := (shades[4].T + shades[6].T + shades[6].V) / 2; math.Abs(places[4].T-middle) > 0.02 {
		t.Errorf("catch-up's name is at %g, the middle of its three parts is %g", places[4].T, middle)
	}
	// In a real run a gap between two of its parts can be where its name stands. So those gaps start below
	// the names, and the one to broker loss at the top.
	gapsFrom := func(d drawn) (tops []float64) {
		bottom := d.at(d.svg.classed("shade")[0], "y", "height")
		for _, n := range d.svg.classed("split") {
			gap := d.at(n, "y", "height")
			if tops = append(tops, gap.T); gap.T+gap.V != bottom.T+bottom.V {
				t.Errorf("a gap between two parts goes from %g to %g, the parts end at %g", gap.T, gap.T+gap.V, bottom.T+bottom.V)
			}
		}
		return tops
	}
	central := timedSample()
	central.CatchUp.Rejoined = t0.Add(1449 * 100 * time.Millisecond)
	d = drawnIn(t, central, "over-time")
	says, places = d.texts("band")
	if border := d.boxes("split")[1].T + 1; says[4] != "catch-up" || math.Abs(border-places[4].T) > 1 {
		t.Fatalf("setup: %q is at %v, want catch-up over the border at %g", says[4], places[4], border)
	}
	if tops := gapsFrom(d); len(tops) != 3 || tops[0] < places[4].V+4 || tops[0] > bandsHeight || tops[1] != tops[0] || tops[2] != 0 {
		t.Errorf("the gaps after steady, the stopped consumer and clearing start at %v, want the first two below the names, which are at %g, and the last at 0", tops, places[4].V)
	}

	// Catch-up alone, 65 s of it: each part has room for its name. With 5 s of a stopped consumer one of
	// them has not, and then none of the three is named.
	alone := func(rejoined int) (names []string, tops []float64) {
		r := timedSample()
		r.KeepUp, r.BrokerLoss = nil, nil
		r.CatchUp.Rejoined = t0.Add(time.Duration(rejoined) * 100 * time.Millisecond)
		r.Series = slices.DeleteFunc(r.Series, func(p run.Point) bool {
			at := p.Unix - float64(t0.Unix())
			return at < 112 || at > 178
		})
		d := drawnIn(t, r, "over-time")
		names, _ = d.texts("band")
		return names, gapsFrom(d)
	}
	got, tops := alone(1574)
	if want := []string{"steady", "consumer stopped", "clearing"}; !slices.Equal(got, want) {
		t.Errorf("a long catch-up alone has the names %q, want %q", got, want)
	}
	if !slices.Equal(tops, []float64{0, 0}) {
		t.Errorf("between parts with their own names the gaps start at %v, want both at 0", tops)
	}
	if got, _ := alone(1324); !slices.Equal(got, []string{"catch-up"}) {
		t.Errorf("a catch-up with 5 s of a stopped consumer has the names %q, want catch-up alone", got)
	}

	// An hour after all that: no part has room for a name, and catch-up as a whole has none either. A
	// pause or a burst of 1 s is still 2 px wide.
	hour := timedSample()
	hour.Series = append(hour.Series, run.Point{Unix: float64(t0.Unix() + 3600), Source: "group:understudy-r1", Metric: "lag_records"})
	long := drawnIn(t, hour, "over-time")
	if got, _ := long.texts("band"); len(got) != 0 {
		t.Errorf("in an hour's drawing the names are %q, want none", got)
	}
	if tops := gapsFrom(long); !slices.Equal(tops, []float64{0, 0, 0}) {
		t.Errorf("without a name for catch-up the gaps start at %v, want all three at 0", tops)
	}
	var widths []float64
	for _, b := range long.boxes("event") {
		widths = append(widths, b.V)
	}
	if !slices.Equal(widths, slices.Repeat([]float64{2}, 8)) {
		t.Errorf("in an hour's drawing the bars of 1 s are %v px wide, want 8 of 2", widths)
	}

	// Catch-up that ended early, in a run that went on: the last part that started lasts until it ended,
	// and the seconds that are cut in two are no rates there either.
	early := func(ended, sent int, stopped, rejoined bool) *run.Result {
		r := timedSample()
		cu := r.CatchUp
		cu.Ended = t0.Add(time.Duration(ended) * 100 * time.Millisecond)
		if !stopped {
			cu.Stopped = time.Time{}
		}
		if !rejoined {
			cu.Rejoined = time.Time{}
		}
		r.Series = slices.DeleteFunc(r.Series, func(p run.Point) bool {
			at := p.Unix - float64(t0.Unix())
			return p.Source == "replay" && float64(sent) <= at && at < 177
		})
		return r
	}
	within := func(cell string, low, high int) bool {
		for _, number := range strings.Split(cell, " to ") {
			if v, err := strconv.Atoi(strings.ReplaceAll(number, ",", "")); err != nil || v < low || v > high {
				return false
			}
		}
		return true
	}
	last := []string{"broker loss 21:02:57 21:04:30"}
	for _, c := range []struct {
		name  string
		r     *run.Result
		parts []string
		due   map[string][2]int // what a part's rate may be: 1x is 780 to 820, 3.5x 2730 to 2870
	}{
		{"the steady lag couldn't be read", early(1274, 126, false, false), []string{"steady 21:01:52 21:02:07"},
			map[string][2]int{"steady": {780, 820}, "broker loss": {780, 820}}},
		{"building the backlog failed", early(1594, 158, true, false), []string{"steady 21:01:52 21:02:07", "consumer stopped 21:02:07 21:02:39"},
			map[string][2]int{"steady": {780, 820}, "consumer stopped": {2730, 2870}, "broker loss": {780, 820}}},
	} {
		if got, want := parts(c.r, "over-time"), slices.Concat(steps, []string{"5x warmup 21:00:56 21:01:01", "5x 21:01:01 21:01:21", "3.5x warmup 21:01:24 21:01:29", "3.5x 21:01:29 21:01:49"}, c.parts, last); !slices.Equal(got, want) {
			t.Errorf("%s: the bands of the run are\n%q, want\n%q", c.name, got, want)
		}
		seen := 0
		for _, row := range numbersOf(pageOf(t, c.r), "over-time") {
			if due, ok := c.due[row[0]]; ok {
				seen++
				if !within(row[3], due[0], due[1]) {
					t.Errorf("%s: %s has %s records a second due, want %d to %d: no cut second", c.name, row[0], row[3], due[0], due[1])
				}
			}
		}
		if seen != len(c.due) {
			t.Errorf("%s: the table has %d of the %d parts looked at", c.name, seen, len(c.due))
		}
	}

	// Broker loss's sending starts 3 s into its part: the consumer group is reset in between. Its first
	// second has 60% of its rate, and isn't a rate.
	late := timedSample()
	late.Series = slices.DeleteFunc(late.Series, func(p run.Point) bool {
		at := p.Unix - float64(t0.Unix())
		return p.Source == "replay" && 177 <= at && at < 180
	})
	for i, p := range late.Series {
		if p.Source == "replay" && p.Unix == float64(t0.Unix()+180) {
			late.Series[i].Value = math.Floor(p.Value * 0.6)
		}
	}
	rows := numbersOf(pageOf(t, late), "over-time")
	if row := rows[len(rows)-1]; row[0] != "broker loss" || row[3] != "780 to 820" {
		t.Errorf("with sending from 3 s into the part, %s has %s records a second due, want broker loss with 780 to 820", row[0], row[3])
	}

	// A reset is mostly over within a second or so: sending then starts in the first full second of its
	// part, which has 60% of its rate, and isn't a rate either. So in every part that can wait for it.
	soonest := timedSample()
	for i, p := range soonest.Series {
		switch p.Unix - float64(t0.Unix()) {
		case 113, 128, 158, 178: // the parts start at 112.4, 127.4, 157.4 and 177.4
			if p.Source == "replay" {
				soonest.Series[i].Value = math.Floor(p.Value * 0.6)
			}
		}
	}
	due := map[string][2]int{"steady": {780, 820}, "consumer stopped": {2730, 2870}, "clearing": {780, 820}, "broker loss": {780, 820}}
	seen := 0
	for _, row := range numbersOf(pageOf(t, soonest), "over-time") {
		if want, ok := due[row[0]]; ok {
			seen++
			if !within(row[3], want[0], want[1]) {
				t.Errorf("with sending from 1 s into the part, %s has %s records a second due, want %d to %d", row[0], row[3], want[0], want[1])
			}
		}
	}
	if seen != len(due) {
		t.Errorf("the table has %d of the %d parts looked at", seen, len(due))
	}
	// A step's sending starts with it. Should it ever start seconds later, its first second is no rate:
	// the warmup of 2x starts at 28.4, and here its sending at 31.4.
	slow := timedSample()
	slow.Series = slices.DeleteFunc(slow.Series, func(p run.Point) bool {
		at := p.Unix - float64(t0.Unix())
		return p.Source == "replay" && 29 <= at && at < 31
	})
	for i, p := range slow.Series {
		if p.Source == "replay" && p.Unix == float64(t0.Unix()+31) {
			slow.Series[i].Value = math.Floor(p.Value * 0.6)
		}
	}
	if row := numbersOf(pageOf(t, slow), "over-time")[2]; row[0] != "2x warmup" || !within(row[3], 1560, 1640) {
		t.Errorf("with sending from 3 s into the part, %s has %s records a second due, want 2x warmup with 1,560 to 1,640", row[0], row[3])
	}

	// A broker that never got back into every ISR is out until the end, and is never back.
	gone := timedSample()
	gone.BrokerLoss.IsrFullAt = time.Time{}
	if got, want := parts(gone, "broker-loss"), []string{"steady 1x -60.0 s 0.0 s", "broker 12 out 0.0 s 30.0 s"}; !slices.Equal(got, want) {
		t.Errorf("without a full ISR the bands of the broker loss are %q, want %q", got, want)
	}
	if got, _ := drawnIn(t, gone, "broker-loss").texts("band"); !slices.Equal(got, []string{"steady 1x", "broker 12 out"}) {
		t.Errorf("without a full ISR the names in the chart are %q", got)
	}

	// Stopped in the third step, that many seconds after t0. The second step ended at 53.4 s.
	stopped := func(last float64) *run.Result {
		r := timedSample()
		r.Status, r.Reason = "aborted", "stopped by signal"
		r.KeepUp.Steps, r.CatchUp, r.BrokerLoss, r.NoLoss = r.KeepUp.Steps[:2], nil, nil, nil
		r.Series = slices.DeleteFunc(r.Series, func(p run.Point) bool { return p.Unix > float64(t0.Unix())+last })
		return r
	}
	if got, want := parts(stopped(87), "over-time"), append(slices.Clone(steps), "stopped, not judged 21:00:53 21:01:27"); !slices.Equal(got, want) {
		t.Errorf("the bands of a run stopped 30 s into its third step are\n%q, want\n%q", got, want)
	}
	soon := stopped(53) // the last step ended at 53.4 s
	soon.Series = append(soon.Series, run.Point{Unix: float64(t0.Unix() + 54), Source: "group:understudy-r1", Metric: "lag_records"})
	if got := parts(soon, "over-time"); !slices.Equal(got, steps) {
		t.Errorf("the bands of a run stopped within a second are\n%q, want\n%q", got, steps)
	}
	complete := stopped(87)
	complete.Status, complete.Reason = "complete", ""
	if got := parts(complete, "over-time"); !slices.Equal(got, steps) {
		t.Errorf("the bands of a complete run are\n%q, want\n%q", got, steps)
	}
	// The third step's start is in no run.json. Its first second has 60% of its rate, and isn't a rate.
	third := stopped(65)
	rows = numbersOf(pageOf(t, third), "over-time")
	if due := rows[len(rows)-1][3]; !regexp.MustCompile(`^3,9\d\d to 4,\d\d\d$|^4,\d\d\d to 4,\d\d\d$`).MatchString(due) {
		t.Errorf("in the third step %s records a second were due, want about 4,000: its first second isn't whole", due)
	}
	// So too when its sending starts within a second of the part: the part starts at 53.4, and here its
	// sending at 54.4.
	quick := stopped(65)
	quick.Series = slices.DeleteFunc(quick.Series, func(p run.Point) bool { return p.Source == "replay" && p.Unix == float64(t0.Unix()+56) })
	for _, metric := range []string{"scheduled", "acked"} {
		for i, v := range []float64{2400, 4000, 4000} {
			quick.Series = append(quick.Series, run.Point{Unix: float64(t0.Unix() + int64(54+i)), Phase: "window", Source: "replay", Metric: metric, Value: v})
		}
	}
	rows = numbersOf(pageOf(t, quick), "over-time")
	if row := rows[len(rows)-1]; row[0] != "stopped, not judged" || !within(row[3], 3900, 4100) {
		t.Errorf("with sending from 1 s into the part, %s has %s records a second due, want stopped, not judged with about 4,000", row[0], row[3])
	}
	// Its last second is the chart's last point. It counts in the last part, for all but the rates.
	for i, p := range third.Series {
		switch {
		case p.Unix != float64(t0.Unix()+65):
		case p.Metric == "e2e_p99_ms":
			third.Series[i].Value = 999
		case p.Metric == "scheduled":
			third.Series[i].Value = 7
		}
	}
	rows = numbersOf(pageOf(t, third), "over-time")
	row := rows[len(rows)-1]
	if !strings.HasSuffix(row[6], " to 999.00") {
		t.Errorf("the last part's p99 is %s, want up to the 999 of the run's last second", row[6])
	}
	if !within(row[3], 3900, 4100) {
		t.Errorf("the last part has %s records a second due, want about 4,000: the run's last second isn't whole", row[3])
	}
}

// The judge counts in whole seconds: the one in which the broker left belongs to the event, the one in which
// the measurement ended doesn't. So do the chart and its table, or the highest p99 in them isn't the peak
// that the verdict names. A broker's metrics have the exact time of their scrape, and stay where they are.
func TestChartCountsSecondsAsTheJudge(t *testing.T) {
	r := timedSample()
	bl := r.BrokerLoss
	bl.LeftAt, bl.EndedAt = t0.Add(240*time.Second+820*time.Millisecond), t0.Add(270*time.Second+900*time.Millisecond)
	spikes := 0
	for i, p := range r.Series {
		if spike, ok := map[float64]float64{240: 290, 270: 999}[p.Unix-float64(t0.Unix())]; ok && p.Metric == "e2e_p99_ms" {
			r.Series[i].Value = spike
			spikes++
		}
	}
	if spikes != 2 {
		t.Fatalf("setup: %d points of the p99 in the seconds of the leave and of the end, want 2", spikes)
	}
	exact := func(at time.Time) float64 { return at.Sub(bl.LeftAt).Seconds() }
	borders := []float64{-60, 0, exact(bl.IsrFullAt), exact(bl.EndedAt)}
	bytesIn := func(part int, of func(source string) bool) string {
		low, high := math.Inf(1), math.Inf(-1)
		for _, p := range r.Series {
			at := p.Unix - float64(bl.LeftAt.UnixNano())/1e9
			if p.Metric == "bytes_in_per_sec" && of(p.Source) && borders[part] <= at && at < borders[part+1] {
				low, high = min(low, p.Value), max(high, p.Value)
			}
		}
		if low == high {
			return run.Thousands(int64(low))
		}
		return run.Thousands(int64(low)) + " to " + run.Thousands(int64(high))
	}
	left := func(source string) bool { return source == "broker:12" }
	var want [][]string
	for part, name := range []string{"steady 1x", "broker 12 out", "broker 12 back"} {
		p99 := []string{"6.00 to 7.50", "6.00 to 290.00", "6.00 to 7.50"}[part]
		want = append(want, []string{name, p99, bytesIn(part, left), bytesIn(part, func(source string) bool { return !left(source) })})
	}
	var got [][]string
	rows := numbersOf(pageOf(t, r), "broker-loss")
	for _, row := range rows {
		got = append(got, []string{row[0], row[3], row[5], row[6]})
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the parts, the p99, broker 12's bytes and the others' are\n%q, want\n%q", got, want)
	}

	// The table's times are the timeline's, which report.md has too.
	timeline := map[string]string{}
	for _, row := range timelineTable(r).Rows {
		timeline[row[1]] = strings.TrimPrefix(row[0], "+") + " s"
	}
	if full := timeline["every replayAs partition has its full ISR"]; full != "21.6 s" || rows[1][2] != full || rows[2][1] != full || rows[2][2] != timeline["measurement ended"] {
		t.Errorf("the parts are %q, and the timeline has %v", rows, timeline)
	}

	// In the drawing the spike stands at the edge of the shaded part, and not before it.
	d := drawnIn(t, r, "broker-loss")
	spike := point{V: math.Inf(1)}
	for _, piece := range d.lines("blue")[0] {
		for _, p := range piece {
			if p.V < spike.V {
				spike = p
			}
		}
	}
	if out := d.boxes("shade")[0].T; spike.T != out {
		t.Errorf("the spike is at %g, and the part without broker 12 starts at %g", spike.T, out)
	}
}

func TestChartGaps(t *testing.T) {
	d := drawnIn(t, timedSample(), "broker-loss")
	blue := d.lines("blue")
	var pieces [][]int
	for _, l := range blue {
		var n []int
		for _, piece := range l {
			n = append(n, len(piece))
		}
		pieces = append(pieces, n)
	}
	// The latency has the seconds 180 to 269, and no record was read in 242 and 243. Broker 12's metrics can't
	// be read at 245 and 250.
	if want := [][]int{{62, 26}, {12, 4}}; !slices.EqualFunc(pieces, want, slices.Equal) {
		t.Errorf("the points of the pieces of the latency and of broker 12 are %v, want %v", pieces, want)
	}
	if n := len(d.lines("gray")); n != 3 {
		t.Errorf("%d lines are gray, want the slowest record and two brokers", n)
	}
	if got, _ := d.texts("name"); !slices.Equal(got, []string{"p99", "slowest record", "broker 12", "other brokers"}) {
		t.Errorf("the legend is %q", got)
	}
	for n, want := range map[int]int{30: 30, 31: 0} {
		r := quietSample()
		r.Series = points("observer", "e2e_p99_ms", slices.Repeat([]float64{5, 6, 7}, 11)[:n]...)
		if got := len(drawnIn(t, r, "over-time").dots("blue")); got != want {
			t.Errorf("a series of %d points has %d dots, want %d", n, got, want)
		}
	}
	// 40 points with one that has a gap on both sides: a dot, or nobody would see it.
	r := quietSample()
	r.Series = slices.Delete(slices.Delete(points("observer", "e2e_p99_ms", slices.Repeat([]float64{5}, 44)...), 22, 24), 19, 21)
	if got := len(drawnIn(t, r, "over-time").dots("blue")); got != 1 {
		t.Errorf("a point alone between two gaps has %d dots, want 1", got)
	}

	// Blue lies on gray: in each panel its line comes after the gray ones in the document. A panel's
	// lines follow its gridlines.
	for _, section := range []string{"over-time", "broker-loss"} {
		var blue, gray bool
		both := 0
		for _, path := range drawnIn(t, timedSample(), section).svg.all("path") {
			switch path.Attr["class"] {
			case "grid":
				blue, gray = false, false
			case "gray", "wide":
				gray = true
				if blue {
					t.Errorf("%s: a %s line comes after the blue one, and lies on it", section, path.Attr["class"])
				}
			case "blue":
				if gray && !blue {
					both++
				}
				blue = true
			}
		}
		if both != 2 {
			t.Errorf("%s: %d panels have a blue line after a gray one, want 2", section, both)
		}
	}
}

// TestChartColours looks up the fill of every dot and box in the style sheet. One without a rule is black.
func TestChartColours(t *testing.T) {
	short := quietSample() // 20 whole seconds: due has a dot at each
	short.Series = append(points("replay", "scheduled", slices.Repeat([]float64{800}, 22)...),
		points("replay", "acked", slices.Repeat([]float64{500}, 22)...)...)
	rules := regexp.MustCompile(`([^{}]+)\{([^{}]*)\}`).FindAllStringSubmatch(regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(pageCSS, ""), -1)
	fill := func(shape, class string) (value string) {
		for _, rule := range rules {
			for selector := range strings.SplitSeq(rule[1], ",") {
				if s := strings.TrimSpace(selector); s != shape+"."+class && s != "."+class {
					continue
				}
				for declaration := range strings.SplitSeq(rule[2], ";") {
					if name, v, _ := strings.Cut(declaration, ":"); strings.TrimSpace(name) == "fill" {
						value = strings.TrimSpace(v)
					}
				}
			}
		}
		return value
	}
	got := map[string]string{}
	for _, d := range []drawn{drawnIn(t, short, "over-time"), drawnIn(t, timedSample(), "over-time"), drawnIn(t, timedSample(), "broker-loss")} {
		for _, shape := range []string{"circle", "rect"} {
			for _, n := range d.svg.all(shape) {
				got[shape+"."+n.Attr["class"]] = fill(shape, n.Attr["class"])
			}
		}
	}
	want := map[string]string{"circle.blue": "var(--series)", "circle.gray": "var(--context)", "circle.wide": "var(--context)",
		"rect.event": "var(--context)", "rect.shade": "var(--band)", "rect.split": "var(--surface)"}
	if !maps.Equal(got, want) {
		t.Errorf("the charts' shapes have the fills %v, want %v", got, want)
	}
}

func TestChartEmptyPanel(t *testing.T) {
	const nothing = "Nothing was measured here"
	// As run.json has it when a broker has none of the metrics.
	_, missing := window.BrokerCoverage(&scrape.Snapshot{}, nil)
	long := strings.Repeat("x", 2000)
	without := func(r *run.Result, source string) {
		r.Series = slices.DeleteFunc(r.Series, func(p run.Point) bool { return strings.HasPrefix(p.Source, source) })
	}
	failed := func(r *run.Result, step int, seconds int, why string) {
		r.KeepUp.Steps[step].Brokers[0].Coverage.Gaps = append(r.KeepUp.Steps[step].Brokers[0].Coverage.Gaps, run.Gap{At: t0.Add(time.Duration(seconds) * time.Second), Err: why})
	}
	for _, c := range []struct {
		name, section string
		edit          func(*run.Result)
		want          []string // the lines under the chart
	}{
		{"nothing is empty", "over-time", func(*run.Result) {}, nil},
		{"the group was off", "over-time", func(r *run.Result) {
			without(r, "group:")
			r.Consumer.Members = 0
			r.KeepUp.Steps[3].Consumer.LagLast = unknown("group off")
		}, []string{"Records the consumer is behind: The consumer group was off."}},
		{"no lag could be read", "over-time", func(r *run.Result) {
			without(r, "group:")
			r.KeepUp.Steps[3].Consumer.LagLast = unknown("no commit yet")
		}, []string{"Records the consumer is behind: " + nothing + ": no commit yet"}},
		{"no lag, and no word why", "over-time", func(r *run.Result) { without(r, "group:") },
			[]string{"Records the consumer is behind: " + nothing + "."}},
		{"no consumer in run.json", "over-time", func(r *run.Result) { without(r, "group:"); r.Consumer = nil }, nil},
		{"no latency", "over-time", func(r *run.Result) { without(r, "observer"); failed(r, 0, 10, "timeout") },
			[]string{"End-to-end latency, ms: " + nothing + "."}},
		{"no bytes", "over-time", func(r *run.Result) {
			r.Series = slices.DeleteFunc(r.Series, func(p run.Point) bool { return p.Metric == "send_bytes" })
		}, []string{"Bytes sent per second: " + nothing + "."}},
		{"every broker lacks the metric", "broker-loss", func(r *run.Result) {
			without(r, "broker:")
			failed(r, 0, 10, "timeout")
			r.Preflight.BrokerMetrics = []run.MetricCoverage{{Endpoint: "b1", Missing: missing}, {Endpoint: "b2", Missing: missing}}
		}, []string{"Bytes in per second, by broker: " + nothing + ": bytes in (BytesInPerSec) wasn't in the brokers' metrics."}},
		{"one broker lacks it, and the last read failed", "broker-loss", func(r *run.Result) {
			without(r, "broker:")
			failed(r, 0, 10, "timeout")
			failed(r, 1, 50, long)
			failed(r, 1, 45, "refused")
			r.Preflight.BrokerMetrics = []run.MetricCoverage{{Endpoint: "b1", Missing: missing}, {Endpoint: "b2"}}
		}, []string{"Bytes in per second, by broker: " + nothing + ": " + long}},
		{"no word why", "broker-loss", func(r *run.Result) { without(r, "broker:") },
			[]string{"Bytes in per second, by broker: " + nothing + "."}},
	} {
		r := timedSample()
		c.edit(r)
		figures := pageOf(t, r).id(c.section).all("figure")
		if len(figures) != 1 || len(figures[0].all("svg")) != 1 {
			t.Errorf("%s: want one figure with one drawing, got %d figures", c.name, len(figures))
			continue
		}
		if got := texts(figures[0].classed("empty")); !slices.Equal(got, c.want) {
			t.Errorf("%s: under the chart stands %.200q, want %.200q", c.name, got, c.want)
		}
		svg := figures[0].all("svg")[0]
		for _, line := range c.want {
			title, _, _ := strings.Cut(line, ": ")
			if said := svg.text() + svg.Attr["aria-label"]; strings.Contains(said, title) || strings.Contains(said, nothing) {
				t.Errorf("%s: the empty panel %q is in the drawing, or in its label", c.name, title)
			}
		}
	}

	// Nothing in any panel: the lines alone.
	sec := pageOf(t, fixture(t, "observe odd values")).id("over-time")
	if want := []string{"Records per second: " + nothing + ".", "Bytes read per second, compressed: " + nothing + ".", "End-to-end latency, ms: " + nothing + "."}; !slices.Equal(texts(sec.classed("empty")), want) ||
		len(sec.all("svg")) != 0 || len(sec.all("figcaption")) != 0 || len(sec.all("details")) != 0 {
		t.Errorf("a run without a point to show has the section %q, want %q and no drawing", sec.text(), want)
	}
}

func TestChartNumbers(t *testing.T) {
	r := timedSample()
	b, err := page(r, render(r))
	if err != nil {
		t.Fatal(err)
	}
	if len(b) >= 220_000 { // 117,000 of them are the CSVs and report.md
		t.Errorf("the page has %d bytes, want less than 220,000", len(b))
	}
	root := parsePage(t, b)
	rows, err := csv.NewReader(strings.NewReader(string(render(r)["timeseries.csv"]))).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	// Every start and end, in seconds since t0.
	bands := []struct {
		name     string
		from, to float64
	}{{"1x warmup", 0.4, 5.4}, {"1x", 5.4, 25.4}, {"2x warmup", 28.4, 33.4}, {"2x", 33.4, 53.4}, {"5x warmup", 56.4, 61.4}, {"5x", 61.4, 81.4}, {"3.5x warmup", 84.4, 89.4}, {"3.5x", 89.4, 109.4},
		{"steady", 112.4, 127.4}, {"consumer stopped", 127.4, 157.4}, {"clearing", 157.4, 177.4}, {"broker loss", 177.4, 270.4}}
	whole := func(s float64) bool {
		if s == 125 { // the steady traffic ended at 125.4
			return false
		}
		if s == 113 || s == 128 || s == 158 || s == 178 { // the first of a part whose sending can start late
			return false
		}
		for _, b := range bands {
			if s < b.from && b.from < s+1 || s < b.to && b.to < s+1 {
				return false
			}
		}
		return s != 0 && s != 270
	}
	// lowHigh is the lowest and highest value of a series between two times, as timeseries.csv has it.
	lowHigh := func(source, metric string, from, to float64) string {
		low, high := math.Inf(1), math.Inf(-1)
		for _, row := range rows[1:] {
			at, _ := strconv.ParseFloat(row[0], 64)
			value, _ := strconv.ParseFloat(row[4], 64)
			if at -= float64(t0.Unix()); row[2] == source && row[3] == metric && from <= at && at < to && (source != "replay" || whole(at)) {
				low, high = min(low, value), max(high, value)
			}
		}
		say := func(v float64) string {
			if source == "observer" { // milliseconds, the others count
				return strconv.FormatFloat(v, 'f', 2, 64)
			}
			return run.Thousands(int64(v))
		}
		if math.IsInf(low, 1) {
			return "n/a"
		}
		if low == high {
			return say(low)
		}
		return say(low) + " to " + say(high)
	}
	series := []struct{ source, metric, title, name string }{
		{"replay", "scheduled", "Records per second", "due"}, {"replay", "acked", "Records per second", "acknowledged"},
		{"replay", "send_bytes", "Bytes sent per second", ""},
		{"observer", "e2e_p99_ms", "End-to-end latency, ms", "p99"}, {"observer", "e2e_max_ms", "End-to-end latency, ms", "slowest record"},
		{"group:understudy-r1", "lag_records", "Records the consumer is behind", ""},
	}
	got := numbersOf(root, "over-time")
	if len(got) != len(bands) {
		t.Fatalf("the table has %d rows, want %d", len(got), len(bands))
	}
	for i, b := range bands {
		want := []string{b.name}
		for _, s := range series {
			want = append(want, lowHigh(s.source, s.metric, b.from, b.to))
		}
		if row := slices.Delete(slices.Clone(got[i]), 1, 3); !slices.Equal(row, want) {
			t.Errorf("the table has %q, timeseries.csv %q", row, want)
		}
	}

	for _, section := range []string{"over-time", "broker-loss"} { // numbers stand at the right of their column
		for _, tr := range root.id(section).all("details")[0].all("tr")[1:] {
			for i, td := range tr.all("td") {
				if right := slices.Contains(strings.Fields(td.Attr["class"]), "right"); right != (i > 0) {
					t.Errorf("%s: the cell %q of %q stands at the right: %v", section, td.text(), tr.text(), right)
				}
			}
		}
	}

	// The drawing says the same as a text.
	d := drawnIn(t, r, "over-time")
	label, title := "The run over time.", ""
	for _, s := range series {
		switch {
		case s.title != title && s.name != "":
			label += " " + s.title + ": " + s.name + " "
		case s.title != title:
			label += " " + s.title + ": "
		default:
			label = strings.TrimSuffix(label, ".") + ", " + s.name + " "
		}
		label, title = label+lowHigh(s.source, s.metric, 0, 271)+".", s.title
	}
	if got := d.svg.Attr["aria-label"]; got != label || d.svg.Attr["role"] != "img" {
		t.Errorf("the drawing's label is\n%q, want\n%q", got, label)
	}
	// Due is drawn in every second that is whole: 0 in a pause, twice the rate after it and in a burst.
	_, heights := d.scale()
	due := d.lines("wide")
	if len(due) != 1 || len(d.lines("blue")) != 4 || len(d.lines("gray")) != 1 {
		t.Fatalf("%d wide lines, %d blue and %d gray, want 1, 4 and 1", len(due), len(d.lines("blue")), len(d.lines("gray")))
	}
	_, marks := d.texts("tick")
	first := 0
	for _, piece := range due[0] {
		for _, p := range piece {
			if at := d.seconds(p.T - marks[0].T); at < 27 {
				first++
				if v := 5000 * (heights[0] - p.V) / (heights[0] - heights[1]); v > 20 && v < 700 {
					t.Errorf("1x has a point at %.0f records in second %.1f, at 40%% of its rate or at 60%%: not a whole second", v, at)
				}
			}
		}
	}
	if first != 23 { // 1 to 4, and 6 to 24
		t.Errorf("1x is drawn with %d points, want the 23 whole seconds", first)
	}
	names, _ := d.texts("name")
	if want := []string{"due", "acknowledged", "p99", "slowest record", "p99 limit, 100 ms"}; !slices.Equal(names, want) {
		t.Errorf("the legend is %q, want %q", names, want)
	}

	// From 1,000 on a measured number has no decimals in the table, under it two.
	wide := &chart{From: 0, To: 10, Bands: []band{{Name: "one", To: 10}}, Panels: []panel{{Title: "P",
		Lines: []line{{"under", "blue", []point{{1, 5.25}, {2, 999.5}}}, {"from", "gray", []point{{1, 999.5}, {2, 1000}}},
			{"over", "gray", []point{{1, 1000.25}, {2, 12345.5}}}}}}}
	if got, want := bandTable(wide).Rows[0][3:], []string{"5.25 to 999.50", "999.50 to 1,000", "1,000 to 12,346"}; !slices.Equal(got, want) {
		t.Errorf("the table has %q, want %q", got, want)
	}
}

// Over midnight the numbers behind a chart have dates, and on paper a line may end after a hyphen. So a date
// has a class that the style sheet goes by, and its time is a text of its own, which goes below it there.
func TestDatesInCells(t *testing.T) {
	g := gridOf("x", table{Rows: [][]string{{"2026-11-29 23:58:05", "2026-11-29 21:00:00Z → 21:00:40Z"}, {"21:00:05", "2026-11-29"}}})
	want := [][]cell{{{Text: "2026-11-29", Note: " 23:58:05", Class: "num date right"}, {Text: "2026-11-29 21:00:00Z → 21:00:40Z"}},
		{{Text: "21:00:05", Class: "num right"}, {Text: "2026-11-29", Class: "num"}}}
	if !reflect.DeepEqual(g.Rows, want) {
		t.Errorf("the cells are %+v, want %+v", g.Rows, want)
	}
}
