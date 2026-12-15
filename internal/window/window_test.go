package window

import (
	"math"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/hostload"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
)

var t0 = time.Unix(1_795_985_000, 0)

// snap builds a snapshot whose midpoint is t0+at.
func snap(t *testing.T, text string, at time.Duration) *scrape.Snapshot {
	t.Helper()
	s, err := scrape.Parse(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	return scrape.NewSnapshot("u", t0.Add(at), t0.Add(at), s)
}

func fixture(t *testing.T, name string, at time.Duration) *scrape.Snapshot {
	t.Helper()
	b, err := os.ReadFile("../../testdata/scrape/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return snap(t, string(b), at)
}

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

func wantValue(t *testing.T, what string, got Value, want float64) {
	t.Helper()
	if !got.OK || !near(got.V, want) {
		t.Errorf("%s = %+v, want %v", what, got, want)
	}
}

func wantMissing(t *testing.T, what string, got Value, why string) {
	t.Helper()
	if got.OK || !strings.Contains(got.Why, why) {
		t.Errorf("%s = %+v, want missing because %q", what, got, why)
	}
}

// Two real scrapes of the lab broker, placed 10 s apart. Expected values are computed by
// hand from the fixture files (grep of each series):
//
//	BytesIn{topic}     3726502 - 2489570   = 1236932 B   -> 123693.2 B/s
//	MessagesIn{topic}  23498 - 15709       = 7789        -> 778.9 /s
//	Broker RH idle     4.2411678939e10 - 3.243774835e10 = 9.97393059e9 idle-ns / 1e10 ns
//	Produce TotalTimeMs  Mean*Count: 0.01803363967400728*23068 = 416 (sum of whole ms),
//	                     0.022200584225900682*15405 = 342, so (416-342)/(23068-15405) = 74/7663
//	NP idle            mean of the two gauge samples
//
// The fixtures predate the rename from zBencher, so their topic is zbencher.m1.datagen.
func TestBrokerWindowFromRealScrapes(t *testing.T) {
	a := fixture(t, "aio-broker-arm64-a.prom", 0)
	b := fixture(t, "aio-broker-arm64-b.prom", 10*time.Second)
	w := BrokerWindow([]*scrape.Snapshot{a, b}, []string{"zbencher.m1.datagen"})

	if w.ID != "1" {
		t.Errorf("broker id = %q, want 1 (from app-info)", w.ID)
	}
	wantValue(t, "topic bytes in/s", w.Topics["zbencher.m1.datagen"].BytesInPerSec, 123693.2)
	wantValue(t, "topic messages in/s", w.Topics["zbencher.m1.datagen"].MessagesInPerSec, 778.9)
	wantValue(t, "RH idle", w.RequestHandlerIdle, 0.997393059)
	if w.RequestHandlerPool != "BrokerRequestHandlerAvgIdlePercent" {
		t.Errorf("RH pool = %q; in combined mode the broker pool must be used, not the aggregate", w.RequestHandlerPool)
	}
	wantValue(t, "produce TotalTimeMs window mean", w.ProduceTotalTimeMs, 74.0/7663.0)
	wantValue(t, "NP idle", w.NetworkProcessorIdle, (0.9968756086265044+0.998615657113587)/2)
	wantValue(t, "GC s/s (no collections between the scrapes)", w.GCSecondsPerSec, 0)
	wantValue(t, "under-replicated max", w.UnderReplicatedMax, 0)
	if !strings.HasPrefix(w.JVM, "Eclipse Adoptium") {
		t.Errorf("JVM = %q", w.JVM)
	}
}

func TestBrokerWindowNeedsTwoScrapes(t *testing.T) {
	a := fixture(t, "aio-broker-arm64-a.prom", 0)
	w := BrokerWindow([]*scrape.Snapshot{a}, []string{"zbencher.m1.datagen"})
	wantMissing(t, "RH idle", w.RequestHandlerIdle, "fewer than 2 successful scrapes")
	wantMissing(t, "bytes in", w.BytesInPerSec, "fewer than 2 successful scrapes")
}

func TestDeltaAndRate(t *testing.T) {
	a := snap(t, "c 100\nreset 50\n", 0)
	b := snap(t, "c 160\nreset 10\nonly_last 1\n", 4*time.Second)
	p := Pair{a, b}
	wantValue(t, "delta", p.Delta("c"), 60)
	wantValue(t, "rate", p.Rate("c"), 15)
	wantMissing(t, "reset counter", p.Delta("reset"), "counter reset")
	wantMissing(t, "series missing in first", p.Delta("only_last"), "not in the first scrape")
	wantMissing(t, "series missing in both", p.Delta("nowhere"), "not in the first scrape")
	same := Pair{a, a}
	wantMissing(t, "zero-length window", same.Rate("c"), "no duration")
}

func TestPairSpansTheWholeWindow(t *testing.T) {
	// Three scrapes: the window is first to last (30 over 10 s = 3/s), not the last two
	// (20 over 5 s = 4/s).
	snaps := []*scrape.Snapshot{snap(t, "c 0\n", 0), snap(t, "c 10\n", 5*time.Second), snap(t, "c 30\n", 10*time.Second)}
	p, why := pair(snaps)
	if why != "" {
		t.Fatal(why)
	}
	wantValue(t, "rate over three scrapes", p.Rate("c"), 3)
}

func TestHistogramMean(t *testing.T) {
	// 10 requests averaging 2 ms, then 30 more averaging 6 ms: all-time mean becomes
	// (10*2 + 30*6)/40 = 5, and the window mean must be 6, not 5.
	a := snap(t, "lat_mean 2\nlat_count 10\nidle_mean 3\nidle_count 7\n", 0)
	b := snap(t, "lat_mean 5\nlat_count 40\nidle_mean 3\nidle_count 7\n", 10*time.Second)
	p := Pair{a, b}
	wantValue(t, "window mean", p.HistMean("lat_mean", "lat_count"), 6)
	wantMissing(t, "no requests", p.HistMean("idle_mean", "idle_count"), "no requests in the window")
	r := snap(t, "lat_mean 1\nlat_count 3\n", 20*time.Second)
	wantMissing(t, "count went down", Pair{b, r}.HistMean("lat_mean", "lat_count"), "counter reset")
}

func TestRequestHandlerIdleRejectsImpossibleValues(t *testing.T) {
	// 15e9 idle-ns in a 10 s window would be 150% idle: physically impossible.
	a := snap(t, `kafka_server_kafkarequesthandlerpool_count{name="RequestHandlerAvgIdlePercent"} 0`+"\n", 0)
	b := snap(t, `kafka_server_kafkarequesthandlerpool_count{name="RequestHandlerAvgIdlePercent"} 1.5e10`+"\n", 10*time.Second)
	w := BrokerWindow([]*scrape.Snapshot{a, b}, nil)
	wantMissing(t, "RH idle", w.RequestHandlerIdle, "impossible")
	if w.RequestHandlerPool != "RequestHandlerAvgIdlePercent" {
		t.Errorf("without a broker pool series the aggregate must be used, got %q", w.RequestHandlerPool)
	}
}

func TestRequestHandlerIdleBoundScalesWithWindow(t *testing.T) {
	rh := func(count float64, at time.Duration) *scrape.Snapshot {
		return snap(t, `kafka_server_kafkarequesthandlerpool_count{name="RequestHandlerAvgIdlePercent"} `+strconv.FormatFloat(count, 'f', -1, 64)+"\n", at)
	}
	// 10 s window: bound 0.3/10 = 3%, so 103% idle (seen at idle when a 300 ms poll
	// credit lands inside the window) is accepted, with its bound.
	w := BrokerWindow([]*scrape.Snapshot{rh(0, 0), rh(1.03e10, 10*time.Second)}, nil)
	wantValue(t, "short-window RH idle", w.RequestHandlerIdle, 1.03)
	if !near(w.RequestHandlerIdleBound, 0.03) {
		t.Errorf("bound = %v, want 0.03", w.RequestHandlerIdleBound)
	}
	// 300 s window: bound 0.1%, limit 101.1%, so 103% is impossible there.
	w = BrokerWindow([]*scrape.Snapshot{rh(0, 0), rh(1.03*300e9, 300*time.Second)}, nil)
	wantMissing(t, "long-window RH idle", w.RequestHandlerIdle, "impossible")
}

func TestNodeWindow(t *testing.T) {
	// Two CPUs over 10 s: 20 CPU-seconds in total.
	// Deltas: user 6, system 2, idle 9, iowait 1, steal 2 -> busy = (20-9-1)/20 = 0.5,
	// steal = 2/20 = 0.1, iowait = 1/20 = 0.05, busy CPU-seconds = 10.
	text := func(user, system, idle, iowait, steal float64) string {
		var b strings.Builder
		for _, cpu := range []string{"0", "1"} {
			for mode, v := range map[string]float64{"user": user, "system": system, "idle": idle, "iowait": iowait, "steal": steal} {
				b.WriteString(`node_cpu_seconds_total{cpu="` + cpu + `",mode="` + mode + `"} `)
				b.WriteString(strconv.FormatFloat(v, 'f', -1, 64))
				b.WriteString("\n")
			}
		}
		return b.String() + "node_memory_MemTotal_bytes 1024\n" +
			`node_uname_info{machine="s390x",nodename="lpar1",release="6.8",sysname="Linux"} 1` + "\n"
	}
	a := snap(t, text(100, 50, 1000, 10, 5), 0)
	b := snap(t, text(103, 51, 1004.5, 10.5, 6), 10*time.Second)
	w := NodeWindow([]*scrape.Snapshot{a, b})
	wantValue(t, "busy", w.CPUBusy, 0.5)
	wantValue(t, "steal", w.CPUSteal, 0.1)
	wantValue(t, "iowait", w.CPUIOWait, 0.05)
	wantValue(t, "busy CPU-seconds", w.BusyCPUSeconds, 10)
	if w.CPUs != 2 || w.Nodename != "lpar1" || w.Machine != "s390x" {
		t.Errorf("identity = %d CPUs, %q, %q", w.CPUs, w.Nodename, w.Machine)
	}
}

func TestNodeIdentityFromRealScrape(t *testing.T) {
	n := fixture(t, "aio-node-arm64.prom", 0)
	w := NodeWindow([]*scrape.Snapshot{n})
	// From the fixture: 18 CPUs, nodename docker-desktop, aarch64, MemTotal 8317202432.
	if w.CPUs != 18 || w.Nodename != "docker-desktop" || w.Machine != "aarch64" {
		t.Errorf("identity = %d CPUs, %q, %q", w.CPUs, w.Nodename, w.Machine)
	}
	wantValue(t, "MemTotal", w.MemTotalBytes, 8317202432)
	wantMissing(t, "busy with one scrape", w.CPUBusy, "fewer than 2 successful scrapes")
}

func hostSample(at time.Time, cpu time.Duration, load float64, loadErr string) hostload.Sample {
	return hostload.Sample{At: at, CPU: cpu, Load1: load, LoadErr: loadErr}
}

func TestHostWindow(t *testing.T) {
	t0 := time.Unix(1_795_985_000, 0)
	three := []hostload.Sample{
		hostSample(t0, 0, 2, ""),
		hostSample(t0.Add(1*time.Second), 1*time.Second, 4, ""),
		hostSample(t0.Add(2*time.Second), 3*time.Second, 6, ""),
	}
	h := Host(three, 10)
	wantValue(t, "cores", h.Cores, 1.5)
	wantValue(t, "load1", h.Load1, 4)
	if h.CPUs != 10 {
		t.Errorf("CPUs = %d, want 10", h.CPUs)
	}

	one := Host(three[:1], 10)
	wantMissing(t, "cores with one sample", one.Cores, "fewer than two samples in the window")
	wantValue(t, "load1 with one sample", one.Load1, 2)

	// An errored sample is left out of the mean: (2+6)/2, not (2+0+6)/3.
	mixed := Host([]hostload.Sample{
		hostSample(t0, 0, 2, ""),
		hostSample(t0.Add(1*time.Second), 1*time.Second, 0, "no /proc/loadavg"),
		hostSample(t0.Add(2*time.Second), 2*time.Second, 6, ""),
	}, 10)
	wantValue(t, "load1 with an errored sample", mixed.Load1, 4)

	allBad := Host([]hostload.Sample{
		hostSample(t0, 0, 0, "no /proc/loadavg"),
		hostSample(t0.Add(time.Second), time.Second, 0, "no /proc/loadavg"),
	}, 10)
	wantMissing(t, "load1 with every read failed", allBad.Load1, "no /proc/loadavg")
	wantValue(t, "cores still known", allBad.Cores, 1)

	none := Host(nil, 10)
	wantMissing(t, "load1 with no samples", none.Load1, "no samples in the window")
	wantMissing(t, "cores with no samples", none.Cores, "fewer than two samples in the window")
}
