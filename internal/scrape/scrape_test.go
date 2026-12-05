package scrape

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func load(t *testing.T, name string) []Sample {
	t.Helper()
	f, err := os.Open("../../testdata/scrape/" + name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s, err := Parse(f)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The fixtures are real scrapes of the M1 lab (cp-server 8.4.1 + jmx_exporter 1.7.0, and
// node_exporter 1.13.1) taken 2026-11-29. Expected values were read off the files by grep.
// They were captured before the project was renamed from zBencher, so the topic in them
// is zbencher.m1.datagen. They are kept verbatim as evidence.
func TestParseRealBrokerScrape(t *testing.T) {
	samples := load(t, "aio-broker-arm64-b.prom")
	// `grep -vE '^#|^$' aio-broker-arm64-a.prom | wc -l` = 702; b has the same shape.
	if len(samples) != 702 {
		t.Fatalf("parsed %d samples, want 702", len(samples))
	}
	snap := NewSnapshot("u", time.Time{}, time.Time{}, samples)
	checks := []struct {
		name   string
		labels []string
		want   float64
	}{
		{"kafka_server_brokertopicmetrics_count", []string{"name", "BytesInPerSec", "topic", "zbencher.m1.datagen"}, 3726502},
		{"kafka_server_brokertopicmetrics_count", []string{"name", "BytesInPerSec"}, 3736101}, // aggregate: no topic label
		{"kafka_server_kafkarequesthandlerpool_count", []string{"name", "BrokerRequestHandlerAvgIdlePercent"}, 4.2411678939e10},
		{"kafka_network_requestmetrics_mean", []string{"request", "Produce", "name", "TotalTimeMs"}, 0.01803363967400728}, // label order doesn't matter
		{"kafka_server_app_info_starttimems", []string{"id", "1"}, 1.795985524471e12},
		{"java_lang_compilation_totalcompilationtime", nil, 9512},
	}
	for _, c := range checks {
		got, ok := snap.Get(c.name, c.labels...)
		if !ok || got != c.want {
			t.Errorf("Get(%s %v) = %v, %v; want %v", c.name, c.labels, got, ok, c.want)
		}
	}
	if _, ok := snap.Get("kafka_server_brokertopicmetrics_count", "name", "NoSuchMetric"); ok {
		t.Error("Get found a series that isn't in the scrape")
	}
}

func TestParseRealNodeScrapeAndSumWhere(t *testing.T) {
	snap := NewSnapshot("u", time.Time{}, time.Time{}, load(t, "aio-node-arm64.prom"))
	// 18 CPUs in the Docker VM: `grep -c '^node_cpu_seconds_total{.*mode="idle"'` = 18.
	n := 0
	snap.Each("node_cpu_seconds_total", func(s Sample) {
		if s.Label("mode") == "idle" {
			n++
		}
	})
	if n != 18 {
		t.Errorf("idle series = %d, want 18", n)
	}
	if v, ok := snap.SumWhere("node_cpu_seconds_total", "mode", "idle"); !ok || v <= 0 {
		t.Errorf("SumWhere idle = %v, %v", v, ok)
	}
	if _, ok := snap.SumWhere("node_cpu_seconds_total", "mode", "no-such-mode"); ok {
		t.Error("SumWhere over zero series must not report a value")
	}
}

func TestParseSyntax(t *testing.T) {
	in := strings.Join([]string{
		`# HELP m help text`,
		`# TYPE m untyped`,
		``,
		`plain 1`,
		`esc{a="x\"y\\z\n",b="2",} 2.5`, // escapes and a trailing comma
		`nan_v NaN`,
		`inf_v +Inf`,
		`ninf_v -Inf`,
		`with_ts{a="1"} 3 1795985524471`,
		`sci 1.795985524471E12`,
		"crlf 4\r",
	}, "\n")
	s, err := Parse(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	snap := NewSnapshot("u", time.Time{}, time.Time{}, s)
	if v, _ := snap.Get("esc", "a", "x\"y\\z\n", "b", "2"); v != 2.5 {
		t.Errorf("escaped labels: got %v", v)
	}
	if v, _ := snap.Get("nan_v"); !math.IsNaN(v) {
		t.Errorf("NaN: got %v", v)
	}
	if v, _ := snap.Get("inf_v"); !math.IsInf(v, 1) {
		t.Errorf("+Inf: got %v", v)
	}
	if v, _ := snap.Get("ninf_v"); !math.IsInf(v, -1) {
		t.Errorf("-Inf: got %v", v)
	}
	if v, _ := snap.Get("with_ts", "a", "1"); v != 3 {
		t.Errorf("timestamped sample: got %v", v)
	}
	if v, _ := snap.Get("sci"); v != 1.795985524471e12 {
		t.Errorf("scientific notation: got %v", v)
	}
	if v, _ := snap.Get("crlf"); v != 4 {
		t.Errorf("CRLF line: got %v", v)
	}
}

func TestParseRejectsMalformed(t *testing.T) {
	// Line 1 of every input is a valid sample, so the error must name the bad line.
	cases := map[string]struct{ in, line string }{
		"missing value":       {"m{a=\"1\"}\n", "line 2"},
		"bad value":           {"m 1.2.3\n", "line 2"},
		"unterminated label":  {"m{a=\"1} 2\n", "line 2: label a: unterminated value"},
		"bad name":            {"9m 1\n", "line 2"},
		"label without quote": {"m{a=1} 2\n", "line 2"},
		"duplicate series":    {"m{a=\"1\"} 1\nm{a=\"1\"} 2\n", "line 3: duplicate series"},
		"trailing garbage":    {"m 1 2 3\n", "line 2"},
		"bad timestamp":       {"m 1 soon\n", "line 2: bad timestamp"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(strings.NewReader("ok 1\n" + c.in))
			if err == nil {
				t.Fatal("parsed without error")
			}
			if !strings.Contains(err.Error(), c.line) {
				t.Errorf("error %q does not contain %q", err, c.line)
			}
		})
	}
}

func TestKeepStoresOnlyAcceptedSamples(t *testing.T) {
	all := load(t, "aio-broker-arm64-a.prom")
	s := NewSnapshot("u", time.Unix(1, 0), time.Unix(2, 0), all)
	const gauge = "kafka_server_replicamanager_value"
	k := s.Keep(func(smp Sample) bool { return smp.Name == gauge })
	if len(k.Samples) == 0 || len(k.Samples) >= len(all) {
		t.Fatalf("kept %d of %d samples, want only the %s series", len(k.Samples), len(all), gauge)
	}
	for _, smp := range k.Samples {
		if smp.Name != gauge {
			t.Errorf("kept %s", Key(smp.Name, smp.Labels))
		}
	}
	// The index is rebuilt: a kept series is found, a dropped one (present before) isn't.
	if v, ok := k.Get(gauge, "name", "AtMinIsrPartitionCount"); !ok || v != 90 {
		t.Errorf("kept AtMinIsrPartitionCount = %v, %v; want 90 (from the fixture)", v, ok)
	}
	bytesIn := []string{"name", "BytesInPerSec", "topic", "_schemas"}
	if _, ok := s.Get("kafka_server_brokertopicmetrics_count", bytesIn...); !ok {
		t.Fatal("fixture lacks the series this test drops")
	}
	if _, ok := k.Get("kafka_server_brokertopicmetrics_count", bytesIn...); ok {
		t.Error("a dropped series is still found")
	}
	if k.URL != s.URL || !k.Start.Equal(s.Start) || !k.End.Equal(s.End) {
		t.Errorf("Keep changed the scrape's URL or times: %q %v %v", k.URL, k.Start, k.End)
	}
	if len(s.Samples) != len(all) {
		t.Errorf("Keep changed the original: %d samples, want %d", len(s.Samples), len(all))
	}
	failed := &Snapshot{URL: "u", Err: "HTTP 500"}
	if got := failed.Keep(func(Sample) bool { return true }); got.Err != "HTTP 500" {
		t.Errorf("a failed scrape became %+v", got)
	}
}

func TestMidIsHalfwayThroughTheScrape(t *testing.T) {
	start := time.Unix(1000, 0)
	s := NewSnapshot("u", start, start.Add(300*time.Millisecond), nil)
	if got := s.Mid(); !got.Equal(start.Add(150 * time.Millisecond)) {
		t.Errorf("Mid = %v, want start+150ms", got.Sub(start))
	}
}

func TestFetch(t *testing.T) {
	body := "m 1\n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			if !strings.HasPrefix(r.Header.Get("Accept"), "text/plain") {
				http.Error(w, "want text", 406)
				return
			}
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			w.Write([]byte(body))
		case "/openmetrics":
			w.Header().Set("Content-Type", "application/openmetrics-text; version=1.0.0")
			w.Write([]byte(body))
		case "/500":
			http.Error(w, "boom", 500)
		case "/slow":
			time.Sleep(300 * time.Millisecond)
			w.Header().Set("Content-Type", "text/plain")
			w.Write([]byte(body))
		case "/huge":
			w.Header().Set("Content-Type", "text/plain")
			w.Write([]byte(strings.Repeat("m 1\n", 1000)))
		}
	}))
	defer srv.Close()
	c := srv.Client()

	ok := Fetch(context.Background(), c, srv.URL+"/ok", time.Second, 1<<20)
	if ok.Err != "" {
		t.Fatalf("ok fetch failed: %s", ok.Err)
	}
	if v, found := ok.Get("m"); !found || v != 1 {
		t.Errorf("ok fetch value = %v, %v", v, found)
	}
	if !ok.End.After(ok.Start) && !ok.End.Equal(ok.Start) {
		t.Errorf("End %v before Start %v", ok.End, ok.Start)
	}

	for path, want := range map[string]string{
		"/openmetrics": "content type",
		"/500":         "HTTP 500",
		"/slow":        "deadline",
		"/huge":        "larger than",
	} {
		s := Fetch(context.Background(), c, srv.URL+path, 100*time.Millisecond, 100)
		if s.Err == "" || !strings.Contains(s.Err, want) {
			t.Errorf("%s: Err = %q, want it to contain %q", path, s.Err, want)
		}
		if len(s.Samples) != 0 {
			t.Errorf("%s: a failed scrape kept %d samples; a gap must have none", path, len(s.Samples))
		}
	}
}
