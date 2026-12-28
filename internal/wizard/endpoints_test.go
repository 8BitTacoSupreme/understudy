package wizard

import (
	"context"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

func TestEndpoints(t *testing.T) {
	brokers := []kadmin.Broker{{ID: 1, Host: "b1"}, {ID: 2, Host: "b2"}, {ID: 3, Host: "b1"}, {ID: 4, Host: "::1"}}
	all := []string{"b1:9404", "b2:9404", "[::1]:9404"}
	for answer, want := range map[string][]string{
		":9404":          all,
		"b1:9404, :9404": all,
		// One endpoint typed two ways stays as it was typed first.
		"http://b1:9404/metrics, :9404": {"http://b1:9404/metrics", "b2:9404", "[::1]:9404"},
		"https://m.example.net/kafka":   {"https://m.example.net/kafka"},
		"[::1]:9404":                    {"[::1]:9404"},
		"http://b1/m?job=kafka":         {"http://b1/m?job=kafka"},
		" :1 ,\tm:2 ":                   {"b1:1", "b2:1", "[::1]:1", "m:2"},
		":65535":                        {"b1:65535", "b2:65535", "[::1]:65535"},
	} {
		got, err := endpoints(answer, brokers)
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("endpoints(%q) = %q, %v, want %q", answer, got, err, want)
		}
	}
}

func TestEndpointsRefuse(t *testing.T) {
	const (
		user = "a URL with a user or password in it isn't allowed"
		form = "must be host:port, an http(s) URL or :PORT, comma-separated"
	)
	for answer, want := range map[string]string{
		"user:pw-9f@b1:9404":        user,
		"user:pw-9f":                form, // no port: Load would take it, and no scrape could
		"http://u:pw-9f@b1/metrics": user,
		"b1":                        form,
		"ftp://b1/m":                form,
		":0":                        form,
		":x":                        form,
		":70000":                    form,
		"b1:9404,,b2:9404":          form,
		// url.Parse cuts at # and ? before it looks at the port.
		"svc:#pw-9f":     form,
		"svc:?pw-9f":     form,
		"svc:9404#pw-9f": form,
		"b1:":            form, // it would be scraped on port 80
		"svc:99999":      form,
		// Hosts that no URL can hold, and hosts that url.Parse cuts short.
		"[svc:pw-9f]:9404": form,
		"svc^pw-9f:9404":   form,
		"svc|pw-9f:9404":   form,
		"{b1}:9404":        form,
		"b1%:9404":         form,
		"svc#pw-9f:9404":   form,
		"svc?pw-9f:9404":   form,
		"#pw-9f:9404":      form,
		// The same with a scheme: no port after the colon, a fragment, or a query without a path.
		"http://svc:#pw-9f":      form,
		"http://svc:?pw-9f":      form,
		"http://svc:/pw-9f":      form,
		"http://svc:9404#pw-9f":  form,
		"http://svc:9404?pw-9f":  form,
		"https://svc#pw-9f":      form,
		"https://[::1]:/metrics": form,
	} {
		got, err := endpoints(answer, []kadmin.Broker{{ID: 1, Host: "b1"}})
		if got != nil || err == nil || err.Error() != want {
			t.Errorf("endpoints(%q) = %q, %v, want %q", answer, got, err, want)
		}
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestProbeGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		silent := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		})}
		began := time.Now()
		ps := probe(context.Background(), silent, []string{"b1:9404", "b2:9404", "b3:9404"})
		// Each gets 4 s, and all are fetched at once.
		if got := time.Since(began); got != 4*time.Second {
			t.Errorf("gave up after %s, want 4s", got)
		}
		for i, p := range ps {
			if p.err == "" {
				t.Errorf("endpoint %d: no error from one that never answers", i)
			}
		}
		if len(ps) != 3 {
			t.Errorf("%d answers for 3 endpoints", len(ps))
		}
	})
}

// brokerMetrics is what a lab broker's exporter answers, broker 1's, less the lines that hold one of
// without.
func brokerMetrics(t *testing.T, without ...string) string {
	t.Helper()
	fixture, err := os.ReadFile("../../testdata/scrape/aio-broker-arm64-a.prom")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(fixture), "\n") {
		if !slices.ContainsFunc(without, func(s string) bool { return strings.Contains(line, s) }) {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

// exporter serves body at /metrics. It is its host:port, as init's file can have it.
func exporter(t *testing.T, body string) string {
	return strings.TrimPrefix(serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		io.WriteString(w, body)
	})).URL, "http://")
}

func TestProbe(t *testing.T) {
	closed := serve(t, answer(""))
	closed.Close()
	eps := []string{
		exporter(t, brokerMetrics(t)),
		"http://" + exporter(t, brokerMetrics(t, "IsrShrinksPerSec")) + "/metrics",
		closed.URL,
		"http://" + exporter(t, brokerMetrics(t, `name="LeaderCount"`)) + "/metrics",
	}
	ps := probe(context.Background(), &http.Client{}, eps)
	if len(ps) != len(eps) {
		t.Fatalf("%d answers for %d endpoints", len(ps), len(eps))
	}
	for i, want := range []struct {
		broker string
		fails  bool
		judged []string
		other  int
	}{
		{broker: "1"},
		{broker: "1", judged: []string{"ISR shrinks (IsrShrinksPerSec)"}},
		{fails: true},
		{broker: "1", other: 1},
	} {
		p := ps[i]
		if p.url != eps[i] || p.broker != want.broker || (p.err != "") != want.fails ||
			!slices.Equal(p.judged, want.judged) || p.other != want.other {
			t.Errorf("endpoint %d: %+v, want url %q and %+v", i, p, eps[i], want)
		}
	}
	brokers := []kadmin.Broker{{ID: 1, Host: "b1"}, {ID: 2, Host: "b2"}}
	if got := unreported(ps, brokers); !slices.Equal(got, brokers[1:]) {
		t.Errorf("unreported = %v, want broker 2", got)
	}
	if brokers[0].ID != 1 || brokers[1].ID != 2 {
		t.Errorf("unreported changed its caller's brokers: %v", brokers)
	}
}
