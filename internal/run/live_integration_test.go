//go:build integration

package run

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// Preflight against the real lab: every broker metric found; an exporter with other
// metric names (simulated by pointing the jmx endpoint at node_exporter) only warns; an
// endpoint that doesn't answer fails.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/beevik/ntp"
)

func liveTarget(t *testing.T, jmx string) string {
	t.Helper()
	if os.Getenv("UNDERSTUDY_IT_BOOTSTRAP") == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	body := `schema_version: 1
name: it-local
cluster_endpoints:
  bootstrap_servers: ["` + os.Getenv("UNDERSTUDY_IT_BOOTSTRAP") + `"]
  jmx_endpoints: ["` + jmx + `"]
  node_exporter_endpoints: ["localhost:9100"]
placement:
  observer: same-host
  generator: observer-host
`
	p := filepath.Join(t.TempDir(), "target.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// noNTP keeps the test off the network; NTP failure is only a warning.
func noNTP(string) (*ntp.Response, error) { return nil, errors.New("ntp disabled in test") }

func preflight(t *testing.T, jmx string) (*Result, error, string) {
	t.Helper()
	var out strings.Builder
	r, err := Execute(context.Background(), Options{
		TestPath: "../../tests/m1-smoke.yaml", TargetPath: liveTarget(t, jmx),
		Version: "test", Out: &out, NTPQuery: noNTP, PreflightOnly: true,
	})
	return r, err, out.String()
}

func TestLivePreflightListsBrokerMetrics(t *testing.T) {
	r, err, out := preflight(t, "localhost:9404")
	if err != nil {
		t.Fatalf("preflight failed: %v\n%s", err, out)
	}
	if r.Status != "preflight-passed" || len(r.Series) != 0 || r.E2E.Window.Records != 0 {
		t.Errorf("preflight-only must not measure: status %q, %d points, %d records", r.Status, len(r.Series), r.E2E.Window.Records)
	}
	c := r.Preflight.BrokerMetrics
	// The lab exports with telemetry/kafka-broker-rules.yaml and datagen is writing to
	// understudy.m1.datagen, so every series, including that topic's bytes in, is there.
	if len(c) != 1 || len(c[0].Missing) != 0 || len(c[0].Found) != 17 {
		t.Fatalf("coverage = %+v", c)
	}
}

func TestLivePreflightWarnsOnForeignMetricNames(t *testing.T) {
	// node_exporter answers on /metrics but has none of the broker series: the same
	// situation as a broker exported with another rules file.
	r, err, out := preflight(t, "localhost:9100")
	if err != nil {
		t.Fatalf("missing metrics must never fail preflight: %v\n%s", err, out)
	}
	c := r.Preflight.BrokerMetrics
	if len(c) != 1 || len(c[0].Found) != 0 || len(c[0].Missing) != 17 {
		t.Fatalf("coverage = %+v", c)
	}
	warned := false
	for _, ch := range r.Preflight.Checks {
		if ch.Name == "jmx http://localhost:9100/metrics" && ch.Status == "warn" && strings.Contains(ch.Detail, "none of the 17") {
			warned = true
		}
	}
	if !warned {
		t.Errorf("no warning naming the missing metrics:\n%s", out)
	}
}

func TestLivePreflightFailsWhenAnEndpointDoesNotAnswer(t *testing.T) {
	r, err, _ := preflight(t, "localhost:1")
	if !errors.Is(err, ErrPreflight) || r == nil || r.Status != "failed" {
		t.Errorf("unreachable endpoint: err %v, result %+v", err, r)
	}
}
