package run

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
)

// run.json's observer settings and generator file are set before preflight, so a run that
// stops there has them too. The config names a password variable that is empty, so preflight
// fails at kconn.Opts, before any network.
func TestExecuteRecordsWhatTheOutputsState(t *testing.T) {
	body := `version: 1
name: m1-datagen-observe
source:
  mode: observe
  topics:
    - name: understudy.m1.datagen
  generator:
    kind: datagen
    config: gens/peak.json
clusters:
  laptop-docker:
    bootstrap: broker:29092
    security:
      protocol: SASL_PLAINTEXT
      sasl: {mechanism: PLAIN, username: u, passwordEnv: UNDERSTUDY_TEST_UNSET_7}
    metrics:
      prometheus: ["broker:9404"]
      node: ["node-exporter:9100"]
    placement:
      observer: same-host
      generator: observer-host
target:
  cluster: laptop-docker
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
tests:
  keepUp:
    stepMinutes: 5
    warmupMinutes: 1
  catchUp:
    enabled: false
  noLoss:
    enabled: false
thresholds:
  p99Ms: 500
`
	t.Setenv("UNDERSTUDY_TEST_UNSET_7", "")
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "gens"), 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "understudy.yaml")
	for path, content := range map[string]string{filepath.Join(dir, "gens", "peak.json"): `{"max.interval": 10}`, p: body} {
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := Execute(context.Background(), Options{Config: cfg, ConfigPath: p})
	if !errors.Is(err, ErrPreflight) || r == nil {
		t.Fatalf("Execute = %v, %v; want a result and ErrPreflight", r, err)
	}
	if r.Status != "failed" || !strings.Contains(r.Reason, "UNDERSTUDY_TEST_UNSET_7 is not set") {
		t.Errorf("status %q, reason %q; want failed on the unset password variable", r.Status, r.Reason)
	}
	if r.GeneratorFile != "gens/peak.json" {
		t.Errorf("GeneratorFile = %q, want gens/peak.json, as the config file wrote it", r.GeneratorFile)
	}
	if !maps.Equal(r.Observer, consume.Settings) || r.Observer["client.id"] != "understudy-observer" {
		t.Errorf("Observer = %v, want consume.Settings (%v)", r.Observer, consume.Settings)
	}
}

// Execute refuses a config this build can't run before it touches any cluster: the
// bootstrap below doesn't exist, so reaching preflight would fail differently.
func TestExecuteRefusesWhatThisBuildCantRun(t *testing.T) {
	body := `version: 1
name: timestamps-not-built
source:
  mode: shadow
  cluster: x
  topics:
    - name: a
      replayAs: b
clusters:
  x:
    bootstrap: 192.0.2.1:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["192.0.2.1:9404"]
target:
  timestamps: source
  cluster: x
  allowClusterIds: [id]
tests:
  catchUp:
    enabled: false
  noLoss:
    enabled: false
`
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	r, err := Execute(context.Background(), Options{Config: cfg, ConfigPath: p, Out: &out})
	if r != nil || err == nil || !strings.Contains(err.Error(), "this build can't run it") ||
		!strings.Contains(err.Error(), "target.timestamps: source is not built yet") {
		t.Fatalf("Execute = %v, %v", r, err)
	}
	// Shadow is built: the refusal names only what isn't.
	if strings.Contains(err.Error(), "source.mode") {
		t.Errorf("shadow is built, but the refusal names it: %v", err)
	}
	if out.Len() != 0 {
		t.Errorf("nothing should run before the refusal, got output %q", out.String())
	}
}
