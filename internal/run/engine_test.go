package run

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// Execute refuses a config this build can't run before it touches any cluster: the
// bootstrap below doesn't exist, so reaching preflight would fail differently.
func TestExecuteRefusesWhatThisBuildCantRun(t *testing.T) {
	body := `version: 1
name: mirror-not-built
source:
  mode: mirror
  topics:
    - name: a
      replayAs: b
  window:
    from: "2026-10-31T21:00:00Z"
    to: "2026-11-01T01:00:00Z"
clusters:
  x:
    bootstrap: 192.0.2.1:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["192.0.2.1:9404"]
target:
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
		!strings.Contains(err.Error(), "source.mode: mirror is not built yet") {
		t.Fatalf("Execute = %v, %v", r, err)
	}
	if out.Len() != 0 {
		t.Errorf("nothing should run before the refusal, got output %q", out.String())
	}
}
