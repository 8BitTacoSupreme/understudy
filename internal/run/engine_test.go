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
