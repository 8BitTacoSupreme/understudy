package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	zrun "github.com/8BitTacoSupreme/understudy/internal/run"
)

func TestVersionNamesTargetPlatform(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"version"}, &out, &errOut); code != 0 {
		t.Fatalf("version exit = %d, want 0 (stderr %q)", code, errOut.String())
	}
	got := out.String()
	// The report must say which architecture produced it: the whole point of the tool
	// is comparing s390x with x86, so a result without GOARCH is untraceable.
	want := runtime.GOOS + "/" + runtime.GOARCH
	if !strings.Contains(got, want) {
		t.Fatalf("version output %q does not name the platform %q", got, want)
	}
	if !strings.Contains(got, runtime.Version()) {
		t.Fatalf("version output %q does not name the Go version %q", got, runtime.Version())
	}
}

func TestUsageErrors(t *testing.T) {
	for _, args := range [][]string{{"run", "--bogus"}, {"run", "keep-up"}, {"validate", "-c"}, {"preflight", "--test", "x.yaml"},
		// Only run sends load, so only run takes --confirm-target.
		{"run", "--confirm-target"}, {"preflight", "--confirm-target=lab"}, {"validate", "--confirm-target", "lab"}} {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 {
			t.Errorf("run(%q) exit = %d, want 2 (usage); stderr %q", args, code, errOut.String())
		}
	}
}

// Each command reads understudy.yaml from the working directory when -c is left out. A
// missing file is a config error (1), which also shows the command exists: an unknown
// command is a usage error (2).
func TestCommandsDefaultToUnderstudyYAML(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, cmd := range []string{"run", "preflight", "validate"} {
		var out, errOut bytes.Buffer
		if code := run([]string{cmd}, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "open understudy.yaml") {
			t.Errorf("%s without -c: exit %d, stderr %q", cmd, code, errOut.String())
		}
	}
}

// run passes --confirm-target to the engine, which checks it against the target (see
// internal/run TestConfirm).
func TestRunPassesConfirmTarget(t *testing.T) {
	var got zrun.Options
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		got = o
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml", "--confirm-target=laptop-docker"}, &out, &errOut)
	if code != 1 || got.ConfirmTarget != "laptop-docker" || !strings.Contains(errOut.String(), "stopped by the test") {
		t.Errorf("run --confirm-target=laptop-docker: exit %d, Options.ConfirmTarget %q, stderr %q", code, got.ConfirmTarget, errOut.String())
	}
}

func TestRunPassesConfirmBrokerLoss(t *testing.T) {
	var got zrun.Options
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		got = o
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml", "--confirm", "broker-loss"}, &out, &errOut)
	if code != 1 || !got.ConfirmBrokerLoss || !strings.Contains(errOut.String(), "stopped by the test") {
		t.Errorf("run --confirm broker-loss: exit %d, Options.ConfirmBrokerLoss %v, stderr %q", code, got.ConfirmBrokerLoss, errOut.String())
	}
}

func TestRunConfirmTakesOnlyBrokerLoss(t *testing.T) {
	called := false
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		called = true
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml", "--confirm", "keep-up"}, &out, &errOut)
	if code != 2 || called || !strings.Contains(errOut.String(), "understudy run: --confirm takes only broker-loss") {
		t.Errorf("run --confirm keep-up: exit %d, executed %v, stderr %q", code, called, errOut.String())
	}
}

// A run ends with its verdict on the terminal, not only in the results folder.
func TestRunPrintsTheVerdicts(t *testing.T) {
	const verdict = "✅ Sustains at least 5x the recorded window's rate: every step passed. p99 7.1 ms at 5x."
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		o.Config.Output.Dir = t.TempDir()
		return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config, KeepUp: &zrun.KeepUp{Verdict: verdict}}, nil
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut)
	if code != 0 || !strings.Contains(out.String(), "\n"+verdict+"\n") {
		t.Errorf("run: exit %d, stdout %q, stderr %q; want the verdict on a line of its own", code, out.String(), errOut.String())
	}
}

// A no-loss failure exits 1, so a script can't miss lost records; the run itself still
// completed, and a keep-up failure alone exits 0.
func TestRunExitsOneWhenNoLossFails(t *testing.T) {
	for _, c := range []struct {
		status string
		code   int
	}{{"fail", 1}, {"pass", 0}, {"inconclusive", 0}} {
		execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
			o.Config.Output.Dir = t.TempDir()
			return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config, NoLoss: &zrun.NoLoss{Status: c.status, Verdict: "v"}}, nil
		}
		t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
		t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
		var out, errOut bytes.Buffer
		if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != c.code {
			t.Errorf("no-loss %s: exit %d, want %d (stderr %q)", c.status, code, c.code, errOut.String())
		}
	}
	t.Cleanup(func() { execute = zrun.Execute })
}

// A catch-up failure is a capacity verdict, as a keep-up failure is: it exits 0. Only
// no-loss exits 1.
func TestRunExitsZeroWhenCatchUpFails(t *testing.T) {
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		o.Config.Output.Dir = t.TempDir()
		return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config,
			CatchUp: &zrun.CatchUp{Status: "fail", Verdict: "❌ Catch-up: 1,000 records still behind after 3 min; lag had stopped falling."},
			NoLoss:  &zrun.NoLoss{Status: "pass", Verdict: "v"}}, nil
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != 0 {
		t.Errorf("catch-up fail, no-loss pass: exit %d, want 0 (stderr %q)", code, errOut.String())
	}
}

// A broker-loss failure is a recovery verdict, as catch-up's is: it exits 0. Only no-loss
// exits 1. A pin: this already holds, so its proof is the mutation row that makes exit 1
// depend on broker-loss (cli.tsv).
func TestRunExitsZeroWhenBrokerLossFails(t *testing.T) {
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		o.Config.Output.Dir = t.TempDir()
		return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config,
			BrokerLoss: &zrun.BrokerLoss{Status: "fail", Verdict: "❌ Broker loss: broker 12 never returned within 240 s."},
			NoLoss:     &zrun.NoLoss{Status: "pass", Verdict: "v"}}, nil
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != 0 {
		t.Errorf("broker-loss fail, no-loss pass: exit %d, want 0 (stderr %q)", code, errOut.String())
	}
}

// validate prints one line for the test and one for the cluster, each with its hash.
func validateLines(t *testing.T, args ...string) (test, cluster string) {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := run(append([]string{"validate"}, args...), &out, &errOut); code != 0 {
		t.Fatalf("validate %q: exit %d, stderr %q", args, code, errOut.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "test     ") || !strings.HasPrefix(lines[1], "cluster  ") {
		t.Fatalf("validate output = %q", out.String())
	}
	return strings.Fields(lines[0])[1], strings.Fields(lines[1])[1]
}

// The lab file runs on the laptop or the Linode with the same test hash: that is how
// "same test, different platform" is proven. Only the cluster hash differs.
func TestSameTestOnBothLabClusters(t *testing.T) {
	t.Setenv("UNDERSTUDY_LINODE_HOST", "203.0.113.7")
	laptopTest, laptopCluster := validateLines(t, "-c", "../../lab/m1-datagen.yaml")
	linodeTest, linodeCluster := validateLines(t, "-c", "../../lab/m1-datagen.yaml", "--cluster", "linode")
	if len(laptopTest) != 64 || laptopTest != linodeTest {
		t.Errorf("test hash laptop %q, linode %q: must be equal", laptopTest, linodeTest)
	}
	if laptopCluster == linodeCluster {
		t.Errorf("both clusters hash to %q", laptopCluster)
	}
	if fiveX, _ := validateLines(t, "-c", "../../lab/m1-datagen-5x.yaml"); fiveX == laptopTest {
		t.Error("the 5x test has the same hash as the 1x test")
	}
}

// validate prints each event's reading (S8), so that `at` and the event's length being step
// time, after the multiple, shows before a run. validate reads no records, so the reading is
// in recorded time. The exit code isn't asserted: it follows what Unsupported lists.
func TestValidatePrintsEachEventInStepTime(t *testing.T) {
	b, err := os.ReadFile("../../lab/m2-keepup.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const loop = "    loop: true\n"
	if n := strings.Count(string(b), loop); n != 1 {
		t.Fatalf("fixture edit: %q occurs %d times in lab/m2-keepup.yaml, need exactly 1", loop, n)
	}
	body := strings.Replace(string(b), loop, loop+"    events:\n      - at: 30s\n        pause: 10s\n", 1)
	path := filepath.Join(t.TempDir(), "m2-keepup-pause.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"validate", "-c", path}, &out, &errOut)
	const want = "event    events[0]: pause at 30s for 10s of step time: holds 10s of the recorded window at 1x, 20s at 2x, 30s at 3x, 50s at 5x"
	if !strings.Contains(out.String(), "\n"+want+"\n") {
		t.Errorf("validate (exit %d): stdout\n%s\nwant the line\n%s\nstderr %q", code, out.String(), want, errOut.String())
	}
}

// validate reads no records, and shadow's events hold what arrives live, so a reading in
// recorded time would be wrong: validate prints none, and preflight prints them in records.
func TestValidateShadowPrintsNoRecordedTimeReading(t *testing.T) {
	const body = `version: 1
name: shadow-validate
source:
  mode: shadow
  cluster: lab
  topics:
    - name: payments
      replayAs: bench.payments
  conditions:
    events:
      - at: 30s
        pause: 10s
clusters:
  lab:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
target:
  cluster: lab
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
`
	path := filepath.Join(t.TempDir(), "shadow.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run([]string{"validate", "-c", path}, &out, &errOut); code != 0 {
		t.Fatalf("validate: exit %d, stderr %q", code, errOut.String())
	}
	if !strings.HasPrefix(out.String(), "test     ") {
		t.Fatalf("validate printed no hashes: %q", out.String())
	}
	for _, s := range []string{"event ", "recorded window"} {
		if strings.Contains(out.String(), s) {
			t.Errorf("validate of a shadow config says %q:\n%s", s, out.String())
		}
	}
}

func TestValidateRefusesWhatThisBuildCantRun(t *testing.T) {
	// The Linode cluster without its host variable is a config error, not a crash.
	t.Setenv("UNDERSTUDY_LINODE_HOST", "")
	var out, errOut bytes.Buffer
	code := run([]string{"validate", "-c", "../../lab/m1-datagen.yaml", "--cluster", "linode"}, &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "${UNDERSTUDY_LINODE_HOST} is not set") {
		t.Errorf("validate linode without host: exit %d, stderr %q", code, errOut.String())
	}
	// The schema's example is valid, but asks for things not built yet.
	out.Reset()
	errOut.Reset()
	code = run([]string{"validate", "-c", "../../examples/understudy.yaml"}, &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "is valid, but this build can't run it") || !strings.Contains(errOut.String(), "flink: not built yet") {
		t.Errorf("validate example: exit %d, stderr %q", code, errOut.String())
	}
	if !strings.HasPrefix(out.String(), "test     ") {
		t.Errorf("validate still prints the hashes of a valid file: %q", out.String())
	}
}

func TestUnknownCommandIsUsageError(t *testing.T) {
	cases := [][]string{nil, {"bogus"}, {"run-everything"}}
	for _, args := range cases {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 {
			t.Errorf("run(%q) exit = %d, want 2", args, code)
		}
		if out.Len() != 0 {
			t.Errorf("run(%q) wrote %q to stdout; usage errors belong on stderr", args, out.String())
		}
	}
}
