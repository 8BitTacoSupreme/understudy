package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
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

// The prompts ask only on a terminal: a file, a pipe or /dev/null on stdin (a script, CI,
// nohup, a systemd unit) gives no prompt, so a production target needs --confirm-target there
// and broker-loss --confirm broker-loss, or preflight refuses the run before anything is sent
// (PF36). /dev/null is a character device, but not a terminal.
func TestTerminalIsNilForFilesAndPipes(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "stdin")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	null, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer null.Close()
	for name, f := range map[string]*os.File{"file": f, "pipe": r, os.DevNull: null} {
		if got := terminal(f); got != nil {
			t.Errorf("terminal(%s) = %v, want nil: nobody can answer a prompt there", name, got)
		}
	}
}

// terminal's rule: a prompt asks only on a terminal whose foreground process group is this
// process's. A run started with `&` (or `nohup … &`, which on macOS leaves the terminal on
// stdin) has the terminal but not the foreground: reading it would stop the whole run with
// SIGTTIN at the broker-loss prompt, so it counts as no terminal. A terminal whose foreground
// group can't be read isn't this process's controlling terminal. This process's group is 42.
func TestInForeground(t *testing.T) {
	for _, c := range []struct {
		name       string
		termiosErr error
		fg         int
		fgErr      error
		want       bool
	}{
		{"a terminal, this process in its foreground", nil, 42, nil, true},
		{"a terminal, this process in the background", nil, 7, nil, false},
		{"a terminal whose foreground group can't be read", nil, 42, syscall.ENOTTY, false},
		{"not a terminal", syscall.ENOTTY, 42, nil, false},
	} {
		if got := inForeground(c.termiosErr, c.fg, c.fgErr, 42); got != c.want {
			t.Errorf("%s: inForeground = %v; want %v", c.name, got, c.want)
		}
	}
}

// terminalHelper, set in the environment, makes the test binary a helper process for
// TestTerminalOnlyInTheForeground instead of running the tests (TestMain).
const terminalHelper = "UNDERSTUDY_TERMINAL_HELPER"

func TestMain(m *testing.M) {
	switch os.Getenv(terminalHelper) {
	case "":
		os.Exit(m.Run())
	case "leader":
		// A session leader with the pty as its controlling terminal: its group is the
		// terminal's foreground group.
		fmt.Printf("foreground %v\n", terminal(os.Stdin) != nil)
		// Its child in a group of its own, as a shell runs `understudy run … &`.
		bg := exec.Command(os.Args[0])
		bg.Env = append(os.Environ(), terminalHelper+"=background")
		bg.Stdin, bg.Stdout, bg.Stderr = os.Stdin, os.Stdout, os.Stderr
		bg.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := bg.Run(); err != nil {
			fmt.Printf("background helper: %v\n", err)
		}
	case "background":
		fmt.Printf("background %v\n", terminal(os.Stdin) != nil)
	}
	os.Exit(0)
}

// On a real pseudo-terminal (ptyTerminal, per OS), with the real termios and tcgetpgrp
// reads: the terminal's foreground group gets the prompt, a background group doesn't. A
// wrong ioctl request would make every real terminal look like none, and no prompt would
// ever ask (PF36); a missing foreground check would let a backgrounded run pass preflight
// and stop at the broker-loss prompt.
func TestTerminalOnlyInTheForeground(t *testing.T) {
	pty := ptyTerminal(t)
	var out bytes.Buffer
	leader := exec.Command(os.Args[0])
	leader.Env = append(os.Environ(), terminalHelper+"=leader")
	leader.Stdin, leader.Stdout, leader.Stderr = pty, &out, &out
	leader.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
	if err := leader.Run(); err != nil {
		t.Fatalf("helper on %s: %v; output %q", pty.Name(), err, out.String())
	}
	if got, want := out.String(), "foreground true\nbackground false\n"; got != want {
		t.Errorf("terminal(%s) from each group: %q; want %q", pty.Name(), got, want)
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
