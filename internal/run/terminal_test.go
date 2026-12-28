package run

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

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
		if got := Terminal(f); got != nil {
			t.Errorf("Terminal(%s) = %v, want nil: nobody can answer a prompt there", name, got)
		}
	}
}

// IsTerminal is yes for any terminal: the pseudo-terminal isn't this process's own, so it is never
// in its foreground.
func TestIsTerminal(t *testing.T) {
	tty := ptyTerminal(t)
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
	for _, c := range []struct {
		name string
		f    *os.File
		want bool
	}{{"a terminal", tty, true}, {"a pipe", r, false}, {os.DevNull, null, false}} {
		if got := IsTerminal(c.f); got != c.want {
			t.Errorf("IsTerminal(%s) = %t, want %t", c.name, got, c.want)
		}
	}
}

// Terminal's rule: a prompt asks only on a terminal whose foreground process group is this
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
// TestTerminalOnlyInTheForeground, TestBrokerLossPromptInTheBackground or
// TestProgressLineInTheBackground instead of running the tests (TestMain). promptScenario
// names the job a prompt-child helper is.
const (
	terminalHelper = "UNDERSTUDY_TERMINAL_HELPER"
	promptScenario = "UNDERSTUDY_PROMPT_SCENARIO"
)

func TestMain(m *testing.M) {
	switch os.Getenv(terminalHelper) {
	case "":
		os.Exit(m.Run())
	case "prompt-shell":
		promptShell("before", "during")
	case "progress-shell":
		promptShell("progress")
	case "prompt-child":
		promptChild()
	case "leader":
		// A session leader with the pty as its controlling terminal: its group is the
		// terminal's foreground group.
		fmt.Printf("foreground %v\n", Terminal(os.Stdin) != nil)
		// Its child in a group of its own, as a shell runs `understudy run … &`.
		bg := exec.Command(os.Args[0])
		bg.Env = append(os.Environ(), terminalHelper+"=background")
		bg.Stdin, bg.Stdout, bg.Stderr = os.Stdin, os.Stdout, os.Stderr
		bg.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := bg.Run(); err != nil {
			fmt.Printf("background helper: %v\n", err)
		}
	case "background":
		fmt.Printf("background %v\n", Terminal(os.Stdin) != nil)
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
		t.Errorf("Terminal(%s) from each group: %q; want %q", pty.Name(), got, want)
	}
}

// On a real pseudo-terminal, with the real Terminal: a run moved to the background as Ctrl-Z
// then bg do, before its broker-loss prompt ("before") or while the prompt waits for an answer
// ("during"), isn't stopped by the terminal. The prompt reads the terminal, so a read in the
// background would stop the run (SIGTTIN); broker-loss would then end "not run" hours later.
// Instead the prompt waits out its 2 s in the background, says why it got no answer, and, as
// the terminal has stty tostop set, writes nothing there: each job counts the bytes it wrote in
// the background. Each run is a job of its own group, run by a shell-like session leader
// (promptShell) that says how it ended.
func TestBrokerLossPromptInTheBackground(t *testing.T) {
	got, name := tostopShell(t, "prompt-shell")
	want := ""
	for _, job := range []string{"before", "during"} {
		want += job + `: by "", not run "no answer at the prompt, with the run in the background", err <nil>` + "\n" +
			job + ": 0 bytes written in the background, err <nil>\n" + job + ": exited 0\n"
	}
	if got != want {
		t.Errorf("each job on %s, and how it ended:\n%s\nwant:\n%s", name, got, want)
	}
}

// On a real pseudo-terminal with stty tostop set, with the real Terminal: a run moved to the
// background as Ctrl-Z then bg do keeps writing its progress lines (engine.logf), as keep-up's
// steps and the broker-loss verdict write them, and goes on. With tostop, a background write
// stops the whole run (SIGTTOU) unless the run ignores it; it would then stay stopped until
// someone ran fg, and every test still ahead would end "not run".
func TestProgressLineInTheBackground(t *testing.T) {
	got, name := tostopShell(t, "progress-shell")
	want := fmt.Sprintf("progress: %d bytes written in the background, err <nil>\nprogress: exited 0\n", len(progressLine)+1)
	if got != want {
		t.Errorf("the job on %s, and how it ended:\n%s\nwant:\n%s", name, got, want)
	}
}

// progressLine is the progress line TestProgressLineInTheBackground's run writes.
const progressLine = "broker-loss: waiting up to 5 min for a broker to leave"

// tostopShell sets stty tostop on a real pseudo-terminal, runs the shell helper (promptShell)
// as its session leader, and returns what the shell printed, and the terminal's name.
func tostopShell(t *testing.T, helper string) (string, string) {
	t.Helper()
	pty := ptyTerminal(t)
	fd := int(pty.Fd())
	tio, err := unix.IoctlGetTermios(fd, ioctlReadTermios)
	if err != nil {
		t.Fatalf("tcgetattr %s: %v", pty.Name(), err)
	}
	tio.Lflag |= unix.TOSTOP
	if err := unix.IoctlSetTermios(fd, ioctlWriteTermios, tio); err != nil {
		t.Fatalf("stty tostop on %s: %v", pty.Name(), err)
	}
	var out bytes.Buffer
	shell := exec.Command(os.Args[0])
	shell.Env = append(os.Environ(), terminalHelper+"="+helper)
	shell.Stdin, shell.Stdout, shell.Stderr = pty, &out, &out
	shell.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
	if err := shell.Run(); err != nil {
		t.Fatalf("helper on %s: %v; output %q", pty.Name(), err, out.String())
	}
	return out.String(), pty.Name()
}

// promptShell is the real-pty tests' shell: the session leader of the pty, which runs each job
// in the foreground, moves it to the background as Ctrl-Z then bg do, and says how it ended:
// "exited 0", or the signal that stopped it, which a run must never be.
func promptShell(jobs ...string) {
	// Its jobs start with SIGTTIN and SIGTTOU at their default action, stopping them, as a
	// shell's jobs do whatever this process inherited: exec resets a caught signal to it, but
	// keeps an ignored one ignored.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGTTIN, syscall.SIGTTOU)
	for _, job := range jobs {
		fmt.Printf("%s: %s\n", job, promptJob(job))
	}
}

// promptJob runs one promptChild and returns how it ended.
func promptJob(job string) string {
	ready, readyW, err := os.Pipe()
	if err != nil {
		return err.Error()
	}
	defer ready.Close()
	goOn, goOnW, err := os.Pipe()
	if err != nil {
		return err.Error()
	}
	defer goOnW.Close()
	child := exec.Command(os.Args[0])
	child.Env = append(os.Environ(), terminalHelper+"=prompt-child", promptScenario+"="+job)
	// The prompt writes on the terminal, as a run's progress lines do.
	child.Stdin, child.Stdout, child.Stderr = os.Stdin, os.Stdin, os.Stdout
	child.ExtraFiles = []*os.File{readyW, goOn}
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Foreground: true, Ctty: 0}
	err = child.Start()
	readyW.Close()
	goOn.Close()
	if err != nil {
		return err.Error()
	}
	pid := child.Process.Pid
	if _, err := ready.Read(make([]byte, 1)); err != nil {
		return "no Terminal in the foreground: " + err.Error()
	}
	if job == "during" {
		time.Sleep(300 * time.Millisecond) // its prompt asks, and waits in a read
	}
	// Ctrl-Z: the terminal stops the foreground job.
	if err := syscall.Kill(-pid, syscall.SIGTSTP); err != nil {
		return err.Error()
	}
	if ws, err := waitJob(pid); err != nil || !ws.Stopped() {
		return fmt.Sprintf("not stopped by Ctrl-Z: %v %v", jobEnd(ws), err)
	}
	// bg: the shell takes the terminal back, and the job goes on in the background. The shell
	// is in the background itself until then, so it ignores SIGTTOU for that call, as a shell
	// does, and catches it again after.
	signal.Ignore(syscall.SIGTTOU)
	err = unix.IoctlSetPointerInt(0, unix.TIOCSPGRP, unix.Getpgrp())
	signal.Notify(make(chan os.Signal, 1), syscall.SIGTTOU)
	if err != nil {
		return "tcsetpgrp: " + err.Error()
	}
	if err := syscall.Kill(-pid, syscall.SIGCONT); err != nil {
		return err.Error()
	}
	goOnW.Close() // "before" now reaches its prompt, in the background
	ws, err := waitJob(pid)
	if err != nil || !ws.Exited() {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		_, _ = waitJob(pid)
	}
	if err != nil {
		return err.Error()
	}
	return jobEnd(ws)
}

// waitJob waits for the job's process to stop or end, for 15 s at most.
func waitJob(pid int) (syscall.WaitStatus, error) {
	type end struct {
		ws  syscall.WaitStatus
		err error
	}
	c := make(chan end, 1)
	go func() {
		var ws syscall.WaitStatus
		_, err := syscall.Wait4(pid, &ws, syscall.WUNTRACED, nil)
		c <- end{ws, err}
	}()
	select {
	case e := <-c:
		return e.ws, e.err
	case <-time.After(15 * time.Second):
		return 0, fmt.Errorf("neither stopped nor ended within 15 s")
	}
}

func jobEnd(ws syscall.WaitStatus) string {
	switch {
	case ws.Exited():
		return fmt.Sprintf("exited %d", ws.ExitStatus())
	case ws.Stopped():
		return "stopped by " + unix.SignalName(ws.StopSignal())
	case ws.Signaled():
		return "killed by " + unix.SignalName(ws.Signal())
	}
	return fmt.Sprintf("wait status %#x", uint32(ws))
}

// promptChild is a run at its broker-loss prompt: it takes its Terminal in the foreground, as a
// run does at its start, then asks, with a 2 s wait. "before" asks only once the shell has moved
// it to the background; "during" asks at once, and is moved there while it waits. "progress"
// doesn't ask: once in the background, it writes progressLine on the terminal, as the run's
// progress lines are written. It prints the outcome where the shell's output goes.
func promptChild() {
	job := os.Getenv(promptScenario)
	term := Terminal(os.Stdin)
	if term == nil {
		fmt.Fprintf(os.Stderr, "%s: no terminal at the start\n", job)
		os.Exit(1)
	}
	if _, err := os.NewFile(3, "ready").Write([]byte{1}); err != nil {
		os.Exit(1)
	}
	if job != "during" {
		_, _ = os.NewFile(4, "go on").Read(make([]byte, 1)) // EOF once it is in the background
	}
	w := &backgroundWrites{f: os.Stdout}
	if job == "progress" {
		(&engine{o: Options{Out: w}}).logf("%s", progressLine)
	} else {
		by, notRun, err := confirmBrokerLoss(context.Background(), w, term, "lab", nil, nil, false, 2*time.Second)
		fmt.Fprintf(os.Stderr, "%s: by %q, not run %q, err %v\n", job, by, notRun, err)
	}
	fmt.Fprintf(os.Stderr, "%s: %d bytes written in the background, err %v\n", job, w.n, w.err)
}

// backgroundWrites writes on f, the terminal, and keeps how many bytes it wrote while this
// process was in the background of it, and what its last write returned.
type backgroundWrites struct {
	f   *os.File
	n   int
	err error
}

func (w *backgroundWrites) Write(p []byte) (int, error) {
	n, err := w.f.Write(p)
	if !foreground(int(w.f.Fd())) {
		w.n += n
	}
	w.err = err
	return n, err
}
