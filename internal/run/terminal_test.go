package run

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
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
// TestTerminalOnlyInTheForeground instead of running the tests (TestMain).
const terminalHelper = "UNDERSTUDY_TERMINAL_HELPER"

func TestMain(m *testing.M) {
	switch os.Getenv(terminalHelper) {
	case "":
		os.Exit(m.Run())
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
