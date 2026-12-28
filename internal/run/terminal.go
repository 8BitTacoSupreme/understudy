package run

import (
	"errors"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// foregroundPoll is how often a prompt checks whether the run is in its terminal's foreground.
const foregroundPoll = time.Second

// Terminal is f when the prompts can ask on it: it is a terminal (it answers a termios read,
// as isatty asks) and this process is in its foreground process group (tcgetpgrp == getpgrp).
// Anything else is nil: a file, a pipe or /dev/null (a script, CI, a systemd unit), and a
// terminal this process runs in the background of (`understudy run … &`, or `nohup … &`, which
// on macOS leaves the terminal on stdin), where reading it would stop the whole run with
// SIGTTIN at the broker-loss prompt. Without a terminal a production target needs
// --confirm-target and broker-loss --confirm broker-loss, or preflight refuses the run before
// anything is sent (PF36).
//
// A run that starts in the foreground can still be moved to the background later (Ctrl-Z,
// then bg). So with a terminal the process ignores SIGTTIN from then on: a read in the
// background, including one already waiting when the run was moved there, then fails with EIO
// instead of stopping the whole run, and the terminal's Read waits that out (tty.Read). It
// ignores SIGTTOU too: with stty tostop set, a write in the background (the run's progress
// lines, its verdicts) would otherwise stop the whole run; ignored, the write goes through.
// The broker-loss prompt also asks only in the foreground (confirmBrokerLoss).
func Terminal(f *os.File) io.Reader {
	fd := int(f.Fd())
	if !foreground(fd) {
		return nil
	}
	signal.Ignore(syscall.SIGTTIN)
	signal.Ignore(syscall.SIGTTOU)
	return &tty{in: f, foreground: func() bool { return foreground(fd) }, tostop: func() bool { return tostop(fd) }}
}

// IsTerminal reports whether f is a terminal, in the foreground or not.
func IsTerminal(f *os.File) bool {
	_, err := unix.IoctlGetTermios(int(f.Fd()), ioctlReadTermios)
	return err == nil
}

// foreground is Terminal's rule, read now for fd.
func foreground(fd int) bool {
	_, termiosErr := unix.IoctlGetTermios(fd, ioctlReadTermios)
	fg, fgErr := foregroundGroup(fd)
	return inForeground(termiosErr, fg, fgErr, unix.Getpgrp())
}

// inForeground is Terminal's rule: the termios read succeeded, and the terminal's foreground
// group fg was read (it fails on a terminal that isn't this process's controlling terminal)
// and is this process's group, pgrp.
func inForeground(termiosErr error, fg int, fgErr error, pgrp int) bool {
	return termiosErr == nil && fgErr == nil && fg == pgrp
}

// tostop is whether the terminal fd stops a background process that writes to it (stty tostop).
// A terminal whose settings can't be read counts as stopping it.
func tostop(fd int) bool {
	t, err := unix.IoctlGetTermios(fd, ioctlReadTermios)
	return err != nil || t.Lflag&unix.TOSTOP != 0
}

// tty is the terminal Terminal returns.
type tty struct {
	in         io.Reader
	foreground func() bool // this process is in the terminal's foreground process group
	tostop     func() bool // the terminal stops a background process that writes to it
}

// Read reads the terminal. A read that fails with EIO in the background (SIGTTIN ignored) is
// tried again once the process is back in the foreground, checked every foregroundPoll: a
// prompt's read neither stops the run nor ends there. Any other outcome, and EIO in the
// foreground, is returned as it is.
func (t *tty) Read(p []byte) (int, error) {
	for {
		n, err := t.in.Read(p)
		if !errors.Is(err, syscall.EIO) || t.foreground() {
			return n, err
		}
		time.Sleep(foregroundPoll)
	}
}
