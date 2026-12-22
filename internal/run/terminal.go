package run

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// Terminal is f when the prompts can ask on it: it is a terminal (it answers a termios read,
// as isatty asks) and this process is in its foreground process group (tcgetpgrp == getpgrp).
// Anything else is nil: a file, a pipe or /dev/null (a script, CI, a systemd unit), and a
// terminal this process runs in the background of (`understudy run … &`, or `nohup … &`, which
// on macOS leaves the terminal on stdin), where reading it would stop the whole run with
// SIGTTIN at the broker-loss prompt. Without a terminal a production target needs
// --confirm-target and broker-loss --confirm broker-loss, or preflight refuses the run before
// anything is sent (PF36).
func Terminal(f *os.File) io.Reader {
	fd := int(f.Fd())
	_, termiosErr := unix.IoctlGetTermios(fd, ioctlReadTermios)
	fg, fgErr := foregroundGroup(fd)
	if inForeground(termiosErr, fg, fgErr, unix.Getpgrp()) {
		return f
	}
	return nil
}

// inForeground is Terminal's rule: the termios read succeeded, and the terminal's foreground
// group fg was read (it fails on a terminal that isn't this process's controlling terminal)
// and is this process's group, pgrp.
func inForeground(termiosErr error, fg int, fgErr error, pgrp int) bool {
	return termiosErr == nil && fgErr == nil && fg == pgrp
}
