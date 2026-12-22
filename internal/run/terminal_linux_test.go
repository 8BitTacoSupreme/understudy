//go:build linux

package run

import (
	"fmt"
	"io"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// ioctlWriteTermios sets a terminal's settings at once (tcsetattr TCSANOW).
const ioctlWriteTermios = unix.TCSETS

// ptyTerminal opens a pseudo-terminal end that a termios read answers and a child can take
// as its controlling terminal, as a login's stdin is: the slave of /dev/ptmx, unlocked and
// opened by name, without becoming this process's controlling terminal. What is written on it
// is read from the master and dropped, so a test's output never fills the terminal.
func ptyTerminal(t *testing.T) *os.File {
	t.Helper()
	m, err := os.OpenFile("/dev/ptmx", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("no pseudo-terminal to test on: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	fd := int(m.Fd())
	if err := unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0); err != nil {
		t.Fatalf("unlockpt: %v", err)
	}
	n, err := unix.IoctlGetUint32(fd, unix.TIOCGPTN)
	if err != nil {
		t.Fatalf("ptsname: %v", err)
	}
	s, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatalf("opening the pseudo-terminal's slave: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	go func() { _, _ = io.Copy(io.Discard, m) }()
	return s
}
