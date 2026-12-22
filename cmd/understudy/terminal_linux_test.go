//go:build linux

package main

import (
	"os"
	"testing"
)

// ptyTerminal opens a pseudo-terminal end that a termios read answers. On Linux the master,
// /dev/ptmx, does: TCGETS on it reads its slave's settings.
func ptyTerminal(t *testing.T) *os.File {
	t.Helper()
	m, err := os.OpenFile("/dev/ptmx", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("no pseudo-terminal to test on: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}
