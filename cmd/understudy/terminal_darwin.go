//go:build darwin

package main

import "golang.org/x/sys/unix"

// ioctlReadTermios reads a terminal's settings (tcgetattr); anything else fails it.
const ioctlReadTermios = unix.TIOCGETA
