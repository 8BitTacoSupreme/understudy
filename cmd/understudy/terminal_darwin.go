//go:build darwin

package main

import "golang.org/x/sys/unix"

// ioctlReadTermios reads a terminal's settings (tcgetattr); anything else fails it.
const ioctlReadTermios = unix.TIOCGETA

// foregroundGroup is the terminal fd's foreground process group (tcgetpgrp). pid_t is 32 bits
// and x/sys has no 32-bit getter on darwin; every darwin target is little-endian, so it lands
// in the low half of IoctlGetInt's zeroed int.
func foregroundGroup(fd int) (int, error) { return unix.IoctlGetInt(fd, unix.TIOCGPGRP) }
