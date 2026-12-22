//go:build linux

package main

import "golang.org/x/sys/unix"

// ioctlReadTermios reads a terminal's settings (tcgetattr); anything else fails it.
const ioctlReadTermios = unix.TCGETS

// foregroundGroup is the terminal fd's foreground process group (tcgetpgrp). pid_t is 32 bits:
// IoctlGetInt would read it into a 64-bit int, whose high half it lands in on big-endian s390x.
func foregroundGroup(fd int) (int, error) {
	g, err := unix.IoctlGetUint32(fd, unix.TIOCGPGRP)
	return int(int32(g)), err
}
