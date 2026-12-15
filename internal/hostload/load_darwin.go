//go:build darwin

package hostload

import "golang.org/x/sys/unix"

func readLoad1() (float64, error) {
	b, err := unix.SysctlRaw("vm.loadavg")
	if err != nil {
		return 0, err
	}
	return parseDarwinLoadavg(b)
}
