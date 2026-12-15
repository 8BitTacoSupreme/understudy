//go:build linux

package hostload

import "os"

func readLoad1() (float64, error) {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, err
	}
	return parseProcLoadavg(string(b))
}
