// Package hostload reads this process's CPU time and the host's 1-minute load average, so a report can say
// whether a step fell behind because the machine running Understudy was busy.
package hostload

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type Sample struct {
	At      time.Time
	CPU     time.Duration // this process's user + system time so far (getrusage RUSAGE_SELF)
	Load1   float64       // the host's 1-minute load average
	LoadErr string        // why Load1 is unknown; "" when known
}

// Read samples now. A failed load read goes into LoadErr; it never fails the sample.
func Read() Sample {
	s := Sample{At: time.Now()}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err == nil {
		s.CPU = rusageCPU(&ru)
	}
	load, err := readLoad1()
	if err != nil {
		s.LoadErr = err.Error()
		return s
	}
	s.Load1 = load
	return s
}

// rusageCPU is user plus system time. Nano() keeps it portable: Timeval field types differ per target.
func rusageCPU(ru *syscall.Rusage) time.Duration {
	return time.Duration(ru.Utime.Nano()) + time.Duration(ru.Stime.Nano())
}

// parseProcLoadavg takes the first field of /proc/loadavg ("0.52 0.58 0.59 1/389 12345").
func parseProcLoadavg(s string) (float64, error) {
	f := strings.Fields(s)
	if len(f) == 0 {
		return 0, fmt.Errorf("empty loadavg")
	}
	v, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return 0, fmt.Errorf("parse loadavg %q: %w", f[0], err)
	}
	return v, nil
}

// parseDarwinLoadavg decodes the 64-bit darwin struct loadavg: uint32 ldavg[3] at 0, 4 and 8, 4 bytes of
// padding, then int64 fscale at 16 (24 bytes, little-endian). load1 = ldavg[0] / fscale.
func parseDarwinLoadavg(b []byte) (float64, error) {
	if len(b) < 24 {
		return 0, fmt.Errorf("vm.loadavg is %d bytes, want 24", len(b))
	}
	fscale := int64(binary.LittleEndian.Uint64(b[16:]))
	if fscale == 0 {
		return 0, fmt.Errorf("vm.loadavg fscale is 0")
	}
	return float64(binary.LittleEndian.Uint32(b[0:])) / float64(fscale), nil
}
