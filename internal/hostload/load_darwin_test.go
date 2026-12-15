//go:build darwin

package hostload

import (
	"math"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// Catches a wrong struct layout on a real Mac by comparing against sysctl's own reading.
func TestLoad1MatchesSysctl(t *testing.T) {
	out, err := exec.Command("/usr/sbin/sysctl", "-n", "vm.loadavg").Output()
	if err != nil {
		t.Fatalf("sysctl vm.loadavg: %v", err)
	}
	// Output looks like "{ 2.10 2.30 2.40 }".
	fields := strings.Fields(strings.Trim(strings.TrimSpace(string(out)), "{}"))
	if len(fields) == 0 {
		t.Fatalf("no numbers in %q", out)
	}
	want, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse %q: %v", fields[0], err)
	}
	got, err := readLoad1()
	if err != nil {
		t.Fatalf("readLoad1: %v", err)
	}
	if math.Abs(got-want) >= 0.5 {
		t.Errorf("readLoad1 = %v, sysctl says %v", got, want)
	}
}
