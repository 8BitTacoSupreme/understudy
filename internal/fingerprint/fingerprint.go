// Package fingerprint records the observer's own host and decides the ADR-0002 isolation
// tag by comparing it with what node_exporter reports for the broker hosts.
package fingerprint

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// Observer is the machine Understudy runs on.
type Observer struct {
	Hostname   string `json:"hostname"`
	GOOS       string `json:"goos"`
	GOARCH     string `json:"goarch"`
	NumCPU     int    `json:"num_cpu"`
	GOMAXPROCS int    `json:"gomaxprocs"`
	GoVersion  string `json:"go_version"`
	Version    string `json:"understudy_version"`
	// BootTime is the kernel boot time (unix seconds) from /proc/stat, 0 if unknown.
	// /proc/stat isn't namespaced, so a container reports its host's boot time, the same
	// value node_exporter exports as node_boot_time_seconds.
	BootTime    int64             `json:"boot_time"`
	InContainer bool              `json:"in_container"`
	Sysinfo     map[string]string `json:"sysinfo,omitempty"` // s390x /proc/sysinfo (machine type, LPAR)
}

// Self fingerprints the running process's host.
func Self(version string) Observer {
	h, _ := os.Hostname()
	o := Observer{
		Hostname:   h,
		GOOS:       runtime.GOOS,
		GOARCH:     runtime.GOARCH,
		NumCPU:     runtime.NumCPU(),
		GOMAXPROCS: runtime.GOMAXPROCS(0),
		GoVersion:  runtime.Version(),
		Version:    version,
	}
	if b, err := os.ReadFile("/proc/stat"); err == nil {
		o.BootTime = BootTime(string(b))
	}
	if _, err := os.Stat("/.dockerenv"); err == nil {
		o.InContainer = true
	}
	if f, err := os.Open("/proc/sysinfo"); err == nil {
		o.Sysinfo = Sysinfo(f)
		f.Close()
	}
	return o
}

// BootTime parses the btime line of /proc/stat.
func BootTime(procStat string) int64 {
	for _, line := range strings.Split(procStat, "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == "btime" {
			n, _ := strconv.ParseInt(f[1], 10, 64)
			return n
		}
	}
	return 0
}

// sysinfoKeys are the /proc/sysinfo fields that identify an IBM Z machine and partition.
var sysinfoKeys = map[string]bool{
	"Manufacturer": true, "Type": true, "Model": true, "Sequence Code": true,
	"Plant": true, "LPAR Number": true, "LPAR Name": true, "LPAR CPUs Total": true,
	"LPAR CPUs Configured": true, "LPAR CPUs Dedicated": true, "LPAR CPUs Shared": true,
}

// Sysinfo extracts the identifying fields of s390x /proc/sysinfo.
func Sysinfo(f *os.File) map[string]string {
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if k = strings.TrimSpace(k); ok && sysinfoKeys[k] {
			if _, dup := out[k]; !dup { // the first block is the machine; later ones are VMs
				out[k] = strings.TrimSpace(v)
			}
		}
	}
	return out
}

// Isolation is the ADR-0002 tag.
type Isolation struct {
	// Tag: contended (shares compute with a broker: headroom only, never a ratio),
	// isolated, or declared-not-verified (nothing to compare against).
	Tag    string `json:"tag"`
	Detail string `json:"detail"`
}

// AssessIsolation compares the observer with each broker host's node_exporter identity,
// then falls back to what the target declared.
func AssessIsolation(declared string, obs Observer, nodes []window.Node) Isolation {
	for _, n := range nodes {
		bt := int64(0)
		if n.BootTime.OK {
			bt = int64(n.BootTime.V)
		}
		switch {
		case n.Nodename != "" && n.Nodename == obs.Hostname:
			return Isolation{"contended", "detected: observer hostname " + obs.Hostname + " is a broker host's nodename"}
		case bt != 0 && bt == obs.BootTime:
			return Isolation{"contended", "detected: observer and broker host " + n.Nodename + " share a kernel (same boot time " + strconv.FormatInt(bt, 10) + ")"}
		}
	}
	if declared == "same-host" {
		return Isolation{"contended", "declared same-host in the target"}
	}
	if len(nodes) == 0 {
		return Isolation{"declared-not-verified", "no node_exporter endpoints to compare against; declared " + declared}
	}
	return Isolation{"isolated", "no broker host shares the observer's hostname or kernel boot time; hypervisor sharing is not checked"}
}
