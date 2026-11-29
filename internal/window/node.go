package window

import (
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
)

// Node is one host's window from node_exporter.
type Node struct {
	Nodename      string `json:"nodename"`
	Machine       string `json:"machine"`
	Release       string `json:"release"`
	OS            string `json:"os"`
	CPUs          int    `json:"cpus"`
	MemTotalBytes Value  `json:"mem_total_bytes"`
	BootTime      Value  `json:"boot_time"`
	// Fractions of all CPU time in the window, summed over every CPU. Busy excludes idle
	// and iowait. Steal is time the hypervisor gave to someone else.
	CPUBusy   Value `json:"cpu_busy"`
	CPUSteal  Value `json:"cpu_steal"`
	CPUIOWait Value `json:"cpu_iowait"`
	// BusyCPUSeconds is busy time summed over CPUs: the x86 cost basis (vCPU-busy seconds).
	BusyCPUSeconds Value `json:"busy_cpu_seconds"`
}

const nodeCPU = "node_cpu_seconds_total"

// NodeWindow computes a node's window from its successful scrapes, in time order.
func NodeWindow(snaps []*scrape.Snapshot) Node {
	var w Node
	if len(snaps) > 0 {
		last := snaps[len(snaps)-1]
		last.Each("node_uname_info", func(s scrape.Sample) {
			w.Nodename, w.Machine, w.Release = s.Label("nodename"), s.Label("machine"), s.Label("release")
		})
		last.Each("node_os_info", func(s scrape.Sample) { w.OS = s.Label("pretty_name") })
		cpus := map[string]bool{}
		last.Each(nodeCPU, func(s scrape.Sample) { cpus[s.Label("cpu")] = true })
		w.CPUs = len(cpus)
		w.MemTotalBytes = gaugeMax(snaps[len(snaps)-1:], "node_memory_MemTotal_bytes")
		w.BootTime = gaugeMax(snaps[len(snaps)-1:], "node_boot_time_seconds")
	} else {
		w.MemTotalBytes = missing("no successful scrape")
		w.BootTime = missing("no successful scrape")
	}
	p, why := pair(snaps)
	if why != "" {
		none := missing(why)
		w.CPUBusy, w.CPUSteal, w.CPUIOWait, w.BusyCPUSeconds = none, none, none, none
		return w
	}
	total := p.sumDelta(nodeCPU)
	mode := func(m string) Value {
		a, okA := p.First.SumWhere(nodeCPU, "mode", m)
		b, okB := p.Last.SumWhere(nodeCPU, "mode", m)
		switch {
		case !okA || !okB:
			return missing("mode " + m + " not in both scrapes")
		case b < a:
			return missing("counter reset in mode " + m)
		}
		return val(b - a)
	}
	idle, iowait, steal := mode("idle"), mode("iowait"), mode("steal")
	frac := func(v Value) Value {
		switch {
		case !total.OK:
			return total
		case !v.OK:
			return v
		case total.V <= 0:
			return missing("no CPU time elapsed")
		}
		return val(v.V / total.V)
	}
	if total.OK && idle.OK && iowait.OK {
		busy := val(total.V - idle.V - iowait.V)
		w.BusyCPUSeconds = busy
		w.CPUBusy = frac(busy)
	} else {
		w.BusyCPUSeconds = missing("cpu modes missing")
		w.CPUBusy = w.BusyCPUSeconds
	}
	w.CPUSteal = frac(steal)
	w.CPUIOWait = frac(iowait)
	return w
}
