package window

import (
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
)

// nodeSeries is every node_exporter series NodeWindow reads. Keep it in step with
// NodeWindow, as brokerSeries is with BrokerWindow.
var nodeSeries = []string{"node_uname_info", "node_os_info", nodeCPU, "node_memory_MemTotal_bytes", "node_boot_time_seconds"}

// Needed accepts the series BrokerWindow, NodeWindow and BrokerCoverage read for topics:
// the names in brokerSeries and nodeSeries, and of per-topic series only topics' own. A
// run keeps every scrape until it ends, so it stores only these: a whole JMX scrape grows
// with the cluster's topic count.
func Needed(topics []string) func(scrape.Sample) bool {
	names := map[string]bool{}
	for _, e := range brokerSeries {
		names[e.name] = true
	}
	for _, n := range nodeSeries {
		names[n] = true
	}
	mine := map[string]bool{}
	for _, t := range topics {
		mine[t] = true
	}
	return func(s scrape.Sample) bool {
		if !names[s.Name] {
			return false
		}
		t := s.Label("topic")
		return t == "" || mine[t]
	}
}
