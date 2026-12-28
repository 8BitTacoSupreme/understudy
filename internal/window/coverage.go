package window

import (
	"fmt"
	"slices"

	"github.com/8BitTacoSupreme/understudy/internal/scrape"
)

// expected is one series Understudy reads from a broker's jmx_exporter.
type expected struct {
	desc string
	name string
	// alts are acceptable label sets; any one present is enough. With none, any series of
	// this name counts (for labels whose values vary, like the broker id).
	alts [][]string
}

// brokerSeries is every broker series BrokerWindow reads, so preflight can say exactly
// which panels will be empty. Keep it in step with BrokerWindow.
var brokerSeries = []expected{
	{"bytes in (BytesInPerSec)", topicMetrics, [][]string{{"name", "BytesInPerSec"}}},
	{"messages in (MessagesInPerSec)", topicMetrics, [][]string{{"name", "MessagesInPerSec"}}},
	{"bytes out (BytesOutPerSec)", topicMetrics, [][]string{{"name", "BytesOutPerSec"}}},
	{"request-handler idle (RequestHandlerAvgIdlePercent)", rhPool,
		[][]string{{"name", "BrokerRequestHandlerAvgIdlePercent"}, {"name", "RequestHandlerAvgIdlePercent"}}},
	{"network-processor idle (NetworkProcessorAvgIdlePercent)", npIdle, [][]string{{"name", "NetworkProcessorAvgIdlePercent"}}},
	{"Produce latency mean (TotalTimeMs)", reqMean, [][]string{{"name", "TotalTimeMs", "request", "Produce"}}},
	{"Produce latency count (TotalTimeMs)", reqCount, [][]string{{"name", "TotalTimeMs", "request", "Produce"}}},
	{"FetchConsumer latency mean (TotalTimeMs)", reqMean, [][]string{{"name", "TotalTimeMs", "request", "FetchConsumer"}}},
	{"FetchConsumer latency count (TotalTimeMs)", reqCount, [][]string{{"name", "TotalTimeMs", "request", "FetchConsumer"}}},
	{"under-replicated partitions", replicaValue, [][]string{{"name", "UnderReplicatedPartitions"}}},
	{"ISR shrinks (IsrShrinksPerSec)", replicaCount, [][]string{{"name", "IsrShrinksPerSec"}}},
	{"leader count", replicaValue, [][]string{{"name", "LeaderCount"}}},
	{"produce purgatory size", purgatory, [][]string{{"delayedoperation", "Produce", "name", "PurgatorySize"}}},
	{"broker id (app-info)", appInfo, nil},
	{"GC time (jvm_gc_collection_seconds)", gcSeconds, nil},
	{"JVM version (jvm_runtime_info)", jvmInfo, nil},
}

// judged are the brokerSeries a step is judged by: with one of them unknown, no step passes.
var judged = []string{"request-handler idle (RequestHandlerAvgIdlePercent)", "under-replicated partitions", "ISR shrinks (IsrShrinksPerSec)"}

// Judged is what of missing (BrokerCoverage's) keeps a step from passing.
func Judged(missing []string) []string {
	var out []string
	for _, m := range missing {
		if slices.Contains(judged, m) {
			out = append(out, m)
		}
	}
	return out
}

// BrokerCoverage lists which expected broker series a scrape has and which it lacks,
// including bytes in for each target topic.
func BrokerCoverage(s *scrape.Snapshot, topics []string) (found, missing []string) {
	has := func(e expected) bool {
		if len(e.alts) == 0 {
			n := 0
			s.Each(e.name, func(scrape.Sample) { n++ })
			return n > 0
		}
		for _, labels := range e.alts {
			if _, ok := s.Get(e.name, labels...); ok {
				return true
			}
		}
		return false
	}
	want := append([]expected{}, brokerSeries...)
	for _, t := range topics {
		want = append(want, expected{fmt.Sprintf("bytes in, topic %s", t), topicMetrics,
			[][]string{{"name", "BytesInPerSec", "topic", t}}})
	}
	for _, e := range want {
		if has(e) {
			found = append(found, e.desc)
		} else {
			missing = append(missing, e.desc)
		}
	}
	return found, missing
}
