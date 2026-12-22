package window

import (
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
)

// Series names produced by telemetry/kafka-broker-rules.yaml (jmx_exporter default
// naming, lowercased). Checked against real scrapes in testdata/scrape.
const (
	topicMetrics = "kafka_server_brokertopicmetrics_count"
	rhPool       = "kafka_server_kafkarequesthandlerpool_count"
	npIdle       = "kafka_network_socketserver_value"
	reqMean      = "kafka_network_requestmetrics_mean"
	reqCount     = "kafka_network_requestmetrics_count"
	replicaValue = "kafka_server_replicamanager_value"
	replicaCount = "kafka_server_replicamanager_count"
	purgatory    = "kafka_server_delayedoperationpurgatory_value"
	appInfo      = "kafka_server_app_info_starttimems"
	gcSeconds    = "jvm_gc_collection_seconds_sum"
	jvmInfo      = "jvm_runtime_info"
)

// rhPollSeconds is the request handler's queue poll timeout: receiveRequest(300) in
// KafkaRequestHandler.scala (apache/kafka 4.1, checked 2026-11-29).
const rhPollSeconds = 0.3

// Topic is one topic's traffic on one broker.
type Topic struct {
	BytesInPerSec    Value `json:"bytes_in_per_sec"`
	MessagesInPerSec Value `json:"messages_in_per_sec"`
	BytesOutPerSec   Value `json:"bytes_out_per_sec"`
}

// Broker is one broker's window.
type Broker struct {
	ID               string           `json:"id"`
	JVM              string           `json:"jvm"`
	BytesInPerSec    Value            `json:"bytes_in_per_sec"`
	MessagesInPerSec Value            `json:"messages_in_per_sec"`
	BytesOutPerSec   Value            `json:"bytes_out_per_sec"`
	Topics           map[string]Topic `json:"topics"`
	// RequestHandlerIdle is the window-mean idle fraction of the request handler pool,
	// from the Meter's Count. Kafka marks idle nanoseconds divided by the thread count
	// (KafkaRequestHandler.scala), so ΔCount / Δt(ns) is the mean idle across threads.
	RequestHandlerIdle Value  `json:"request_handler_idle"`
	RequestHandlerPool string `json:"request_handler_pool"`
	// RequestHandlerIdleBound is the ± error of RequestHandlerIdle from how Kafka credits
	// idle time: each handler marks it when its receiveRequest(300) poll returns
	// (KafkaRequestHandler.scala), so up to 300 ms of idle can land on either side of a
	// window edge. Bound = 0.3 s / window length.
	RequestHandlerIdleBound float64 `json:"request_handler_idle_bound"`
	// NetworkProcessorIdle is a gauge, averaged over the window's scrapes.
	NetworkProcessorIdle Value `json:"network_processor_idle"`
	// Broker-side request latency, window mean in ms. Kafka rounds each request to whole
	// milliseconds before recording it (RequestChannel.scala: Math.round(totalTimeMs)),
	// so sub-millisecond requests count as 0 and low-load means read low.
	ProduceTotalTimeMs       Value `json:"produce_total_time_ms"`
	FetchConsumerTotalTimeMs Value `json:"fetch_consumer_total_time_ms"`
	UnderReplicatedMax       Value `json:"under_replicated_max"`
	ISRShrinks               Value `json:"isr_shrinks"`
	LeaderCountChange        Value `json:"leader_count_change"`
	ProducePurgatoryMax      Value `json:"produce_purgatory_max"`
	GCSecondsPerSec          Value `json:"gc_seconds_per_sec"`
}

// BrokerWindow computes a broker's window from its successful scrapes, in time order.
func BrokerWindow(snaps []*scrape.Snapshot, topics []string) Broker {
	w := Broker{Topics: map[string]Topic{}}
	if len(snaps) > 0 {
		last := snaps[len(snaps)-1]
		last.Each(appInfo, func(s scrape.Sample) { w.ID = s.Label("id") })
		last.Each(jvmInfo, func(s scrape.Sample) {
			w.JVM = s.Label("vendor") + " " + s.Label("runtime") + " " + s.Label("version")
		})
	}
	p, why := pair(snaps)
	if why != "" {
		none := missing(why)
		w.BytesInPerSec, w.MessagesInPerSec, w.BytesOutPerSec = none, none, none
		w.RequestHandlerIdle, w.NetworkProcessorIdle = none, none
		w.ProduceTotalTimeMs, w.FetchConsumerTotalTimeMs = none, none
		w.UnderReplicatedMax, w.ISRShrinks, w.LeaderCountChange = none, none, none
		w.ProducePurgatoryMax, w.GCSecondsPerSec = none, none
		for _, t := range topics {
			w.Topics[t] = Topic{none, none, none}
		}
		return w
	}
	w.BytesInPerSec = p.Rate(topicMetrics, "name", "BytesInPerSec")
	w.MessagesInPerSec = p.Rate(topicMetrics, "name", "MessagesInPerSec")
	w.BytesOutPerSec = p.Rate(topicMetrics, "name", "BytesOutPerSec")
	for _, t := range topics {
		w.Topics[t] = Topic{
			BytesInPerSec:    p.Rate(topicMetrics, "name", "BytesInPerSec", "topic", t),
			MessagesInPerSec: p.Rate(topicMetrics, "name", "MessagesInPerSec", "topic", t),
			BytesOutPerSec:   p.Rate(topicMetrics, "name", "BytesOutPerSec", "topic", t),
		}
	}

	// In KRaft combined mode the broker and controller pools are reported separately and
	// RequestHandlerAvgIdlePercent aggregates both. The broker pool is the one that serves
	// produce and fetch.
	w.RequestHandlerPool = "BrokerRequestHandlerAvgIdlePercent"
	if _, ok := p.Last.Get(rhPool, "name", w.RequestHandlerPool); !ok {
		w.RequestHandlerPool = "RequestHandlerAvgIdlePercent"
	}
	idleNs := p.Delta(rhPool, "name", w.RequestHandlerPool)
	switch secs := p.Seconds(); {
	case !idleNs.OK:
		w.RequestHandlerIdle = idleNs
	case secs <= 0:
		w.RequestHandlerIdle = missing("window has no duration")
	default:
		idle := idleNs.V / (secs * 1e9)
		w.RequestHandlerIdleBound = rhPollSeconds / secs
		// Up to 100% plus the poll-credit bound, plus 1% for scrape timing, is possible.
		// Anything beyond means the counter isn't what we think it is.
		if limit := 1 + w.RequestHandlerIdleBound + 0.01; idle > limit {
			w.RequestHandlerIdle = missingf("impossible idle fraction %.3f (> %.3f for a %.0f s window): counter semantics differ?", idle, limit, secs)
		} else {
			w.RequestHandlerIdle = val(idle)
		}
	}

	w.NetworkProcessorIdle = gaugeMean(snaps, npIdle, "name", "NetworkProcessorAvgIdlePercent")
	w.ProduceTotalTimeMs = p.HistMean(reqMean, reqCount, "name", "TotalTimeMs", "request", "Produce")
	w.FetchConsumerTotalTimeMs = p.HistMean(reqMean, reqCount, "name", "TotalTimeMs", "request", "FetchConsumer")
	w.UnderReplicatedMax = gaugeMax(snaps, replicaValue, "name", "UnderReplicatedPartitions")
	w.ISRShrinks = p.Delta(replicaCount, "name", "IsrShrinksPerSec")
	w.ProducePurgatoryMax = gaugeMax(snaps, purgatory, "delayedoperation", "Produce", "name", "PurgatorySize")
	a, okA := p.First.Get(replicaValue, "name", "LeaderCount")
	b, okB := p.Last.Get(replicaValue, "name", "LeaderCount")
	if okA && okB {
		w.LeaderCountChange = val(b - a)
	} else {
		w.LeaderCountChange = missing("LeaderCount not in both scrapes")
	}
	w.GCSecondsPerSec = p.perSecond(p.sumDelta(gcSeconds))
	return w
}

// UnderReplicated is one scrape's UnderReplicatedPartitions gauge: broker-loss sums it over
// the brokers at each tick.
func UnderReplicated(s *scrape.Snapshot) (float64, bool) {
	return s.Get(replicaValue, "name", "UnderReplicatedPartitions")
}
