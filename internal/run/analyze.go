package run

import (
	"fmt"
	"math"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// windowSnaps returns endpoint i's successful window-phase snapshots in time order, with
// the window's coverage. Failed scrapes are gaps: listed, never filled.
func windowSnaps(ticks []tick, i int) ([]*scrape.Snapshot, Coverage) {
	return snapsWhere(ticks, i, func(t tick) bool { return t.Phase == "window" })
}

// snapsWhere is windowSnaps over the ticks keep selects.
func snapsWhere(ticks []tick, i int, keep func(tick) bool) ([]*scrape.Snapshot, Coverage) {
	var ok []*scrape.Snapshot
	var c Coverage
	for _, t := range ticks {
		if !keep(t) {
			continue
		}
		c.Attempted++
		s := t.Snaps[i]
		if s.Err != "" {
			c.Gaps = append(c.Gaps, Gap{At: t.At, Err: s.Err})
			continue
		}
		c.OK++
		ok = append(ok, s)
	}
	return ok, c
}

// windowTicks returns the first and last window tick times, or false if there were none.
func windowTicks(ticks []tick) (time.Time, time.Time, bool) {
	var first, last time.Time
	n := 0
	for _, t := range ticks {
		if t.Phase == "window" {
			if n == 0 {
				first = t.At
			}
			last = t.At
			n++
		}
	}
	return first, last, n >= 2
}

// fullSeconds is the range of whole observer seconds inside [from, to): [ceil(from), floor(to)).
func fullSeconds(from, to time.Time) (int64, int64) {
	a := from.Unix()
	if from.Nanosecond() != 0 {
		a++
	}
	return a, to.Unix()
}

// reconcile compares the observer's wire bytes per second on the target topics with the
// brokers' BytesInPerSec for the same topics over the same window.
func reconcile(brokers []EndpointBroker, topics []string, secs []consume.Second, from, to time.Time) Reconciliation {
	var r Reconciliation
	var broker float64
	for _, b := range brokers {
		for _, t := range topics {
			v := b.Window.Topics[t].BytesInPerSec
			if !v.OK {
				r.BrokerBytesPerSec = window.Value{Why: fmt.Sprintf("broker %s topic %s: %s", b.Window.ID, t, v.Why)}
				r.Detail = "broker BytesInPerSec unavailable"
				return r
			}
			broker += v.V
		}
	}
	r.BrokerBytesPerSec = window.Value{V: broker, OK: true}
	a, z := fullSeconds(from, to)
	if z <= a {
		r.ObserverBytesPerSec = window.Value{Why: "window shorter than one whole second"}
		r.Detail = "no window"
		return r
	}
	var bytes int64
	for _, s := range secs {
		if s.Unix >= a && s.Unix < z {
			bytes += s.WireBytes
		}
	}
	obs := float64(bytes) / float64(z-a)
	r.ObserverBytesPerSec = window.Value{V: obs, OK: true}
	if broker == 0 {
		r.DiffPct = window.Value{Why: "brokers saw no bytes in on the target topics"}
		r.Detail = "no traffic to reconcile"
		return r
	}
	d := (obs - broker) / broker * 100
	r.DiffPct = window.Value{V: d, OK: true}
	r.OK = math.Abs(d) <= 2
	verdict := "within"
	if !r.OK {
		verdict = "OUTSIDE"
	}
	r.Detail = fmt.Sprintf("observer %.0f B/s vs brokers %.0f B/s: %+.2f%%, %s ±2%%", obs, broker, d, verdict)
	return r
}

// warmupThen labels times before windowStart warmup and the rest window (observe mode).
func warmupThen(windowStart time.Time) func(at float64) string {
	return func(at float64) string {
		if at < float64(windowStart.UnixNano())/1e9 {
			return "warmup"
		}
		return "window"
	}
}

// series builds the long-format time series: observer per second, and broker and node
// values per scrape interval (between consecutive successful scrapes). phase labels each
// point by its unix time.
func series(ticks []tick, jmx, node []string, ids map[string]string, secs []consume.Second, sends []replay.SendSecond, phase func(at float64) string, topics []string) []Point {
	var pts []Point
	add := func(at float64, src, metric string, v window.Value) {
		if v.OK {
			pts = append(pts, Point{Unix: at, Phase: phase(at), Source: src, Metric: metric, Value: v.V})
		}
	}
	for _, s := range secs {
		at := float64(s.Unix)
		ok := func(v float64) window.Value { return window.Value{V: v, OK: true} }
		add(at, "observer", "records", ok(float64(s.Records)))
		add(at, "observer", "wire_bytes", ok(float64(s.WireBytes)))
		add(at, "observer", "negatives", ok(float64(s.Negatives)))
		if l := s.Latency(); l.OK {
			add(at, "observer", "e2e_p50_ms", ok(l.P50))
			add(at, "observer", "e2e_p99_ms", ok(l.P99))
			add(at, "observer", "e2e_max_ms", ok(l.Max))
		}
	}
	// Mirror mode: what the replay's producer did each second (by send time; acks by ack
	// time), so the seconds a step fell behind are in the saved data, not only its totals.
	for _, s := range sends {
		at := float64(s.Unix)
		ok := func(v float64) window.Value { return window.Value{V: v, OK: true} }
		add(at, "replay", "scheduled", ok(float64(s.Scheduled)))
		add(at, "replay", "sent", ok(float64(s.Sent)))
		add(at, "replay", "acked", ok(float64(s.Acked)))
		add(at, "replay", "failed", ok(float64(s.Failed)))
		add(at, "replay", "send_bytes", ok(float64(s.Bytes)))
		if l := s.Delay; l.OK {
			add(at, "replay", "send_delay_p50_ms", ok(l.P50))
			add(at, "replay", "send_delay_p99_ms", ok(l.P99))
			add(at, "replay", "send_delay_max_ms", ok(l.Max))
		}
		if l := s.Ack; l.OK {
			add(at, "replay", "ack_p50_ms", ok(l.P50))
			add(at, "replay", "ack_p99_ms", ok(l.P99))
			add(at, "replay", "ack_max_ms", ok(l.Max))
		}
	}
	for _, t := range ticks {
		at := float64(t.At.UnixNano()) / 1e9
		for name, s := range t.Lag {
			add(at, "group:"+name, "lag_records", s.Lag)
		}
	}
	for i, ep := range jmx {
		var prev *scrape.Snapshot
		for _, t := range ticks {
			s := t.Snaps[i]
			if s.Err != "" {
				continue
			}
			if prev != nil {
				w := window.BrokerWindow([]*scrape.Snapshot{prev, s}, topics)
				src := "broker:" + ids[ep]
				at := float64(s.Mid().UnixNano()) / 1e9
				add(at, src, "bytes_in_per_sec", w.BytesInPerSec)
				add(at, src, "messages_in_per_sec", w.MessagesInPerSec)
				add(at, src, "request_handler_idle", w.RequestHandlerIdle)
				add(at, src, "network_processor_idle", w.NetworkProcessorIdle)
				add(at, src, "produce_total_time_ms", w.ProduceTotalTimeMs)
				add(at, src, "fetch_consumer_total_time_ms", w.FetchConsumerTotalTimeMs)
				add(at, src, "gc_seconds_per_sec", w.GCSecondsPerSec)
			}
			prev = s
		}
	}
	for i, ep := range node {
		k := len(jmx) + i
		var prev *scrape.Snapshot
		for _, t := range ticks {
			s := t.Snaps[k]
			if s.Err != "" {
				continue
			}
			if prev != nil {
				w := window.NodeWindow([]*scrape.Snapshot{prev, s})
				src := "node:" + w.Nodename
				if w.Nodename == "" {
					src = "node:" + ep
				}
				at := float64(s.Mid().UnixNano()) / 1e9
				add(at, src, "cpu_busy", w.CPUBusy)
				add(at, src, "cpu_steal", w.CPUSteal)
				add(at, src, "cpu_iowait", w.CPUIOWait)
			}
			prev = s
		}
	}
	return pts
}
