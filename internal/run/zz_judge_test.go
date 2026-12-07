package run

// Generator-ceiling harness (opt-in: set ZZ_JUDGE): Understudy's own judge, fed the windows
// measured against the idle fake cluster (it used under 1 core), with healthy broker and host
// readings, as a real run against an idle cluster would scrape them. It prints the verdicts
// and asserts nothing.

import (
	"fmt"
	"os"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

func TestZZJudgeAtGeneratorCeiling(t *testing.T) {
	if os.Getenv("ZZ_JUDGE") == "" {
		t.Skip("generator-ceiling harness: set ZZ_JUDGE")
	}
	ok := func(v float64) window.Value { return window.Value{V: v, OK: true} }
	healthy := []EndpointBroker{{Window: window.Broker{ID: "0", RequestHandlerIdle: ok(0.95), UnderReplicatedMax: ok(0), ISRShrinks: ok(0)}}}
	idleHost := []EndpointNode{{Window: window.Node{Nodename: "gen", CPUSteal: ok(0)}}}
	const secs = 14 // the measured window: step 20 s, warm-up 5 s, last second dropped
	cases := []struct {
		name                     string
		sched, sent, acked, e2eN float64 // per second, as printed
		delayP99, ackP99, e2eP99 float64
	}{
		{"3 brokers, 1 KB, 50x (1000 MB/s offered, 545 sent)", 415145, 415145 * 1.263, 415145 * 1.261, 523909, 8413.2, 93.8, 94.0},
		{"3 brokers, 1 KB, 150x (3000 offered, 529 sent)", 0, 529e6 / 1040, 529e6 / 1040, 508393, 15441.9, 95.4, 101.0},
		{"3 brokers, 1 KB, 50x, 256 MB buffer (567 sent)", 505716, 505716 * 1.079, 505716 * 1.074, 542926, 7680.0, 114.9, 115.2},
		{"6 brokers, 1 KB, 50x (565 sent)", 499290, 499290 * 1.087, 499290 * 1.092, 544457, 7733.2, 67.1, 60.7},
		{"control: 3 brokers, 1 KB, 10x (200 sent, kept schedule)", 192300, 192300, 192300, 192265, 0.1, 7.1, 7.7},
	}
	for _, c := range cases {
		s := Step{
			Send: SendSummary{Scheduled: int64(c.sched * secs), Sent: int64(c.sent * secs), Acked: int64(c.acked * secs),
				Delay: hdr.Latency{OK: true, N: int64(c.sent * secs), P99: c.delayP99}, Ack: hdr.Latency{OK: true, N: int64(c.acked * secs), P99: c.ackP99}},
			E2E:     consume.Summary{E2E: hdr.Latency{OK: true, N: int64(c.e2eN * secs), P99: c.e2eP99}},
			Brokers: healthy, Nodes: idleHost,
		}
		v := judge(s, 100)
		fmt.Printf("ZZJUDGE %-58s -> %-12s %q\n", c.name, v.Status, v.Reasons)
	}
}
