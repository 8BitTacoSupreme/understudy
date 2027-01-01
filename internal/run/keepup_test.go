package run

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

func val(x float64) window.Value { return window.Value{V: x, OK: true} }

// windowStart is when healthy's 60-second window opens.
var windowStart = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// healthy is a step that passes every check at a 100 ms threshold, over a 60-second window.
func healthy(m float64) Step {
	return Step{
		Multiple:    m,
		WindowStart: windowStart,
		WindowEnd:   windowStart.Add(60 * time.Second),
		Send:        SendSummary{Scheduled: 10000, Sent: 10000, Acked: 10000, ThrottledMs: val(0), Delay: hdr.Latency{OK: true, P99: 2, Max: 4}, Ack: hdr.Latency{OK: true, P99: 5, Max: 9}},
		E2E:         consume.Summary{E2E: consume.Latency{OK: true, N: 10000, P50: 5, P99: 20}},
		Brokers: []EndpointBroker{{Window: window.Broker{ID: "1", RequestHandlerIdle: val(0.9),
			UnderReplicatedMax: val(0), ISRShrinks: val(0)}}},
		Nodes: []EndpointNode{{Endpoint: "n", Window: window.Node{Nodename: "n", CPUSteal: val(0.01)}}},
		Host:  window.HostWindow{Load1: val(12.3), Cores: val(3.1), CPUs: 10},
	}
}

func TestHostEvidence(t *testing.T) {
	known := window.HostWindow{Load1: val(12.3), Cores: val(3.1), CPUs: 10}
	noLoad := known
	noLoad.Load1 = window.Value{Why: "no /proc/loadavg"}
	noCores := known
	noCores.Cores = window.Value{Why: "fewer than two samples in the window"}
	neither := window.HostWindow{Load1: noLoad.Load1, Cores: noCores.Cores, CPUs: 10}
	for _, c := range []struct {
		name string
		h    window.HostWindow
		want string
	}{
		{"both known", known, "its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores"},
		{"load unknown", noLoad, "host load unknown (no /proc/loadavg); Understudy used 3.1 cores"},
		{"cores unknown", noCores, "its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy's CPU unknown (fewer than two samples in the window)"},
		{"both unknown", neither, "host load unknown (no /proc/loadavg); Understudy's CPU unknown (fewer than two samples in the window)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := hostEvidence(c.h); got != c.want {
				t.Errorf("hostEvidence = %q\nwant %q", got, c.want)
			}
		})
	}
}

// R2: the group's E2E is reported, never judged. A step's verdict and the keep-up line are
// the same with a dire GroupE2E as with none.
func TestJudgeIgnoresGroupE2E(t *testing.T) {
	failing := healthy(2)
	failing.E2E.E2E.P99 = 900
	plain := []Step{healthy(1), failing}
	dire := GroupE2E{Members: 3, E2E: hdr.Latency{OK: true, N: 1, Min: 9000, P50: 9000, P90: 9000, P95: 9000, P99: 9000, P999: 9000, Max: 9000},
		Missed: 1_000_000, CapReached: true}
	withGroup := slices.Clone(plain)
	for i := range plain {
		withGroup[i].GroupE2E = dire
		plain[i].Verdict = judge(plain[i], 100, lagRule{})
		withGroup[i].Verdict = judge(withGroup[i], 100, lagRule{})
		if !reflect.DeepEqual(withGroup[i].Verdict, plain[i].Verdict) {
			t.Errorf("step %d: judge with the group's E2E = %+v, without = %+v", i, withGroup[i].Verdict, plain[i].Verdict)
		}
	}
	if plain[0].Verdict.Status != "pass" || plain[1].Verdict.Status != "fail" {
		t.Fatalf("setup: statuses %q, %q; want pass, fail", plain[0].Verdict.Status, plain[1].Verdict.Status)
	}
	if got, want := verdictLine(withGroup), verdictLine(plain); !reflect.DeepEqual(got, want) {
		t.Errorf("verdictLine with the group's E2E = %q\nwithout = %q", got, want)
	}
}

func TestJudgeStep(t *testing.T) {
	cases := []struct {
		name   string
		edit   func(*Step)
		status string
		reason string
	}{
		{"healthy", func(*Step) {}, "pass", ""},
		{"E2E over the threshold", func(s *Step) { s.E2E.E2E.P99 = 150 }, "fail", "E2E p99 150.0 ms is over the 100 ms threshold"},
		{"produce errors", func(s *Step) { s.Send.Failed = 3; s.Send.LastError = "NOT_ENOUGH_REPLICAS" }, "fail", "3 produce errors (last: NOT_ENOUGH_REPLICAS)"},
		{"handlers saturated", func(s *Step) { s.Brokers[0].Window.RequestHandlerIdle = val(0.12) }, "fail", "request handlers 12% idle on broker 1 (below 20%)"},
		{"under-replicated", func(s *Step) { s.Brokers[0].Window.UnderReplicatedMax = val(2) }, "fail", "2 under-replicated partitions on broker 1"},
		{"ISR shrink", func(s *Step) { s.Brokers[0].Window.ISRShrinks = val(1) }, "fail", "1 ISR shrinks on broker 1"},
		// Behind schedule with a cluster that shows strain: the cluster is the limit.
		{"behind and saturated", func(s *Step) { s.Send.Sent = 8000; s.Brokers[0].Window.RequestHandlerIdle = val(0.05) }, "fail",
			"fell behind schedule: sent 8000 of 10000 scheduled records, p99 send delay 2 ms"},
		// Behind schedule with a healthy cluster: Understudy may be the limit, so no verdict.
		{"behind but healthy", func(s *Step) { s.Send.Delay.P99 = 2500 }, "inconclusive",
			"fell behind schedule: sent 10000 of 10000 scheduled records, p99 send delay 2500 ms: the cluster showed no sign of saturation, so Understudy itself may be the limit (its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores)"},
		{"behind but healthy, host unknown", func(s *Step) {
			s.Send.Delay.P99 = 2500
			s.Host.Load1 = window.Value{Why: "no samples in the window"}
		}, "inconclusive",
			"so Understudy itself may be the limit (host load unknown (no samples in the window); Understudy used 3.1 cores)"},
		// What landed, not what was handed to the producer: Understudy sent on time, so
		// records the cluster didn't acknowledge are the cluster's.
		{"acks short, sends on time", func(s *Step) { s.Send.Acked = 9000; s.Send.Ack.P99 = 900 }, "fail",
			"the cluster acknowledged 9000 of 10000 scheduled records (ack p99 900 ms)"},
		{"acks short even when fast", func(s *Step) { s.Send.Acked = 9000 }, "fail",
			"the cluster acknowledged 9000 of 10000 scheduled records (ack p99 5 ms)"},
		// Slow acks put the blame on the cluster even when Understudy also fell behind.
		{"acks short and slow, sends behind", func(s *Step) { s.Send.Sent, s.Send.Acked, s.Send.Ack.P99 = 7000, 7000, 900 }, "fail",
			"the cluster acknowledged 7000 of 10000 scheduled records (ack p99 900 ms)"},
		// Everything landed, but late, and acks were slow: the cluster held Understudy back.
		{"behind with slow acks", func(s *Step) { s.Send.Delay.P99, s.Send.Ack.P99 = 2500, 900 }, "fail",
			"fell behind schedule: sent 10000 of 10000 scheduled records, p99 send delay 2500 ms"},
		// Fast acks and Understudy behind: Understudy is the limit, not the cluster.
		{"acks short and fast, sends behind", func(s *Step) { s.Send.Sent, s.Send.Acked = 7000, 7000 }, "inconclusive",
			"fell behind schedule: sent 7000 of 10000 scheduled records, p99 send delay 2 ms: the cluster showed no sign of saturation, so Understudy itself may be the limit (its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores)"},
		// Brokers throttled Understudy for at least 5% of the window: that is the cluster or a
		// quota, not Understudy, so a step that fell behind fails (D1) instead of reading as
		// inconclusive.
		{"throttled, behind, healthy cluster", func(s *Step) { s.Send.Sent, s.Send.Acked, s.Send.ThrottledMs = 7000, 7000, val(4200) }, "fail",
			"fell behind schedule: sent 7000 of 10000 scheduled records, p99 send delay 2 ms; a broker returned 4.2 s of throttle time in the window: a client quota or a cluster limit"},
		{"throttled 5% of the window, behind, healthy cluster", func(s *Step) { s.Send.Sent, s.Send.Acked, s.Send.ThrottledMs = 7000, 7000, val(3000) }, "fail",
			"p99 send delay 2 ms; a broker returned 3.0 s of throttle time in the window: a client quota or a cluster limit"},
		// Under 5% the throttle doesn't explain falling behind: Understudy may still be the
		// limit, and the throttle is named last. Under a second it reads in ms, never "0.0 s".
		{"throttled under 5% of the window, behind, healthy cluster", func(s *Step) { s.Send.Sent, s.Send.Acked, s.Send.ThrottledMs = 7000, 7000, val(2999) }, "inconclusive",
			"so Understudy itself may be the limit (its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores)\na broker returned 3.0 s of throttle time in the window: a client quota or a cluster limit"},
		{"throttled 30 ms, behind, healthy cluster", func(s *Step) { s.Send.Sent, s.Send.Acked, s.Send.ThrottledMs = 7000, 7000, val(30) }, "inconclusive",
			"so Understudy itself may be the limit (its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores)\na broker returned 30 ms of throttle time in the window: a client quota or a cluster limit"},
		// Acks short is the cluster's failure whatever the throttle; the throttle is joined to it.
		{"throttled, acks short", func(s *Step) { s.Send.Acked, s.Send.ThrottledMs = 9000, val(1500) }, "fail",
			"the cluster acknowledged 9000 of 10000 scheduled records (ack p99 5 ms); a broker returned 1.5 s of throttle time in the window: a client quota or a cluster limit"},
		// Kept up despite the throttle: nothing to say.
		{"throttled but kept up", func(s *Step) { s.Send.ThrottledMs = val(300) }, "pass", ""},
		// acks=0: nothing measured the throttle, so the step is still Understudy's possible limit.
		{"throttle unknown, behind, healthy cluster", func(s *Step) {
			s.Send.Sent, s.Send.Acked = 7000, 7000
			s.Send.ThrottledMs = window.Value{Why: "acks=0: no produce response carries a throttle"}
		}, "inconclusive", "so Understudy itself may be the limit"},
		{"steal", func(s *Step) { s.Nodes[0].Window.CPUSteal = val(0.08) }, "inconclusive", "host steal 8.0% on n: the host was contended"},
		{"observer missed records", func(s *Step) { s.E2E.E2E.N = 9000 }, "inconclusive", "the observer matched 9000 of 10000 acked records"},
		{"no E2E", func(s *Step) { s.E2E.E2E = consume.Latency{} }, "inconclusive", "no E2E was measured"},
		{"missing broker metric", func(s *Step) { s.Brokers[0].Window.RequestHandlerIdle = window.Value{Why: "gap"} }, "inconclusive",
			"request-handler idle unknown on broker 1 (gap)"},
		{"nothing scheduled", func(s *Step) { s.Send = SendSummary{} }, "inconclusive", "nothing was scheduled in the window"},
		// A failure outranks an unknown, and every reason is kept.
		{"fail and unknown", func(s *Step) { s.E2E.E2E.P99 = 150; s.Nodes[0].Window.CPUSteal = val(0.08) }, "fail", "host steal 8.0%"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := healthy(2)
			c.edit(&s)
			v := judge(s, 100, lagRule{})
			if v.Status != c.status {
				t.Errorf("status = %s, want %s (reasons %q)", v.Status, c.status, v.Reasons)
			}
			if c.reason == "" && len(v.Reasons) != 0 {
				t.Errorf("a pass has no reasons, got %q", v.Reasons)
			}
			if c.reason != "" && !strings.Contains(strings.Join(v.Reasons, "\n"), c.reason) {
				t.Errorf("reasons %q are missing %q", v.Reasons, c.reason)
			}
			// The throttle is named once, wherever it was joined.
			if n := strings.Count(strings.Join(v.Reasons, "\n"), "of throttle time"); n > 1 {
				t.Errorf("the throttle is named %d times: %q", n, v.Reasons)
			}
			// A measured 0 is no throttle, so nothing names one.
			if s.Send.ThrottledMs.OK && s.Send.ThrottledMs.V == 0 && strings.Contains(strings.Join(v.Reasons, "\n"), "of throttle time") {
				t.Errorf("an unthrottled step names a throttle: %q", v.Reasons)
			}
			// When the cluster failed too, falling behind is the cluster's, never Understudy's.
			if v.Status == "fail" && strings.Contains(strings.Join(v.Reasons, "\n"), "Understudy itself may be the limit") {
				t.Errorf("a failed step blames Understudy: %q", v.Reasons)
			}
		})
	}
}

// A step that fails on something else still names the throttle, last, and the throttle
// never changes the status.
func TestJudgeStepNamesThrottleOnAnyNonPass(t *testing.T) {
	const note = "a broker returned 15.0 s of throttle time in the window: a client quota or a cluster limit"
	s := healthy(2)
	s.E2E.E2E.P99 = 150
	s.Send.ThrottledMs = val(15000)
	v := judge(s, 100, lagRule{})
	want := []string{"E2E p99 150.0 ms is over the 100 ms threshold", note}
	if v.Status != "fail" || !slices.Equal(v.Reasons, want) {
		t.Errorf("verdict = %s %q, want fail %q", v.Status, v.Reasons, want)
	}
	// Inconclusive stays inconclusive; the note is appended, not promoted.
	s = healthy(2)
	s.Nodes[0].Window.CPUSteal = val(0.08)
	s.Send.ThrottledMs = val(15000)
	v = judge(s, 100, lagRule{})
	if v.Status != "inconclusive" || len(v.Reasons) != 2 || v.Reasons[1] != note {
		t.Errorf("verdict = %s %q, want inconclusive ending in the throttle note", v.Status, v.Reasons)
	}
}

// Whichever rule on bytes fails a step (1: what didn't arrive in time, 2: what was sent late, 3: what was
// behind at the end), no reason excuses the cluster then. When none does, both of them do.
func TestJudgeAFailedStepIsNotExcused(t *testing.T) {
	const (
		large    = "900 of 100,000 records, with 82.0% of the bytes"
		late     = large + ", didn't arrive within 1 s of their send (at most 1% of the bytes may)"
		unreadBy = late + "; the cluster acknowledged 900 of them that Understudy never read"
		sentLate = "fell behind schedule with the large records: " + large + ", were sent more than 1 s late"
	)
	for _, c := range []struct {
		name    string
		large   lot
		edit    func(*Step)
		status  string
		reasons []string
	}{
		{"rule 1", lot{900, 50_000, false, tooLate}, func(s *Step) { s.Send.Delay.P99 = 1500 }, "fail",
			[]string{late, "fell behind schedule: sent 100000 of 100000 scheduled records, p99 send delay 1500 ms"}},
		{"rule 2, throttled", lot{900, 50_000, true, unread}, func(s *Step) { s.Send.ThrottledMs = val(3000) }, "fail",
			[]string{sentLate + "; a broker returned 3.0 s of throttle time in the window: a client quota or a cluster limit", unreadBy}},
		{"rule 2, slow acks", lot{900, 50_000, true, unread}, func(s *Step) { s.Send.Ack.P99 = 101 }, "fail", []string{sentLate, unreadBy}},
		{"rule 3", lot{900, 50_000, false, unread}, func(s *Step) { s.Send.BehindMs, s.Send.BehindTopic = 5_000, "payments-docs" }, "fail",
			[]string{"the cluster acknowledged records too slowly: at the window's end Understudy was 5.0 s behind on payments-docs (at most 1.6 s) because its buffer was full, and what it couldn't send is in no count", unreadBy}},
		{"none", lot{900, 50_000, true, unread}, func(*Step) {}, "inconclusive", []string{unreadBy + ", so Understudy itself may be the limit", sentLate + burst}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := counted(lot{99_100, 100, false, inTime}, c.large)
			c.edit(&s)
			if v := judge(s, 100, lagRule{}); v.Status != c.status || !slices.Equal(v.Reasons, c.reasons) {
				t.Errorf("%s, for\n%s\nwant %s, for\n%s", v.Status, strings.Join(v.Reasons, "\n"), c.status, strings.Join(c.reasons, "\n"))
			}
		})
	}
}

// Approach A: Understudy's own group's lag over a step's window. The base is a healthy
// step whose consumer kept up (growth 0, 100 behind, one commit interval explains 1000),
// judged with the group on and a growth limit of 0.
func TestJudgeStepLag(t *testing.T) {
	const (
		grew   = "consumer lag grew 120 records/min (limit 0), 3400 behind at the window's end (one commit interval explains 1000)"
		mayBe  = ": the cluster showed no sign of saturation, so Understudy's consumer may be the limit (its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores)"
		cnote  = "a broker returned 3.0 s of throttle time to Understudy's consumer: a client quota or a cluster limit"
		e2e    = "E2E p99 150.0 ms is over the 100 ms threshold"
		rebal  = "Understudy's consumer group rebalanced 2 times in the window"
		lagged = "consumer lag unknown (6 of 13 samples in the window; last: coordinator unavailable)"
	)
	growing := func(s *Step) { s.Consumer.LagGrowthPerMin, s.Consumer.LagLast = val(120), val(3400) }
	unknown := window.Value{Why: "6 of 13 samples in the window; last: coordinator unavailable"}
	cases := []struct {
		name    string
		edit    func(*Step, *lagRule)
		status  string
		reasons []string
	}{
		{"kept up", func(*Step, *lagRule) {}, "pass", nil},
		// Lag grew and the cluster showed nothing: Understudy's consumer may be the limit.
		{"grew, cluster healthy", func(s *Step, _ *lagRule) { growing(s) }, "inconclusive", []string{grew + mayBe}},
		// Equal to the limit passes, on both comparisons (R9: each row isolates one).
		{"growth at the limit", func(s *Step, r *lagRule) { growing(s); r.MaxGrowthPerMin = 120 }, "pass", nil},
		{"last at the allowance", func(s *Step, _ *lagRule) { growing(s); s.Consumer.LagLast = val(1000) }, "pass", nil},
		// A broker throttled the consumer for 5% of the 60 s window: held back, so it fails.
		{"held back at 5% of the window", func(s *Step, _ *lagRule) { growing(s); s.Consumer.ThrottledMs = val(3000) }, "fail",
			[]string{grew + ": " + cnote}},
		// The lag is judged last. Where it alone fails a step, today's reason for late records stays as it is.
		{"held back, and the records were sent late", func(s *Step, _ *lagRule) {
			growing(s)
			s.Consumer.ThrottledMs, s.Send.Delay.P99 = val(3000), 2500
		}, "fail", []string{grew + ": " + cnote, "fell behind schedule: sent 10000 of 10000 scheduled records, p99 send delay 2500 ms" + notTheCluster}},
		// Under 5% the throttle doesn't explain the lag: named last, the status unchanged.
		{"throttled under 5% of the window", func(s *Step, _ *lagRule) { growing(s); s.Consumer.ThrottledMs = val(2999) }, "inconclusive",
			[]string{grew + mayBe, cnote}},
		// Something else failed the step: the lag reason is plain, after it.
		{"grew and E2E failed", func(s *Step, _ *lagRule) { growing(s); s.E2E.E2E.P99 = 150 }, "fail", []string{e2e, grew}},
		{"lag unknown", func(s *Step, _ *lagRule) { s.Consumer.LagGrowthPerMin, s.Consumer.LagLast = unknown, unknown }, "inconclusive",
			[]string{lagged}},
		// Draining a backlog: the slope is negative, so lag didn't grow.
		{"draining", func(s *Step, _ *lagRule) { s.Consumer.LagGrowthPerMin, s.Consumer.LagLast = val(-500), val(5000) }, "pass", nil},
		// A measured 0 is no throttle: a step inconclusive for another reason names none.
		{"steal, consumer throttle 0", func(s *Step, _ *lagRule) { s.Nodes[0].Window.CPUSteal = val(0.10) }, "inconclusive",
			[]string{"host steal 10.0% on n: the host was contended, so this step says nothing about the platform"}},
		{"rebalanced", func(s *Step, _ *lagRule) { s.Consumer.Rebalances = 2 }, "inconclusive", []string{rebal}},
		// A rebalance stops the lag check: the growth isn't judged.
		{"rebalanced while growing", func(s *Step, _ *lagRule) { growing(s); s.Consumer.Rebalances = 2 }, "inconclusive", []string{rebal}},
		{"rebalanced, E2E failed", func(s *Step, _ *lagRule) { s.Consumer.Rebalances = 2; s.E2E.E2E.P99 = 150 }, "fail", []string{e2e, rebal}},
		// acks=0: the producer's throttle is unknown; the consumer's check doesn't read it.
		{"acks 0", func(s *Step, _ *lagRule) {
			growing(s)
			s.Send.ThrottledMs = window.Value{Why: "acks=0: no produce response carries a throttle"}
		}, "inconclusive", []string{grew + mayBe}},
		// The group is off: no lag check, and no consumer throttle named.
		{"rule off, growing", func(s *Step, r *lagRule) { growing(s); *r = lagRule{} }, "pass", nil},
		{"rule off, E2E failed, consumer throttled", func(s *Step, r *lagRule) {
			growing(s)
			s.Consumer.ThrottledMs = val(3000)
			s.E2E.E2E.P99 = 150
			*r = lagRule{}
		}, "fail", []string{e2e}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := healthy(1)
			s.Consumer = &StepConsumer{LagGrowthPerMin: val(0), LagLast: val(100), LagAllowance: 1000, ThrottledMs: val(0)}
			rule := lagRule{On: true, MaxGrowthPerMin: 0}
			c.edit(&s, &rule)
			v := judge(s, 100, rule)
			if v.Status != c.status || !slices.Equal(v.Reasons, c.reasons) {
				t.Errorf("verdict = %s %q\nwant %s %q", v.Status, v.Reasons, c.status, c.reasons)
			}
		})
	}
}

func TestThrottleAmount(t *testing.T) {
	for ms, want := range map[float64]string{0.4: "0 ms", 30: "30 ms", 999: "999 ms", 1000: "1.0 s", 4200: "4.2 s", 60000: "60.0 s"} {
		if got := throttleAmount(ms); got != want {
			t.Errorf("throttleAmount(%v) = %q, want %q", ms, got, want)
		}
	}
}

// A replay error, then a failed reset of Understudy's group, makes a step inconclusive
// with the exact reason; with neither, the step gets the judge's verdict.
func TestStepVerdict(t *testing.T) {
	judged := StepVerdict{Status: "fail", Reasons: []string{"E2E p99 250.0 ms is over the 200 ms threshold"}}
	serr, rerr := errors.New("source fetch failed"), errors.New("end offsets of [bench-a]: broker down")
	tests := []struct {
		name       string
		serr, rerr error
		want       StepVerdict
	}{
		{"replay error, before the reset's", serr, rerr,
			StepVerdict{Status: "inconclusive", Reasons: []string{"replay error: source fetch failed"}}},
		{"reset failed", nil, rerr,
			StepVerdict{Status: "inconclusive", Reasons: []string{"Understudy's consumer group couldn't start the step at the topics' end: end offsets of [bench-a]: broker down"}}},
		{"neither: judged", nil, nil, judged},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := stepVerdict(tc.serr, tc.rerr, judged)
			if got.Status != tc.want.Status || !slices.Equal(got.Reasons, tc.want.Reasons) {
				t.Errorf("verdict = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func stepWith(m float64, status string, refine bool) Step {
	return Step{Multiple: m, Refine: refine, Verdict: StepVerdict{Status: status}}
}

func TestNextMultiple(t *testing.T) {
	ms := []float64{1, 2, 3, 5}
	cases := []struct {
		name   string
		steps  []Step
		want   float64
		refine bool
		done   bool
	}{
		{"start", nil, 1, false, false},
		{"climb", []Step{stepWith(1, "pass", false)}, 2, false, false},
		{"all passed", []Step{stepWith(1, "pass", false), stepWith(2, "pass", false), stepWith(3, "pass", false), stepWith(5, "pass", false)}, 0, false, true},
		// 3 passed and 5 failed: halve the gap.
		{"first refine", []Step{stepWith(1, "pass", false), stepWith(2, "pass", false), stepWith(3, "pass", false), stepWith(5, "fail", false)}, 4, true, false},
		{"second refine after a pass", []Step{stepWith(1, "pass", false), stepWith(2, "pass", false), stepWith(3, "pass", false), stepWith(5, "fail", false), stepWith(4, "pass", true)}, 4.5, true, false},
		{"second refine after a fail", []Step{stepWith(1, "pass", false), stepWith(2, "pass", false), stepWith(3, "pass", false), stepWith(5, "fail", false), stepWith(4, "fail", true)}, 3.5, true, false},
		{"refine budget spent", []Step{stepWith(1, "pass", false), stepWith(2, "pass", false), stepWith(3, "pass", false), stepWith(5, "fail", false), stepWith(4, "fail", true), stepWith(3.5, "pass", true)}, 0, false, true},
		// Nothing above an inconclusive step can be trusted, and an unknown can't be bisected.
		{"inconclusive stops the ladder", []Step{stepWith(1, "pass", false), stepWith(2, "inconclusive", false)}, 0, false, true},
		{"inconclusive refine stops", []Step{stepWith(1, "pass", false), stepWith(2, "fail", false), stepWith(1.5, "inconclusive", true)}, 0, false, true},
		// Failing the first multiple: nothing passed to bisect from.
		{"first multiple fails", []Step{stepWith(1, "fail", false)}, 0, false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, refine, ok := nextMultiple(ms, 2, c.steps)
			if ok == c.done || (ok && (m != c.want || refine != c.refine)) {
				t.Errorf("nextMultiple = %v, refine %v, ok %v; want %v, refine %v, done %v", m, refine, ok, c.want, c.refine, c.done)
			}
		})
	}
	// Gaps narrower than 0.05x aren't worth a step.
	if _, _, ok := nextMultiple([]float64{1, 1.05}, 5, []Step{stepWith(1, "pass", false), stepWith(1.05, "fail", false)}); ok {
		t.Error("a 0.05x gap should not be refined")
	}
}

func TestCapacityAndVerdict(t *testing.T) {
	p99 := func(s Step, ms float64) Step { s.E2E.E2E = consume.Latency{OK: true, P99: ms}; return s }
	cases := []struct {
		name    string
		steps   []Step
		low, hi float64
		verdict string
	}{
		{"all passed", []Step{p99(stepWith(1, "pass", false), 8), p99(stepWith(5, "pass", false), 31.5)}, 5, 0,
			"✅ Sustains at least 5x the recorded window's rate: every step passed. p99 31.5 ms at 5x."},
		{"bracketed", []Step{p99(stepWith(3, "pass", false), 12), p99(stepWith(5, "fail", false), 400), p99(stepWith(4, "pass", true), 19.25), p99(stepWith(4.5, "fail", true), 300)}, 4, 4.5,
			"✅ Sustains 4x the recorded window's rate and fails at 4.5x. p99 19.2 ms at 4x."},
		{"first fails", []Step{{Multiple: 1, Verdict: StepVerdict{Status: "fail", Reasons: []string{"E2E p99 150.0 ms is over the 100 ms threshold"}}}}, 0, 1,
			"❌ Doesn't sustain 1x the recorded window's rate: E2E p99 150.0 ms is over the 100 ms threshold."},
		{"first inconclusive", []Step{{Multiple: 1, Verdict: StepVerdict{Status: "inconclusive", Reasons: []string{"no E2E was measured"}}}}, 0, 0,
			"⚠️ Inconclusive at 1x: no E2E was measured."},
		{"inconclusive after a pass", []Step{p99(stepWith(1, "pass", false), 8), {Multiple: 2, Verdict: StepVerdict{Status: "inconclusive", Reasons: []string{"host steal 8.0% on n: the host was contended"}}}}, 1, 0,
			"✅ Sustains 1x the recorded window's rate; 2x was inconclusive (host steal 8.0% on n: the host was contended). p99 8.0 ms at 1x."},
	}
	const tail = "A broker returned throttle time at "
	throttled := func(s Step) Step { s.Send.ThrottledMs = val(250); return s }
	cases = append(cases, []struct {
		name    string
		steps   []Step
		low, hi float64
		verdict string
	}{
		{"fails at a throttled step", []Step{p99(stepWith(2, "pass", false), 12), throttled(stepWith(3, "fail", false))}, 2, 3,
			"✅ Sustains 2x the recorded window's rate and fails at 3x. p99 12.0 ms at 2x. " + tail + "3x: a client quota or a cluster limit."},
		{"first fails, throttled", []Step{throttled(Step{Multiple: 1, Verdict: StepVerdict{Status: "fail", Reasons: []string{"E2E p99 150.0 ms is over the 100 ms threshold"}}})}, 0, 1,
			"❌ Doesn't sustain 1x the recorded window's rate: E2E p99 150.0 ms is over the 100 ms threshold. " + tail + "1x: a client quota or a cluster limit."},
		{"throttle of zero is not named", []Step{p99(stepWith(2, "pass", false), 12), func() Step { s := stepWith(3, "fail", false); s.Send.ThrottledMs = val(0); return s }()}, 2, 3,
			"✅ Sustains 2x the recorded window's rate and fails at 3x. p99 12.0 ms at 2x."},
	}...)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			lo, hi := capacity(c.steps)
			if lo != c.low || hi != c.hi {
				t.Errorf("capacity = [%v, %v), want [%v, %v)", lo, hi, c.low, c.hi)
			}
			if got := verdictLine(c.steps); got != c.verdict {
				t.Errorf("verdict:\n got %q\nwant %q", got, c.verdict)
			}
		})
	}
}
