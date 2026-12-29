package run

import "testing"

// report.html states these limits for every folder that this build can read, and run.json doesn't
// hold them. So a change here needs a new schema version: without one, the page would say that an
// older run was judged by limits it never had.
func TestFixedLimits(t *testing.T) {
	want := Limits{MinIdle: 0.20, KeptSchedule: 0.99, MaxDelayMs: 1000, MinMatched: 0.99, MaxSteal: 0.05}
	if got := FixedLimits(); got != want {
		t.Errorf("FixedLimits() = %+v, want %+v", got, want)
	}

	// What judge does at each limit and just over it. The three limits that are "none" are only here.
	for _, c := range []struct {
		name string
		edit func(*Step)
		want string
	}{
		{"nothing changed", func(*Step) {}, "pass"},
		{"idle 0.20", func(s *Step) { s.Brokers[0].Window.RequestHandlerIdle = val(0.20) }, "pass"},
		{"idle 0.1999", func(s *Step) { s.Brokers[0].Window.RequestHandlerIdle = val(0.1999) }, "fail"},
		{"1 under-replicated partition", func(s *Step) { s.Brokers[0].Window.UnderReplicatedMax = val(1) }, "fail"},
		{"1 ISR shrink", func(s *Step) { s.Brokers[0].Window.ISRShrinks = val(1) }, "fail"},
		{"1 failed send", func(s *Step) { s.Send.Failed = 1 }, "fail"},
		{"9900 of 10000 acknowledged", func(s *Step) { s.Send.Acked = 9900 }, "pass"},
		{"9899 of 10000 acknowledged", func(s *Step) { s.Send.Acked = 9899 }, "fail"},
		{"9900 of 10000 sent", func(s *Step) { s.Send.Sent = 9900 }, "pass"},
		{"9899 of 10000 sent", func(s *Step) { s.Send.Sent = 9899 }, "inconclusive"},
		{"p99 send delay 1000 ms", func(s *Step) { s.Send.Delay.P99 = 1000 }, "pass"},
		{"p99 send delay 1001 ms", func(s *Step) { s.Send.Delay.P99 = 1001 }, "inconclusive"},
		{"9900 of 10000 matched", func(s *Step) { s.E2E.E2E.N = 9900 }, "pass"},
		{"9899 of 10000 matched", func(s *Step) { s.E2E.E2E.N = 9899 }, "inconclusive"},
		{"steal 0.05", func(s *Step) { s.Nodes[0].Window.CPUSteal = val(0.05) }, "pass"},
		{"steal 0.0501", func(s *Step) { s.Nodes[0].Window.CPUSteal = val(0.0501) }, "inconclusive"},
	} {
		s := healthy(1)
		c.edit(&s)
		if got := judge(s, 100, lagRule{}); got.Status != c.want {
			t.Errorf("%s: judge says %s %q, want %s", c.name, got.Status, got.Reasons, c.want)
		}
	}
}
