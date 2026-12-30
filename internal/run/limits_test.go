package run

import "testing"

// report.html states these limits for every folder that this build can read, and run.json doesn't
// hold them. So a change here needs a new schema version: without one, the page would say that an
// older run was judged by limits it never had.
func TestFixedLimits(t *testing.T) {
	want := Limits{MinIdle: 0.20, KeptSchedule: 0.99, MaxDelayMs: 1000, MinMatched: 0.99, MaxSteal: 0.05, MaxLateBytes: 0.01, MaxLateMs: 1000}
	if got := FixedLimits(); got != want {
		t.Errorf("FixedLimits() = %+v, want %+v", got, want)
	}

	// 1,000,000 bytes, of which n records of 1,000 are missing, and one of these is left out.
	missing := func(n int64, late bool, got int) func(*Step) {
		return func(s *Step) {
			*s = counted(lot{9_880, 100, false, inTime}, lot{12 - n, 1000, false, inTime}, lot{n, 1000, late, got})
		}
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
		{"1% of the bytes not in time", missing(11, false, tooLate), "pass"},
		{"one record more not in time", missing(12, false, tooLate), "fail"},
		{"1% of the bytes sent late", missing(11, true, inTime), "pass"},
		{"one record more sent late", missing(12, true, inTime), "inconclusive"},
		{"1.6 s behind at the end of 60 s", func(s *Step) { s.Send.BehindMs = 1600 }, "pass"},
		{"1.601 s behind at the end of 60 s", func(s *Step) { s.Send.BehindMs = 1601 }, "fail"},
	} {
		s := healthy(1)
		c.edit(&s)
		if got := judge(s, 100, lagRule{}); got.Status != c.want {
			t.Errorf("%s: judge says %s %q, want %s", c.name, got.Status, got.Reasons, c.want)
		}
	}
}
