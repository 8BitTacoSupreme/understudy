package run

import (
	"fmt"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// GroupE2E is Understudy's own group's E2E in a keep-up step's window, beside the observer's
// (Step.E2E), with the records acked during the step that it hadn't fetched by the step's end.
// Reported, never judged.
type GroupE2E struct {
	Members    int         `json:"members"`
	E2E        hdr.Latency `json:"e2e"`
	Missed     int64       `json:"missed"`
	CapReached bool        `json:"cap_reached"`
	Impossible int64       `json:"impossible"`
	Why        string      `json:"why"`
}

// stepGroupE2E summarizes the group's E2E over the window's whole seconds [from, to), as the
// observer's E2E is, with what the step's timing (gt) left. members is
// target.consumers.members: 0 is the group off.
func stepGroupE2E(members int, secs []consume.Second, from, to time.Time, gt replay.GroupTiming) GroupE2E {
	if members == 0 {
		return GroupE2E{Why: "Understudy's consumer group is off (target.consumers.members: 0)"}
	}
	a, z := fullSeconds(from, to)
	g := GroupE2E{Members: members, E2E: consume.Summarize(secs, a, z).E2E, Missed: gt.Missed, CapReached: gt.CapReached, Impossible: gt.Impossible}
	if !g.E2E.OK {
		g.Why = "the group read none of the window's records"
	}
	return g
}

// groupProgress is the group's part of a step's progress line.
func groupProgress(g GroupE2E) string {
	s := ", group E2E p99 " + p99String(g.E2E)
	if g.Missed > 0 {
		s += fmt.Sprintf(" (%d missed)", g.Missed)
	}
	return s
}

// groupSeconds is the group's E2E store's seconds (s.groupE2E.Seconds()), nil when the group is off.
func (s *session) groupSeconds() []consume.Second {
	if s.groupE2E == nil {
		return nil
	}
	return s.groupE2E.Seconds()
}
