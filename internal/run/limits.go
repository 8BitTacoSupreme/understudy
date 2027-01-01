package run

import "github.com/8BitTacoSupreme/understudy/internal/replay"

// Limits are the limits that every keep-up step is judged by and that no config changes. run.json
// doesn't hold them, so report.html takes them from here. The three limits in judge that are "none
// at all" (failed sends, under-replicated partitions, ISR shrinks) have no number to return.
type Limits struct {
	MinIdle      float64 // the least share of time a broker's request handlers may be idle
	KeptSchedule float64 // the least share of the due records that must be sent, and acknowledged
	MaxDelayMs   float64 // the highest p99 send delay
	MinMatched   float64 // the least share of the acknowledged records that must be read back
	MaxSteal     float64 // the most CPU time a host may lose to other machines
	MaxLateBytes float64 // the most of the bytes that may be sent late, and the most that may arrive late or never
	MaxLateMs    float64 // how late that is, or thresholds.p99Ms for their arrival where that is longer
}

// FixedLimits is what judge uses.
func FixedLimits() Limits {
	return Limits{MinIdle: minRequestHandlerIdle, KeptSchedule: keptSchedule, MaxDelayMs: maxSendDelayMs, MinMatched: minMatched, MaxSteal: maxSteal,
		MaxLateBytes: maxLateBytes, MaxLateMs: float64(replay.LateAfter.Milliseconds())}
}
