// Package clock decides what an E2E latency number can claim. With one clock stamping and
// receiving (ADR-0003) there is no skew; otherwise the observer's NTP offset is recorded,
// the generator's clock is unknown in M1, and the number is reported but never gates.
package clock

import (
	"fmt"
	"math"
	"time"

	"github.com/beevik/ntp"
)

// NTP is the observer's offset against a time server, from the lowest-RTT of several
// queries (the sample least distorted by queueing).
type NTP struct {
	Server string `json:"server"`
	// OffsetMs is how far the local clock is behind the server (beevik/ntp ClockOffset:
	// add it to local time to get server time).
	OffsetMs float64 `json:"offset_ms"`
	// ErrorBoundMs is RTT/2 (path asymmetry can't be seen) plus the server's root distance.
	ErrorBoundMs float64 `json:"error_bound_ms"`
	RTTMs        float64 `json:"rtt_ms"`
	Stratum      int     `json:"stratum"`
	Err          string  `json:"err,omitempty"`
}

// Query is ntp.Query; tests replace it.
type Query func(server string) (*ntp.Response, error)

// MeasureNTP queries server n times and keeps the lowest-RTT valid response.
func MeasureNTP(server string, n int, q Query) NTP {
	out := NTP{Server: server}
	var best *ntp.Response
	var lastErr error
	for i := 0; i < n; i++ {
		r, err := q(server)
		if err == nil {
			err = r.Validate()
		}
		if err != nil {
			lastErr = err
			continue
		}
		if best == nil || r.RTT < best.RTT {
			best = r
		}
	}
	if best == nil {
		out.Err = fmt.Sprintf("no valid response from %s: %v", server, lastErr)
		return out
	}
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	out.OffsetMs = ms(best.ClockOffset)
	out.RTTMs = ms(best.RTT)
	out.ErrorBoundMs = ms(best.RTT)/2 + ms(best.RootDistance)
	out.Stratum = int(best.Stratum)
	return out
}

// E2E says what the passive E2E number is worth.
type E2E struct {
	// Status: single-clock (generator on the observer host), or cross-clock (the
	// generator's clock is unknown in M1, so the number carries an unknown offset).
	Status string `json:"status"`
	// Gateable is whether the number may gate a step or feed a ratio.
	Gateable bool   `json:"gateable"`
	Detail   string `json:"detail"`
}

// Assess applies ADR-0003 to the declared generator placement.
func Assess(generatorPlacement string, obs NTP, maxSkewMs float64) E2E {
	if generatorPlacement == "observer-host" {
		return E2E{
			Status:   "single-clock",
			Gateable: true,
			Detail:   "generator declared on the observer host: one clock stamps and receives (checked in band after the run)",
		}
	}
	d := fmt.Sprintf("generator is %s, so CreateTime comes from another clock that M1 does not measure", generatorPlacement)
	switch {
	case obs.Err != "":
		d += "; the observer's own NTP offset is unknown (" + obs.Err + ")"
	case math.Abs(obs.OffsetMs)+obs.ErrorBoundMs > maxSkewMs:
		d += fmt.Sprintf("; the observer alone is %.2f ± %.2f ms off %s, beyond max_ntp_skew_ms %.1f",
			obs.OffsetMs, obs.ErrorBoundMs, obs.Server, maxSkewMs)
	default:
		d += fmt.Sprintf("; observer offset %.2f ± %.2f ms against %s", obs.OffsetMs, obs.ErrorBoundMs, obs.Server)
	}
	return E2E{Status: "cross-clock", Gateable: false, Detail: d}
}

// InBand checks a single-clock claim against physics after the run. With one clock the
// fetch leg alone takes about half the round trip, so a minimum E2E below RTT/2, or any
// negative E2E, means CreateTime came from a clock running ahead of the observer's. The
// check is one-sided: a generator clock running behind only inflates E2E and can't be
// seen here.
func InBand(e E2E, minE2EMs float64, negatives int64, rttFloorMs float64) E2E {
	if e.Status != "single-clock" {
		return e
	}
	switch {
	case negatives > 0:
		e.Gateable = false
		e.Status = "single-clock-failed"
		e.Detail = fmt.Sprintf("%d records arrived before their CreateTime: the generator's clock is ahead of the observer's, so this is not one clock", negatives)
	case minE2EMs < rttFloorMs/2:
		e.Gateable = false
		e.Status = "single-clock-failed"
		e.Detail = fmt.Sprintf("minimum E2E %.3f ms is below half the RTT floor (%.3f ms): CreateTime is not from the observer's clock", minE2EMs, rttFloorMs/2)
	default:
		e.Detail = fmt.Sprintf("one clock: minimum E2E %.3f ms ≥ RTT floor/2 %.3f ms, no negative values", minE2EMs, rttFloorMs/2)
	}
	return e
}

// DefaultQuery is the production NTP query.
var DefaultQuery Query = ntp.Query
