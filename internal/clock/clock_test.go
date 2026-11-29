package clock

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/beevik/ntp"
)

// resp builds a response that passes ntp's Validate (stratum 1, synchronized, recent).
func resp(offset, rtt time.Duration) *ntp.Response {
	return &ntp.Response{
		ClockOffset:    offset,
		RTT:            rtt,
		Stratum:        1,
		RootDelay:      0,
		RootDispersion: 0,
		RootDistance:   500 * time.Microsecond,
		ReferenceTime:  time.Now(),
		Time:           time.Now(),
		Leap:           ntp.LeapNoWarning,
	}
}

func TestMeasureNTPKeepsLowestRTT(t *testing.T) {
	seq := []*ntp.Response{resp(3*time.Millisecond, 40*time.Millisecond), resp(1*time.Millisecond, 10*time.Millisecond), resp(9*time.Millisecond, 90*time.Millisecond)}
	i := 0
	got := MeasureNTP("srv", 3, func(string) (*ntp.Response, error) { r := seq[i]; i++; return r, nil })
	if got.Err != "" {
		t.Fatal(got.Err)
	}
	// The 10 ms RTT sample wins: offset 1 ms, bound 10/2 + 0.5 = 5.5 ms.
	if got.OffsetMs != 1 || got.RTTMs != 10 || got.ErrorBoundMs != 5.5 {
		t.Errorf("got %+v", got)
	}
}

func TestMeasureNTPReportsFailureInsteadOfZero(t *testing.T) {
	got := MeasureNTP("srv", 2, func(string) (*ntp.Response, error) { return nil, errors.New("udp blocked") })
	if got.Err == "" || !strings.Contains(got.Err, "udp blocked") {
		t.Errorf("Err = %q", got.Err)
	}
	// An unsynchronised server fails Validate and must not be used.
	bad := resp(0, time.Millisecond)
	bad.Leap = ntp.LeapNotInSync
	got = MeasureNTP("srv", 1, func(string) (*ntp.Response, error) { return bad, nil })
	if got.Err == "" {
		t.Errorf("an unsynchronised server was accepted: %+v", got)
	}
}

func TestAssess(t *testing.T) {
	good := NTP{Server: "s", OffsetMs: 0.4, ErrorBoundMs: 0.5}
	if e := Assess("observer-host", good, 2); e.Status != "single-clock" || !e.Gateable {
		t.Errorf("observer-host: %+v", e)
	}
	e := Assess("broker-host", good, 2)
	if e.Status != "cross-clock" || e.Gateable || !strings.Contains(e.Detail, "0.40 ± 0.50") {
		t.Errorf("broker-host: %+v", e)
	}
	e = Assess("elsewhere", NTP{Server: "s", OffsetMs: -1.8, ErrorBoundMs: 0.5}, 2)
	if !strings.Contains(e.Detail, "beyond max_ntp_skew_ms") {
		t.Errorf("|offset|+bound = 2.3 > 2 was not flagged: %+v", e)
	}
	e = Assess("unknown", NTP{Server: "s", Err: "timeout"}, 2)
	if !strings.Contains(e.Detail, "unknown (timeout)") {
		t.Errorf("NTP failure not reported: %+v", e)
	}
}

func TestInBand(t *testing.T) {
	single := Assess("observer-host", NTP{}, 2)
	if e := InBand(single, 1.2, 0, 0.3); !e.Gateable || e.Status != "single-clock" {
		t.Errorf("healthy single clock failed: %+v", e)
	}
	if e := InBand(single, 1.2, 3, 0.3); e.Gateable || !strings.Contains(e.Detail, "3 records arrived before") {
		t.Errorf("negative E2E not caught: %+v", e)
	}
	// RTT floor 40 ms (WAN): a 12 ms minimum E2E is below 20 ms, physically impossible.
	if e := InBand(single, 12, 0, 40); e.Gateable || !strings.Contains(e.Detail, "below half the RTT floor") {
		t.Errorf("sub-RTT minimum not caught: %+v", e)
	}
	cross := Assess("broker-host", NTP{}, 2)
	if e := InBand(cross, -5, 9, 40); e.Status != "cross-clock" || e.Gateable {
		t.Errorf("cross-clock must pass through unchanged and ungated: %+v", e)
	}
}
