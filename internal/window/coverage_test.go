package window

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestBrokerCoverageOnTheLabScrape(t *testing.T) {
	// A real scrape with telemetry/kafka-broker-rules.yaml: every expected series is there.
	// The fixture's traffic topic is zbencher.m1.datagen (captured before the rename).
	s := fixture(t, "aio-broker-arm64-b.prom", 0)
	found, missing := BrokerCoverage(s, []string{"zbencher.m1.datagen"})
	if len(missing) != 0 {
		t.Errorf("missing on a scrape made with Understudy's rules: %v", missing)
	}
	if want := len(brokerSeries) + 1; len(found) != want { // + one per-topic series
		t.Errorf("found %d, want %d: %v", len(found), want, found)
	}
}

func TestBrokerCoverageReportsWhatIsMissing(t *testing.T) {
	// Another rules file's naming (CFK/cp-ansible style): none of our names match.
	other := snap(t, `kafka_server_brokertopicmetrics_bytesinpersec{topic="t"} 5`+"\n"+
		`kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_total 9`+"\n", 0)
	found, missing := BrokerCoverage(other, []string{"t"})
	if len(found) != 0 || len(missing) != len(brokerSeries)+1 {
		t.Fatalf("found %v, missing %d", found, len(missing))
	}
	if !strings.Contains(strings.Join(missing, ";"), "bytes in, topic t") {
		t.Errorf("per-topic series not named in missing: %v", missing)
	}

	// One series gone from an otherwise complete scrape is named, the rest are found.
	partial := snap(t, strings.Join([]string{
		`kafka_server_brokertopicmetrics_count{name="BytesInPerSec"} 1`,
		`kafka_server_kafkarequesthandlerpool_count{name="RequestHandlerAvgIdlePercent"} 1`, // aggregate pool also counts
	}, "\n")+"\n", time.Second)
	found, missing = BrokerCoverage(partial, nil)
	if len(found) != 2 {
		t.Errorf("found = %v, want bytes in and request-handler idle", found)
	}
	for _, m := range missing {
		if strings.HasPrefix(m, "bytes in (") || strings.HasPrefix(m, "request-handler idle") {
			t.Errorf("%q reported missing but is present", m)
		}
	}
}

// The series a 1x step is judged by are among those BrokerCoverage names, so a run without a ladder
// can refuse an exporter that lacks one before it sends anything.
func TestJudgedIsWhatAStepCantPassWithout(t *testing.T) {
	want := []string{"request-handler idle (RequestHandlerAvgIdlePercent)", "under-replicated partitions", "ISR shrinks (IsrShrinksPerSec)"}
	_, missing := BrokerCoverage(snap(t, "up 1\n", 0), []string{"t"})
	if got := Judged(missing); !slices.Equal(got, want) {
		t.Errorf("with every series missing: %q, want %q", got, want)
	}
	_, missing = BrokerCoverage(fixture(t, "aio-broker-arm64-b.prom", 0), []string{"no-such-topic"})
	if got := Judged(missing); len(missing) != 1 || got != nil {
		t.Errorf("with %q missing: %q, want nothing: only the topic's bytes are missing", missing, got)
	}
}
