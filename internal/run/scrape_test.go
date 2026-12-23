package run

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// RS-T8a: a scrape grid starts on the next whole second, so every tick (its start plus k
// whole-second ScrapeIntervals) falls on one, as the observer's seconds do: reconcile's
// observer and broker spans are then the same time. A tick carries its scheduled time, not
// when it fired.
func TestScrapeTicksFallOnWholeSeconds(t *testing.T) {
	base := time.Date(2026, 12, 22, 12, 0, 7, 0, time.UTC)
	for _, now := range []time.Time{base, base.Add(time.Nanosecond), base.Add(500 * time.Millisecond), base.Add(time.Second - time.Nanosecond)} {
		if got, want := gridStart(now), base.Add(time.Second); !got.Equal(want) {
			t.Errorf("gridStart(%s) = %s; want %s, the next whole second", now.Format(time.RFC3339Nano), got.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
		}
	}
	if config.ScrapeInterval%time.Second != 0 {
		t.Fatalf("ScrapeInterval %v isn't whole seconds: the ticks after the first would fall off them", config.ScrapeInterval)
	}
	e := &engine{} // no endpoints and no lag: each tick is its time alone
	sc := e.startScraper(context.Background(), gridStart(time.Now()), nil)
	for deadline := time.Now().Add(3 * time.Second); len(sc.ticks()) == 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	sc.stop()
	ticks := sc.ticks()
	if len(ticks) == 0 {
		t.Fatal("the scraper ticked no time in 3 s; its first tick is at most 1 s away")
	}
	for _, tk := range ticks {
		if tk.At.Nanosecond() != 0 {
			t.Errorf("a tick at %s; want it on a whole second", tk.At.Format(time.RFC3339Nano))
		}
	}
}

// A run holds every scrape until it ends, so it stores only what its analysis reads. With
// 942 leftover topics on the lab, each JMX scrape was 3.1 MB and a ladder ran out of memory.
func TestScrapeAllStoresOnlyWhatTheAnalysisReads(t *testing.T) {
	body := `kafka_server_brokertopicmetrics_count{name="BytesInPerSec",topic="mine"} 10
kafka_server_brokertopicmetrics_count{name="BytesInPerSec",topic="someone.else"} 20
kafka_server_brokertopicmetrics_oneminuterate{name="BytesInPerSec",topic="mine"} 1.5
`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprint(w, body)
	}))
	defer srv.Close()
	e := &engine{http: srv.Client(), topics: []string{"mine"}}
	snaps := e.scrapeAll(context.Background(), []string{srv.URL})
	if len(snaps) != 1 || snaps[0].Err != "" {
		t.Fatalf("scrape: %+v", snaps)
	}
	s := snaps[0]
	if _, ok := s.Get("kafka_server_brokertopicmetrics_count", "name", "BytesInPerSec", "topic", "mine"); !ok || len(s.Samples) != 1 {
		t.Errorf("stored %d series %+v, want only the run topic's BytesIn count", len(s.Samples), s.Samples)
	}
}
