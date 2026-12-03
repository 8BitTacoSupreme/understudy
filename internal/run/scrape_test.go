package run

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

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
