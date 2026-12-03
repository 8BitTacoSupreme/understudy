package window

import (
	"reflect"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/scrape"
)

// A run stores only what Needed keeps, so every window computed from the kept series must
// equal the window from the whole scrape. Real lab scrapes; the node fixture is used twice
// (no CPU time elapses, but identity, memory and the CPU list are all read).
func TestNeededKeepsWhatTheWindowsRead(t *testing.T) {
	topics := []string{"zbencher.m1.datagen"}
	keep := Needed(topics)
	a, b := fixture(t, "aio-broker-arm64-a.prom", 0), fixture(t, "aio-broker-arm64-b.prom", 10*time.Second)
	ka, kb := a.Keep(keep), b.Keep(keep)
	if got, want := BrokerWindow([]*scrape.Snapshot{ka, kb}, topics), BrokerWindow([]*scrape.Snapshot{a, b}, topics); !reflect.DeepEqual(got, want) {
		t.Errorf("broker window from the kept series:\n%+v\nfrom the whole scrape:\n%+v", got, want)
	}
	gotF, gotM := BrokerCoverage(ka, topics)
	wantF, wantM := BrokerCoverage(a, topics)
	if !reflect.DeepEqual(gotF, wantF) || !reflect.DeepEqual(gotM, wantM) {
		t.Errorf("coverage from the kept series: found %v missing %v; from the whole scrape: found %v missing %v", gotF, gotM, wantF, wantM)
	}
	n1, n2 := fixture(t, "aio-node-arm64.prom", 0), fixture(t, "aio-node-arm64.prom", 10*time.Second)
	kn1, kn2 := n1.Keep(keep), n2.Keep(keep)
	if got, want := NodeWindow([]*scrape.Snapshot{kn1, kn2}), NodeWindow([]*scrape.Snapshot{n1, n2}); !reflect.DeepEqual(got, want) {
		t.Errorf("node window from the kept series:\n%+v\nfrom the whole scrape:\n%+v", got, want)
	}

	// What it drops: series no window reads, and other topics' series.
	drops := []struct {
		s      *scrape.Snapshot
		name   string
		labels []string
	}{
		{a, "kafka_server_brokertopicmetrics_oneminuterate", []string{"name", "BytesInPerSec"}},
		{a, topicMetrics, []string{"name", "BytesInPerSec", "topic", "_schemas"}},
	}
	for _, d := range drops {
		if _, ok := d.s.Get(d.name, d.labels...); !ok {
			t.Fatalf("fixture lacks %s%v", d.name, d.labels)
		}
		if _, ok := d.s.Keep(keep).Get(d.name, d.labels...); ok {
			t.Errorf("kept %s%v, which no window reads", d.name, d.labels)
		}
	}
	n := 0
	n1.Each("node_network_receive_bytes_total", func(scrape.Sample) { n++ })
	if n == 0 {
		t.Fatal("node fixture lacks node_network_receive_bytes_total")
	}
	kn1.Each("node_network_receive_bytes_total", func(scrape.Sample) { t.Error("kept node_network_receive_bytes_total") })
	// These fixtures keep 105 of 702 broker and 148 of 1,837 node series. The lab broker
	// with 942 leftover topics kept 108 of 22,917: the per-topic part no longer grows.
	if len(ka.Samples)*5 > len(a.Samples) || len(kn1.Samples)*5 > len(n1.Samples) {
		t.Errorf("kept %d of %d broker and %d of %d node series, want under a fifth", len(ka.Samples), len(a.Samples), len(kn1.Samples), len(n1.Samples))
	}
}
