package run

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

// shadowConditionsConfig is a shadow config with that source.conditions body (as
// conditionsConfig's), loaded as a run gets it. The target lab is in rack-a and the source
// prod, which the tail dials, in rack-b. Its own step is 20 minutes.
func shadowConditionsConfig(t *testing.T, conditions, multiples string) *config.Config {
	t.Helper()
	block := ""
	if conditions != "" {
		block = "  conditions:" + conditions + "\n"
	}
	body := `version: 1
name: shadow-conditions
source:
  mode: shadow
  cluster: prod
  topics:
    - name: payments
      replayAs: bench.payments
` + block + `clusters:
  lab:
    bootstrap: localhost:9092
    rack: rack-a
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
  prod:
    bootstrap: localhost:9093
    rack: rack-b
    security:
      protocol: PLAINTEXT
target:
  cluster: lab
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
tests:
  keepUp:
    multiples: ` + multiples + `
    stepMinutes: 20
  catchUp:
    enabled: false
  noLoss:
    enabled: false
`
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatalf("Load must accept every config these tests use: %v", err)
	}
	return cfg
}

func listed(topic string, offsets ...int64) kadm.ListedOffsets {
	out := kadm.ListedOffsets{topic: {}}
	for p, o := range offsets {
		out[topic][int32(p)] = kadm.ListedOffset{Topic: topic, Partition: int32(p), Offset: o}
	}
	return out
}

func TestArrivalRate(t *testing.T) {
	withErr := listed("t", 100, 200)
	withErr["t"][1] = kadm.ListedOffset{Topic: "t", Partition: 1, Offset: -1, Err: errors.New("NOT_LEADER_FOR_PARTITION")}
	missing := listed("t", 150)
	for _, c := range []struct {
		name          string
		before, after kadm.ListedOffsets
		want          float64
		err           string
	}{
		{"growth over 10 s, summed over partitions", listed("t", 100, 200), listed("t", 150, 260), 11, ""},
		{"equal offsets", listed("t", 100, 200), listed("t", 100, 200), 0, ""},
		// A truncated log must not read as negative arrivals.
		{"a truncated partition counts as 0", listed("t", 100, 200), listed("t", 40, 260), 6, ""},
		{"an error in after", listed("t", 100, 200), withErr, 0, "t[1]"},
		{"an error in before", withErr, listed("t", 150, 260), 0, "t[1]"},
		{"a partition missing from after", listed("t", 100, 200), missing, 0, "t[1]"},
	} {
		got, err := arrivalRate(c.before, c.after, 10*time.Second)
		switch {
		case c.err == "" && err != nil:
			t.Errorf("%s: error = %v", c.name, err)
		case c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)):
			t.Errorf("%s: error = %v, want one containing %q", c.name, err, c.err)
		case got != c.want:
			t.Errorf("%s: rate = %v, want %v", c.name, got, c.want)
		}
	}
	// The division is by the sample's seconds, not by a fixed 10.
	if got, err := arrivalRate(listed("t", 0), listed("t", 100), 4*time.Second); err != nil || got != 25 {
		t.Errorf("100 records over 4s = %v, %v, want 25", got, err)
	}
}

func TestRackCheck(t *testing.T) {
	brokers := []kadmin.Broker{{ID: 11, Rack: "rack-11"}, {ID: 12, Rack: "rack-12"}, {ID: 13, Rack: "rack-13"}}
	aware := map[int32]string{
		11: "org.apache.kafka.common.replica.RackAwareReplicaSelector",
		12: "org.apache.kafka.common.replica.RackAwareReplicaSelector",
		13: "org.apache.kafka.common.replica.RackAwareReplicaSelector",
	}
	const rackAware = "org.apache.kafka.common.replica.RackAwareReplicaSelector"
	for _, c := range []struct {
		name, rack         string
		brokers            []kadmin.Broker
		selectors          map[int32]string
		wantStatus, detail string
	}{
		{"no rack: no check", "", brokers, aware, "", ""},
		{"all selectors rack-aware", "rack-12", brokers, aware, "pass",
			`brokers [12] are in rack "rack-12"; replica.selector.class ` + rackAware + ` on brokers [11 12 13]`},
		{"selectors unreadable", "rack-12", brokers, nil, "pass", `brokers [12] are in rack "rack-12"`},
		{"two groups, sorted, unset spelled out", "rack-11", brokers, map[int32]string{11: "", 12: "x.Y"}, "pass",
			`brokers [11] are in rack "rack-11"; replica.selector.class unset on brokers [11]; replica.selector.class x.Y on brokers [12]`},
		{"(null) reads unset, with the unset", "rack-13", brokers, map[int32]string{13: "(null)", 11: "", 12: ""}, "pass",
			`brokers [13] are in rack "rack-13"; replica.selector.class unset on brokers [11 12 13]`},
		{"two brokers in the rack", "rack-a", []kadmin.Broker{{ID: 2, Rack: "rack-a"}, {ID: 1, Rack: "rack-a"}}, nil, "pass",
			`brokers [1 2] are in rack "rack-a"`},
		{"an unknown rack", "rack-9", brokers, aware, "warn",
			`no source broker reports rack "rack-9" (racks [rack-11 rack-12 rack-13]): each partition's leader serves the tail`},
		{"racks sorted and distinct", "rack-9", []kadmin.Broker{{ID: 1, Rack: "b"}, {ID: 2, Rack: "a"}, {ID: 3, Rack: "b"}}, nil, "warn",
			`no source broker reports rack "rack-9" (racks [a b]): each partition's leader serves the tail`},
		{"a broker with no rack isn't a rack", "rack-9", []kadmin.Broker{{ID: 1}, {ID: 2, Rack: "a"}}, nil, "warn",
			`no source broker reports rack "rack-9" (racks [a]): each partition's leader serves the tail`},
		{"brokers with no racks", "rack-9", []kadmin.Broker{{ID: 1}, {ID: 2}}, nil, "warn",
			`no source broker reports rack "rack-9" (racks []): each partition's leader serves the tail`},
	} {
		status, detail := rackCheck(c.rack, c.brokers, c.selectors)
		if status != c.wantStatus || detail != c.detail {
			t.Errorf("%s: rackCheck = (%q, %q)\nwant (%q, %q)", c.name, status, detail, c.wantStatus, c.detail)
		}
	}
}

// selectorClasses reads each broker's replica.selector.class out of DescribeBrokerConfigs: a
// null or missing value is "", and a broker whose config didn't load is left out.
func TestSelectorClasses(t *testing.T) {
	class := "org.apache.kafka.common.replica.RackAwareReplicaSelector"
	cfg := func(key string, v *string) []kadm.Config {
		return []kadm.Config{{Key: "log.dirs"}, {Key: key, Value: v}}
	}
	rcs := kadm.ResourceConfigs{
		{Name: "11", Configs: cfg("replica.selector.class", &class)},
		{Name: "12", Configs: cfg("replica.selector.class", nil)},
		{Name: "13", Configs: cfg("log.retention.hours", &class)}, // no selector key at all
		{Name: "14", Configs: cfg("replica.selector.class", &class), Err: errors.New("BROKER_NOT_AVAILABLE")},
		{Name: "controller", Configs: cfg("replica.selector.class", &class)},
	}
	want := map[int32]string{11: class, 12: "", 13: ""}
	got := selectorClasses(rcs)
	if len(got) != len(want) {
		t.Fatalf("selectorClasses = %v, want %v", got, want)
	}
	for id, w := range want {
		if g, ok := got[id]; !ok || g != w {
			t.Errorf("broker %d: selector = %q (present %t), want %q", id, g, ok, w)
		}
	}
}

// Review Focus 1: the tail dials source.cluster, so it sends that cluster's rack, not the
// target's. (Shadow requires source.cluster, so there is no defaulted case.)
func TestTailRackIsTheSourceClusters(t *testing.T) {
	cfg := shadowConditionsConfig(t, "", "[1]")
	if cfg.Target.Cluster != "lab" || cfg.Clusters["lab"].Rack != "rack-a" {
		t.Fatalf("the fixture's target = %q in rack %q, want lab in rack-a", cfg.Target.Cluster, cfg.Clusters["lab"].Rack)
	}
	if got := tailRack(cfg); got != "rack-b" {
		t.Errorf("tailRack = %q, want the source cluster prod's rack-b", got)
	}
}
