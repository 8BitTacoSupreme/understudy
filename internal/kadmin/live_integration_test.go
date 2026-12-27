//go:build integration

package kadmin

// Against the M1 lab (bash lab/aio/up.sh):
//
//	make it-aio
//
// Expected values are what `kafka-configs --describe --all` and `kafka-topics --describe`
// showed on that lab (2026-11-29).

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func liveClient(t *testing.T) (*kgo.Client, *kadm.Client) {
	t.Helper()
	seeds := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if seeds == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(seeds, ",")...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl, kadm.NewClient(cl)
}

func TestLiveDescribeAndTunings(t *testing.T) {
	cl, adm := liveClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c, err := Describe(ctx, adm, []string{"understudy.m1.datagen"})
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Brokers) != 1 || c.Brokers[0].ID != 1 || c.ClusterID == "" {
		t.Errorf("cluster = %+v", c)
	}
	tp := c.Topics[0]
	if len(tp.Partitions) != 6 || tp.ReplicationFactor != 1 {
		t.Errorf("topic = %+v, want 6 partitions RF 1 (lab/aio/up.sh)", tp)
	}
	md, err := adm.Metadata(ctx, "understudy.m1.datagen")
	if err != nil {
		t.Fatal(err)
	}
	if want := md.Topics["understudy.m1.datagen"].ID.String(); tp.ID != want || tp.ID == (kadm.TopicID{}).String() {
		t.Errorf("topic ID = %q, want the metadata's %q, and not the zero ID", tp.ID, want)
	}

	if _, err := Describe(ctx, adm, []string{"understudy.no.such.topic"}); err == nil {
		t.Error("a missing topic was not an error")
	}

	rcs, err := adm.DescribeBrokerConfigs(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	tun, err := Tunings("broker", rcs)
	if err != nil {
		t.Fatal(err)
	}
	find := func(k string) Tuning {
		for _, x := range tun {
			if x.Key == k {
				return x
			}
		}
		t.Fatalf("no tuning %s", k)
		return Tuning{}
	}
	if m := find("metric.reporters"); m.Source != "STATIC_BROKER_CONFIG" || m.Value != "org.apache.kafka.common.metrics.JmxReporter" {
		t.Errorf("metric.reporters = %+v (the overlay sets it statically)", m)
	}
	if m := find("min.insync.replicas"); m.Source != "DYNAMIC_DEFAULT_BROKER_CONFIG" {
		t.Errorf("min.insync.replicas = %+v", m)
	}

	rtt, err := RTTFloor(ctx, cl, 1, 20)
	if err != nil {
		t.Fatal(err)
	}
	// Local Docker port-forward: well under 50 ms, and a real round trip is never zero.
	if rtt <= 0 || rtt > 50*time.Millisecond {
		t.Errorf("RTT floor = %v", rtt)
	}
	t.Logf("RTT floor to broker 1: %v", rtt)
}
