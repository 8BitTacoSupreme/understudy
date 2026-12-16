//go:build integration

package run

// Lag sampling against the M1 lab (make it-aio): an observed group's committed lag lands in
// the time series, and sampling it never moves its commits.

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// commitedAtZero makes group a group with offset 0 committed on every partition of topic,
// removes it in t.Cleanup, and returns its commits.
func commitedAtZero(t *testing.T, topic, group string) map[int32]int64 {
	t.Helper()
	kc, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")), kgo.ClientID("understudy-it-lag-seed"))
	if err != nil {
		t.Fatal(err)
	}
	adm := kadm.NewClient(kc)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		adm.DeleteGroups(ctx, group)
		kc.Close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	td, err := adm.ListTopics(ctx, topic)
	if err != nil || td[topic].Err != nil {
		t.Fatalf("list %s: %v %v", topic, err, td[topic].Err)
	}
	var offs kadm.Offsets
	for p := range td[topic].Partitions {
		offs.AddOffset(topic, p, 0, -1)
	}
	if _, err := adm.CommitOffsets(ctx, group, offs); err != nil {
		t.Fatal(err)
	}
	return commits(t, adm, group)
}

func commits(t *testing.T, adm *kadm.Client, group string) map[int32]int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	got, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	out := map[int32]int64{}
	got.Each(func(o kadm.OffsetResponse) { out[o.Partition] = o.At })
	return out
}

func TestLiveObserveSamplesObservedGroups(t *testing.T) {
	group := fmt.Sprintf("it-observed-%d", time.Now().UnixNano())
	before := commitedAtZero(t, "understudy.m1.datagen", group)
	if len(before) == 0 {
		t.Fatal("seeding committed nothing")
	}
	cfg, p := liveConfig(t, "localhost:9404")
	cfg.Target.ObserveGroups = []string{group}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 10 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	n := 0
	for _, pt := range r.Series {
		if pt.Source == "group:"+group && pt.Metric == "lag_records" {
			n++
		}
	}
	if n == 0 {
		t.Errorf("no group:%s lag_records points in the %d-point time series", group, len(r.Series))
	}
	kc, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	if after := commits(t, kadm.NewClient(kc), group); !reflect.DeepEqual(before, after) {
		t.Errorf("the observed group's commits moved: before %v, after %v", before, after)
	}
}
