//go:build integration

package run

// Lag sampling against the M1 lab (make it-aio): an observed group's committed lag lands in
// the time series, and sampling it never moves its commits.

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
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

// lagMirror seeds a 3-partition source with seedRate records/s of seedValueBytes random
// values for seedWindow, an hour ago, and writes a mirror config named name that replays
// it once at 1x into a 3-partition replayAs topic with members members and observeGroups
// observed. The topics are removed in t.Cleanup. It returns the config, its path, the
// replayAs topic and an admin client on the lab.
func lagMirror(t *testing.T, name string, members int, observe []string) (*config.Config, string, string, *kadm.Client) {
	t.Helper()
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the cleanups below
	adm := kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "understudy-it-lag-src-"+suffix, "understudy-it-lag-dst-"+suffix
	if res, err := adm.CreateTopics(ctx, 3, 1, nil, src, dst); err != nil || res.Error() != nil {
		t.Fatalf("create topics: %v %v", err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, src, dst); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting topics %s, %s: %v %v", src, dst, err, res.Error())
		}
	})
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i := range int(seedWindow.Seconds()) * seedRate {
		v := make([]byte, seedValueBytes)
		_, _ = rand.Read(v)
		cl.Produce(ctx, &kgo.Record{Topic: src, Partition: int32(i % 3), Key: []byte(strconv.Itoa(i)), Value: v,
			Timestamp: from.Add(time.Duration(i) * time.Second / seedRate)}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("seed: %v", err)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	groups := ""
	if len(observe) > 0 {
		groups = fmt.Sprintf("  observeGroups: [%s]\n", strings.Join(observe, ", "))
	}
	body := fmt.Sprintf(`version: 1
name: %s
source:
  mode: mirror
  topics:
    - name: %s
      replayAs: %s
  window:
    from: "%s"
    to: "%s"
  conditions:
    loop: true
clusters:
  lab:
    bootstrap: %s
    production: false
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
      node: ["localhost:9100"]
    placement:
      observer: same-host
target:
  cluster: lab
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
  producer:
    compression: none
  consumers:
    members: %d
%stests:
  keepUp:
    multiples: [1]
    refineSteps: 0
  catchUp:
    enabled: false
  noLoss:
    enabled: false
thresholds:
  p99Ms: 200
`, name, src, dst, from.Format(time.RFC3339), from.Add(seedWindow).Format(time.RFC3339), boot, members, groups)
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, p, dst, adm
}

// groupState is group's state as DescribeGroups gives it: Dead once it is deleted.
func groupState(t *testing.T, adm *kadm.Client, group string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ds, err := adm.DescribeGroups(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	return ds[group].State
}

// deleteGroupAfter removes group in t.Cleanup, with its own context, in case the run left
// it: only GROUP_ID_NOT_FOUND (nothing left) is not an error.
func deleteGroupAfter(t *testing.T, adm *kadm.Client, group string) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		rs, err := adm.DeleteGroups(ctx, group)
		if err == nil {
			err = rs.Error()
		}
		if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			t.Errorf("cleanup: deleting group %s: %v", group, err)
		}
	})
}

func lagPoints(r *Result, group string, from, to time.Time) int {
	n := 0
	for _, pt := range r.Series {
		at := time.Unix(0, int64(pt.Unix*1e9))
		if pt.Source == "group:"+group && pt.Metric == "lag_records" && !at.Before(from) && !at.After(to) {
			n++
		}
	}
	return n
}

func TestLiveOwnGroupReadsTheReplayAndIsDeleted(t *testing.T) {
	cfg, p, _, adm := lagMirror(t, "it-lag-own", 1, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if want := (ConsumerInfo{Group: group, Members: 1, CommitIntervalMs: 5000}); r.Consumer == nil || *r.Consumer != want {
		t.Errorf("consumer = %+v, want %+v", r.Consumer, want)
	}
	if len(r.KeepUp.Steps) != 1 {
		t.Fatalf("%d steps, want 1", len(r.KeepUp.Steps))
	}
	st := r.KeepUp.Steps[0]
	for _, why := range st.Verdict.Reasons {
		if strings.Contains(why, "consumer group couldn't start the step") {
			t.Errorf("step reason %q: the group's step-start reset failed", why)
		}
	}
	if n := lagPoints(r, group, st.WindowStart, st.WindowEnd); n == 0 {
		t.Errorf("no group:%s lag_records points in the step's window (%d points in the series)", group, len(r.Series))
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}

func TestLiveGroupOffSamplesObservedGroupsReadOnly(t *testing.T) {
	observed := fmt.Sprintf("it-observed-%d", time.Now().UnixNano())
	cfg, p, dst, adm := lagMirror(t, "it-lag-off", 0, []string{observed})
	before := commitedAtZero(t, dst, observed)
	if len(before) != 3 {
		t.Fatalf("seeded commits %v, want 3 partitions", before)
	}
	// Watch the cluster's groups while the run runs: Understudy's group must never appear.
	var mu sync.Mutex
	polls, sawObserved := 0, false
	var own []string
	pctx, stopPolling := context.WithCancel(context.Background())
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		for pctx.Err() == nil {
			if ls, err := adm.ListGroups(pctx); err == nil {
				mu.Lock()
				polls++
				for _, g := range ls.Groups() {
					sawObserved = sawObserved || g == observed
					if strings.HasSuffix(g, "-it-lag-off-lab") {
						own = append(own, g)
					}
				}
				mu.Unlock()
			}
			select {
			case <-pctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}})
	stopPolling()
	<-polled
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if polls < 10 || !sawObserved {
		t.Fatalf("the group watch polled %d times and saw the observed group %v: it didn't watch the run", polls, sawObserved)
	}
	if len(own) > 0 {
		t.Errorf("Understudy's group appeared with members 0: %v", own)
	}
	if want := (ConsumerInfo{Members: 0, CommitIntervalMs: 5000}); r.Consumer == nil || *r.Consumer != want {
		t.Errorf("consumer = %+v, want %+v", r.Consumer, want)
	}
	if n := lagPoints(r, observed, r.Started, r.Finished); n == 0 {
		t.Errorf("no group:%s lag_records points (%d points in the series)", observed, len(r.Series))
	}
	offNote := "Understudy's consumer group was off (target.consumers.members: 0): consumer lag was not judged."
	if !slices.Contains(r.Notes, offNote) || slices.ContainsFunc(r.Notes, func(n string) bool { return strings.Contains(n, "is not measured yet") }) {
		t.Errorf("notes %q: want the group-off note and not the not-measured-yet note", r.Notes)
	}
	if after := commits(t, adm, observed); !reflect.DeepEqual(before, after) {
		t.Errorf("the observed group's commits moved: before %v, after %v", before, after)
	}
}

// Review Focus 1: a session that fails to open after its group started removes the group.
func TestLiveOwnGroupIsDeletedWhenTheSessionCannotOpen(t *testing.T) {
	cfg, p, _, adm := lagMirror(t, "it-lag-open", 1, nil)
	// The producer is what fails, after the group started: record that the group was up then.
	var running []string
	t.Cleanup(func(orig func(context.Context, []kgo.Opt, *replay.Approved, config.Target, *replay.Joiner, *replay.Stats) (*replay.Producer, error)) func() {
		return func() { newProducer = orig }
	}(newProducer))
	newProducer = func(ctx context.Context, _ []kgo.Opt, _ *replay.Approved, _ config.Target, _ *replay.Joiner, _ *replay.Stats) (*replay.Producer, error) {
		ds, err := adm.DescribeGroups(ctx)
		if err == nil {
			for name, d := range ds {
				if strings.HasSuffix(name, "-it-lag-open-lab") && d.State == "Stable" {
					running = append(running, name)
				}
			}
		}
		return nil, errors.New("producer refused (test)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if r.Status != "failed" || !strings.Contains(r.Reason, "producer refused (test)") {
		t.Fatalf("status %q (%s), want failed by the test's producer", r.Status, r.Reason)
	}
	if !slices.Equal(running, []string{group}) {
		t.Fatalf("groups running when the producer failed: %v, want [%s]", running, group)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the failed open, group %s is %q, want Dead (deleted)", group, s)
	}
}
