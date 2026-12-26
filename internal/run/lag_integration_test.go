//go:build integration

package run

// Lag sampling against the M1 lab (make it-aio): an observed group's committed lag lands in
// the time series, and sampling it never moves its commits.

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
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
	rebuildCheck(t, r)
	n := 0
	for _, pt := range r.Series {
		if pt.Source == "group:"+group && pt.Metric == "lag_records" {
			n++
		}
	}
	if n == 0 {
		t.Errorf("no group:%s lag_records points in the %d-point time series", group, len(r.Series))
	}
	// Observe's scrape grid starts on a whole second too (RS-T8a): its window runs from its
	// first window tick to its last.
	if r.WindowStart.Nanosecond() != 0 || r.WindowEnd.Nanosecond() != 0 {
		t.Errorf("window %s to %s; want both on a whole second, as the scrape ticks are", r.WindowStart.Format(time.RFC3339Nano), r.WindowEnd.Format(time.RFC3339Nano))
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
	return lagMirrorWith(t, mirrorSetup{name: name, members: members, observe: observe, seed: seedWindow, multiples: "[1]"})
}

// mirrorSetup is what a lagMirrorWith run varies: the config's name, the group's members
// and commit interval (0: the default), the observed groups, the seeded window's length,
// the keep-up ladder (multiples in YAML, refine steps), catch-up's backlogMinutes (0 turns
// catch-up off) and whether no-loss runs. The zero values of the fields below keep the
// all-in-one lab's config.
type mirrorSetup struct {
	name      string
	members   int
	commitMs  int
	observe   []string
	seed      time.Duration
	multiples string
	refine    int
	backlog   int
	noLoss    bool
	// rf is the topics' replication factor (0: 1).
	rf int
	// brokerLoss turns broker-loss on, watching broker (0: any broker).
	brokerLoss bool
	broker     int
	// exporters are the JMX exporters (nil: localhost:9404); clusterID is the one id
	// allowClusterIds holds ("": the all-in-one lab's).
	exporters []string
	clusterID string
	// conditions is the YAML under source.conditions ("": "    loop: true\n"); p99Ms is
	// thresholds.p99Ms (0: 200).
	conditions string
	p99Ms      float64
}

// lagMirrorWith is lagMirror for setup.
func lagMirrorWith(t *testing.T, setup mirrorSetup) (*config.Config, string, string, *kadm.Client) {
	t.Helper()
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// Split: kgo takes one seed per string, and the 3-broker lab's bootstrap lists three.
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(boot, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the cleanups below
	adm := kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "understudy-it-lag-src-"+suffix, "understudy-it-lag-dst-"+suffix
	if res, err := adm.CreateTopics(ctx, 3, int16(max(setup.rf, 1)), nil, src, dst); err != nil || res.Error() != nil {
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
	for i := range int(setup.seed.Seconds()) * seedRate {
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
	if len(setup.observe) > 0 {
		groups = fmt.Sprintf("  observeGroups: [%s]\n", strings.Join(setup.observe, ", "))
	}
	commit := ""
	if setup.commitMs > 0 {
		commit = fmt.Sprintf("    commitIntervalMs: %d\n", setup.commitMs)
	}
	catchUp := "    enabled: false\n"
	if setup.backlog > 0 {
		catchUp = fmt.Sprintf("    enabled: true\n    backlogMinutes: %d\n", setup.backlog)
	}
	brokerLoss := ""
	if setup.brokerLoss {
		brokerLoss = "  brokerLoss:\n    enabled: true\n"
		if setup.broker > 0 {
			brokerLoss += fmt.Sprintf("    broker: %d\n", setup.broker)
		}
	}
	exporters := []string{"localhost:9404"}
	if setup.exporters != nil {
		exporters = setup.exporters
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
%sclusters:
  lab:
    bootstrap: %s
    production: false
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["%s"]
      node: ["localhost:9100"]
    placement:
      observer: same-host
target:
  cluster: lab
  allowClusterIds: ["%s"]
  producer:
    compression: none
  consumers:
    members: %d
%s%stests:
  keepUp:
    multiples: %s
    refineSteps: %d
  catchUp:
%s%s  noLoss:
    enabled: %v
thresholds:
  p99Ms: %g
`, setup.name, src, dst, from.Format(time.RFC3339), from.Add(setup.seed).Format(time.RFC3339), cmp.Or(setup.conditions, "    loop: true\n"), boot,
		strings.Join(exporters, `", "`), cmp.Or(setup.clusterID, "MkU3OEVBNTcwNTJENDM2Qk"), setup.members, commit, groups,
		setup.multiples, setup.refine, catchUp, brokerLoss, setup.noLoss, cmp.Or(setup.p99Ms, 200))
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

func countLagPoints(r *Result, group string, from, to time.Time) int {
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
	cfg, p, dst, adm := lagMirror(t, "it-lag-own", 1, nil)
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
	if want := (ConsumerInfo{Group: group, Members: 1, CommitIntervalMs: 5000, MaxHeld: replay.MaxGroupHeld}); r.Consumer == nil || *r.Consumer != want {
		t.Errorf("consumer = %+v, want %+v", r.Consumer, want)
	}
	if !slices.ContainsFunc(r.Preflight.Checks, func(c Check) bool {
		return c.Name == "consumer group" && c.Status == "pass" && strings.HasPrefix(c.Detail, group+": 1 member will read "+dst+",")
	}) {
		t.Errorf("preflight checks %+v: want a consumer group pass saying %s's 1 member will read %s", r.Preflight.Checks, group, dst)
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
	if n := countLagPoints(r, group, st.WindowStart, st.WindowEnd); n == 0 {
		t.Errorf("no group:%s lag_records points in the step's window (%d points in the series)", group, len(r.Series))
	}
	// Unthrottled, the group keeps up with 1x: measured, no rebalance, and nothing about
	// the consumer in the verdict.
	t.Logf("1x consumer: %+v", st.Consumer)
	if c := st.Consumer; c == nil || !c.LagGrowthPerMin.OK || !c.LagLast.OK || !c.ThrottledMs.OK || c.Rebalances != 0 {
		t.Errorf("consumer = %+v, want growth, last and throttle measured and no rebalance", c)
	}
	if st.Verdict.Status != "pass" || slices.ContainsFunc(st.Verdict.Reasons, func(r string) bool { return strings.Contains(r, "consumer") }) {
		t.Errorf("1x verdict = %s %q, want a pass with no consumer reason", st.Verdict.Status, st.Verdict.Reasons)
	}
	method := "Consumer lag: Understudy's own consumer group (" + group + ") reads the replayAs topics"
	if !slices.ContainsFunc(r.Notes, func(n string) bool { return strings.HasPrefix(n, method) }) ||
		slices.ContainsFunc(r.Notes, func(n string) bool { return strings.Contains(n, "is not measured yet") }) {
		t.Errorf("notes %q: want the lag methodology note naming %s, and not the not-measured-yet note", r.Notes, group)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// consumerQuota is the known answer's quota on Understudy's consumer, bytes/s: under the
// 1x replay (200 records/s of about 1 KB) and over 0.63x.
const consumerQuota = 150_000

// Known answer: a consumer_byte_rate quota on understudy-consumer holds Understudy's group
// under the 1x replay, so its lag grows by the excess, (R − Q) / b records per second, and
// the broker's throttle says why: 1x fails on lag. 0.25x is under the quota and passes, and
// the refine step (0.63x) starts at the topics' end, not in 1x's backlog. The test sets the
// quota (test setup only) and removes it after.
func TestLiveConsumerQuotaFailsKeepUpOnLag(t *testing.T) {
	cfg, p, _, adm := lagMirrorWith(t, mirrorSetup{name: "it-lag-quota", members: 1, commitMs: 1000, seed: 6 * time.Second,
		multiples: "[0.25, 1]", refine: 1})
	client := replay.GroupClientID
	quota := func(ctx context.Context, remove bool) error {
		res, err := adm.AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{{
			Entity: kadm.ClientQuotaEntity{{Type: "client-id", Name: &client}},
			Ops:    []kadm.AlterClientQuotaOp{{Key: "consumer_byte_rate", Value: consumerQuota, Remove: remove}},
		}})
		if err != nil {
			return err
		}
		for _, r := range res {
			if r.Err != nil {
				return r.Err
			}
		}
		return nil
	}
	// Registered before the quota is set, so a set that fails halfway is removed too.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := quota(ctx, true); err != nil {
			t.Errorf("cleanup: removing the %s quota: %v", client, err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	if err := quota(ctx, false); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 5 * time.Second, Step: 30 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	// Preflight sees the quota on the group's members, not just the producer and observer.
	var quotaCheck Check
	for _, c := range r.Preflight.Checks {
		if c.Name == "client quotas" {
			quotaCheck = c
		}
	}
	if quotaCheck.Status != "warn" || !strings.Contains(quotaCheck.Detail, "{client-id=understudy-consumer} consumer_byte_rate=150000") {
		t.Errorf("client quotas preflight = %+v, want a warn naming {client-id=understudy-consumer} consumer_byte_rate=150000", quotaCheck)
	}
	var got []string
	for _, s := range r.KeepUp.Steps {
		got = append(got, fmt.Sprintf("%gx %s", s.Multiple, s.Verdict.Status))
		t.Logf("%gx: %s %q; consumer %+v; %s", s.Multiple, s.Verdict.Status, s.Verdict.Reasons, s.Consumer, groupSkew(s))
	}
	if len(r.KeepUp.Steps) != 3 || got[0] != "0.25x pass" || got[1] != "1x fail" || !r.KeepUp.Steps[2].Refine || r.KeepUp.Steps[2].Multiple != 0.63 {
		t.Fatalf("steps = %v, want 0.25x pass, 1x fail, then the 0.63x refine step", got)
	}
	quarter, one, refine := r.KeepUp.Steps[0], r.KeepUp.Steps[1], r.KeepUp.Steps[2]
	if slices.ContainsFunc(quarter.Verdict.Reasons, func(r string) bool { return strings.Contains(r, "consumer") }) {
		t.Errorf("0.25x reasons %q name the consumer", quarter.Verdict.Reasons)
	}
	// One reason: the lag grew, held back by the throttle the broker gave the consumer.
	if !slices.ContainsFunc(one.Verdict.Reasons, func(r string) bool {
		return strings.Contains(r, "consumer lag grew") && strings.Contains(r, ": a broker returned") &&
			strings.Contains(r, "to Understudy's consumer: a client quota or a cluster limit")
	}) {
		t.Errorf("1x reasons %q: want one reason saying the consumer lag grew, held back by the broker's throttle", one.Verdict.Reasons)
	}
	// Reader skew, gross case (measured 3/3 before asserted: group p99 9789 ms vs observer
	// 7 ms, missed about 1295): the throttled group reads late, so its E2E tail is far above
	// the observer's and it hasn't fetched records acked during the step. p50 isn't asserted
	// (measured +0.3 ms only). Reported, never judged, so this is the test's check, not the verdict's.
	if gp, op := one.GroupE2E.E2E.P99, one.E2E.E2E.P99; !(gp-op > 1000) {
		t.Errorf("1x: group E2E p99 %.1f ms vs observer p99 %.1f ms (diff %+.1f), want the group's more than 1000 ms above: the group's reads aren't the throttled ones",
			gp, op, gp-op)
	}
	if one.GroupE2E.Missed <= 0 {
		t.Errorf("1x: group missed %d, want > 0: the throttled group hadn't fetched records acked during the step", one.GroupE2E.Missed)
	}
	// The known answer: the group reads Q bytes/s of the R bytes/s landing, b bytes a record.
	a, z := fullSeconds(one.WindowStart, one.WindowEnd)
	if one.E2E.Records == 0 || z <= a {
		t.Fatalf("1x: %d records read over seconds [%d, %d): no known answer to compare the lag growth with", one.E2E.Records, a, z)
	}
	b := float64(one.E2E.WireBytes) / float64(one.E2E.Records)
	rBytes := float64(one.E2E.WireBytes) / float64(z-a)
	want := (rBytes - consumerQuota) / b * 60
	g := one.Consumer.LagGrowthPerMin
	t.Logf("1x: lag growth %.0f records/min, expected %.0f ((%.0f B/s - %d B/s) / %.1f B a record × 60), off by %+.1f%%",
		g.V, want, rBytes, consumerQuota, b, (g.V-want)/want*100)
	// Written so a NaN fails.
	if !g.OK || !(math.Abs(g.V-want) <= 0.3*want) {
		t.Errorf("1x lag growth %+v records/min, want %.0f ± 30%%", g, want)
	}
	// The step-start reset: the refine step's first window sample is near one commit
	// interval's records, not 1x's backlog (R11: the bound is 2x the allowance).
	first, ok := firstLagPoint(r, group, refine.WindowStart, refine.WindowEnd)
	t.Logf("%gx: first window lag sample %.0f, allowance %.0f, %d rebalances", refine.Multiple, first, refine.Consumer.LagAllowance, refine.Consumer.Rebalances)
	if !ok || first >= 2*refine.Consumer.LagAllowance {
		t.Errorf("%gx: first window lag sample %.0f (found %v), want below 2 × the allowance %.0f: the step didn't start at the topics' end",
			refine.Multiple, first, ok, refine.Consumer.LagAllowance)
	}
	if refine.Consumer.Rebalances != 0 {
		t.Errorf("%gx: %d rebalances in the window, want 0", refine.Multiple, refine.Consumer.Rebalances)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// firstLagPoint is group's earliest lag_records point in [from, to].
func firstLagPoint(r *Result, group string, from, to time.Time) (float64, bool) {
	var at time.Time
	v, ok := 0.0, false
	for _, pt := range r.Series {
		t := time.Unix(0, int64(pt.Unix*1e9))
		if pt.Source == "group:"+group && pt.Metric == "lag_records" && !t.Before(from) && !t.After(to) && (!ok || t.Before(at)) {
			at, v, ok = t, pt.Value, true
		}
	}
	return v, ok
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
	if n := countLagPoints(r, observed, r.Started, r.Finished); n == 0 {
		t.Errorf("no group:%s lag_records points (%d points in the series)", observed, len(r.Series))
	}
	wantCheck := Check{Name: "observed group " + observed, Status: "pass", Detail: "Empty, 0 members, commits on 3 partitions; reported, never judged"}
	if !slices.Contains(r.Preflight.Checks, wantCheck) {
		t.Errorf("preflight checks %+v: want %+v", r.Preflight.Checks, wantCheck)
	}
	// The group off and the observed group reported, never judged: no step reason names
	// either.
	for _, s := range r.KeepUp.Steps {
		for _, why := range s.Verdict.Reasons {
			if strings.Contains(why, "consumer") || strings.Contains(why, observed) {
				t.Errorf("step %d reason %q names the consumer or the observed group", s.Index, why)
			}
		}
	}
	offNote := "Understudy's consumer group was off (target.consumers.members: 0): consumer lag was not judged."
	if !slices.Contains(r.Notes, offNote) || slices.ContainsFunc(r.Notes, func(n string) bool { return strings.HasPrefix(n, "Consumer lag: ") }) {
		t.Errorf("notes %q: want the group-off note and not the lag methodology note", r.Notes)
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
