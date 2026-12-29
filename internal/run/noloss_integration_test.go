//go:build integration

package run

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// No-loss end to end, the red case: two records of one source partition, sent swapped
// through the run's own producer into one target partition, turn the run's no-loss verdict
// red. The replay package shows the joiner counts the swap; this shows the engine's count
// (flush, high watermarks, drain, sweep, verdict) reports it.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/beevik/ntp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

func TestLiveNoLossFailsWhenASourcePartitionLandsSwapped(t *testing.T) {
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip; see make it-aio)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the topic cleanup below
	adm := kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "understudy-it-noloss-src-"+suffix, "understudy-it-noloss-dst-"+suffix
	if res, err := adm.CreateTopics(ctx, 1, 1, nil, src, dst); err != nil || res.Error() != nil {
		t.Fatalf("create topics: %v %v", err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, src, dst); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting %s, %s: %v %v", src, dst, err, res.Error())
		}
	})
	// The window: two records of src[0], an hour ago. ProduceSync fills in their offsets.
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	var recs []*kgo.Record
	for i := range 2 {
		r := &kgo.Record{Topic: src, Value: []byte(strconv.Itoa(i)), Timestamp: from.Add(time.Duration(i) * time.Second)}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
		recs = append(recs, r)
	}

	body := fmt.Sprintf(`version: 1
name: it-noloss
source:
  mode: mirror
  topics:
    - name: %s
      replayAs: %s
  window:
    from: "%s"
    to: "%s"
clusters:
  lab:
    bootstrap: ${UNDERSTUDY_IT_BOOTSTRAP}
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
tests:
  keepUp:
    multiples: [1]
    refineSteps: 0
  catchUp:
    enabled: false
  noLoss:
    enabled: true
thresholds:
  p99Ms: 500
`, src, dst, from.Format(time.RFC3339), from.Add(3*time.Second).Format(time.RFC3339))
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	// The engine as Execute builds it, through preflight and the session a mirror run opens.
	var out strings.Builder
	o := Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out,
		NTPQuery: func(string) (*ntp.Response, error) { return nil, errors.New("ntp disabled in test") }}
	r := &Result{Config: cfg, TestHash: cfg.Hash(), Cluster: cfg.Target.Cluster, ClusterHash: cfg.TargetCluster().Hash()}
	e := &engine{o: o, r: r, cfg: cfg, cluster: cfg.TargetCluster(), http: &http.Client{}}
	if err := e.preflight(ctx); err != nil {
		t.Fatalf("preflight: %v\n%s", err, out.String())
	}
	// No quota is set on a quiet lab: one here is a leftover, and would throttle this run.
	var quotaCheck *Check
	for i := range e.r.Preflight.Checks {
		if e.r.Preflight.Checks[i].Name == "client quotas" {
			quotaCheck = &e.r.Preflight.Checks[i]
		}
	}
	if quotaCheck == nil || quotaCheck.Status != "pass" {
		t.Fatalf("client quotas check = %+v; want pass: a quota is set on the lab: a leftover from an interrupted it-aio? see kafka-configs --describe --entity-type clients", quotaCheck)
	}
	s, err := e.openSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close(e.r)

	// Offset 1 of src[0], then offset 0, as one copy: sent swapped, they land swapped in dst[0].
	route, now := e.replay.approved.Routes()[0], time.Now()
	s.prod.Send(ctx, recs[1], route, now, 0)
	s.prod.Send(ctx, recs[0], route, now, 0)
	n := e.noLoss(ctx, s, noLossCover{})
	want := "❌ No-loss failed: 0 lost, 0 duplicate or foreign, 1 out of order (2 checked)."
	if n.Status != "fail" || n.Verdict != want || n.Acked != 2 || n.Read != 2 || !n.Drained {
		t.Errorf("no-loss = %+v; want a drained fail with 2 acked and read, verdict %q\n%s", n, want, out.String())
	}
}

// Retention deletes acked records before the observer reads them: no-loss counts them
// expired, not lost. The observer is stopped here, so it reads nothing, and DeleteRecords
// moves the log start past two of the three acked records, as retention would.
func TestLiveNoLossCountsWhatRetentionDeletedAsExpired(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	adm, dst, p, cfg, recs := liveNoLossLab(t, ctx)
	var out strings.Builder
	o := Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery}
	r := &Result{Config: cfg, TestHash: cfg.Hash(), Cluster: cfg.Target.Cluster, ClusterHash: cfg.TargetCluster().Hash()}
	e := &engine{o: o, r: r, cfg: cfg, cluster: cfg.TargetCluster(), http: &http.Client{}}
	if err := e.preflight(ctx); err != nil {
		t.Fatalf("preflight: %v\n%s", err, out.String())
	}
	s, err := e.openSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close(e.r)
	s.stopObserver()
	s.owg.Wait()

	route, now := e.replay.approved.Routes()[0], time.Now()
	s.prod.Send(ctx, recs[0], route, now, 0)
	s.prod.Send(ctx, recs[1], route, now, 0)
	s.prod.Send(ctx, recs[0], route, now, 1)
	if err := s.prod.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var del kadm.Offsets
	del.AddOffset(dst, 0, 2, -1)
	if res, err := adm.DeleteRecords(ctx, del); err != nil || res.Error() != nil {
		t.Fatalf("delete records below offset 2: %v %v", err, res.Error())
	}
	n := e.noLoss(ctx, s, noLossCover{})
	if n.Status != "inconclusive" || n.Acked != 3 || n.Expired != 2 || n.Unread != 1 || n.Lost != 0 || n.Drained {
		t.Errorf("no-loss = %+v; want inconclusive, 3 acked: 2 expired, 1 unread, none lost, not drained\n%s", n, out.String())
	}
}

// A signal while no-loss checks: the run is aborted, and the no-loss verdict, built from a
// check that didn't finish, is inconclusive. The signal (a cancelled context, as main's
// signal.NotifyContext gives) lands as keep-up's only step is judged, so no-loss starts
// with it set.
func TestLiveSignalDuringNoLossAbortsTheRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	adm, _, p, cfg, _ := liveNoLossLab(t, ctx)
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	out := &cancelOn{re: regexp.MustCompile(`step 0: 1x (pass|fail|inconclusive),`), cancel: stop}
	r, err := Execute(rctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTPQuery,
		Timing: Timing{Warmup: 2 * time.Second, Step: 3 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	if !out.fired() {
		t.Fatal("keep-up's step line never printed, so no signal was sent")
	}
	// Review Focus 2: the signal still closes Understudy's group, which runs through no-loss.
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if r.Consumer == nil || r.Consumer.Group != group {
		t.Errorf("consumer = %+v, want the group %s on", r.Consumer, group)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the aborted run, group %s is %q, want Dead (deleted)", group, s)
	}
	want := "⚠️ No-loss: stopped by signal before the check finished."
	if r.Status != "aborted" || !strings.Contains(r.Reason, "during no-loss") || r.NoLoss == nil ||
		r.NoLoss.Status != "inconclusive" || r.NoLoss.Verdict != want {
		t.Errorf("status %q (%s), no-loss %+v; want aborted during no-loss, verdict %q", r.Status, r.Reason, r.NoLoss, want)
	}
	rebuildCheck(t, r)
}

func noNTPQuery(string) (*ntp.Response, error) { return nil, errors.New("ntp disabled in test") }

// cancelOn is the run's output; it calls cancel once a write matches re.
type cancelOn struct {
	mu     sync.Mutex
	b      strings.Builder
	re     *regexp.Regexp
	cancel context.CancelFunc
	hit    bool
}

func (c *cancelOn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.b.Write(p)
	if !c.hit && c.re.Match(p) {
		c.hit = true
		c.cancel()
	}
	return len(p), nil
}

func (c *cancelOn) String() string { c.mu.Lock(); defer c.mu.Unlock(); return c.b.String() }
func (c *cancelOn) fired() bool    { c.mu.Lock(); defer c.mu.Unlock(); return c.hit }

// liveNoLossLab makes a one-partition source and target topic on the lab, seeds the source
// with two records an hour old, and writes a mirror config that replays them at 1x with
// no-loss on. The topics are deleted when the test ends.
func liveNoLossLab(t *testing.T, ctx context.Context) (adm *kadm.Client, dst, path string, cfg *config.Config, recs []*kgo.Record) {
	t.Helper()
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip; see make it-aio)")
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the topic cleanup below
	adm = kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "understudy-it-noloss-src-"+suffix, "understudy-it-noloss-dst-"+suffix
	if res, err := adm.CreateTopics(ctx, 1, 1, nil, src, dst); err != nil || res.Error() != nil {
		t.Fatalf("create topics: %v %v", err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, src, dst); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting %s, %s: %v %v", src, dst, err, res.Error())
		}
	})
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i := range 2 {
		r := &kgo.Record{Topic: src, Value: []byte(strconv.Itoa(i)), Timestamp: from.Add(time.Duration(i) * time.Second)}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
		recs = append(recs, r)
	}
	body := fmt.Sprintf(`version: 1
name: it-noloss
source:
  mode: mirror
  topics:
    - name: %s
      replayAs: %s
  window:
    from: "%s"
    to: "%s"
clusters:
  lab:
    bootstrap: ${UNDERSTUDY_IT_BOOTSTRAP}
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
tests:
  keepUp:
    multiples: [1]
    refineSteps: 0
  catchUp:
    enabled: false
  noLoss:
    enabled: true
thresholds:
  p99Ms: 500
`, src, dst, from.Format(time.RFC3339), from.Add(3*time.Second).Format(time.RFC3339))
	path = filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if cfg, err = config.Load(path, os.LookupEnv); err != nil {
		t.Fatal(err)
	}
	return adm, dst, path, cfg, recs
}
