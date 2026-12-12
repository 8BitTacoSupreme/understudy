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
	"strconv"
	"strings"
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
	s, err := e.openSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close(e.r)

	// Offset 1 of src[0], then offset 0, as one copy: sent swapped, they land swapped in dst[0].
	route, now := e.replay.approved.Routes()[0], time.Now()
	s.prod.Send(ctx, recs[1], route, now, 0)
	s.prod.Send(ctx, recs[0], route, now, 0)
	n := e.noLoss(ctx, s)
	want := "❌ No-loss failed: 0 lost, 0 duplicate or foreign, 1 out of order (2 checked)."
	if n.Status != "fail" || n.Verdict != want || n.Acked != 2 || n.Read != 2 || !n.Drained {
		t.Errorf("no-loss = %+v; want a drained fail with 2 acked and read, verdict %q\n%s", n, want, out.String())
	}
}
