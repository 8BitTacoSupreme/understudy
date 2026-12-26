//go:build integration

package run_test

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// The production prompt, end to end: a mirror run against a cluster that leaves
// `production` out (so it is production) is refused at the end of preflight unless the
// operator names the cluster, and a refused run sends nothing. Named with
// --confirm-target, it runs, and run.json says how it was confirmed.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/beevik/ntp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

func TestLiveProductionTargetNeedsConfirmation(t *testing.T) {
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip; see make it-aio)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the topic cleanup below
	adm := kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "understudy-it-prod-src-"+suffix, "understudy-it-prod-dst-"+suffix
	if res, err := adm.CreateTopics(ctx, 3, 1, nil, src, dst); err != nil || res.Error() != nil {
		t.Fatalf("create topics: %v %v", err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, src, dst); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting %s, %s: %v %v", src, dst, err, res.Error())
		}
	})
	// The window: 100 records/s for 3 s, an hour ago.
	const rate, window = 100, 3 * time.Second
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i := 0; i < rate*int(window.Seconds()); i++ {
		cl.Produce(ctx, &kgo.Record{Topic: src, Partition: int32(i % 3), Value: []byte(strconv.Itoa(i)),
			Timestamp: from.Add(time.Duration(i) * time.Second / rate)}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("seed: %v", err)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// No `production` line: the cluster is production by default.
	body := fmt.Sprintf(`version: 1
name: it-production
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
`, src, dst, from.Format(time.RFC3339), from.Add(window).Format(time.RFC3339))
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	execute := func(o run.Options) (*run.Result, string, error) {
		var out strings.Builder
		o.Config, o.ConfigPath, o.Version, o.Out = cfg, p, "test", &out
		o.NTPQuery = func(string) (*ntp.Response, error) { return nil, errors.New("ntp disabled in test") }
		o.Timing = run.Timing{Warmup: 2 * time.Second, Step: 5 * time.Second}
		r, err := run.Execute(ctx, o)
		return r, out.String(), err
	}

	for _, tc := range []struct {
		name, refusal, output string
		o                     run.Options
	}{
		{name: "no terminal, no flag", refusal: "no terminal to ask on: pass --confirm-target=lab"},
		{name: "flag names another cluster", o: run.Options{ConfirmTarget: "prod-east"}, refusal: "--confirm-target=prod-east names another cluster"},
		{name: "another key typed", o: run.Options{Prompt: strings.NewReader("prod-east\n")}, refusal: "the answer isn't lab",
			output: "The target cluster lab (ID MkU3OEVBNTcwNTJENDM2Qk) is marked production"},
	} {
		r, out, err := execute(tc.o)
		if !errors.Is(err, run.ErrPreflight) || r.Status != "failed" || !strings.Contains(r.Reason, tc.refusal) {
			t.Errorf("%s: Execute = %v, status %q, reason %q; want a preflight failure naming %q", tc.name, err, r.Status, r.Reason, tc.refusal)
		}
		last := r.Preflight.Checks[len(r.Preflight.Checks)-1]
		if last.Name != "production" || last.Status != "fail" || r.KeepUp != nil {
			t.Errorf("%s: last check %+v, keep-up %v; want the production check failed and no steps", tc.name, last, r.KeepUp)
		}
		if !strings.Contains(out, tc.output) {
			t.Errorf("%s: output doesn't show %q:\n%s", tc.name, tc.output, out)
		}
	}
	// A refused run sent nothing.
	ends, err := adm.ListEndOffsets(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	var written int64
	ends.Each(func(o kadm.ListedOffset) { written += o.Offset })
	if written != 0 {
		t.Fatalf("%d records reached %s after three refused runs; want none", written, dst)
	}

	// No-loss refuses a target something else is writing to: its end offsets move.
	wctx, stopWriter := context.WithCancel(ctx)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for wctx.Err() == nil {
			cl.ProduceSync(wctx, &kgo.Record{Topic: dst, Value: []byte("someone else")})
			time.Sleep(100 * time.Millisecond)
		}
	}()
	r, out, err := execute(run.Options{ConfirmTarget: "lab"})
	stopWriter()
	<-writerDone
	if !errors.Is(err, run.ErrPreflight) || !strings.Contains(r.Reason, "end offsets moved") {
		t.Errorf("a target being written to: Execute = %v, reason %q; want a preflight refusal naming moving end offsets\n%s", err, r.Reason, out)
	}
	checkRebuild(t, r)

	r, out, err = execute(run.Options{ConfirmTarget: "lab"})
	if err != nil || r.Status != "complete" || len(r.KeepUp.Steps) != 1 {
		t.Fatalf("with --confirm-target=lab: %v, status %q (%s)\n%s", err, r.Status, r.Reason, out)
	}
	checkRebuild(t, r)
	if rp := r.Replay; !rp.Production || rp.ConfirmedBy != "flag" || r.KeepUp.Steps[0].Send.Acked == 0 {
		t.Errorf("run.json replay: production %v, confirmed_by %q, acked %d; want true, flag, records sent",
			rp.Production, rp.ConfirmedBy, r.KeepUp.Steps[0].Send.Acked)
	}
	t.Logf("confirmed by flag: step %s, %d acked", r.KeepUp.Steps[0].Verdict.Status, r.KeepUp.Steps[0].Send.Acked)
	// The still target's run checks every acked record: nothing lost, duplicated or reordered.
	if n := r.NoLoss; n == nil || n.Status != "pass" || !n.Drained || n.Acked == 0 || n.Acked != n.Read ||
		n.Lost+n.Unread+n.Foreign+n.OutOfOrder != 0 || !slices.Contains(r.Verdicts(), n.Verdict) {
		t.Errorf("no-loss = %+v; want a drained pass with every acked record read, and its verdict listed", n)
	}
}
