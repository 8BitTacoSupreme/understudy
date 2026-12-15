//go:build integration

package run

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// Known answer: a broker quota caps Understudy's producer at 500 KB/s, and a window
// recorded at 200 KB/s is replayed at 1x, 2x and 4x. The capacity range must contain
// 2.5x, the multiple the quota allows. The test sets the quota and creates its topics
// (test setup only: Understudy itself never changes a cluster) and removes them after.

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

const (
	quotaBytesPerSec = 500_000 // the known answer: 2.5x of the seeded rate
	seedRate         = 200     // records per second in the window
	seedValueBytes   = 1000    // random, so compression can't shrink them
	seedWindow       = 10 * time.Second
)

func TestLiveKeepUpBracketsABrokerQuota(t *testing.T) {
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(boot), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run after the test function returns, last-in first-out: closing the client
	// here, first, keeps it open for the cleanups below. A deferred Close ran before them,
	// so they failed silently and every run left its topics and quota on the cluster.
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	// cleanup runs undo with its own context: ctx is cancelled when the test function returns.
	cleanup := func(what string, undo func(context.Context) error) {
		t.Cleanup(func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer ccancel()
			if err := undo(cctx); err != nil {
				t.Errorf("cleanup: %s: %v", what, err)
			}
		})
	}

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "understudy-it-keepup-src-"+suffix, "understudy-it-keepup-dst-"+suffix
	if res, err := adm.CreateTopics(ctx, 3, 1, nil, src, dst); err != nil || res.Error() != nil {
		t.Fatalf("create topics: %v %v", err, res.Error())
	}
	cleanup("deleting topics "+src+", "+dst, func(ctx context.Context) error {
		res, err := adm.DeleteTopics(ctx, src, dst)
		if err != nil {
			return err
		}
		return res.Error()
	})
	client := "understudy-replay"
	quota := func(ctx context.Context, remove bool) error {
		res, err := adm.AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{{
			Entity: kadm.ClientQuotaEntity{{Type: "client-id", Name: &client}},
			Ops:    []kadm.AlterClientQuotaOp{{Key: "producer_byte_rate", Value: quotaBytesPerSec, Remove: remove}},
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
	if err := quota(ctx, false); err != nil {
		t.Fatal(err)
	}
	cleanup("removing the "+client+" quota", func(ctx context.Context) error { return quota(ctx, true) })

	// Seed the window: seedRate records/s for seedWindow, an hour ago.
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	n := int(seedWindow.Seconds()) * seedRate
	for i := 0; i < n; i++ {
		v := make([]byte, seedValueBytes)
		_, _ = rand.Read(v)
		r := &kgo.Record{Topic: src, Partition: int32(i % 3), Key: []byte(strconv.Itoa(i)), Value: v,
			Timestamp: from.Add(time.Duration(i) * time.Second / seedRate)}
		cl.Produce(ctx, r, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("seed: %v", err)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	body := fmt.Sprintf(`version: 1
name: it-keepup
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
tests:
  keepUp:
    multiples: [1, 2, 4]
    refineSteps: 1
  catchUp:
    enabled: false
  noLoss:
    enabled: false
thresholds:
  p99Ms: 200
`, src, dst, from.Format(time.RFC3339), from.Add(seedWindow).Format(time.RFC3339), boot)
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTP,
		Timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}})
	t.Logf("run output:\n%s", out.String())
	if err != nil || r.Status != "complete" {
		t.Fatalf("run: %v, status %q (%s)", err, r.Status, r.Reason)
	}
	// The quota was set before preflight: it must warn, naming the quota with its value.
	// This is also the gate that DescribeClientQuotas(ctx, false, nil) returns every quota.
	var quotaCheck *Check
	for i := range r.Preflight.Checks {
		if r.Preflight.Checks[i].Name == "client quotas" {
			quotaCheck = &r.Preflight.Checks[i]
		}
	}
	if wantLine := "{client-id=understudy-replay} producer_byte_rate=500000"; quotaCheck == nil ||
		quotaCheck.Status != "warn" || !strings.Contains(quotaCheck.Detail, wantLine) {
		t.Errorf("client quotas check = %+v; want a warn naming %q", quotaCheck, wantLine)
	}
	ku := r.KeepUp
	var got []string
	for _, s := range ku.Steps {
		got = append(got, fmt.Sprintf("%gx %s", s.Multiple, s.Verdict.Status))
		// Each step offered its multiple of the window's rate: n records per 10 s.
		want := s.Multiple * seedRate * 20
		if s.Send.Scheduled < int64(0.95*want) || s.Send.Scheduled > int64(1.05*want) {
			t.Errorf("%gx scheduled %d records in its 20 s window, want about %.0f", s.Multiple, s.Send.Scheduled, want)
		}
	}
	// Every step's window has about 4 scrape ticks, so each has host evidence: a load, and
	// Understudy's CPU as a positive number of cores no larger than the host's.
	for _, s := range ku.Steps {
		h := s.Host
		if !h.Load1.OK || !h.Cores.OK || h.Cores.V <= 0 || h.Cores.V > float64(h.CPUs) {
			t.Errorf("%gx host = load1 %v, cores %v on %d CPUs; want both known, 0 < cores <= CPUs", s.Multiple, h.Load1, h.Cores, h.CPUs)
		}
	}
	// The broker throttles a producer over its quota: CapacityHigh (the lowest multiple that
	// failed) records it and says so, and 1x (200 KB/s, under 500 KB/s) is measured as never throttled.
	for _, s := range ku.Steps {
		t.Logf("%gx: throttled %+v ms", s.Multiple, s.Send.ThrottledMs)
		switch s.Multiple {
		case ku.CapacityHigh:
			if !s.Send.ThrottledMs.OK || s.Send.ThrottledMs.V <= 0 || !strings.Contains(strings.Join(s.Verdict.Reasons, "\n"), "a client quota or a cluster limit") {
				t.Errorf("%gx (the lowest multiple that failed): throttled %+v ms, reasons %q; want throttle time and the quota reason", s.Multiple, s.Send.ThrottledMs, s.Verdict.Reasons)
			}
		case 1:
			if !s.Send.ThrottledMs.OK || s.Send.ThrottledMs.V != 0 {
				t.Errorf("1x (under the quota): throttled %+v ms, want a measured 0", s.Send.ThrottledMs)
			}
		}
	}
	if strings.Join(got, ", ") != "1x pass, 2x pass, 4x fail, 3x fail" {
		t.Errorf("steps = %v; want 1x pass, 2x pass, 4x fail, 3x fail", got)
	}
	// The quota allows 2.5x; the range must contain it.
	if ku.CapacityLow != 2 || ku.CapacityHigh != 3 {
		t.Errorf("capacity = [%g, %g), want [2, 3)", ku.CapacityLow, ku.CapacityHigh)
	}
	if !strings.HasPrefix(ku.Verdict, "✅ Sustains 2x the recorded window's rate and fails at 3x.") {
		t.Errorf("verdict = %q", ku.Verdict)
	}
	for _, s := range ku.Steps {
		if s.Verdict.Status == "pass" && !s.Reconcile.OK {
			t.Errorf("%gx: observer and brokers disagree: %s", s.Multiple, s.Reconcile.Detail)
		}
	}
	// One reader client per step: each step reports the connections its own reader opened.
	brokers, err := adm.ListBrokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range ku.Steps {
		if n, limit := s.ReaderConnections, int64(2*len(brokers)+1); n == 0 || n > limit {
			t.Errorf("%gx: the replay reader opened %d broker connections; want 1 to %d (one client for the step)", s.Multiple, n, limit)
		}
	}
	if r.Replay.Reader["read.ahead.bytes"] == "" || r.Replay.Producer["buffer.memory"] == "" {
		t.Errorf("run.json doesn't state the replay's byte caps: reader %v, producer buffer.memory %q", r.Replay.Reader, r.Replay.Producer["buffer.memory"])
	}
	if r.Replay.Foreign != 0 || r.Replay.Impossible != 0 {
		t.Errorf("replay matcher: %d foreign, %d impossible", r.Replay.Foreign, r.Replay.Impossible)
	}
	// Send delay and time to ack are distributions of every send and ack in the step's
	// window, and the timeseries has the replay's seconds, warmups too.
	var stepSends, seriesSends float64
	for _, s := range ku.Steps {
		stepSends += float64(s.Send.Sent)
		if !s.Send.Delay.OK || s.Send.Delay.N != s.Send.Sent || !s.Send.Ack.OK || s.Send.Ack.N != s.Send.Acked {
			t.Errorf("%gx: send delay %+v over %d sends, time to ack %+v over %d acks; want one value for each", s.Multiple, s.Send.Delay, s.Send.Sent, s.Send.Ack, s.Send.Acked)
		}
	}
	for _, p := range r.Series {
		if p.Source == "replay" && p.Metric == "sent" {
			seriesSends += p.Value
		}
	}
	if seriesSends < stepSends {
		t.Errorf("the timeseries has %.0f replay sends; want at least the steps' %.0f", seriesSends, stepSends)
	}
}
