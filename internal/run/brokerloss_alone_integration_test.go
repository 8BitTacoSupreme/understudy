//go:build integration

package run

// Broker-loss without a ladder, alone (understudy run broker-loss) and with no-loss (understudy run
// broker-loss no-loss), against the 3-broker lab:  make it-lab3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// checksNamed are r's preflight checks of that name.
func checksNamed(r *Result, name string) []Check {
	var cs []Check
	for _, c := range r.Preflight.Checks {
		if c.Name == name {
			cs = append(cs, c)
		}
	}
	return cs
}

// The whole test with no ladder: the operator stops broker-2 (node 12), then starts it, once the
// run waits for a broker to leave.
func TestLab3BrokerLossAlone(t *testing.T) {
	cfg, p, _, adm := lab3Mirror(t, "it-bl-alone")
	cfg.WithTests([]string{"broker-loss"})
	var called atomic.Bool
	restarted := make(chan struct{}) // closed once restartErr is set
	var restartErr error
	operator := func(context.Context) {
		called.Store(true)
		defer close(restarted)
		err := labCompose("stop", "broker-2")
		restartErr = errors.Join(err, labCompose("start", "broker-2"))
	}
	// A failed test must not leave broker-2 down. Registered twice, as in
	// TestLab3BrokerLossBrokerNeverReturns: kadm can't delete the group through broker 12 while it
	// is out.
	restore := sync.OnceFunc(func() {
		if called.Load() {
			<-restarted // labCompose has its own time limit
		}
		if err := labCompose("start", "broker-2"); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		if _, err := lab3Whole(90 * time.Second); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	t.Cleanup(restore)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: lab3Timing, Tests: []string{"broker-loss"}, ConfirmBrokerLoss: true, BrokerLossOperator: operator})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	t.Cleanup(restore)
	if !called.Load() {
		t.Fatalf("status %q (%s), broker-loss %+v: the operator was never called, so broker-2 wasn't restarted", r.Status, r.Reason, r.BrokerLoss)
	}
	<-restarted
	if restartErr != nil {
		t.Fatal(restartErr)
	}
	if r.Status != "complete" || r.KeepUp != nil || r.CatchUp != nil || r.NoLoss != nil {
		t.Errorf("status %q (%s), keep-up %+v, catch-up %+v, no-loss %+v; want complete, with broker-loss alone",
			r.Status, r.Reason, r.KeepUp, r.CatchUp, r.NoLoss)
	}
	bl := r.BrokerLoss
	if bl == nil || bl.LeftBroker == nil || *bl.LeftBroker != 12 || bl.ReturnedAt.IsZero() || bl.IsrFullAt.IsZero() {
		t.Fatalf("broker-loss %+v; want broker 12 left, returned and its ISR full", bl)
	}
	t.Logf("alone: recovery %.1f s, baseline p99 %+v, peak p99 %+v, verdict %s", *bl.RecoverySeconds, bl.BaselineP99Ms, bl.PeakP99Ms, bl.Verdict)
	if bl.Status != "pass" && bl.Status != "degraded" {
		t.Errorf("broker-loss %s: %q %q, want pass or degraded", bl.Status, bl.Verdict, bl.Reasons)
	}
	if want := "broker-loss: baseline pass, landed "; !strings.Contains(out.String(), want) {
		t.Errorf("the output has no %q", want)
	}
	// The run says first which tests are on.
	if cs := r.Preflight.Checks; len(cs) == 0 || cs[0].Name != "tests" {
		t.Errorf("preflight's checks are %+v, want tests first", cs)
	}
	if cs := checksNamed(r, "tests"); len(cs) != 1 || cs[0].Status != "pass" || cs[0].Detail != "tests on: broker-loss" {
		t.Errorf("preflight's tests check is %+v, want one pass: tests on: broker-loss", cs)
	}
	// 200 records/s are seeded; the 20 s after the warmup wrap the 6 s window.
	if want, cs := "200.0 records/s in the 20 s after the 5 s warmup", checksNamed(r, "baseline"); len(cs) != 1 || cs[0].Status != "pass" || !strings.HasPrefix(cs[0].Detail, want) {
		t.Errorf("preflight's baseline check is %+v, want one pass that starts %q", cs, want)
	}
	// The run's measured window is the baseline, with every broker's metrics.
	if d := r.WindowEnd.Sub(r.WindowStart); d != lab3Timing.Baseline || !r.WindowEnd.Before(bl.LeftAt) {
		t.Errorf("the measured window is %v to %v; want %v that end before the leave at %v", r.WindowStart, r.WindowEnd, lab3Timing.Baseline, bl.LeftAt)
	}
	if r.E2E.Window.E2E.N == 0 {
		t.Errorf("the measured window's E2E is %+v, want records", r.E2E.Window.E2E)
	}
	if rate := r.E2E.RecordsPerSec; !rate.OK || math.Abs(rate.V-seedRate) > 0.1*seedRate {
		t.Errorf("the measured window's rate is %+v, want the recorded %d records/s, within 10%%: the load is 1x", rate, seedRate)
	}
	if len(r.Brokers) != 3 || slices.ContainsFunc(r.Brokers, func(b EndpointBroker) bool { return !b.Window.RequestHandlerIdle.OK }) {
		t.Errorf("brokers %+v, want three, each with a request-handler idle", r.Brokers)
	}
	rebuildCheck(t, r)
}

// lab3Pair runs broker-loss and no-loss, by name, through a real restart: once the run waits for a
// broker to leave, broker-2 (node 12) is stopped, whileOut is called, and broker-2 is started. It
// returns the result of a run that had no ladder, saw broker 12 leave and return, and checked
// no-loss.
func lab3Pair(t *testing.T, name string, whileOut func(replayAs string) error) *Result {
	t.Helper()
	cfg, p, replayAs, adm := lab3Mirror(t, name)
	tests := []string{"broker-loss", "no-loss"}
	cfg.WithTests(tests)
	var called atomic.Bool
	restarted := make(chan struct{}) // closed once restartErr is set
	var restartErr error
	operator := func(context.Context) {
		called.Store(true)
		defer close(restarted)
		err := labCompose("stop", "broker-2")
		if err == nil {
			err = whileOut(replayAs)
		}
		restartErr = errors.Join(err, labCompose("start", "broker-2"))
	}
	// Registered twice, as in TestLab3BrokerLossAlone.
	restore := sync.OnceFunc(func() {
		if called.Load() {
			<-restarted // labCompose and whileOut have their own time limits
		}
		if err := labCompose("start", "broker-2"); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		if _, err := lab3Whole(90 * time.Second); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	t.Cleanup(restore)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: lab3Timing, Tests: tests, ConfirmBrokerLoss: true, BrokerLossOperator: operator})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	t.Cleanup(restore)
	if !called.Load() {
		t.Fatalf("status %q (%s), broker-loss %+v: the operator was never called, so broker-2 wasn't restarted", r.Status, r.Reason, r.BrokerLoss)
	}
	<-restarted
	if restartErr != nil {
		t.Fatal(restartErr)
	}
	if r.Status != "complete" || r.KeepUp != nil || r.CatchUp != nil {
		t.Errorf("status %q (%s), keep-up %+v, catch-up %+v; want complete, with neither", r.Status, r.Reason, r.KeepUp, r.CatchUp)
	}
	if bl := r.BrokerLoss; bl == nil || bl.LeftBroker == nil || *bl.LeftBroker != 12 || bl.ReturnedAt.IsZero() || bl.IsrFullAt.IsZero() {
		t.Fatalf("broker-loss %+v; want broker 12 left, returned and its ISR full", bl)
	}
	if r.NoLoss == nil {
		t.Fatal("no-loss didn't run")
	}
	t.Logf("no-loss: %+v", *r.NoLoss)
	return r
}

// The proof: named together, broker-loss and no-loss run without a ladder, and no-loss finds every
// record of the 1x step, those acked after broker 12 left among them, and says how many those were.
func TestLab3BrokerLossAndNoLoss(t *testing.T) {
	r := lab3Pair(t, "it-bl-pair", func(string) error { return nil })
	n, after := r.NoLoss, r.BrokerLoss.Sends.Acked
	if n.Status != "pass" || n.Acked != n.Read || n.FailedSends != 0 {
		t.Errorf("no-loss %+v; want a pass with every acked record read, and no failed send", n)
	}
	if after <= 0 || after >= n.Acked {
		t.Errorf("%d of %d records were acked after the leave; want some, and not all", after, n.Acked)
	}
	if want := fmt.Sprintf("(%d checked at 1× traffic only, %d of them after broker 12 left).", n.Acked, after); !strings.HasSuffix(n.Verdict, want) {
		t.Errorf("no-loss says %q, want it to end %q", n.Verdict, want)
	}
	if cs := checksNamed(r, "tests"); len(cs) != 1 || cs[0].Status != "pass" || cs[0].Detail != "tests on: broker-loss, no-loss" {
		t.Errorf("preflight's tests check is %+v, want one pass: tests on: broker-loss, no-loss", cs)
	}
	// Without a ladder too, preflight checks that the target holds still, and the judged minute.
	for _, name := range []string{"no-loss target", "baseline"} {
		if cs := checksNamed(r, name); len(cs) != 1 || cs[0].Status != "pass" {
			t.Errorf("preflight's %s check is %+v, want one pass", name, cs)
		}
	}
	rebuildCheck(t, r)
}

// The control: the same run fails when another client writes one record to the replayAs topic while
// broker 12 is out. So no-loss counts through the restart, and can go red. It doesn't show that a
// lost record is caught: no live test makes one, and unit tests cover that count.
func TestLab3BrokerLossAndNoLossSeesAForeignRecord(t *testing.T) {
	r := lab3Pair(t, "it-bl-pair-foreign", func(replayAs string) error {
		cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP"), ",")...),
			kgo.RequiredAcks(kgo.AllISRAcks())) // min.insync.replicas is 2, and two of three replicas are up
		if err != nil {
			return err
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return cl.ProduceSync(ctx, &kgo.Record{Topic: replayAs, Value: []byte("another writer's")}).FirstErr()
	})
	if n := r.NoLoss; n.Status != "fail" || n.Lost != 0 || n.Foreign != 1 {
		t.Errorf("no-loss %+v; want a fail with none lost and one foreign", n)
	}
}

// A cluster that can't pass at 1x: a producer quota that lets through a third of the load. The run
// asks for nothing, so nothing is restarted.
func TestLab3BrokerLossAloneNotRunWhenTheBaselineFails(t *testing.T) {
	cfg, p, _, adm := lab3Mirror(t, "it-bl-alone-quota")
	cfg.WithTests([]string{"broker-loss"})
	setClientQuota(t, adm, "understudy-replay", "producer_byte_rate", seedRate*seedValueBytes/9) // per broker, and there are three
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	tm := lab3Timing
	tm.LeaveWait = 10 * time.Second // a run that does ask for the restart ends soon
	var called atomic.Bool
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: tm, ConfirmBrokerLoss: true, BrokerLossOperator: func(context.Context) { called.Store(true) }})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	if called.Load() {
		t.Error("the operator was called on a cluster that didn't pass the check at 1x")
	}
	if strings.Contains(out.String(), "waiting up to") {
		t.Error("the run waited for a broker to leave on a cluster that didn't pass the check at 1x")
	}
	if r.Status != "complete" {
		t.Errorf("status %q (%s), want complete", r.Status, r.Reason)
	}
	// Only a fail says that the cluster didn't pass: an inconclusive check says that it couldn't judge.
	want := "⚠️ Broker loss: not run: the cluster didn't pass the check at 1×: "
	if bl := r.BrokerLoss; bl == nil || bl.Status != "not run" || !strings.HasPrefix(bl.Verdict, want) {
		t.Errorf("broker_loss %+v, want not run, with a verdict that starts %q", bl, want)
	}
	rebuildCheck(t, r)
}

// Preflight refuses a run without a ladder when its broker-loss could never pass the check at 1x:
// an exporter without a judged metric, or a judged minute with no records. With keep-up on, the
// exporter only gets a warning, and no minute is judged.
func TestLab3BrokerLossAlonePreflight(t *testing.T) {
	cfg, p, _, _ := lab3Mirror(t, "it-bl-alone-preflight")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	preflight := func(t *testing.T, tm Timing) (*Result, error) {
		var out strings.Builder
		r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
			Timing: tm, ConfirmBrokerLoss: true, PreflightOnly: true})
		t.Logf("preflight output:\n%s", out.String())
		return r, err
	}

	t.Run("an exporter without request-handler idle", func(t *testing.T) {
		// broker-2's exporter, without the lines of that metric.
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			resp, err := http.Get("http://localhost:9405/metrics")
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			for line := range bytes.Lines(body) {
				if !bytes.Contains(line, []byte("RequestHandlerAvgIdlePercent")) {
					_, _ = w.Write(line)
				}
			}
		}))
		defer proxy.Close()
		exporters := cfg.Clusters["lab"].Metrics.Prometheus
		cfg.Clusters["lab"].Metrics.Prometheus = []string{exporters[0], proxy.URL, exporters[2]}
		defer func() { cfg.Clusters["lab"].Metrics.Prometheus = exporters }()
		for _, tc := range []struct {
			tests   []string
			status  string
			refused bool
		}{
			{[]string{"broker-loss"}, "fail", true},
			{[]string{"broker-loss", "no-loss"}, "fail", true},
			{[]string{"keep-up", "broker-loss"}, "warn", false},
		} {
			cfg.WithTests(tc.tests)
			r, err := preflight(t, lab3Timing)
			if r == nil {
				t.Fatalf("%v: no result: %v", tc.tests, err)
			}
			if cs := checksNamed(r, "jmx "+proxy.URL); len(cs) != 1 || cs[0].Status != tc.status || !strings.Contains(cs[0].Detail, "request-handler idle (RequestHandlerAvgIdlePercent)") {
				t.Errorf("%v: the exporter's check is %+v, want one %s that names request-handler idle", tc.tests, cs, tc.status)
			}
			if tc.refused != errors.Is(err, ErrPreflight) || !tc.refused && err != nil {
				t.Errorf("%v: error %v, want a preflight refusal: %v", tc.tests, err, tc.refused)
			}
			// With keep-up on, broker-loss is gated by the ladder: no minute of its own is judged.
			if cs := checksNamed(r, "baseline"); slices.Contains(tc.tests, "keep-up") && len(cs) != 0 {
				t.Errorf("%v: preflight has a baseline check %+v, want none with a ladder", tc.tests, cs)
			}
		}
	})

	t.Run("a judged minute with no records", func(t *testing.T) {
		cfg.WithTests([]string{"broker-loss"})
		from, err := time.Parse(time.RFC3339Nano, cfg.Source.Window.From)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Source.Window.To = from.Add(time.Minute).Format(time.RFC3339Nano) // the records are in its first 6 s
		tm := lab3Timing
		tm.Warmup = 10 * time.Second
		r, err := preflight(t, tm)
		if r == nil || !errors.Is(err, ErrPreflight) {
			t.Fatalf("result %+v, error %v, want a preflight refusal", r, err)
		}
		if want, cs := "the window has no records in the 20 s after the 10 s warmup", checksNamed(r, "baseline"); len(cs) != 1 || cs[0].Status != "fail" || !strings.HasPrefix(cs[0].Detail, want) {
			t.Errorf("preflight's baseline check is %+v, want one fail that starts %q", cs, want)
		}
		if want, cs := "only its first 30 s is certain to be replayed", checksNamed(r, "window length"); len(cs) != 1 || cs[0].Status != "warn" || !strings.Contains(cs[0].Detail, want) {
			t.Errorf("preflight's window length check is %+v, want one warn that says %q", cs, want)
		}
	})
}
