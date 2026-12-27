package run

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// aloneEngine is a mirror engine with broker-loss the only test on, a 3-minute warmup, on a
// cluster of three whose brokers refuse connections.
func aloneEngine(out io.Writer, o Options) *engine {
	o.Out, o.Timing = out, Timing{Warmup: 3 * time.Minute, Step: time.Minute}
	members, commitMs, recovery, p99, growth := 0, 5000, 120, 100.0, 7.0
	cfg := &config.Config{Source: config.Source{Mode: "mirror"}}
	cfg.WithTests([]string{"broker-loss"})
	cfg.Target.Consumers = config.Consumers{Members: &members, CommitIntervalMs: &commitMs}
	cfg.Thresholds.RecoverySeconds, cfg.Thresholds.P99Ms, cfg.Thresholds.MaxLagGrowthPerMin = &recovery, &p99, &growth
	r := &Result{Cluster: "lab", Replay: &ReplayInfo{}, Preflight: Preflight{RTTFloorMs: map[int32]float64{11: 0.4, 12: 0.2, 13: 0.3},
		Cluster: &kadmin.Cluster{Brokers: []kadmin.Broker{{ID: 11}, {ID: 12}, {ID: 13}}}}}
	return &engine{o: o, r: r, cfg: cfg, cluster: &config.Cluster{Brokers: []string{"localhost:9092"}}, topics: []string{"t"},
		conn: []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}}
}

// opens makes mirror run on what open returns, until the test ends.
func opens(t *testing.T, open func(*engine, context.Context) (*session, error)) {
	old := openSession
	t.Cleanup(func() { openSession = old })
	openSession = open
}

// judges makes the baseline's judge return v, until the test ends. It has to be given the limits
// of aloneEngine's config, with the lag rule off, as the group is.
func judges(t *testing.T, v StepVerdict) {
	old := judgeBaseline
	t.Cleanup(func() { judgeBaseline = old })
	judgeBaseline = func(_ Step, p99Ms float64, lag lagRule) StepVerdict {
		if want := (lagRule{MaxGrowthPerMin: 7}); p99Ms != 100 || lag != want {
			t.Errorf("the baseline is judged by p99 %v ms, lag %+v; want 100, %+v", p99Ms, lag, want)
		}
		return v
	}
}

// Broker-loss alone, through mirror: the operator is asked only when the 1x baseline passed
// keep-up's whole check, its load is still running and no signal came (6.3 D4). The warmup is
// 3 min and the baseline 1 min, and the last scrape gets 4.2 s to land, so the check comes at
// 4 min 4.2 s. The clock is synctest's.
func TestBrokerLossAloneChecksTheClusterBeforeItAsks(t *testing.T) {
	const (
		checked   = 4*time.Minute + 4200*time.Millisecond
		notRun    = "⚠️ Broker loss: not run: "
		unhealthy = notRun + "the cluster didn't pass the check at 1×: "
		signalled = "⚠️ Broker loss: stopped by signal before the event finished."
	)
	pass := &StepVerdict{Status: "pass"}
	lost := errors.New("the source lost part of the window")
	for _, c := range []struct {
		name         string
		judged       *StepVerdict // nil: keep-up's own judge
		dies, signal time.Duration
		asked        bool
		took         time.Duration
		status       string // the run's
		verdict      string
	}{
		{"pass", pass, 0, 0, true, checked + 5*time.Minute, "complete", notRun + "no answer at the prompt."},
		{"nothing read", nil, 0, 0, false, checked, "complete", unhealthy + "no E2E was measured."},
		{"fail", &StepVerdict{Status: "fail", Reasons: []string{"E2E p99 400.0 ms is over the 100 ms threshold", "second"}}, 0, 0, false, checked, "complete",
			unhealthy + "E2E p99 400.0 ms is over the 100 ms threshold."},
		{"inconclusive", &StepVerdict{Status: "inconclusive", Reasons: []string{"broker 12: request-handler idle is unknown"}}, 0, 0, false, checked, "complete",
			unhealthy + "broker 12: request-handler idle is unknown."},
		{"dead step", pass, 90 * time.Second, 0, false, checked, "complete", unhealthy + "replay error: the source lost part of the window."},
		{"dead step at the prompt", pass, 5 * time.Minute, 0, true, 5 * time.Minute, "complete",
			notRun + "the 1× load stopped before a broker left: the source lost part of the window."},
		{"signal in the baseline", pass, 0, 90 * time.Second, false, 90 * time.Second, "aborted", signalled},
		{"signal in the scrape wait", pass, 0, 242 * time.Second, false, 242 * time.Second, "aborted", signalled},
		{"signal at the prompt", pass, 0, 5 * time.Minute, true, 5 * time.Minute, "aborted", signalled},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.judged != nil {
				judges(t, *c.judged)
			}
			opens(t, func(e *engine, ctx context.Context) (*session, error) {
				return loadSession(ctx, e, &loadOnly{dies: c.dies, err: lost}), nil
			})
			synctest.Test(t, func(t *testing.T) {
				terminal, typed := io.Pipe() // nobody types
				defer typed.Close()
				out := &lockedOut{}
				e := aloneEngine(out, Options{Prompt: terminal})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if c.signal > 0 {
					time.AfterFunc(c.signal, cancel)
				}
				start := time.Now()
				e.mirror(ctx)
				if took := time.Since(start); took != c.took {
					t.Errorf("ended after %v, want %v", took, c.took)
				}
				r := e.r
				if r.KeepUp != nil || r.CatchUp != nil || r.NoLoss != nil {
					t.Errorf("keep-up %+v, catch-up %+v, no-loss %+v; want broker-loss alone", r.KeepUp, r.CatchUp, r.NoLoss)
				}
				if r.Status != c.status || r.BrokerLoss.Verdict != c.verdict {
					t.Errorf("status %q, verdict %q; want %q, %q", r.Status, r.BrokerLoss.Verdict, c.status, c.verdict)
				}
				if asked := strings.Contains(out.String(), asks); asked != c.asked {
					t.Errorf("the operator was asked: %v, want %v:\n%s", asked, c.asked, out.String())
				}
			})
		})
	}
}

// A signal ends the 1x step too, so once one has come the baseline gets no verdict: it would read
// as a load that stopped. Here the wait is over as the signal comes, and either may be read first,
// so 20 tries.
func TestBrokerLossAloneSignalIsNotAnUnhealthyCluster(t *testing.T) {
	for range 20 {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			out := &lockedOut{}
			e := aloneEngine(out, Options{})
			s := loadSession(ctx, e, &loadOnly{})
			defer s.sc.stop()
			step := make(chan error, 1)
			step <- ctx.Err()
			end := time.Now().Add(-time.Minute)
			if got := e.baselineHealth(ctx, s, step, end.Add(-4*time.Minute), end); got != "" || out.String() != "" {
				t.Errorf("not run %q, output %q; want no verdict on the baseline", got, out.String())
			}
		})
	}
}

// The minute before the prompt is the run's measured window, so report.md and the CSVs describe
// something real, and the notes say how the load was made, with nothing about steps.
func TestBrokerLossAloneMeasuresItsBaselineMinute(t *testing.T) {
	judges(t, StepVerdict{Status: "fail", Reasons: []string{"no"}})
	opens(t, func(e *engine, ctx context.Context) (*session, error) {
		s := loadSession(ctx, e, &loadOnly{})
		go func() { // two records read in each second up to the baseline's end
			for range 240 {
				for range 2 {
					s.obs.OnFetchRecordBuffered(&kgo.Record{Timestamp: time.Now().Add(-5 * time.Millisecond)})
				}
				time.Sleep(time.Second)
			}
		}()
		return s, nil
	})
	synctest.Test(t, func(t *testing.T) {
		e := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true})
		start := time.Now()
		e.mirror(t.Context())
		r := e.r
		if from, to := start.Add(3*time.Minute), start.Add(4*time.Minute); !r.WindowStart.Equal(from) || !r.WindowEnd.Equal(to) {
			t.Errorf("window %v to %v; want the minute after the warmup, %v to %v", r.WindowStart, r.WindowEnd, from, to)
		}
		if n, rate := r.E2E.Window.E2E.N, r.E2E.RecordsPerSec; r.E2E.Seconds != 60 || n != 120 || r.E2E.MinRTTFloorMs != 0.2 || !rate.OK || rate.V != 2 {
			t.Errorf("E2E over %d s, n %d, RTT floor %v ms, records/s %+v; want 60, 120, 0.2 and 2", r.E2E.Seconds, n, r.E2E.MinRTTFloorMs, rate)
		}
		if r.Reconcile.Detail == "" {
			t.Error("no reconciliation on the result")
		}
		want := []string{brokerLossAloneNote, "Broker TotalTimeMs is rounded to whole ms per request by Kafka (RequestChannel.scala), so sub-ms requests count as 0."}
		if !slices.Equal(r.Notes, want) || !strings.HasPrefix(want[0], "Broker-loss ran alone, with no keep-up ladder: ") {
			t.Errorf("notes %q; want %q", r.Notes, want)
		}
		if !slices.ContainsFunc(r.Series, func(p Point) bool { return p.Phase == "broker-loss:baseline" }) {
			t.Error("the time series has no broker-loss:baseline point")
		}
	})
}

// A group that can't be moved to the topics' end ends broker-loss before any load is sent.
func TestBrokerLossAloneStopsWhenTheGroupResetFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := &lockedOut{}
		e := aloneEngine(out, Options{ConfirmBrokerLoss: true})
		cl, err := kgo.NewClient(e.conn...) // every broker refuses, so the reset does too
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		s := loadSession(t.Context(), e, &loadOnly{})
		defer s.sc.stop()
		s.group, s.adm = &replay.Group{}, kadm.NewClient(cl)
		if e.brokerLoss(t.Context(), s) {
			t.Error("a failed reset says a signal stopped it")
		}
		const want = "⚠️ Broker loss: not run: the cluster didn't pass the check at 1×: Understudy's consumer group couldn't start the step at the topics' end: "
		if bl := e.r.BrokerLoss; bl.Status != "not run" || !strings.HasPrefix(bl.Verdict, want) {
			t.Errorf("broker-loss %s: %q; want not run: %q…", bl.Status, bl.Verdict, want)
		}
		if strings.Contains(out.String(), "baseline at 1x") {
			t.Errorf("the baseline began after a failed reset:\n%s", out.String())
		}
	})
}

// A session that doesn't open, as when the group's join is refused, leaves a broker-loss that
// says so, with what the config asked for. A signal while it opens is an abort.
func TestBrokerLossAloneWhenTheSessionDoesNotOpen(t *testing.T) {
	refused := errors.New("starting Understudy's consumer group: GROUP_AUTHORIZATION_FAILED")
	for _, c := range []struct {
		name           string
		signal         bool
		status, reason string
	}{
		{"refused", false, "failed", refused.Error()},
		{"signal", true, "aborted", "stopped by signal while the session opened: " + refused.Error()},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			opens(t, func(*engine, context.Context) (*session, error) {
				if c.signal {
					cancel()
				}
				return nil, refused
			})
			e.mirror(ctx)
			if e.r.Status != c.status || e.r.Reason != c.reason {
				t.Errorf("status %q (%q); want %q (%q)", e.r.Status, e.r.Reason, c.status, c.reason)
			}
			want := "⚠️ Broker loss: not run: the session didn't open: " + refused.Error() + "."
			if bl := e.r.BrokerLoss; bl == nil || bl.Status != "not run" || bl.Verdict != want || bl.LimitSeconds != 240 {
				t.Errorf("broker-loss %+v; want not run: %q, with a 240 s limit", bl, want)
			}
			if e.r.KeepUp != nil {
				t.Errorf("keep-up %+v; want none", e.r.KeepUp)
			}
		})
	}
}

// With no keep-up step to sweep the matcher, broker-loss alone does, at the baseline's end and as
// the session closes: another writer's records don't pile up, and are counted as foreign.
func TestBrokerLossAloneSweepsTheMatcher(t *testing.T) {
	judges(t, StepVerdict{Status: "pass"})
	var s *session
	pending := -1
	opens(t, func(e *engine, ctx context.Context) (*session, error) {
		s = loadSession(ctx, e, &loadOnly{})
		s.j.Read("t", 0, 1, time.Now()) // another writer's, before the baseline's end
		time.AfterFunc(5*time.Minute, func() {
			_, pending = s.j.Pending()
			s.j.Read("t", 0, 2, time.Now()) // and one after it
		})
		return s, nil
	})
	synctest.Test(t, func(t *testing.T) {
		e := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true})
		e.mirror(t.Context())
		if _, end := s.j.Pending(); pending != 0 || end != 0 {
			t.Errorf("%d reads pending after the baseline, %d after the run; want 0 and 0", pending, end)
		}
		if e.r.Replay.Foreign != 2 {
			t.Errorf("foreign %d; want both of the other writer's records", e.r.Replay.Foreign)
		}
	})
}
