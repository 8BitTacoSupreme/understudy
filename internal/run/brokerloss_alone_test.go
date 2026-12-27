package run

import (
	"context"
	"errors"
	"io"
	"net"
	"reflect"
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
	"github.com/8BitTacoSupreme/understudy/internal/window"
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

// totalTimeNote is the note every run through mirror ends with.
const totalTimeNote = "Broker TotalTimeMs is rounded to whole ms per request by Kafka (RequestChannel.scala), so sub-ms requests count as 0."

// Broker-loss alone, through mirror: the operator is asked only when the 1x baseline passed
// keep-up's whole check, its load is still running and no signal came (6.3 D4). The warmup is
// 3 min and the baseline 1 min, and the last scrape gets 4.2 s to land, so the check comes at
// 4 min 4.2 s. A run that ends before it has measured no baseline, so its notes describe none.
// The clock is synctest's.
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
				notes := []string{brokerLossAloneNote, totalTimeNote}
				if c.took < checked {
					notes = notes[1:]
				}
				if !slices.Equal(r.Notes, notes) {
					t.Errorf("notes %q; want %q", r.Notes, notes)
				}
			})
		})
	}
}

// A broker-loss that a gate stops has no baseline at all, and its run's notes describe none.
func TestBrokerLossAloneGatedHasNoBaselineNote(t *testing.T) {
	opens(t, func(e *engine, ctx context.Context) (*session, error) { return loadSession(ctx, e, &loadOnly{}), nil })
	synctest.Test(t, func(t *testing.T) {
		e := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true})
		e.r.Preflight.Cluster.Brokers = e.r.Preflight.Cluster.Brokers[:1]
		e.mirror(t.Context())
		if v, want := e.r.BrokerLoss.Verdict, "⚠️ Broker loss: not run: the cluster has one broker."; v != want || !slices.Equal(e.r.Notes, []string{totalTimeNote}) {
			t.Errorf("verdict %q, notes %q; want %q and only %q", v, e.r.Notes, want, totalTimeNote)
		}
	})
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

// signalAt is a ctx with a signal that comes right after its first Err from at on: that read says
// no signal has come, and what is read next sees all that the signal did.
type signalAt struct {
	context.Context
	at     time.Time
	signal func()
}

func (c *signalAt) Err() error {
	err := c.Context.Err()
	if err == nil && !time.Now().Before(c.at) {
		c.signal()
	}
	return err
}

// The same through mirror, with a signal that comes while the check runs, right after ctx was
// read: the step it ended is not taken for a cluster that failed at 1x, and the run is aborted.
// signalAt puts the signal in that gap every time.
func TestBrokerLossAloneSignalWhileTheCheckRuns(t *testing.T) {
	judges(t, StepVerdict{Status: "pass"})
	opens(t, func(e *engine, ctx context.Context) (*session, error) { return loadSession(ctx, e, &loadOnly{}), nil })
	synctest.Test(t, func(t *testing.T) {
		terminal, typed := io.Pipe() // nobody types
		defer typed.Close()
		out := &lockedOut{}
		e := aloneEngine(out, Options{Prompt: terminal})
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		signalled := 0
		ctx := &signalAt{Context: parent, at: time.Now().Add(4*time.Minute + 4200*time.Millisecond), signal: func() {
			signalled++
			cancel()
			synctest.Wait() // until the step has ended with it
		}}
		e.mirror(ctx)
		if signalled != 1 {
			t.Fatalf("the signal came %d times; want once, as the check runs", signalled)
		}
		const want = "⚠️ Broker loss: stopped by signal before the event finished."
		if v := e.r.BrokerLoss.Verdict; e.r.Status != "aborted" || v != want {
			t.Errorf("status %q, verdict %q; want aborted, %q", e.r.Status, v, want)
		}
		if strings.Contains(out.String(), asks) {
			t.Errorf("the operator was asked after a signal:\n%s", out.String())
		}
	})
}

// idleGroup is a consumer group of Understudy's with no members: starting a real one needs a
// broker. Its stats, which hold the throttle a step reads, are set the way StartGroup sets them.
func idleGroup() *replay.Group {
	g := &replay.Group{}
	st := reflect.ValueOf(g).Elem().FieldByName("st")
	*(**replay.Stats)(st.Addr().UnsafePointer()) = replay.NewStats()
	return g
}

// The baseline's consumer lag is judged when Understudy's group is on, as keep-up judges a
// step's, and isn't when it is off (target.consumers.members: 0).
func TestBrokerLossAloneJudgesLagWhenTheGroupIsOn(t *testing.T) {
	for _, c := range []struct {
		name  string
		group *replay.Group
		on    bool
	}{
		{"group on", idleGroup(), true},
		{"group off", nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var got []lagRule
			old := judgeBaseline
			defer func() { judgeBaseline = old }()
			judgeBaseline = func(_ Step, _ float64, lag lagRule) StepVerdict {
				got = append(got, lag)
				return StepVerdict{Status: "pass"}
			}
			synctest.Test(t, func(t *testing.T) {
				e := aloneEngine(io.Discard, Options{})
				s := loadSession(t.Context(), e, &loadOnly{})
				defer s.sc.stop()
				s.group = c.group
				end := time.Now()
				if notRun := e.baselineHealth(t.Context(), s, make(chan error, 1), end.Add(-4*time.Minute), end); notRun != "" {
					t.Errorf("not run %q; want a pass", notRun)
				}
			})
			if want := []lagRule{{On: c.on, MaxGrowthPerMin: 7}}; !slices.Equal(got, want) {
				t.Errorf("the baseline is judged with lag rules %+v; want %+v", got, want)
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
		want := []string{brokerLossAloneNote, totalTimeNote}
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
		if bl := e.r.BrokerLoss; !bl.BaselineStarted.IsZero() || bl.BaselineP99Ms != (window.Value{}) {
			t.Errorf("baseline started %v, its p99 %+v; want neither: no baseline began", bl.BaselineStarted, bl.BaselineP99Ms)
		}
	})
}

// After a ladder a failed reset doesn't end broker-loss, as in catch-up: the baseline runs, and
// the result is inconclusive with the reset's error, never "not run". A signal as the baseline
// starts ends this one.
func TestBrokerLossAfterALadderRunsOnWhenTheGroupResetFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		e := aloneEngine(&signalOn{line: "baseline at 1x", signal: cancel}, Options{ConfirmBrokerLoss: true})
		e.r.KeepUp = &KeepUp{CapacityLow: 1}
		// Every broker refuses, after a second, so the reset fails and takes time.
		cl, err := kgo.NewClient(append(e.conn, kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
			time.Sleep(time.Second)
			return nil, errors.New("connection refused")
		}))...)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		s := loadSession(ctx, e, &loadOnly{})
		defer s.sc.stop()
		s.group, s.adm = &replay.Group{}, kadm.NewClient(cl)
		start := time.Now()
		if !e.brokerLoss(ctx, s) {
			t.Error("the signal in the baseline isn't reported")
		}
		const verdict, reset = "⚠️ Broker loss: stopped by signal before the event finished.", "Understudy's consumer group couldn't start at the topics' end: "
		bl := e.r.BrokerLoss
		if bl.Status != "inconclusive" || bl.Verdict != verdict || len(bl.Reasons) == 0 || !strings.HasPrefix(bl.Reasons[0], reset) {
			t.Errorf("broker-loss %s: %q, reasons %q; want inconclusive: %q, then %q…", bl.Status, bl.Verdict, bl.Reasons, verdict, reset)
		}
		if want := (window.Value{Why: "stopped during the baseline"}); !bl.BaselineStarted.Equal(start) || bl.BaselineP99Ms != want {
			t.Errorf("baseline started %v, its p99 %+v; want %v, before the reset, and %+v", bl.BaselineStarted, bl.BaselineP99Ms, start, want)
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

// The sweep as the session closes is for a run with no ladder. After one it would count as
// foreign, in run.json, what the last step's sweep left.
func TestSessionCloseSweepsOnlyWithoutALadder(t *testing.T) {
	for _, c := range []struct {
		name             string
		keepUp           *KeepUp
		pending, foreign int
	}{
		{"no ladder", nil, 0, 1},
		{"after a ladder", &KeepUp{}, 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := aloneEngine(io.Discard, Options{})
				e.r.KeepUp = c.keepUp
				s := loadSession(t.Context(), e, &loadOnly{})
				s.j.Read("t", 0, 1, time.Now()) // another writer's
				time.Sleep(2 * time.Minute)     // past the sweep's one-minute age
				s.close(e.r)
				if _, pending := s.j.Pending(); pending != c.pending || e.r.Replay.Foreign != c.foreign {
					t.Errorf("%d reads pending after the close, foreign %d; want %d and %d", pending, e.r.Replay.Foreign, c.pending, c.foreign)
				}
			})
		})
	}
}

// Broker-loss alone is judged on the minute after the warmup, which is always the same recorded
// one: preflight refuses a window with nothing in it, and says when the window is longer than what
// is certain to be replayed. The window has one record a second from quiet on, at offset = its second.
func TestPreflightBaseline(t *testing.T) {
	const (
		longer = "warn window length: the window is 1 h long, and broker-loss alone replays it from its start: only its first 4 min is certain to be replayed, so a later peak may never be sent (start the window at the peak)"
		none   = "fail baseline: the window has no records in the 1 min after the 3 min warmup, which broker-loss is judged on: no run could pass its check at 1×"
	)
	rates := func(minute, window string) string {
		return "pass baseline: " + minute + " records/s in the 1 min after the 3 min warmup, which broker-loss is judged on; the window averages " + window + " records/s"
	}
	for _, c := range []struct {
		name          string
		length, quiet time.Duration
		recorded      replay.Range // a rerun's window; a run's is what the timestamps resolve to
		refused       error        // from offsets
		want          []string     // the checks, "status name: detail"
		err           bool
	}{
		{"the warmup and the baseline", 4 * time.Minute, 0, replay.Range{}, nil, []string{rates("1.0", "1.0")}, false},
		{"longer", time.Hour, 0, replay.Range{}, nil, []string{longer, rates("1.0", "1.0")}, false},
		{"the peak comes later", time.Hour, 30 * time.Minute, replay.Range{}, nil, []string{longer, none}, true},
		{"loops inside the baseline", 100 * time.Second, 10 * time.Second, replay.Range{}, nil, []string{rates("0.8", "0.9")}, false}, // [80, 100), then [0, 40)
		{"shorter than the baseline", 6 * time.Second, 3 * time.Second, replay.Range{}, nil, []string{rates("0.5", "0.5")}, false},    // ten passes
		// The minute is [180, 240) by the timestamps, whatever a rerun recorded.
		{"recorded offsets", 4 * time.Minute, 0, replay.Range{Start: 0, End: 210}, nil, []string{rates("0.5", "0.9")}, false},
		{"recorded offsets from inside the minute", 4 * time.Minute, 0, replay.Range{Start: 190, End: 230}, nil, []string{rates("0.7", "0.2")}, false},
		{"recorded offsets before the minute", 4 * time.Minute, 0, replay.Range{Start: 0, End: 150}, nil, []string{none}, true},
		{"offsets refused", 4 * time.Minute, 0, replay.Range{}, errors.New("offsets at window start: refused"),
			[]string{"fail baseline: offsets at window start: refused"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			second := func(at time.Time) int64 { return int64(max(at.Sub(t0), c.quiet).Seconds()) }
			offsets := func(from, to time.Time) (replay.Ranges, error) {
				return replay.Ranges{"t": {0: {Start: second(from), End: second(to)}}}, c.refused
			}
			w := sessionWindow(t0, t0.Add(c.length))
			ranges, _ := offsets(w.From, w.From.Add(w.Length))
			if c.recorded.End > 0 {
				ranges["t"][0] = c.recorded
			}
			e := aloneEngine(io.Discard, Options{})
			err := e.preflightBaseline(ranges, w, offsets)
			var got []string
			for _, k := range e.r.Preflight.Checks {
				got = append(got, k.Status+" "+k.Name+": "+k.Detail)
			}
			if !slices.Equal(got, c.want) || (err != nil) != c.err {
				t.Errorf("checks %q, error %v; want %q, an error: %v", got, err, c.want, c.err)
			}
		})
	}
}

// Conditions shape keep-up's steps only, so without keep-up preflight neither checks nor lists them.
func TestPreflightSkipsConditionsWithoutKeepUp(t *testing.T) {
	for _, on := range []bool{true, false} {
		e := aloneEngine(io.Discard, Options{})
		e.cfg.Tests.KeepUp.Enabled, e.cfg.Tests.KeepUp.Multiples = &on, []float64{1}
		e.cfg.Source.Conditions = &config.Conditions{Events: []config.Event{{At: "2h", Pause: "10s"}}} // past any step
		_, err := e.preflightConditions(1000, 4*time.Minute)
		if n := len(e.r.Preflight.Checks); (err != nil) != on || (n > 0) != on {
			t.Errorf("keep-up on %v: %d checks, error %v; want the event refused only with keep-up on", on, n, err)
		}
	}
}

// Preflight's tests row lists what the run does, and names the tests that turned keep-up on
// when keep-up itself wasn't named (D3).
func TestTestsDetail(t *testing.T) {
	for _, c := range []struct{ named, want string }{
		{"broker-loss", "this run does broker-loss"},
		{"keep-up catch-up", "this run does keep-up, catch-up"},
		{"catch-up", "this run does keep-up, catch-up; keep-up wasn't named, but catch-up needs its ladder"},
		{"broker-loss no-loss", "this run does keep-up, broker-loss, no-loss; keep-up wasn't named, but no-loss needs its ladder"},
		{"no-loss catch-up", "this run does keep-up, catch-up, no-loss; keep-up wasn't named, but catch-up and no-loss need its ladder"},
	} {
		named, cfg := strings.Fields(c.named), &config.Config{}
		cfg.WithTests(named)
		if got := testsDetail(cfg.Tests.Names(), named); got != c.want {
			t.Errorf("%s named: %q, want %q", c.named, got, c.want)
		}
	}
}
