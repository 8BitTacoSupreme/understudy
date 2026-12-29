package run

import (
	"context"
	"errors"
	"fmt"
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

// pairEngine is aloneEngine with no-loss on too. Its no-loss needs counts: the real one needs a
// producer, and so a broker.
func pairEngine(out io.Writer, o Options) *engine {
	e := aloneEngine(out, o)
	off, on := false, true
	t := &e.cfg.Tests
	t.KeepUp.Enabled, t.CatchUp.Enabled, t.BrokerLoss.Enabled, t.NoLoss.Enabled = &off, &off, &on, &on
	return e
}

// counts makes mirror's no-loss return what count does, until the test ends.
func counts(t *testing.T, count func(*engine, *session, noLossCover) *NoLoss) {
	old := countNoLoss
	t.Cleanup(func() { countNoLoss = old })
	countNoLoss = func(e *engine, _ context.Context, s *session, c noLossCover) *NoLoss { return count(e, s, c) }
}

// ackedAt has st count n records acked in at's second, the way a Producer does: a real one needs a
// broker.
func ackedAt(st *replay.Stats, at time.Time, n int64) {
	secs := reflect.ValueOf(st).Elem().FieldByName("secs")
	(*(*map[int64]*replay.SendSecond)(secs.Addr().UnsafePointer()))[at.Unix()] = &replay.SendSecond{Unix: at.Unix(), Acked: n}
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

// clusterShows makes each of broker-loss's metadata polls read what at gives for the time since the
// first one, until the test ends.
func clusterShows(t *testing.T, at func(time.Duration) brokerPoll) {
	old := brokerLossPoller
	t.Cleanup(func() { brokerLossPoller = old })
	brokerLossPoller = func(*kgo.Client, []string) func(context.Context) brokerPoll {
		start := time.Now()
		return func(context.Context) brokerPoll {
			p := at(time.Since(start))
			p.At = time.Now()
			return p
		}
	}
}

// always is a cluster whose every poll reads p.
func always(p brokerPoll) func(time.Duration) brokerPoll {
	return func(time.Duration) brokerPoll { return p }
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
		unjudged  = notRun + "the check at 1× couldn't judge the cluster: " // nothing is said against the cluster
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
		{"nothing read", nil, 0, 0, false, checked, "complete", unjudged + "no E2E was measured."},
		{"fail", &StepVerdict{Status: "fail", Reasons: []string{"E2E p99 400.0 ms is over the 100 ms threshold", "second"}}, 0, 0, false, checked, "complete",
			unhealthy + "E2E p99 400.0 ms is over the 100 ms threshold."},
		{"inconclusive", &StepVerdict{Status: "inconclusive", Reasons: []string{"broker 12: request-handler idle is unknown"}}, 0, 0, false, checked, "complete",
			unjudged + "broker 12: request-handler idle is unknown."},
		{"dead step", pass, 90 * time.Second, 0, false, checked, "complete", unjudged + "replay error: the source lost part of the window."},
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
			clusterShows(t, always(poll(0, all3, fullISR...)))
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
				notes := []string{noLadderNote, totalTimeNote}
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

// The check at 1x reads scrapes that end before the prompt, so without a ladder broker-loss also
// reads the cluster's metadata right before it asks, until one good poll: with a broker out, an ISR
// short or no good poll in 5 s, nobody is asked, and a run confirmed ahead isn't told to go ahead
// either. A signal, or a load that stops, while it reads ends it as at the prompt. The check at 1x
// ends at 4 min 4.2 s, and the polls start there.
func TestBrokerLossAloneAsksOnlyAWholeCluster(t *testing.T) {
	const (
		checked   = 4*time.Minute + 4200*time.Millisecond
		notRun    = "⚠️ Broker loss: not run: "
		signalled = "⚠️ Broker loss: stopped by signal before the event finished."
	)
	whole := poll(0, all3, fullISR...)
	unreadable := func(d time.Duration) brokerPoll { return brokerPoll{Err: fmt.Errorf("metadata: refused at %v", d)} }
	oneShort := slices.Clone(fullISR)
	oneShort[1].ISR = []int32{11, 13}
	for _, c := range []struct {
		name         string
		at           func(time.Duration) brokerPoll
		dies, signal time.Duration
		asked        bool
		took         time.Duration
		failed       int    // polls, as recorded
		status       string // the run's
		verdict      string // when nobody is asked
	}{
		{"whole", always(whole), 0, 0, true, checked + 5*time.Minute, 0, "complete", ""},
		{"unreadable, then whole", func(d time.Duration) brokerPoll {
			if d < 5*time.Second {
				return unreadable(d)
			}
			return whole
		}, 0, 0, true, checked + 5*time.Second + 5*time.Minute, 5, "complete", ""},
		{"a broker out", always(poll(0, no12, short12...)), 0, 0, false, checked, 0, "complete", notRun + "broker 12 is out of the cluster."},
		{"a broker out, still in its ISRs", always(poll(0, no12, fullISR...)), 0, 0, false, checked, 0, "complete", notRun + "broker 12 is out of the cluster."},
		{"two brokers out", always(poll(0, []int32{12}, short12...)), 0, 0, false, checked, 0, "complete", notRun + "brokers 11, 13 are out of the cluster."},
		{"every ISR short", always(poll(0, all3, short12...)), 0, 0, false, checked, 0, "complete", notRun + "the ISR is short on 3 replayAs partitions."},
		{"one ISR short", always(poll(0, all3, oneShort...)), 0, 0, false, checked, 0, "complete", notRun + "the ISR is short on 1 replayAs partition."},
		{"unreadable", unreadable, 0, 0, false, checked + 5*time.Second, 6, "complete", notRun + "no metadata read succeeded in 5 s: metadata: refused at 5s."},
		{"unreadable, then a broker out", func(d time.Duration) brokerPoll {
			if d < 2*time.Second {
				return unreadable(d)
			}
			return poll(0, no12, short12...)
		}, 0, 0, false, checked + 2*time.Second, 2, "complete", notRun + "broker 12 is out of the cluster."},
		{"a signal while it reads", unreadable, 0, checked + 2500*time.Millisecond, false, checked + 2500*time.Millisecond, 3, "aborted", signalled},
		{"the load stops while it reads", unreadable, checked + 2500*time.Millisecond, 0, false, checked + 2500*time.Millisecond, 3, "complete",
			notRun + "the 1× load stopped before a broker left: the source lost part of the window."},
	} {
		for _, flag := range []bool{false, true} {
			t.Run(c.name+map[bool]string{false: "", true: ", confirmed ahead"}[flag], func(t *testing.T) {
				judges(t, StepVerdict{Status: "pass"})
				clusterShows(t, c.at)
				opens(t, func(e *engine, ctx context.Context) (*session, error) {
					return loadSession(ctx, e, &loadOnly{dies: c.dies, err: errors.New("the source lost part of the window")}), nil
				})
				synctest.Test(t, func(t *testing.T) {
					terminal, typed := io.Pipe() // nobody types
					defer typed.Close()
					out := &lockedOut{}
					e := aloneEngine(out, Options{Prompt: terminal, ConfirmBrokerLoss: flag})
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
					verdict := c.verdict
					if c.asked {
						verdict = notRun + map[bool]string{false: "no answer at the prompt.", true: "no broker left within 5 min of the confirmation."}[flag]
					}
					if r := e.r; r.Status != c.status || r.BrokerLoss.Verdict != verdict {
						t.Errorf("status %q, verdict %q; want %q, %q", r.Status, r.BrokerLoss.Verdict, c.status, verdict)
					}
					if n := e.r.BrokerLoss.PollErrors; n != c.failed {
						t.Errorf("%d failed polls recorded, want %d", n, c.failed)
					}
					asked, waited := strings.Contains(out.String(), asks), strings.Contains(out.String(), "waiting up to")
					if asked != (c.asked && !flag) || waited != (c.asked && flag) {
						t.Errorf("the operator was asked: %v, was told that the run waits: %v; want %v, %v:\n%s", asked, waited, c.asked && !flag, c.asked && flag, out.String())
					}
					if c.dies > 0 && !strings.Contains(out.String(), "the 1x load has stopped: don't restart a broker") {
						t.Errorf("the load stopped, and nobody is told:\n%s", out.String())
					}
					told := 0
					if !c.asked && c.signal == 0 {
						told = 1
					}
					if n := strings.Count(out.String(), "don't restart a broker"); n != told {
						t.Errorf("the operator is told not to restart a broker %d times, want %d:\n%s", n, told, out.String())
					}
				})
			})
		}
	}
}

// A refusal is said as soon as it is made. With a broker out, sends can be stuck, and the verdict,
// which gives the reason too, comes only once the step has ended: here, with the signal.
func TestBrokerLossAloneSaysARefusalWhileTheStepIsStuck(t *testing.T) {
	const checked = 4*time.Minute + 4200*time.Millisecond
	for _, c := range []struct {
		name    string
		at      func(time.Duration) brokerPoll
		refused time.Duration
		reason  string
	}{
		{"a broker out", always(poll(0, no12, short12...)), checked, "broker 12 is out of the cluster"},
		{"unreadable", func(d time.Duration) brokerPoll { return brokerPoll{Err: fmt.Errorf("metadata: refused at %v", d)} },
			checked + 5*time.Second, "no metadata read succeeded in 5 s: metadata: refused at 5s"},
	} {
		t.Run(c.name, func(t *testing.T) {
			judges(t, StepVerdict{Status: "pass"})
			clusterShows(t, c.at)
			opens(t, func(e *engine, ctx context.Context) (*session, error) { return loadSession(ctx, e, stuck{}), nil })
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				out, over := &lockedOut{}, make(chan struct{})
				go func() {
					defer close(over)
					aloneEngine(out, Options{ConfirmBrokerLoss: true}).mirror(ctx)
				}()
				time.Sleep(c.refused + time.Millisecond)
				select {
				case <-over:
					t.Fatal("the step has ended, so this test proves nothing")
				default:
				}
				lines := out.lines()
				if last, want := lines[len(lines)-1], "broker-loss: don't restart a broker: "+c.reason; last != want {
					t.Errorf("1 ms after the refusal the last line is\n%s\nwant\n%s", last, want)
				}
				cancel()
				<-over
			})
		})
	}
}

// reader is a loadOnly session whose observer reads a record a second, 5 ms after its send, until
// the load dies or stop is closed.
func reader(ctx context.Context, e *engine, dies time.Duration, stop <-chan struct{}) *session {
	s := loadSession(ctx, e, &loadOnly{dies: dies, err: errors.New("the source lost part of the window")})
	start := time.Now()
	go func() {
		for dies == 0 || time.Since(start) < dies {
			s.obs.OnFetchRecordBuffered(&kgo.Record{Timestamp: time.Now().Add(-5 * time.Millisecond)})
			select {
			case <-stop:
				return
			case <-time.After(time.Second):
			}
		}
	}()
	return s
}

// A broker's restart, start to end, with broker-loss alone: broker 12 leaves a second after the
// poll that found the cluster whole, and is back, every ISR full, 20 s later. That poll is the
// watch's first, so the broker isn't taken for one that was out already. A load that dies after the
// leave can't pass: the event wasn't measured under load to its end.
func TestBrokerLossAloneThroughARestart(t *testing.T) {
	const leave = 4*time.Minute + 5200*time.Millisecond
	for _, c := range []struct {
		name            string
		dies            time.Duration
		status, verdict string
	}{
		{"healthy", 0, "pass", "✅ Broker loss: broker 12 recovered in 20 s; p99 stayed under 100 ms (peak 5 ms)."},
		{"the load dies after the leave", leave + 10*time.Second, "inconclusive",
			"⚠️ Broker loss: replay error during broker-loss: the source lost part of the window."},
	} {
		t.Run(c.name, func(t *testing.T) {
			judges(t, StepVerdict{Status: "pass"})
			clusterShows(t, func(d time.Duration) brokerPoll {
				if d >= time.Second && d < 21*time.Second {
					return poll(0, no12, short12...)
				}
				return poll(0, all3, fullISR...)
			})
			var stop chan struct{}
			opens(t, func(e *engine, ctx context.Context) (*session, error) { return reader(ctx, e, c.dies, stop), nil })
			synctest.Test(t, func(t *testing.T) {
				stop = make(chan struct{})
				defer close(stop)
				e := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true})
				start := time.Now()
				e.mirror(t.Context())
				bl := e.r.BrokerLoss
				if e.r.Status != "complete" || bl.Status != c.status || bl.Verdict != c.verdict {
					t.Errorf("status %q, broker-loss %s %q; want complete, %s %q", e.r.Status, bl.Status, bl.Verdict, c.status, c.verdict)
				}
				if at := bl.LeftAt.Sub(start); at != leave {
					t.Errorf("broker 12 left at %v, want %v", at, leave)
				}
			})
		})
	}
}

// No-loss after a broker-loss without a ladder, through mirror: it counts once, when broker-loss is
// over, and is told what there was to count. It counts after a broker-loss that didn't run too, as
// 1x traffic was sent, and not after a signal. A signal while it counts aborts the run, and its
// verdict says that it was stopped. After a broker that never returns, a note says that it is still
// out. Broker 12 leaves at 4 min 5.2 s, 240 records are acked at 4 min 10 s, and no-loss takes a
// minute: with the broker back 20 s after the leave, it is still counting at 5 min.
func TestMirrorRunsNoLossAfterBrokerLoss(t *testing.T) {
	const (
		acks     = 4*time.Minute + 10*time.Second
		stillOut = "No-loss ran after broker-loss with broker 12 still out of the cluster: a record it held that is unread at the deadline is inconclusive, not lost."
	)
	pass, counted := StepVerdict{Status: "pass"}, NoLoss{Status: "pass", Verdict: "counted"}
	ran := []noLossCover{{clause: " at 1× traffic only, 240 of them after broker 12 left"}}
	for _, c := range []struct {
		name   string
		judged StepVerdict   // the baseline's
		out    time.Duration // how long broker 12 is
		signal time.Duration
		status string        // the run's
		covers []noLossCover // what each call was told
		noLoss *NoLoss
		note   []string // about the broker
	}{
		{"broker-loss ran", pass, 20 * time.Second, 0, "complete", ran, &counted, nil},
		{"broker-loss not run", StepVerdict{Status: "fail", Reasons: []string{"no"}}, 20 * time.Second, 0, "complete",
			[]noLossCover{{clause: " at 1× traffic only; broker-loss didn't run", reason: "no broker loss was checked"}}, &counted, nil},
		{"a signal in broker-loss", pass, 20 * time.Second, acks, "aborted", nil, nil, nil},
		{"a signal while no-loss counts", pass, 20 * time.Second, 5 * time.Minute, "aborted", ran,
			&NoLoss{Status: "inconclusive", Verdict: "⚠️ No-loss: stopped by signal before the check finished."}, nil},
		{"the broker never returns", pass, time.Hour, 0, "complete", ran, &counted, []string{stillOut}},
	} {
		t.Run(c.name, func(t *testing.T) {
			judges(t, c.judged)
			clusterShows(t, func(d time.Duration) brokerPoll {
				if d >= time.Second && d < time.Second+c.out {
					return poll(0, no12, short12...)
				}
				return poll(0, all3, fullISR...)
			})
			var stop chan struct{}
			opens(t, func(e *engine, ctx context.Context) (*session, error) {
				s := reader(ctx, e, 0, stop)
				ackedAt(s.stats, time.Now().Add(acks), 240)
				return s, nil
			})
			var covers []noLossCover
			counts(t, func(e *engine, _ *session, cover noLossCover) *NoLoss {
				if bl := e.r.BrokerLoss; bl == nil || bl.Status == "" || bl.EndedAt.IsZero() {
					t.Errorf("no-loss counts with broker-loss at %+v; want it over", bl)
				}
				covers = append(covers, cover)
				time.Sleep(time.Minute)
				n := counted
				return &n
			})
			synctest.Test(t, func(t *testing.T) {
				stop = make(chan struct{})
				defer close(stop)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if c.signal > 0 {
					time.AfterFunc(c.signal, cancel)
				}
				e := pairEngine(io.Discard, Options{ConfirmBrokerLoss: true})
				e.mirror(ctx)
				if !slices.Equal(covers, c.covers) {
					t.Errorf("no-loss counts, each told %+v; want %+v", covers, c.covers)
				}
				if r := e.r; r.Status != c.status || !reflect.DeepEqual(r.NoLoss, c.noLoss) {
					t.Errorf("status %q, no-loss %+v; want %q, %+v", r.Status, r.NoLoss, c.status, c.noLoss)
				}
				if want := append(c.note, noLadderNote, totalTimeNote); !slices.Equal(e.r.Notes, want) {
					t.Errorf("notes %q; want %q", e.r.Notes, want)
				}
			})
		})
	}
}

// A signal while the metadata is read ends it at once, not when a read or the step's end comes. Here
// the step has yet to end, and the next poll comes 10 s later.
func TestClusterWholeEndsOnASignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Second, cancel)
		polls := make(chan brokerPoll, 1)
		time.AfterFunc(11*time.Second, func() { polls <- poll(0, all3, fullISR...) })
		e, f, start := blEngine(io.Discard, Options{}), blFacts(), time.Now()
		if e.clusterWhole(ctx, make(chan error, 1), polls, f, newWatch(nil, all3, time.Minute)) || !f.Signal || f.NotRun != "" || time.Since(start) != time.Second {
			t.Errorf("ended after %v, signal %v, not run %q; want a signal alone, after 1 s", time.Since(start), f.Signal, f.NotRun)
		}
	})
}

// The step's end, read while the metadata is, is put back for awaitStep, which would wait for it for
// good. The channel holds one, as brokerLossPhases's does.
func TestClusterWholePutsTheStepsEndBack(t *testing.T) {
	step := make(chan error, 1)
	step <- errors.New("the source lost part of the window")
	e, f := blEngine(io.Discard, Options{}), blFacts()
	const want = "the 1× load stopped before a broker left: the source lost part of the window"
	if e.clusterWhole(t.Context(), step, nil, f, newWatch(nil, all3, time.Minute)) || f.Signal || f.NotRun != want || len(step) != 1 {
		t.Errorf("signal %v, not run %q, %d ends left to read; want false, %q, 1", f.Signal, f.NotRun, len(step), want)
	}
}

// steady is a loadOnly that keeps what its step was asked for.
type steady struct {
	loadOnly
	multiple float64
	length   time.Duration
}

func (s *steady) StepUntil(ctx, until context.Context, multiple float64, length time.Duration) error {
	s.multiple, s.length = multiple, length
	return s.loadOnly.StepUntil(ctx, until, multiple, length)
}

// Broker-loss's load is a steady 1x, planned to outlast the slowest operator: the warmup and the
// baseline, the wait for an answer, the wait for a broker to leave, and the event's limit. A
// shorter one would end under the restart.
func TestBrokerLossAloneLoadIsSteadyAndLongEnough(t *testing.T) {
	judges(t, StepVerdict{Status: "pass"})
	clusterShows(t, always(poll(0, all3, fullISR...)))
	rp := &steady{}
	opens(t, func(e *engine, ctx context.Context) (*session, error) { return loadSession(ctx, e, rp), nil })
	synctest.Test(t, func(t *testing.T) {
		aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true}).mirror(t.Context())
		if least := (4 + 5 + 5 + 4) * time.Minute; rp.multiple != 1 || rp.length < least {
			t.Errorf("the step runs at %gx for up to %v; want 1x, at least %v", rp.multiple, rp.length, least)
		}
	})
}

// stuck is a replayer whose step ends only with ctx, as one whose sends wait for acks that don't
// come.
type stuck struct{ replayer }

func (stuck) StepUntil(ctx, _ context.Context, _ float64, _ time.Duration) error {
	<-ctx.Done()
	return ctx.Err()
}

// Ctrl-C while a broker-loss that is already not run waits for stuck sends aborts the run, without
// a ladder and after one, and the verdict keeps its reason.
func TestBrokerLossSignalWhileStuckSendsHoldANotRun(t *testing.T) {
	judges(t, StepVerdict{Status: "fail", Reasons: []string{"3 under-replicated partitions on broker 11"}})
	opens(t, func(e *engine, ctx context.Context) (*session, error) { return loadSession(ctx, e, stuck{}), nil })
	signalAt6 := func(t *testing.T) context.Context {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(6*time.Minute, cancel)
		return ctx
	}
	t.Run("alone", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e, start := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true}), time.Now()
			e.mirror(signalAt6(t))
			const reason, verdict = "stopped by signal during broker-loss; its verdict is not judged",
				"⚠️ Broker loss: not run: the cluster didn't pass the check at 1×: 3 under-replicated partitions on broker 11."
			if r, took := e.r, time.Since(start); r.Status != "aborted" || r.Reason != reason || r.BrokerLoss.Verdict != verdict || took != 6*time.Minute {
				t.Errorf("status %q (%s), verdict %q after %v; want aborted (%s), %q after 6 min", r.Status, r.Reason, r.BrokerLoss.Verdict, took, reason, verdict)
			}
		})
	})
	t.Run("after a ladder", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := signalAt6(t)
			e := aloneEngine(io.Discard, Options{Prompt: strings.NewReader("no\n")})
			e.r.KeepUp = &KeepUp{CapacityLow: 1}
			s := loadSession(ctx, e, stuck{})
			defer s.sc.stop()
			const verdict = "⚠️ Broker loss: not run: declined at the prompt."
			if stopped := e.brokerLoss(ctx, s); !stopped || e.r.BrokerLoss.Verdict != verdict {
				t.Errorf("stopped by a signal: %v, verdict %q; want true, %q", stopped, e.r.BrokerLoss.Verdict, verdict)
			}
		})
	})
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

// A record due in the baseline minute that was too large to send: that minute wasn't all of the
// traffic, so the operator isn't asked for a restart. One that was due in the warmup is only noted.
func TestBaselineWithARecordTooLarge(t *testing.T) {
	const asked = "✅ Broker loss: broker 12 recovered in 20 s; p99 stayed under 100 ms (peak 5 ms)."
	for _, c := range []struct {
		name    string
		due     time.Duration // the baseline is [3 min, 4 min)
		verdict string
	}{
		{"in the baseline", 200 * time.Second, "⚠️ Broker loss: not run: the check at 1× couldn't judge the cluster: " + oneTooLarge + "."},
		{"in the warmup", time.Minute, asked},
	} {
		t.Run(c.name, func(t *testing.T) {
			clusterShows(t, func(d time.Duration) brokerPoll {
				if d >= time.Second && d < 21*time.Second {
					return poll(0, no12, short12...)
				}
				return poll(0, all3, fullISR...)
			})
			var stop chan struct{}
			opens(t, func(e *engine, ctx context.Context) (*session, error) {
				s := reader(ctx, e, 0, stop) // a record read in each second
				for i := range 4 * 60 {
					sentAt(s.stats, time.Now().Add(time.Duration(i)*time.Second))
				}
				s.stats.AddTooLarge(time.Now().Add(c.due), 866_905)
				return s, nil
			})
			synctest.Test(t, func(t *testing.T) {
				stop = make(chan struct{})
				defer close(stop)
				e := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true})
				e.mirror(t.Context())
				if bl := e.r.BrokerLoss; bl.Verdict != c.verdict {
					t.Errorf("broker-loss %s: %s\nwant %s", bl.Status, bl.Verdict, c.verdict)
				}
				if n := e.r.Replay.TooLarge; n == nil || n.Records != 1 {
					t.Errorf("the run's too large: %+v, want 1", n)
				}
			})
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
		if want := []string{noLadderNote, totalTimeNote}; !slices.Equal(r.Notes, want) {
			t.Errorf("notes %q; want %q", r.Notes, want)
		}
		if !slices.ContainsFunc(r.Series, func(p Point) bool { return p.Phase == "broker-loss:baseline" }) {
			t.Error("the time series has no broker-loss:baseline point")
		}
	})
}

// The note is on every run whose baseline was measured, so it can't say that the run asked for the
// restart. And a run that did shows two p99s of that minute, which the note tells apart.
func TestNoLadderNote(t *testing.T) {
	const starts = "There was no keep-up ladder: Understudy replayed the window at 1× its recorded rate, from its start and looped, until broker-loss was over. This report's measured window is the minute after the warmup: "
	if !strings.HasPrefix(noLadderNote, starts) {
		t.Errorf("the note doesn't start %q: %s", starts, noLadderNote)
	}
	for _, want := range []string{
		"the run asks for the restart only if that minute passes the checks keep-up makes of a step",
		"Where the Broker loss section has a table, its baseline and peak are the worst single second's p99, so they differ from the whole minute's p99.",
	} {
		if !strings.Contains(noLadderNote, want) {
			t.Errorf("the note lacks %q: %s", want, noLadderNote)
		}
	}
}

// A minute the check at 1x judges gets the step's own measurements on the Result, whole.
func TestMeasuredPutsTheWholeStepOnTheResult(t *testing.T) {
	r := &Result{}
	st := Step{Brokers: []EndpointBroker{{Endpoint: "b"}}, Nodes: []EndpointNode{{Endpoint: "n"}}, ObservedGroups: []ObservedGroup{{Group: "g"}}}
	r.measured(st)
	if !reflect.DeepEqual(r.Brokers, st.Brokers) || !reflect.DeepEqual(r.Nodes, st.Nodes) || !reflect.DeepEqual(r.ObservedGroups, st.ObservedGroups) {
		t.Errorf("brokers %+v, nodes %+v, observed groups %+v; want the step's, %+v, %+v, %+v",
			r.Brokers, r.Nodes, r.ObservedGroups, st.Brokers, st.Nodes, st.ObservedGroups)
	}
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
		const want = "⚠️ Broker loss: not run: the check at 1× couldn't judge the cluster: Understudy's consumer group couldn't start the step at the topics' end: "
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

// Without a ladder, a session that doesn't open, as when the group's join is refused, leaves a
// broker-loss that says so, with what the config asked for, and no no-loss. A signal while it
// opens is an abort.
func TestBrokerLossWhenTheSessionDoesNotOpen(t *testing.T) {
	refused := errors.New("starting Understudy's consumer group: GROUP_AUTHORIZATION_FAILED")
	stopped := "stopped by signal while the session opened: " + refused.Error()
	for _, c := range []struct {
		name           string
		engine         func(io.Writer, Options) *engine
		signal         bool
		status, reason string
	}{
		{"refused", aloneEngine, false, "failed", refused.Error()},
		{"signal", aloneEngine, true, "aborted", stopped},
		{"refused, no-loss on", pairEngine, false, "failed", refused.Error()},
		{"signal, no-loss on", pairEngine, true, "aborted", stopped},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := c.engine(io.Discard, Options{ConfirmBrokerLoss: true})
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
			if e.r.KeepUp != nil || e.r.NoLoss != nil {
				t.Errorf("keep-up %+v, no-loss %+v; want neither", e.r.KeepUp, e.r.NoLoss)
			}
		})
	}
}

// With no keep-up step to sweep the matcher and no-loss off, broker-loss does, at the baseline's end
// and as the session closes: another writer's records don't pile up, and are counted as foreign.
func TestBrokerLossAloneSweepsTheMatcher(t *testing.T) {
	judges(t, StepVerdict{Status: "pass"})
	clusterShows(t, always(poll(0, all3, fullISR...)))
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

// With no-loss on, the baseline's check, at 4 min 4.2 s, evicts nothing. A record acked before the
// baseline ends and read 61 s later still matches, and so does one read first and acked 61 s later.
// Evicted, the late halves would count as lost and foreign: a no-loss fail that Understudy caused.
func TestBaselineSweepKeepsNoLossCount(t *testing.T) {
	judges(t, StepVerdict{Status: "pass"})
	clusterShows(t, always(poll(0, all3, fullISR...)))
	opens(t, func(e *engine, ctx context.Context) (*session, error) {
		s := loadSession(ctx, e, &loadOnly{})
		const first = 3*time.Minute + 4*time.Second // over a minute before the check
		sent := time.Now().Add(first)
		time.AfterFunc(first, func() {
			s.j.Acked("t", 0, 0, sent, replay.Source{Topic: "s", Partition: 0})
			s.j.Read("t", 1, 0, time.Now())
		})
		time.AfterFunc(first+61*time.Second, func() {
			s.j.Read("t", 0, 0, time.Now())
			s.j.Acked("t", 1, 0, sent, replay.Source{Topic: "s", Partition: 1})
		})
		return s, nil
	})
	counts(t, func(_ *engine, s *session, c noLossCover) *NoLoss {
		s.j.Sweep(time.Now(), 0) // as engine.noLoss does
		return newNoLoss(s.j.Ledger(), 0, 0, 0, noLossDrain, true, true, c)
	})
	synctest.Test(t, func(t *testing.T) {
		e := pairEngine(io.Discard, Options{ConfirmBrokerLoss: true})
		e.mirror(t.Context())
		if n := e.r.NoLoss; n.Read != 2 || n.Lost != 0 || n.Foreign != 0 || n.Unread != 0 {
			t.Errorf("no-loss %+v; want both records read, and none lost, foreign or unread", n)
		}
	})
}

// The sweep as the session closes is for a run with no ladder and no no-loss. After a ladder it
// would count as foreign, in run.json, what the last step's sweep left; after no-loss has counted,
// what it left. A no-loss that a signal in broker-loss kept from running leaves the sweep to it.
func TestSessionCloseSweepsOnlyWithoutALadder(t *testing.T) {
	for _, c := range []struct {
		name             string
		keepUp           *KeepUp
		noLoss           *NoLoss
		pending, foreign int
	}{
		{"no ladder, no-loss didn't run", nil, nil, 0, 1},
		{"no ladder, no-loss counted", nil, &NoLoss{}, 1, 0},
		{"after a ladder", &KeepUp{}, nil, 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := aloneEngine(io.Discard, Options{})
				e.r.KeepUp, e.r.NoLoss = c.keepUp, c.noLoss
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

// Without a ladder, broker-loss checks the cluster by the minute after the warmup, which is always
// the same recorded one: preflight refuses a window with nothing in it, and says when the window is
// longer than what is certain to be replayed. The window has one record a second from quiet on, at
// offset = its second. A few records in the minute aren't a rate of 0.0.
func TestPreflightBaseline(t *testing.T) {
	const (
		longer = "warn window length: the window is 1 h long, and without keep-up broker-loss replays it from its start: only its first 4 min is certain to be replayed, so a later peak may never be sent (a new run can start its window at the peak)"
		none   = "fail baseline: the window has no records in the 1 min after the 3 min warmup, which the check at 1× judges: no run could pass it"
	)
	rates := func(minute, window string) string {
		return "pass baseline: " + minute + " records/s in the 1 min after the 3 min warmup, which the check at 1× judges; the window averages " + window + " records/s"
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
		// Two passes of 15 records, then [5, 15) with 5.
		{"whole passes and a remainder", 25 * time.Second, 10 * time.Second, replay.Range{}, nil, []string{rates("0.6", "0.6")}, false},
		// The minute is [180, 240) by the timestamps, whatever a rerun recorded.
		{"one record in the minute", 4 * time.Minute, 0, replay.Range{Start: 239, End: 240}, nil, []string{rates("under 0.1", "under 0.1")}, false},
		{"three records in the minute", 4 * time.Minute, 0, replay.Range{Start: 237, End: 240}, nil, []string{rates("0.1", "under 0.1")}, false}, // 0.05 rounds up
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

// Only no records at all are 0.0.
func TestRecordRate(t *testing.T) {
	for n, want := range map[int64]string{0: "0.0 records/s", 1: "under 0.1 records/s", 2: "under 0.1 records/s", 3: "0.1 records/s", 120: "2.0 records/s"} {
		if got := recordRate(n, time.Minute); got != want {
			t.Errorf("%d records in a minute: %q, want %q", n, got, want)
		}
	}
}

// The refusal names the broker, unless the endpoint didn't give its ID.
func TestLackDetail(t *testing.T) {
	const rest = " doesn't export request-handler idle; offline partitions: without keep-up, broker-loss checks the cluster by them before it asks for the restart (export them with telemetry/kafka-broker-rules.yaml)"
	for id, want := range map[string]string{"12": "broker 12" + rest, "": "the broker" + rest} {
		if got := lackDetail(id, []string{"request-handler idle", "offline partitions"}); got != want {
			t.Errorf("broker ID %q: %q; want %q", id, got, want)
		}
	}
}

// On a cluster of one broker, preflight's broker-loss check knows whether there is a ladder, and
// whether no-loss is on: it refuses a run without a ladder, and says how to check no-loss there only
// when that was asked for.
func TestPreflightRefusesOneBrokerWithoutALadder(t *testing.T) {
	const refused = "keep-up is off, so only broker-loss would send traffic, and a run can't do it: the cluster has one broker"
	for _, c := range []struct{ named, status, detail string }{
		{"broker-loss", "fail", refused},
		{"broker-loss no-loss", "fail", refused + "; to check no-loss there, on a run, name it without broker-loss: keep-up's ladder comes with it"},
		{"keep-up broker-loss no-loss", "warn", "a run won't do broker-loss: the cluster has one broker"},
	} {
		e := aloneEngine(io.Discard, Options{ConfirmBrokerLoss: true})
		e.cfg.WithTests(strings.Fields(c.named))
		if st, d := brokerLossCheck(e.newBrokerLossPre([]int32{11}, nil)); st != c.status || d != c.detail {
			t.Errorf("%s named: %q %q; want %q %q", c.named, st, d, c.status, c.detail)
		}
	}
}

// Preflight's tests row lists the tests that are on, and when keep-up came on without being named,
// one test that needs its ladder: catch-up if it is on, else no-loss. It doesn't say that the run
// does them: on a cluster of one broker it won't do broker-loss.
func TestTestsDetail(t *testing.T) {
	for _, c := range []struct{ named, want string }{
		{"broker-loss", "tests on: broker-loss"},
		{"keep-up catch-up", "tests on: keep-up, catch-up"},
		{"catch-up", "tests on: keep-up, catch-up; keep-up wasn't named, but catch-up needs its ladder"},
		{"broker-loss no-loss", "tests on: broker-loss, no-loss"},
		{"no-loss", "tests on: keep-up, no-loss; keep-up wasn't named, but no-loss needs its ladder"},
		{"no-loss catch-up", "tests on: keep-up, catch-up, no-loss; keep-up wasn't named, but catch-up needs its ladder"},
		{"catch-up broker-loss no-loss", "tests on: keep-up, catch-up, broker-loss, no-loss; keep-up wasn't named, but catch-up needs its ladder"},
	} {
		named, cfg := strings.Fields(c.named), &config.Config{Source: config.Source{Mode: "mirror"}}
		cfg.WithTests(named)
		if got := testsDetail(cfg.Tests.Names(), named); got != c.want {
			t.Errorf("%s named: %q, want %q", c.named, got, c.want)
		}
	}
}
