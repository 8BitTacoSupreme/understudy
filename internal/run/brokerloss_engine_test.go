package run

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/hostload"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// mirror's sequence (PF4): a test runs when it is on and no test before it was stopped by a
// signal; the first stop is the run's aborted reason.
func TestMirrorOrder(t *testing.T) {
	for _, c := range []struct {
		name                        string
		m                           mirrorOrder
		catchUp, brokerLoss, noLoss bool
		reason                      string
	}{
		{"all on", mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true}, true, true, true, ""},
		{"all off", mirrorOrder{}, false, false, false, ""},
		{"broker-loss off", mirrorOrder{catchUpOn: true, noLossOn: true}, true, false, true, ""},
		{"catch-up off, broker-loss on", mirrorOrder{brokerLossOn: true, noLossOn: true}, false, true, true, ""},
		{"keep-up stopped", mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true, keepUpStopped: true}, false, false, false,
			"stopped by signal; the last step is not judged"},
		{"catch-up stopped", mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true, catchUpStopped: true}, true, false, false,
			"stopped by signal during catch-up; its verdict is not judged"},
		{"broker-loss stopped", mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true, brokerLossStopped: true}, true, true, false,
			"stopped by signal during broker-loss; its verdict is not judged"},
		{"no-loss stopped", mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true, noLossStopped: true}, true, true, true,
			"stopped by signal during no-loss; its verdict is not judged"},
	} {
		if cu, bl, nl, why := c.m.catchUp(), c.m.brokerLoss(), c.m.noLoss(), c.m.abortReason(); cu != c.catchUp || bl != c.brokerLoss || nl != c.noLoss || why != c.reason {
			t.Errorf("%s: catch-up %v, broker-loss %v, no-loss %v, reason %q; want %v, %v, %v, %q",
				c.name, cu, bl, nl, why, c.catchUp, c.brokerLoss, c.noLoss, c.reason)
		}
	}
}

// mirror's notes: no-loss's broker note is added when no-loss ran after a broker-loss whose
// broker never came back; not when it came back, when none left, or when no-loss didn't run.
func TestMirrorOrderNotes(t *testing.T) {
	out := &BrokerLoss{LeftBroker: ptr(12)}
	back := &BrokerLoss{LeftBroker: ptr(12), ReturnedAt: at(13).UTC()}
	note := "No-loss ran after broker-loss with broker 12 still out of the cluster: a record it held that is unread at the deadline is inconclusive, not lost."
	ran := mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true}
	for _, c := range []struct {
		name string
		m    mirrorOrder
		bl   *BrokerLoss
		want []string
	}{
		{"never returned", ran, out, []string{note}},
		{"never returned, no-loss stopped", mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true, noLossStopped: true}, out, []string{note}},
		{"returned", ran, back, nil},
		{"no leave", ran, &BrokerLoss{}, nil},
		{"broker-loss off", ran, nil, nil},
		{"no-loss off", mirrorOrder{catchUpOn: true, brokerLossOn: true}, out, nil},
		{"broker-loss stopped", mirrorOrder{catchUpOn: true, brokerLossOn: true, noLossOn: true, brokerLossStopped: true}, out, nil},
	} {
		if got := c.m.notes(c.bl); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: notes %q; want %q", c.name, got, c.want)
		}
	}
}

// engine.brokerLoss's gate runs before it touches the session: a gated broker-loss is "not
// run", says why, logs it and returns. What the config asks for is still recorded.
func TestBrokerLossNotRunWhenGated(t *testing.T) {
	recovery, p99, broker := 120, 100.0, 12
	cfg := &config.Config{}
	cfg.Thresholds.RecoverySeconds, cfg.Thresholds.P99Ms = &recovery, &p99
	cfg.Tests.BrokerLoss.Broker = &broker
	three := &kadmin.Cluster{Brokers: []kadmin.Broker{{ID: 11}, {ID: 12}, {ID: 13}}}
	local := []string{"localhost:9092"}
	for _, c := range []struct {
		name      string
		bootstrap []string
		cluster   *kadmin.Cluster
		low       float64
		want      string
	}{
		{"no pass at 1x", local, three, 0.5, "⚠️ Broker loss: not run: no keep-up step at 1× or above passed."},
		{"one broker", local, &kadmin.Cluster{Brokers: []kadmin.Broker{{ID: 12}}}, 2, "⚠️ Broker loss: not run: the cluster has one broker."},
		{"confluent cloud", []string{"pkc-ab12.us-east-1.aws.confluent.cloud:9092"}, three, 2,
			"⚠️ Broker loss: not run: the target is Confluent Cloud (pkc-ab12.us-east-1.aws.confluent.cloud), whose brokers you can't restart."},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out strings.Builder
			r := &Result{KeepUp: &KeepUp{CapacityLow: c.low}, Preflight: Preflight{Cluster: c.cluster}}
			e := &engine{o: Options{Out: &out}, r: r, cfg: cfg, cluster: &config.Cluster{Brokers: c.bootstrap}}
			if stopped := e.brokerLoss(context.Background(), nil); stopped {
				t.Error("a gated broker-loss says a signal stopped it")
			}
			want := &BrokerLoss{Status: "not run", Verdict: c.want, Broker: ptr(12),
				LimitSeconds: 240, RecoveryThresholdSeconds: 120, P99ThresholdMs: 100, PollIntervalMs: 1000}
			if !reflect.DeepEqual(r.BrokerLoss, want) {
				t.Errorf("broker_loss = %+v\nwant %+v", r.BrokerLoss, want)
			}
			if !strings.Contains(out.String(), "broker-loss: "+c.want+"\n") {
				t.Errorf("output %q doesn't log the verdict", out.String())
			}
		})
	}
}

// pollEvery polls at once, so a broker already gone is seen at the first poll (Review Focus
// 1), then every brokerLossPoll; stop cancels a poll in flight and waits for the poller.
func TestPollEvery(t *testing.T) {
	var n atomic.Int32
	var ended atomic.Bool
	start := time.Now()
	polls, stop := pollEvery(context.Background(), func(ctx context.Context) brokerPoll {
		n.Add(1)
		if n.Load() == 3 {
			<-ctx.Done() // a poll that hangs until stop, then takes a while to return
			time.Sleep(200 * time.Millisecond)
			ended.Store(true)
		}
		return brokerPoll{At: time.Now()}
	})
	first := <-polls
	if d := first.At.Sub(start); d > 200*time.Millisecond {
		t.Errorf("first poll %v after the start; want at once", d)
	}
	second := <-polls
	if d := second.At.Sub(first.At); d < 900*time.Millisecond || d > 1500*time.Millisecond {
		t.Errorf("second poll %v after the first; want about %v", d, brokerLossPoll)
	}
	for deadline := time.Now().Add(3 * time.Second); n.Load() < 3; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d polls in 3 s; want a third", n.Load())
		}
	}
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stop didn't cancel the poll in flight")
	}
	if !ended.Load() {
		t.Error("stop returned before the poll in flight ended: the client could close under it")
	}
	stop() // a second stop is harmless
	time.Sleep(1200 * time.Millisecond)
	if got := n.Load(); got != 3 {
		t.Errorf("%d polls after stop returned; want none past the third", got-3)
	}
}

// lockedOut is an io.Writer one goroutine can write while the test reads it.
type lockedOut struct {
	mu sync.Mutex
	b  strings.Builder
}

func (o *lockedOut) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.Write(p)
}

func (o *lockedOut) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.String()
}

func (o *lockedOut) lines() []string {
	if s := strings.TrimSuffix(o.String(), "\n"); s != "" {
		return strings.Split(s, "\n")
	}
	return nil
}

// slowNewline is a lockedOut on which a lone newline, which ends a withdrawn prompt, takes 1 ms:
// a line written without waiting for the prompt to be gone then always comes first.
type slowNewline struct{ lockedOut }

func (o *slowNewline) Write(p []byte) (int, error) {
	if string(p) == "\n" {
		time.Sleep(time.Millisecond)
	}
	return o.lockedOut.Write(p)
}

// PF24: with the watched broker still out and a partition that can't take writes, the step's
// senders wait in Produce for acks that don't come, so the step doesn't end when until is
// cancelled. awaitStep waits for it all the same, on every way out; once grace has passed it
// says every `every` how many records sent since the baseline began are still waiting, until
// the step ends or a signal comes.
func TestAwaitStep(t *testing.T) {
	since := time.Now().Add(-time.Minute)
	var mu sync.Mutex
	var from, to int64
	sends := func(a, z int64) replay.SendWindow {
		mu.Lock()
		defer mu.Unlock()
		from, to = a, z
		return replay.SendWindow{Scheduled: 12500, Sent: 12345, Acked: 10000, Failed: 45}
	}
	const line = "broker-loss: 2,300 records still waiting for an ack; the run waits for them (Ctrl-C ends it)"
	stepErr := errors.New("a step error")
	// await runs awaitStep on a step that ends only when released.
	await := func(ctx context.Context, out io.Writer, grace, every time.Duration) (release func(error), returned <-chan error) {
		done, ret := make(chan error, 1), make(chan error, 1)
		e := blEngine(out, Options{})
		go func() { ret <- e.awaitStep(ctx, done, sends, since, grace, every) }()
		return func(err error) { done <- err }, ret
	}
	waitLines := func(t *testing.T, out *lockedOut, n int) {
		for deadline := time.Now().Add(3 * time.Second); len(out.lines()) < n; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%d lines in 3 s; want %d: %q", len(out.lines()), n, out.String())
			}
		}
	}
	notYet := func(t *testing.T, ret <-chan error) {
		select {
		case <-ret:
			t.Fatal("awaitStep returned before the step ended: the step's 1x could run on into no-loss")
		default:
		}
	}
	ended := func(t *testing.T, ret <-chan error) error {
		select {
		case err := <-ret:
			return err
		case <-time.After(time.Second):
			t.Fatal("awaitStep didn't return once the step ended")
		}
		return nil
	}

	t.Run("stuck", func(t *testing.T) {
		out := &lockedOut{}
		now := time.Now().Unix()
		release, ret := await(context.Background(), out, 20*time.Millisecond, 30*time.Millisecond)
		waitLines(t, out, 3)
		notYet(t, ret)
		release(stepErr)
		if err := ended(t, ret); err != stepErr {
			t.Errorf("returned %v; want the step's %v", err, stepErr)
		}
		for _, l := range out.lines() {
			if l != line {
				t.Errorf("line %q; want %q", l, line)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if from != since.Unix() || to <= now {
			t.Errorf("counted the sends in [%d, %d); want from the baseline's start (%d) through now (%d)", from, to, since.Unix(), now)
		}
	})

	t.Run("ends within the grace", func(t *testing.T) {
		out := &lockedOut{}
		release, ret := await(context.Background(), out, time.Second, time.Second)
		time.Sleep(100 * time.Millisecond)
		release(nil)
		if err := ended(t, ret); err != nil || out.String() != "" {
			t.Errorf("a step that ended within the grace: returned %v, said %q; want nil, nothing", err, out.String())
		}
	})

	t.Run("signal", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		out := &lockedOut{}
		release, ret := await(ctx, out, 20*time.Millisecond, 30*time.Millisecond)
		waitLines(t, out, 1)
		cancel()
		time.Sleep(50 * time.Millisecond) // a line due with the signal may still print
		n := len(out.lines())
		time.Sleep(200 * time.Millisecond)
		if got := len(out.lines()); got != n {
			t.Errorf("%d lines after the signal; want none", got-n)
		}
		notYet(t, ret)
		release(context.Canceled)
		ended(t, ret)
	})
}

// blEngine is an engine for broker-loss's prompt, wait and event, against cluster "lab". Step
// is set so timing() reads Options.Timing, and with it LeaveWait.
func blEngine(out io.Writer, o Options) *engine {
	o.Out = out
	if o.Timing.Step == 0 {
		o.Timing.Step = time.Second
	}
	return &engine{o: o, r: &Result{Cluster: "lab"}}
}

// blFacts: broker 12 asked for, K 120 s.
func blFacts() *brokerLossFacts {
	return &brokerLossFacts{Want: ptr(12), Threshold: 120 * time.Second, Limit: 240 * time.Second, P99Ms: 100}
}

// feedPolls sends polls, one per receive, each moved from t0 to base, until the test ends.
func feedPolls(t *testing.T, base time.Time, polls ...brokerPoll) <-chan brokerPoll {
	start := make(chan struct{})
	close(start)
	return feedPollsFrom(t, start, base, polls...)
}

// feedPollsFrom is feedPolls, with the polls after the first sent once start is closed. Polls
// fed at once can all be read before the prompt's answer is (the loop never blocks while a poll
// is ready), so a test of the wait gates its feed on the operator hook, which the wait calls
// once it has read a good poll (PF33): the first poll, sent at once.
func feedPollsFrom(t *testing.T, start <-chan struct{}, base time.Time, polls ...brokerPoll) <-chan brokerPoll {
	ch := make(chan brokerPoll)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for i, p := range polls {
			if i == 1 {
				select {
				case <-start:
				case <-done:
					return
				}
			}
			p.At = base.Add(p.At.Sub(t0))
			select {
			case ch <- p:
			case <-done:
				return
			}
		}
	}()
	return ch
}

// span is polls from..to (inclusive), one a second, with the same brokers and partitions.
func span(from, to int, brokers []int32, parts []partitionISR) []brokerPoll {
	var out []brokerPoll
	for s := from; s <= to; s++ {
		out = append(out, poll(s, brokers, parts...))
	}
	return out
}

// testCtx ends a test whose loop would otherwise wait forever on polls that ran out: the
// function then reads a signal, which every test here can tell apart.
func testCtx(t *testing.T) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx, cancel
}

// With --confirm broker-loss: the wait starts at once and calls the operator; broker 12 drops
// out of every ISR at 1 and off the list at 3, so the clock starts at 1; it is back at 13 and
// every ISR is full at 14. Each step is logged, the return once. The polls start with the
// wait, so the return and the full ISR are read by the event's loop.
func TestWatchBrokerLossEvent(t *testing.T) {
	ctx, _ := testCtx(t)
	var out strings.Builder
	var called atomic.Int32
	waiting := make(chan struct{})
	e := blEngine(&out, Options{ConfirmBrokerLoss: true, BrokerLossOperator: func(context.Context) {
		if called.Add(1) == 1 {
			close(waiting)
		}
	}})
	polls := []brokerPoll{poll(0, all3, fullISR...), poll(1, all3, short12...), poll(2, all3, short12...)}
	polls = append(polls, span(3, 12, no12, short12)...)
	polls = append(polls, poll(13, all3, short12...), poll(14, all3, fullISR...))
	base := time.Now()
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if !e.watchBrokerLoss(ctx, nil, feedPollsFrom(t, waiting, base, polls...), bl, f, w) {
		t.Fatalf("the event didn't run: signal %v, not run %q", f.Signal, f.NotRun)
	}
	if !w.recovered() || !w.LeftAt.Equal(base.Add(time.Second)) || !w.IsrFullAt.Equal(base.Add(14*time.Second)) {
		t.Errorf("watch: recovered %v, left %v, full %v; want true, base+1s, base+14s", w.recovered(), w.LeftAt.Sub(base), w.IsrFullAt.Sub(base))
	}
	if bl.ConfirmedBy != "flag" || bl.ConfirmedAt.IsZero() {
		t.Errorf("confirmed by %q at %v; want flag, set", bl.ConfirmedBy, bl.ConfirmedAt)
	}
	// The operator runs in its own goroutine: give it a moment.
	for deadline := time.Now().Add(time.Second); called.Load() == 0 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
	}
	if n := called.Load(); n != 1 {
		t.Errorf("the operator was called %d times; want once", n)
	}
	want := "broker-loss: waiting up to 5 min for a broker to leave\n" +
		"broker-loss: broker 12 left (clock from isr drop, detected 2.0 s later)\n" +
		"broker-loss: broker 12 back after 10.0 s\n" +
		"broker-loss: every replayAs partition has its full ISR, 13.0 s after the leave\n"
	if out.String() != want {
		t.Errorf("output:\n%s\nwant:\n%s", out.String(), want)
	}
}

// Review Focus 1: the operator restarted the broker before typing broker-loss. Polling
// starts with the prompt, so the broker absent at the first poll is the leave, and its time
// comes before the confirmation; the wait has nothing left to wait for. No poll saw it before
// it left, so when it left is unknown (PF33: TestWatchBrokerAbsentAtTheFirstPoll).
func TestWatchBrokerLossLeaveBeforeTheConfirmation(t *testing.T) {
	ctx, _ := testCtx(t)
	var out strings.Builder
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	e := blEngine(&out, Options{Prompt: pr})
	base := time.Now()
	shift := func(p brokerPoll) brokerPoll { p.At = base.Add(p.At.Sub(t0)); return p }
	ch := make(chan brokerPoll)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		ch <- shift(poll(0, no12, short12...)) // received before anyone answered
		_, _ = pw.Write([]byte("broker-loss\n"))
		rest := append(span(1, 5, no12, short12), poll(6, all3, short12...), poll(7, all3, fullISR...))
		for _, p := range rest {
			select {
			case ch <- shift(p):
			case <-done:
				return
			}
		}
	}()
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if !e.watchBrokerLoss(ctx, nil, ch, bl, f, w) {
		t.Fatalf("the event didn't run: signal %v, not run %q", f.Signal, f.NotRun)
	}
	if !w.LeftAt.Equal(base) || !w.DetectedAt.Equal(base) || !w.LeftAt.Before(bl.ConfirmedAt) {
		t.Errorf("left %v, detected %v, confirmed %v after base; want left = detected = 0, before the confirmation",
			w.LeftAt.Sub(base), w.DetectedAt.Sub(base), bl.ConfirmedAt.Sub(base))
	}
	if bl.ConfirmedBy != "prompt" || !w.recovered() || !w.GoneAtStart {
		t.Errorf("confirmed by %q, recovered %v, gone at start %v; want prompt, true, true", bl.ConfirmedBy, w.recovered(), w.GoneAtStart)
	}
	for _, want := range []string{
		"Type broker-loss when you are about to restart it: ",
		"broker-loss: broker 12 left (clock from the broker list, detected 0.0 s later)\n",
		"broker-loss: broker 12 back after 6.0 s\n",
		"broker-loss: every replayAs partition has its full ISR, 7.0 s after the leave\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output %q lacks %q", out.String(), want)
		}
	}
	// That line is the cue to restart a broker, and one is out already.
	if strings.Contains(out.String(), "waiting up to") {
		t.Errorf("output %q waits for a broker that has left", out.String())
	}
}

// Polls are folded in from the prompt on, and the prompt loop doesn't stop at a recovery: the
// broker leaves at 1, is back at 4 with every ISR full at 5, and leaves again at 6, all before
// the answer. The full ISR at 5 doesn't count: the event runs on from the answer until the
// broker is back (9) with every ISR full (10). Kept, it would end the event at once, with
// the broker still out.
func TestWatchBrokerLossLeavesAgainBeforeTheConfirmation(t *testing.T) {
	ctx, _ := testCtx(t)
	var out strings.Builder
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	e := blEngine(&out, Options{Prompt: pr})
	base := time.Now()
	ch := make(chan brokerPoll)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		send := func(ps ...brokerPoll) bool {
			for _, p := range ps {
				p.At = base.Add(p.At.Sub(t0))
				select {
				case ch <- p:
				case <-done:
					return false
				}
			}
			return true
		}
		// Before the answer: the prompt loop is the only reader.
		if !send(poll(0, all3, fullISR...)) || !send(span(1, 3, no12, short12)...) ||
			!send(poll(4, all3, short12...), poll(5, all3, fullISR...)) || !send(span(6, 8, no12, short12)...) {
			return
		}
		_, _ = pw.Write([]byte("broker-loss\n"))
		send(poll(9, all3, short12...), poll(10, all3, fullISR...))
	}()
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if !e.watchBrokerLoss(ctx, nil, ch, bl, f, w) {
		t.Fatalf("the event didn't run: signal %v, not run %q", f.Signal, f.NotRun)
	}
	if !w.recovered() || !w.LeftAt.Equal(base.Add(time.Second)) || !w.ReturnedAt.Equal(base.Add(9*time.Second)) || !w.IsrFullAt.Equal(base.Add(10*time.Second)) {
		t.Errorf("recovered %v, left %v, returned %v, full %v; want true, 1s, 9s, 10s",
			w.recovered(), w.LeftAt.Sub(base), w.ReturnedAt.Sub(base), w.IsrFullAt.Sub(base))
	}
	if want := "broker-loss: every replayAs partition has its full ISR, 9.0 s after the leave\n"; !strings.Contains(out.String(), want) {
		t.Errorf("output %q lacks %q", out.String(), want)
	}
}

// PF33: the wait calls the operator only once a good poll has been read, so its restart can't
// come before the first poll the leave is judged against (it would read as gone at the start).
// Three failed polls come first; the operator must wait for the good one after them.
func TestWatchBrokerLossOperatorAfterAGoodPoll(t *testing.T) {
	ctx, _ := testCtx(t)
	var calls atomic.Int32
	called := make(chan struct{})
	e := blEngine(io.Discard, Options{ConfirmBrokerLoss: true, BrokerLossOperator: func(context.Context) {
		if calls.Add(1) == 1 {
			close(called)
		}
	}})
	base := time.Now()
	ch := make(chan brokerPoll)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	early := make(chan bool, 1)
	go func() {
		send := func(p brokerPoll) bool {
			p.At = base.Add(p.At.Sub(t0))
			select {
			case ch <- p:
				return true
			case <-done:
				return false
			}
		}
		for s := 0; s <= 2; s++ {
			if !send(failedPoll(s)) {
				return
			}
		}
		select {
		case <-called:
			early <- true
		case <-time.After(200 * time.Millisecond):
			early <- false
		}
		rest := append([]brokerPoll{poll(3, all3, fullISR...)}, span(4, 6, no12, short12)...)
		for _, p := range append(rest, poll(7, all3, fullISR...)) {
			if !send(p) {
				return
			}
		}
	}()
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if !e.watchBrokerLoss(ctx, nil, ch, bl, f, w) {
		t.Fatalf("the event didn't run: signal %v, not run %q", f.Signal, f.NotRun)
	}
	if <-early {
		t.Error("the operator was called while every poll had failed: its restart could come before the first good poll")
	}
	select {
	case <-called:
	case <-time.After(time.Second):
		t.Error("the operator was never called after the good poll")
	}
	if w.GoneAtStart || !w.LeftAt.Equal(base.Add(4*time.Second)) {
		t.Errorf("gone at start %v, left %v; want false, base+4s", w.GoneAtStart, w.LeftAt.Sub(base))
	}

	// A good poll read at the prompt: the operator is called as the wait begins, with no
	// further poll (this feed sends none until it is called).
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	atPrompt := make(chan struct{})
	e = blEngine(io.Discard, Options{Prompt: pr, BrokerLossOperator: func(context.Context) { close(atPrompt) }})
	ch2 := make(chan brokerPoll)
	go func() {
		send := func(p brokerPoll) bool {
			p.At = base.Add(p.At.Sub(t0))
			select {
			case ch2 <- p:
				return true
			case <-done:
				return false
			}
		}
		if !send(poll(0, all3, fullISR...)) {
			return
		}
		_, _ = pw.Write([]byte("broker-loss\n"))
		select {
		case <-atPrompt:
		case <-done:
			return
		}
		for _, p := range append(span(1, 3, no12, short12), poll(4, all3, fullISR...)) {
			if !send(p) {
				return
			}
		}
	}()
	bl, f, w = &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if !e.watchBrokerLoss(ctx, nil, ch2, bl, f, w) {
		t.Fatalf("good poll at the prompt: the event didn't run (signal %v, not run %q): the operator wasn't called as the wait began", f.Signal, f.NotRun)
	}
}

// A declined prompt is not run with the prompt's reason: no confirmation, no wait, no
// operator.
func TestWatchBrokerLossDeclined(t *testing.T) {
	ctx, _ := testCtx(t)
	var out strings.Builder
	var called atomic.Int32
	e := blEngine(&out, Options{Prompt: strings.NewReader("no\n"), BrokerLossOperator: func(context.Context) { called.Add(1) }})
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if e.watchBrokerLoss(ctx, nil, feedPolls(t, time.Now(), span(0, 3, all3, fullISR)...), bl, f, w) {
		t.Fatal("a declined prompt ran the event")
	}
	if f.NotRun != "declined at the prompt" || f.Signal {
		t.Errorf("not run %q, signal %v; want declined at the prompt, false", f.NotRun, f.Signal)
	}
	if !bl.ConfirmedAt.IsZero() || bl.ConfirmedBy != "" || called.Load() != 0 || strings.Contains(out.String(), "waiting") {
		t.Errorf("confirmed %v by %q, operator calls %d, output %q; want nothing confirmed, no operator, no wait", bl.ConfirmedAt, bl.ConfirmedBy, called.Load(), out.String())
	}
}

// No broker leaves within the leave wait of the confirmation: not run, with the wait in the
// reason, and a line every 30 s while waiting.
func TestWatchBrokerLossNoLeave(t *testing.T) {
	ctx, _ := testCtx(t)
	var out strings.Builder
	waiting := make(chan struct{})
	e := blEngine(&out, Options{ConfirmBrokerLoss: true, Timing: Timing{Step: time.Second, LeaveWait: 65 * time.Second},
		BrokerLossOperator: func(context.Context) { close(waiting) }})
	// A quarter second into each second, so no poll lands on a 30 s boundary.
	var polls []brokerPoll
	for _, p := range span(0, 70, all3, fullISR) {
		p.At = p.At.Add(250 * time.Millisecond)
		polls = append(polls, p)
	}
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if e.watchBrokerLoss(ctx, nil, feedPollsFrom(t, waiting, time.Now(), polls...), bl, f, w) {
		t.Fatal("no leave, but the event ran")
	}
	if f.NotRun != "no broker left within 1 min 5 s of the confirmation" || f.Signal {
		t.Errorf("not run %q, signal %v; want the leave wait's reason, false", f.NotRun, f.Signal)
	}
	want := "broker-loss: waiting up to 1 min 5 s for a broker to leave\n" +
		"broker-loss: still waiting, 35 s left\n" +
		"broker-loss: still waiting, 5 s left\n"
	if out.String() != want {
		t.Errorf("output:\n%s\nwant:\n%s", out.String(), want)
	}
}

// A signal while the prompt waits for an answer ends broker-loss there: no wait, no operator.
func TestWatchBrokerLossSignalAtThePrompt(t *testing.T) {
	ctx, cancel := testCtx(t)
	var out strings.Builder
	var called atomic.Int32
	pr, pw := io.Pipe() // nobody answers
	t.Cleanup(func() { _ = pw.Close() })
	e := blEngine(&out, Options{Prompt: pr, BrokerLossOperator: func(context.Context) { called.Add(1) }})
	base := time.Now()
	ch := make(chan brokerPoll)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for _, p := range span(0, 200, all3, fullISR) {
			p.At = base.Add(p.At.Sub(t0))
			select {
			case ch <- p:
			case <-done:
				return
			}
			cancel()
		}
	}()
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if e.watchBrokerLoss(ctx, nil, ch, bl, f, w) {
		t.Fatal("a signal at the prompt ran the event")
	}
	if !f.Signal || f.NotRun != "" || !bl.ConfirmedAt.IsZero() || called.Load() != 0 || strings.Contains(out.String(), "waiting") {
		t.Errorf("signal %v, not run %q, confirmed %v, operator calls %d, output %q; want a signal and nothing after the prompt",
			f.Signal, f.NotRun, bl.ConfirmedAt, called.Load(), out.String())
	}
}

// A signal during the wait (here from the operator hook, as the live test's does on the
// waiting line) ends it as a signal, not a not-run.
func TestWatchBrokerLossSignalDuringTheWait(t *testing.T) {
	ctx, cancel := testCtx(t)
	e := blEngine(io.Discard, Options{ConfirmBrokerLoss: true, BrokerLossOperator: func(context.Context) { cancel() }})
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if e.watchBrokerLoss(ctx, nil, feedPolls(t, time.Now(), span(0, 200, all3, fullISR)...), bl, f, w) {
		t.Fatal("a signalled wait ran the event")
	}
	if !f.Signal || f.NotRun != "" {
		t.Errorf("signal %v, not run %q; want true, none", f.Signal, f.NotRun)
	}
}

// The event ends at its limit when the broker never comes back; the run of failed polls at
// its end counts in the longest gap.
func TestWatchBrokerLossOverTheLimit(t *testing.T) {
	ctx, _ := testCtx(t)
	var out strings.Builder
	e := blEngine(&out, Options{ConfirmBrokerLoss: true})
	// The polls end at 11, so the event ends there whichever phase read them.
	polls := append([]brokerPoll{poll(0, all3, fullISR...)}, span(1, 5, no12, short12)...)
	for s := 6; s <= 11; s++ {
		polls = append(polls, failedPoll(s))
	}
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 10*time.Second)
	if !e.watchBrokerLoss(ctx, nil, feedPolls(t, time.Now(), polls...), bl, f, w) {
		t.Fatalf("the event didn't run: signal %v, not run %q", f.Signal, f.NotRun)
	}
	// Left at 1; the limit is reached by the poll at 11; the last good poll was at 5.
	if w.recovered() || w.LongestGap != 6*time.Second || w.PollErrors != 6 {
		t.Errorf("recovered %v, longest gap %v, poll errors %d; want false, 6s (5 to 11), 6", w.recovered(), w.LongestGap, w.PollErrors)
	}
	if strings.Contains(out.String(), "back after") || strings.Contains(out.String(), "full ISR") {
		t.Errorf("output %q logs a return or a full ISR that never happened", out.String())
	}
}

// A signal during the event ends it as a signal. The leave is read before the answer, and
// the operator, called as the wait starts, sends the signal: the event is running by then.
func TestWatchBrokerLossSignalDuringTheEvent(t *testing.T) {
	ctx, cancel := testCtx(t)
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	e := blEngine(io.Discard, Options{Prompt: pr, BrokerLossOperator: func(context.Context) { cancel() }})
	base := time.Now()
	ch := make(chan brokerPoll)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for i, p := range span(0, 200, no12, short12) {
			p.At = base.Add(p.At.Sub(t0))
			select {
			case ch <- p:
			case <-done:
				return
			}
			if i == 0 {
				_, _ = pw.Write([]byte("broker-loss\n"))
			}
		}
	}()
	bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
	if e.watchBrokerLoss(ctx, nil, ch, bl, f, w) {
		t.Fatal("a signalled event says it ran to its end")
	}
	if !f.Signal || !w.Left || w.recovered() {
		t.Errorf("signal %v, left %v, recovered %v; want true, true, false", f.Signal, w.Left, w.recovered())
	}
}

// PF37 (M-e): the tail starts with a line, as every phase does, and records its start; a signal
// ends it.
func TestBrokerLossTail(t *testing.T) {
	var out strings.Builder
	e := blEngine(&out, Options{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bl := &BrokerLoss{}
	before := time.Now()
	e.brokerLossTail(ctx, bl)
	if took := time.Since(before); took > time.Second {
		t.Errorf("a signal during the tail: it ended after %v; want at once, not after its 5 s", took)
	}
	if want := "broker-loss: tail for 5 s (one scrape interval)\n"; out.String() != want {
		t.Errorf("output %q; want %q", out.String(), want)
	}
	if bl.TailStarted.Before(before.Add(-time.Second)) || bl.TailStarted.After(time.Now()) {
		t.Errorf("tail started %v; want now", bl.TailStarted)
	}
}

// eventFacts reads the event window [LeftAt, EndedAt): the leave through the tail (PF2), so
// from the ISR drop, not the detection, and to the tail's end, not its start. The tail's
// seconds count in the latency; the sends are the window's whole seconds; the first error is
// kept only when a send in the window failed; behind is judged over the window's length.
func TestEventFacts(t *testing.T) {
	ms := time.Millisecond
	// Out of every ISR at 10.4, off the list at 13; the tail is [35, 40).
	w := &watch{Left: true, LeftAt: at(10).Add(400 * ms), DetectedAt: at(13)}
	bl := &BrokerLoss{TailStarted: at(35), EndedAt: at(40)}
	e2e := map[int]time.Duration{}
	sent := map[int]int64{}
	for s := 10; s < 40; s++ {
		e2e[s], sent[s] = 8*ms, 100
	}
	e2e[38] = 459 * ms // in the tail
	secs, sends := observed(e2e), sendSecs(sent)
	var from, to int64
	kept := replay.SendWindow{Scheduled: 2900, Sent: 2900, Acked: 2900, Delay: hdr.Latency{OK: true, P99: 3}, Ack: hdr.Latency{OK: true, P99: 12}}
	sendsIn := func(w replay.SendWindow) func(a, z int64) replay.SendWindow {
		return func(a, z int64) replay.SendWindow { from, to = a, z; return w }
	}
	firstErr := func() string { return "NOT_ENOUGH_REPLICAS" }

	f := brokerLossFacts{P99Ms: 100}
	eventFacts(&f, w, bl, sendsIn(kept), firstErr, secs, sends)
	if from != at(11).Unix() || to != at(40).Unix() {
		t.Errorf("sends window [%d, %d); want [11, 40): whole seconds from the leave (not the detection at 13) through the tail (not to its start at 35)",
			from-t0.Unix(), to-t0.Unix())
	}
	if want := secs[28].Latency().P99; !f.Peak.OK || f.Peak.V != want || f.Over != 1 || f.Stall != 0 {
		t.Errorf("peak %+v, over %d, stall %d; want the tail's %v ms, 1, 0", f.Peak, f.Over, f.Stall, want)
	}
	if f.Sends != kept || f.FirstErr != "" || f.Behind {
		t.Errorf("sends %+v, first error %q, behind %v; want the window's, none (nothing failed), false", f.Sends, f.FirstErr, f.Behind)
	}

	failed := kept
	failed.Failed = 2
	f = brokerLossFacts{P99Ms: 100}
	eventFacts(&f, w, bl, sendsIn(failed), firstErr, secs, sends)
	if f.FirstErr != "NOT_ENOUGH_REPLICAS" {
		t.Errorf("2 failed sends: first error %q; want NOT_ENOUGH_REPLICAS", f.FirstErr)
	}

	// Sent 2,000 of 2,900 with fast acks: Understudy fell behind, unless a broker held it
	// back for 5% of the 29.6 s window (1.48 s).
	behind := replay.SendWindow{Scheduled: 2900, Sent: 2000, Acked: 2000, Delay: hdr.Latency{OK: true, P99: 2400}, Ack: hdr.Latency{OK: true, P99: 12}}
	f = brokerLossFacts{P99Ms: 100}
	eventFacts(&f, w, bl, sendsIn(behind), firstErr, secs, sends)
	if !f.Behind {
		t.Error("sent 2,000 of 2,900 with ack p99 12 ms: not behind; want behind")
	}
	behind.Throttle = 1500 * ms
	f = brokerLossFacts{P99Ms: 100}
	eventFacts(&f, w, bl, sendsIn(behind), firstErr, secs, sends)
	if f.Behind {
		t.Error("throttled 1.5 s of a 29.6 s window: behind; want held back by the cluster")
	}
}

// eventTicks reads the ticks in the event window [LeftAt, EndedAt) (PF2), so from the ISR
// drop, not the detection, and to the tail's end, not its start: the host load over them, and
// the highest per-tick sum of the jmx endpoints' UnderReplicatedPartitions; a node endpoint's
// series and a failed scrape add nothing; nil when no tick in the window has it.
func TestEventTicks(t *testing.T) {
	urp := func(n, sec int) *scrape.Snapshot {
		return ok(fmt.Sprintf("kafka_server_replicamanager_value{name=\"UnderReplicatedPartitions\"} %d\n", n), at(sec))
	}
	host := func(sec int, load float64) hostload.Sample {
		return hostload.Sample{At: at(sec), Load1: load, CPU: time.Duration(sec) * time.Second / 2}
	}
	show := func(peak *float64) string {
		if peak == nil {
			return "nil"
		}
		return fmt.Sprint(*peak)
	}
	ticks := []tick{
		{At: at(5), Snaps: []*scrape.Snapshot{urp(9, 5), urp(9, 5), urp(99, 5)}, Host: host(5, 9)},          // before the leave
		{At: at(10), Snaps: []*scrape.Snapshot{urp(2, 10), urp(3, 10), urp(99, 10)}, Host: host(10, 1)},     // the leave: 5
		{At: at(15), Snaps: []*scrape.Snapshot{urp(4, 15), failed(at(15)), urp(99, 15)}, Host: host(15, 3)}, // 4
		{At: at(20), Snaps: []*scrape.Snapshot{ok("c 1\n", at(20)), ok("c 1\n", at(20)), urp(99, 20)}, Host: host(20, 2)},
		{At: at(22), Snaps: []*scrape.Snapshot{urp(4, 22), urp(4, 22), urp(99, 22)}, Host: host(22, 6)},   // in the tail: 8
		{At: at(25), Snaps: []*scrape.Snapshot{urp(50, 25), urp(50, 25), urp(99, 25)}, Host: host(25, 9)}, // at EndedAt: out
	}
	// event is a broker out of every ISR at left and off the list at detected, and a tail.
	event := func(left, detected, tail, ended int) (*watch, *BrokerLoss) {
		return &watch{Left: true, LeftAt: at(left), DetectedAt: at(detected)}, &BrokerLoss{TailStarted: at(tail), EndedAt: at(ended)}
	}
	w, bl := event(10, 12, 21, 25)
	h, peak := eventTicks(ticks, 2, w, bl)
	if peak == nil || *peak != 8 {
		t.Errorf("urp peak %s; want 8 (4 + 4 at 22, in the tail)", show(peak))
	}
	// Load 1, 3, 2, 6: no other run of two or more of these ticks has a mean load of 3 (CPU
	// is half the wall time in every run, so only the load tells them apart).
	if want := window.Host([]hostload.Sample{host(10, 1), host(15, 3), host(20, 2), host(22, 6)}, runtime.NumCPU()); h != want {
		t.Errorf("host %+v; want %+v: the ticks from the leave (10, not the detection at 12) through the tail (22)", h, want)
	}
	w, bl = event(10, 12, 14, 15)
	if _, peak := eventTicks(ticks, 2, w, bl); peak == nil || *peak != 5 {
		t.Errorf("urp peak in [10, 15), detected at 12: %s; want 5 (2 + 3 at the leave)", show(peak))
	}
	w, bl = event(20, 20, 21, 22)
	if _, peak := eventTicks(ticks, 2, w, bl); peak != nil {
		t.Errorf("no URP in [20, 22): peak %s; want nil", show(peak))
	}
}

// The facts and the result come from the watch: broker 12 out of every ISR at 1, off the
// list at 3, back at 13, every ISR full at 14.
func TestBrokerLossRecord(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	for _, p := range []brokerPoll{poll(0, all3, fullISR...), poll(1, all3, short12...), poll(3, no12, short12...),
		failedPoll(4), poll(5, no12, short12...), poll(13, all3, short12...), poll(14, all3, fullISR...)} {
		w.add(p)
	}
	behind := replay.SendWindow{Scheduled: 12000, Sent: 9000, Acked: 8990, Failed: 3, Ack: hdr.Latency{OK: true, P99: 12}}
	f := brokerLossFacts{Want: ptr(12), Baseline: window.Value{V: 8, OK: true}, Peak: window.Value{V: 41, OK: true}, P99Ms: 100,
		Over: 2, Stall: 1, Sends: behind, FirstErr: "NOT_ENOUGH_REPLICAS", Behind: true}
	f.fromWatch(w)
	if f.Watched != 12 || !f.Left || !f.Returned || !f.Full || f.Recovery != 13*time.Second || f.Short != 0 || f.Gap != 8*time.Second || f.WrongBroker {
		t.Errorf("facts %+v; want broker 12 left, returned, full, recovery 13s, short 0, gap 8s", f)
	}
	bl := &BrokerLoss{}
	bl.record(f, w)
	drop := at(1).UTC()
	rec, out := 13.0, 10.0
	want := &BrokerLoss{LeftBroker: ptr(12), IsrDroppedAt: &drop, DetectedAt: at(3).UTC(), LeftAt: at(1).UTC(), ReturnedAt: at(13).UTC(),
		IsrFullAt: at(14).UTC(), RecoverySeconds: &rec, OutSeconds: &out,
		BaselineP99Ms: f.Baseline, PeakP99Ms: f.Peak, SecondsOverP99: 2, LongestNoReadSeconds: 1,
		Sends: BrokerLossSends{Scheduled: 12000, Sent: 9000, Acked: 8990, Failed: 3, FirstError: "NOT_ENOUGH_REPLICAS", Behind: true,
			BehindWhy: "Understudy fell behind its own schedule during the event (sent 9,000 of 12,000 scheduled, ack p99 12 ms); not judged."},
		PollErrors: 1, LongestPollGapSeconds: 8}
	if !reflect.DeepEqual(bl, want) {
		t.Errorf("result\n %+v\nwant\n %+v", bl, want)
	}

	// Back but never full: no recovery; the time out of the list is still known.
	w = newWatch(ptr(12), all3, 240*time.Second)
	for _, p := range []brokerPoll{poll(0, all3, fullISR...), poll(3, no12, short12...), poll(9, all3, short12...)} {
		w.add(p)
	}
	f = brokerLossFacts{}
	f.fromWatch(w)
	bl = &BrokerLoss{}
	bl.record(f, w)
	if f.Full || f.Recovery != 0 || !f.Returned || f.Short != 3 || bl.RecoverySeconds != nil || bl.OutSeconds == nil || *bl.OutSeconds != 6 || bl.IsrDroppedAt != nil || bl.PartitionsShort != 3 {
		t.Errorf("back, not full: facts %+v, result %+v; want no recovery, out 6 s, no ISR drop, 3 short", f, bl)
	}

	// Left and never back.
	w = newWatch(ptr(12), all3, 240*time.Second)
	for _, p := range []brokerPoll{poll(0, all3, fullISR...), poll(3, no12, short12...), poll(9, no12, short12...)} {
		w.add(p)
	}
	f = brokerLossFacts{}
	f.fromWatch(w)
	bl = &BrokerLoss{}
	bl.record(f, w)
	if !f.Left || f.Returned || f.Full || bl.OutSeconds != nil || !bl.ReturnedAt.IsZero() || bl.LeftBroker == nil || *bl.LeftBroker != 12 {
		t.Errorf("never back: facts %+v, result %+v; want left, not returned, no out time", f, bl)
	}

	// No leave: nothing about an event.
	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	f = brokerLossFacts{}
	f.fromWatch(w)
	bl = &BrokerLoss{}
	bl.record(f, w)
	if f.Left || f.Returned || f.Full || !reflect.DeepEqual(bl, &BrokerLoss{}) {
		t.Errorf("no leave: facts %+v, result %+v; want nothing set", f, bl)
	}
}

// loadOnly is a replayer whose 1x step sends nothing. It runs until it is told to end, or, when
// dies is set, until then, and returns err.
type loadOnly struct {
	replayer
	dies time.Duration
	err  error
}

func (l *loadOnly) StepUntil(ctx, until context.Context, _ float64, _ time.Duration) error {
	var died <-chan time.Time
	if l.dies > 0 {
		died = time.After(l.dies)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-until.Done():
		return nil
	case <-died:
		return l.err
	}
}

// loadSession is a session on rp, with no producer, observer or group.
func loadSession(ctx context.Context, e *engine, rp replayer) *session {
	s := &session{rp: rp, obs: consume.NewObserver(), stats: replay.NewStats(), cluster: e.cluster, out: e.o.Out, stopObserver: func() {}}
	s.j = replay.NewJoiner(s.obs.RecordE2E)
	s.sc = e.startScraper(ctx, gridStart(time.Now()), nil)
	return s
}

// asks is the prompt's last line: with it in the output, the operator was asked.
const asks = "Type broker-loss when you are about to restart it: "

// livePolls polls every second from now: broker 12 is out of the cluster from left until back.
func livePolls(t *testing.T, left, back time.Duration) <-chan brokerPoll {
	return livePollsOf(t, func(d time.Duration) brokerPoll {
		if d >= left && d < back {
			return poll(0, no12, short12...)
		}
		return poll(0, all3, fullISR...)
	})
}

// livePollsOf polls every second from now, and reads what at gives for the time since.
func livePollsOf(t *testing.T, at func(time.Duration) brokerPoll) <-chan brokerPoll {
	start := time.Now()
	polls, stop := pollEvery(t.Context(), func(context.Context) brokerPoll {
		p := at(time.Since(start))
		p.At = time.Now()
		return p
	})
	t.Cleanup(stop)
	return polls
}

// D4: when the 1x step ends before a broker has left, the prompt is withdrawn, the operator is
// told not to restart one, and broker-loss is not run, all in the second the step ends. The
// step's error stays for awaitStep.
func TestWatchBrokerLossStopsWhenTheLoadDoes(t *testing.T) {
	const (
		stopped = "broker-loss: the 1x load has stopped: don't restart a broker\n"
		notRun  = "the 1× load stopped before a broker left"
	)
	lost := errors.New("the source lost part of the window")
	for _, c := range []struct {
		name          string
		flag          bool
		dies          time.Duration // 0: before the prompt
		err           error
		asked, waited bool
		notRun        string
	}{
		{"before the prompt", false, 0, lost, false, false, notRun + ": the source lost part of the window"},
		{"before a confirmed wait", true, 0, lost, false, false, notRun + ": the source lost part of the window"},
		{"at the prompt", false, 10 * time.Second, lost, true, false, notRun + ": the source lost part of the window"},
		{"in the wait", true, 10 * time.Second, lost, false, true, notRun + ": the source lost part of the window"},
		{"at its own end", false, 10 * time.Second, nil, true, false, notRun},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				terminal, typed := io.Pipe() // nobody types
				defer typed.Close()
				out := &slowNewline{}
				e := blEngine(out, Options{Prompt: terminal, ConfirmBrokerLoss: c.flag})
				step := make(chan error, 1)
				if c.dies == 0 {
					step <- c.err
				} else {
					time.AfterFunc(c.dies, func() { step <- c.err })
				}
				start := time.Now()
				bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
				if e.watchBrokerLoss(t.Context(), step, livePolls(t, time.Hour, time.Hour), bl, f, w) {
					t.Error("the event ran with no load")
				}
				if f.NotRun != c.notRun || f.Signal {
					t.Errorf("not run %q, signal %v; want %q, false", f.NotRun, f.Signal, c.notRun)
				}
				if took := time.Since(start).Truncate(time.Second); took != c.dies {
					t.Errorf("returned after %v; want %v, as the load stopped", took, c.dies)
				}
				if asked, waited := strings.Contains(out.String(), asks), strings.Contains(out.String(), "waiting up to"); asked != c.asked || waited != c.waited {
					t.Errorf("asked %v, waited %v; want %v, %v", asked, waited, c.asked, c.waited)
				}
				want := "\n" + stopped // on a line of its own
				if c.asked {
					want = asks + want // right after the withdrawn prompt
				}
				if !strings.HasSuffix("\n"+out.String(), want) {
					t.Errorf("the output doesn't end %q:\n%s", want, out.String())
				}
				if ended, err := stepEnded(step); !ended || err != c.err {
					t.Errorf("the step's end is %v, %v; want it left for awaitStep, with %v", ended, err, c.err)
				}
			})
		})
	}
}

// A step that ends once a broker has left stops nothing here: the event runs on to its end, and
// awaitStep reports the step.
func TestWatchBrokerLossRunsOnWhenTheLoadEndsAfterTheLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		terminal, typed := io.Pipe()
		defer typed.Close()
		e := blEngine(io.Discard, Options{Prompt: terminal})
		step, lost := make(chan error, 1), errors.New("the source lost part of the window")
		time.AfterFunc(5*time.Second, func() { step <- lost })
		time.AfterFunc(10*time.Second, func() { _, _ = typed.Write([]byte("broker-loss\n")) })
		bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
		if !e.watchBrokerLoss(t.Context(), step, livePolls(t, 3*time.Second, 20*time.Second), bl, f, w) || !w.recovered() {
			t.Errorf("the event didn't run to its end: signal %v, not run %q, recovered %v", f.Signal, f.NotRun, w.recovered())
		}
		if ended, err := stepEnded(step); !ended || err != lost {
			t.Errorf("the step's end is %v, %v; want it left for awaitStep, with %v", ended, err, lost)
		}
	})
}

// The prompt says to restart a broker, so when one leaves while it is up, the run says at once
// that one is out: a second restart would take two down. It says so once, on a line of its own,
// and only while the operator is being asked. The answer comes at 10 s.
func TestWatchBrokerLossSaysABrokerLeftAtThePrompt(t *testing.T) {
	const (
		words = "has left"
		line  = "broker-loss: broker 12 has left: don't restart another; type broker-loss if this is the restart to measure\n"
	)
	for _, c := range []struct {
		name string
		left time.Duration
		said int
	}{
		{"a leave during the prompt", 3 * time.Second, 1},
		{"a leave after the answer", 20 * time.Second, 0},
		{"no leave", time.Hour, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				terminal, typed := io.Pipe()
				defer typed.Close()
				out := &lockedOut{}
				e := blEngine(out, Options{Prompt: terminal})
				var at4 string // the output at 4 s
				go func() {
					time.Sleep(4 * time.Second)
					at4 = out.String()
					time.Sleep(6 * time.Second)
					_, _ = typed.Write([]byte("broker-loss\n"))
				}()
				bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
				ran := e.watchBrokerLoss(t.Context(), nil, livePolls(t, c.left, c.left+10*time.Second), bl, f, w)
				if want := c.left < time.Hour; ran != want || w.recovered() != want || bl.ConfirmedBy != "prompt" {
					t.Errorf("ran %v, recovered %v, confirmed by %q; want %v, %v, prompt", ran, w.recovered(), bl.ConfirmedBy, want, want)
				}
				if c.said == 1 && !strings.HasSuffix(at4, asks+"\n"+line) {
					t.Errorf("a second after the leave the output doesn't end with the prompt, then %q:\n%s", line, at4)
				}
				if n := strings.Count(out.String(), words); n != c.said {
					t.Errorf("the output says %q %d times, want %d:\n%s", words, n, c.said, out.String())
				}
			})
		})
	}
	// With --confirm broker-loss nobody is asked. The leave is there to read before the answer
	// is, and either may be read first, so 20 tries.
	t.Run("confirmed ahead", func(t *testing.T) {
		for range 20 {
			synctest.Test(t, func(t *testing.T) {
				out := &lockedOut{}
				e := blEngine(out, Options{ConfirmBrokerLoss: true})
				polls := make(chan brokerPoll, 2)
				for i, p := range []brokerPoll{poll(0, no12, short12...), poll(1, all3, fullISR...)} {
					p.At = time.Now().Add(time.Duration(i) * time.Second)
					polls <- p
				}
				bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
				if !e.watchBrokerLoss(t.Context(), nil, polls, bl, f, w) || strings.Contains(out.String(), "don't restart another") {
					t.Errorf("recovered %v, output:\n%s\nwant the event to run, and nothing of a leave at a prompt", w.recovered(), out.String())
				}
			})
		}
	})
}

// Once a broker has left, the prompt never asks for a restart again: whenever it puts its
// question up, back from the background (Ctrl-Z, bg, fg) or after an empty line, it says what
// the leave's line says instead. And the line never comes before the question, not even with
// the leave there to read as the prompt starts. So "restart one broker now" is never the last
// word with a broker already out.
//
// The line asks for broker-loss only when that can measure the leave. It can't when the broker
// was out at the first poll, or isn't the one tests.brokerLoss.broker names: the line says so.
// Typing broker-loss still runs the event, and its verdict is that it isn't judged.
func TestWatchBrokerLossNeverAsksAgainAfterALeave(t *testing.T) {
	const (
		asksFor    = "restart one broker of cluster lab now"
		measure    = "\nbroker-loss: broker 12 has left: don't restart another; type broker-loss if this is the restart to measure\n"
		alreadyOut = "\nbroker-loss: broker 12 was already out: don't restart another; this run can't measure it\n"
		another    = "\nbroker-loss: broker 12 has left, not broker 11: don't restart another; this run can't measure it\n"
		notAsked   = "⚠️ Broker loss: broker 12 left, not broker 11 (tests.brokerLoss.broker); not judged."
	)
	check := func(t *testing.T, when, out, line string, said int) {
		t.Helper()
		if !strings.HasSuffix(out, line) {
			t.Errorf("%s, the output doesn't end %q:\n%s", when, line, out)
		}
		if a, b, n := strings.Count(out, asksFor), strings.Count(out, asks), strings.Count(out, line); a != 1 || b != 1 || n != said {
			t.Errorf("%s, asked for a restart %d times (%d with its last line), said the leave %d times; want 1, 1, %d:\n%s", when, a, b, n, said, out)
		}
	}
	// To the background at 2.5 s, broker 12 leaves at 10 s or was out from the start, back at
	// 20.75 s, Enter at 25 s. In the background the terminal's reader tries again every second from
	// 2.5 s on: a return on one of those instants could end its read with EIO, which is no answer.
	for _, c := range []struct {
		name    string
		tostop  bool
		want    int32 // tests.brokerLoss.broker
		left    time.Duration
		line    string
		verdict string // of a leave that can't be measured
	}{
		{"background, tostop false", false, 12, 10 * time.Second, measure, ""},
		{"background, tostop true", true, 12, 10 * time.Second, measure, ""},
		{"background, already out", true, 12, 0, alreadyOut,
			"⚠️ Broker loss: broker 12 was already gone at the first metadata poll, so when it left is unknown; not judged."},
		{"background, not the broker asked for", true, 11, 10 * time.Second, another, notAsked},
		{"background, already out and not the broker asked for", true, 11, 0, alreadyOut, notAsked},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				term, f := fakeTTY(true, c.tostop)
				out := &lockedOut{}
				e := blEngine(out, Options{Prompt: term})
				go func() {
					time.Sleep(2500 * time.Millisecond)
					f.fg.Store(false)
					time.Sleep(9 * time.Second) // 11.5 s
					check(t, "in the background after the leave", out.String(), c.line, 1)
					time.Sleep(9250 * time.Millisecond) // 20.75 s
					f.fg.Store(true)
					time.Sleep(3250 * time.Millisecond) // 24 s
					check(t, "back in the foreground", out.String(), c.line, 2)
					time.Sleep(time.Second)
					f.lines <- "\n"
					time.Sleep(time.Second)
					check(t, "after an empty line", out.String(), c.line, 3)
					f.lines <- "broker-loss\n"
					f.lines <- "\n" // ends the prompt's reader
				}()
				bl, fa, w := &BrokerLoss{}, blFacts(), newWatch(&c.want, all3, 240*time.Second)
				fa.Want = &c.want
				if !e.watchBrokerLoss(t.Context(), nil, livePolls(t, c.left, 40*time.Second), bl, fa, w) || !w.recovered() || bl.ConfirmedBy != "prompt" {
					t.Errorf("signal %v, not run %q, recovered %v, confirmed by %q; want the event to its end, confirmed at the prompt", fa.Signal, fa.NotRun, w.recovered(), bl.ConfirmedBy)
				}
				fa.fromWatch(w)
				if _, verdict, _ := judgeBrokerLoss(*fa); c.verdict != "" && verdict != c.verdict {
					t.Errorf("verdict %q; want %q", verdict, c.verdict)
				}
			})
		})
	}
	t.Run("a leave to read as the prompt starts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			terminal, typed := io.Pipe()
			out := &lockedOut{}
			e := blEngine(out, Options{Prompt: terminal})
			polls := make(chan brokerPoll, 1)
			p := poll(0, no12, short12...)
			p.At = time.Now()
			polls <- p
			go func() {
				time.Sleep(time.Second)
				check(t, "a second after the start", out.String(), alreadyOut, 1)
				_ = typed.Close() // no answer
			}()
			bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
			if want := "no answer at the prompt; broker 12 was out of the cluster"; e.watchBrokerLoss(t.Context(), nil, polls, bl, f, w) || f.NotRun != want {
				t.Errorf("not run %q; want %q", f.NotRun, want)
			}
		})
	})
}

// stamped keeps each write, after the second it came in. The prompt's question takes slow to write,
// as on a terminal that is held up.
type stamped struct {
	mu     sync.Mutex
	start  time.Time
	slow   time.Duration
	writes []string
}

func (o *stamped) Write(p []byte) (int, error) {
	if strings.Contains(string(p), asks) {
		time.Sleep(o.slow)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.writes = append(o.writes, fmt.Sprintf("%v %s", time.Since(o.start), p))
	return len(p), nil
}

// The line that says a broker has left is worked out on every poll, and said again when it changes:
// once the watch knows that the leave can't be judged, the line no longer asks for broker-loss. It
// says so in the second the poll shows it. A line the prompt hasn't read yet is replaced, never
// waited for. Nobody types, and the input closes at 20 s.
func TestWatchBrokerLossSaysWhenALeaveCantBeMeasured(t *testing.T) {
	const (
		measure = " \nbroker-loss: broker 12 has left: don't restart another; type broker-loss if this is the restart to measure\n"
		cant    = " \nbroker-loss: broker 12 has left: don't restart another; this run can't measure it\n"
	)
	whole, one, two := poll(0, all3, fullISR...), poll(0, no12, short12...), poll(0, []int32{11}, short12...)
	then := func(p brokerPoll, from time.Duration, q brokerPoll, from2 time.Duration, r brokerPoll) func(time.Duration) brokerPoll {
		return func(d time.Duration) brokerPoll {
			switch {
			case d < from:
				return p
			case d < from2:
				return q
			}
			return r
		}
	}
	for _, c := range []struct {
		name string
		at   func(time.Duration) brokerPoll
		slow time.Duration
		said []string
	}{
		{"one broker leaves", then(whole, 3*time.Second, one, time.Hour, one), 0, []string{"3s" + measure}},
		{"a second leaves later", then(whole, 3*time.Second, one, 6*time.Second, two), 0, []string{"3s" + measure, "6s" + cant}},
		{"two leave at once", then(whole, 3*time.Second, two, time.Hour, two), 0, []string{"3s" + cant}},
		// The last good poll is at 4 s, so the gap is over 5 s at the poll at 10 s.
		{"no good poll for over 5 s after the leave", then(whole, 3*time.Second, one, 5*time.Second, failedPoll(0)), 0, []string{"3s" + measure, "10s" + cant}},
		{"no good poll for 9 s before the leave", then(whole, time.Second, failedPoll(0), 9*time.Second, one), 0, []string{"9s" + cant}},
		{"a second leaves before the first line is read", then(whole, 3*time.Second, one, 6*time.Second, two), 8 * time.Second, []string{"8s" + cant}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				terminal, typed := io.Pipe()
				time.AfterFunc(20*time.Second, func() { _ = typed.Close() })
				out := &stamped{start: time.Now(), slow: c.slow}
				e := blEngine(out, Options{Prompt: terminal})
				bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
				if want := "no answer at the prompt; broker 12 was out of the cluster"; e.watchBrokerLoss(t.Context(), nil, livePollsOf(t, c.at), bl, f, w) || f.NotRun != want {
					t.Errorf("not run %q; want %q", f.NotRun, want)
				}
				// Between the question and the newline that ends the prompt.
				if n := len(out.writes); n < 2 || !slices.Equal(out.writes[1:n-1], c.said) {
					t.Errorf("the prompt wrote %q; want the question, then %q", out.writes, c.said)
				}
			})
		})
	}
}

// A signal ends the 1x step too, so one that comes right after ctx was read, before anything is
// asked, is still a signal and not a load that stopped. signalAt puts it in that gap.
func TestWatchBrokerLossSignalBetweenItsReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		step := make(chan error, 1)
		signalled := 0
		ctx := &signalAt{Context: parent, at: time.Now(), signal: func() {
			signalled++
			cancel()
			step <- parent.Err()
		}}
		e := blEngine(io.Discard, Options{ConfirmBrokerLoss: true})
		bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
		if ran := e.watchBrokerLoss(ctx, step, livePolls(t, time.Hour, time.Hour), bl, f, w); ran || signalled != 1 || !f.Signal || f.NotRun != "" {
			t.Errorf("ran %v, signalled %d times, signal %v, not run %q; want one signal, and only that", ran, signalled, f.Signal, f.NotRun)
		}
	})
}

// signalOn is a lockedOut that calls signal when line is written.
type signalOn struct {
	lockedOut
	line   string
	signal func()
}

func (o *signalOn) Write(p []byte) (int, error) {
	n, err := o.lockedOut.Write(p)
	if strings.Contains(string(p), o.line) {
		o.signal()
	}
	return n, err
}

// A signal ends the 1x step too. When the step's end is read first, it is still a signal, not a
// load that stopped. In the wait both are ready at once and either may be read, so 20 tries.
func TestWatchBrokerLossSignalThatEndsTheLoad(t *testing.T) {
	for _, c := range []struct {
		name string
		flag bool
		line string
	}{
		{"at the prompt", false, asks},
		{"in the wait", true, "waiting up to"},
	} {
		t.Run(c.name, func(t *testing.T) {
			for range 20 {
				synctest.Test(t, func(t *testing.T) {
					terminal, typed := io.Pipe() // nobody types
					defer typed.Close()
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					step := make(chan error, 1)
					out := &signalOn{line: c.line, signal: func() { cancel(); step <- ctx.Err() }}
					e := blEngine(out, Options{Prompt: terminal, ConfirmBrokerLoss: c.flag})
					bl, f, w := &BrokerLoss{}, blFacts(), newWatch(ptr(12), all3, 240*time.Second)
					ran := e.watchBrokerLoss(ctx, step, livePolls(t, time.Hour, time.Hour), bl, f, w)
					if ran || !f.Signal || f.NotRun != "" || strings.Contains(out.String(), "the 1x load has stopped") {
						t.Errorf("ran %v, signal %v, not run %q, output\n%s\nwant a signal and no word of the load", ran, f.Signal, f.NotRun, out.String())
					}
				})
			}
		})
	}
}

// D4 with a ladder, through brokerLoss: the 1x step dies 30 s into the prompt.
func TestBrokerLossWithdrawsItsPromptWhenTheLoadStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		terminal, typed := io.Pipe() // nobody types
		defer typed.Close()
		out := &lockedOut{}
		e := blEngine(out, Options{Prompt: terminal})
		recovery, p99 := 120, 100.0
		e.cfg = &config.Config{}
		e.cfg.Thresholds.RecoverySeconds, e.cfg.Thresholds.P99Ms = &recovery, &p99
		e.cluster, e.topics = &config.Cluster{Brokers: []string{"localhost:9092"}}, []string{"t"}
		e.conn = []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")} // refuses connections: every poll fails
		e.r.KeepUp = &KeepUp{CapacityLow: 1}
		e.r.Preflight.Cluster = &kadmin.Cluster{Brokers: []kadmin.Broker{{ID: 11}, {ID: 12}, {ID: 13}}}
		s := loadSession(t.Context(), e, &loadOnly{dies: 90 * time.Second, err: errors.New("the source lost part of the window")})
		defer s.sc.stop()
		if e.brokerLoss(t.Context(), s) {
			t.Error("a load that stopped says a signal stopped it")
		}
		const want = "⚠️ Broker loss: not run: the 1× load stopped before a broker left: the source lost part of the window."
		if got := e.r.BrokerLoss.Verdict; got != want || !strings.Contains(out.String(), asks) {
			t.Errorf("verdict %q, output\n%s\nwant the prompt, then %q", got, out.String(), want)
		}
	})
}
