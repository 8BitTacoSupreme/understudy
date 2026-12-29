package run

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

// The production prompt (README "Safety"): load goes to a target marked production only
// once the operator names it, at the prompt or with --confirm-target.
func TestConfirm(t *testing.T) {
	const key, id = "lab", "MkU3OEVBNTcwNTJENDM2Qk"
	for _, tc := range []struct {
		name       string
		production bool
		flag       string
		in         io.Reader // nil: no terminal
		want       string    // how it was confirmed; "" means refused
		errHas     []string  // the refusal names these
		prompted   bool      // the prompt was shown
	}{
		{name: "not production", want: "not needed"},
		{name: "not production, flag names it", flag: key, want: "not needed"},
		{name: "not production, flag names another cluster", flag: "prod-east",
			errHas: []string{"--confirm-target=prod-east", "the target, lab"}},
		{name: "production, flag names it", production: true, flag: key, want: "flag"},
		{name: "production, flag names another cluster", production: true, flag: "prod-east",
			errHas: []string{"--confirm-target=prod-east", "the target, lab"}},
		{name: "production, no terminal", production: true,
			errHas: []string{"lab", id, "marked production", "no terminal", "--confirm-target=lab"}},
		{name: "production, key typed", production: true, in: strings.NewReader("lab\n"), want: "prompt", prompted: true},
		{name: "production, key typed with spaces", production: true, in: strings.NewReader("  lab \r\n"), want: "prompt", prompted: true},
		{name: "production, key typed, then input closed", production: true, in: strings.NewReader("lab"), want: "prompt", prompted: true},
		{name: "production, another key typed", production: true, in: strings.NewReader("prod-east\n"), prompted: true,
			errHas: []string{"isn't lab", "nothing was sent"}},
		{name: "production, empty line", production: true, in: strings.NewReader("\n"), prompted: true,
			errHas: []string{"isn't lab"}},
		{name: "production, input closed with no answer", production: true, in: strings.NewReader(""), prompted: true,
			errHas: []string{"no answer", "--confirm-target=lab"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			got, err := confirm(context.Background(), &out, tc.in, key, id, tc.production, tc.flag)
			if got != tc.want || (err == nil) != (tc.want != "") {
				t.Fatalf("confirm = %q, %v; want %q", got, err, tc.want)
			}
			for _, s := range tc.errHas {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("refusal %q doesn't name %q", err, s)
				}
			}
			// What the operator typed is never echoed back: it could be anything.
			if err != nil && strings.Contains(err.Error(), "prod-east") && tc.in != nil {
				t.Errorf("refusal %q repeats what was typed", err)
			}
			prompted := strings.Contains(out.String(), "Type lab to go on")
			if prompted != tc.prompted {
				t.Errorf("prompted = %v, want %v; output %q", prompted, tc.prompted, out.String())
			}
			if prompted && (!strings.Contains(out.String(), id) || !strings.Contains(out.String(), "marked production")) {
				t.Errorf("the prompt must show the key and the live cluster ID: %q", out.String())
			}
		})
	}
}

// Ctrl-C at the prompt ends the wait: the run's context is cancelled by the signal, and a
// read from the terminal would otherwise block until Enter.
func TestConfirmStopsWaitingWhenTheRunIsCancelled(t *testing.T) {
	r, w := io.Pipe() // nothing is ever typed
	defer w.Close()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	done := make(chan error, 1)
	go func() {
		_, err := confirm(ctx, io.Discard, r, "lab", "id", true, "")
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("confirm = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("confirm still waiting for an answer 5 s after the run was cancelled")
	}
}

// The engine records whether the target is production and how the run was confirmed;
// preflight alone never prompts and only says that a run will ask.
func TestConfirmTargetRecordsTheConfirmation(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		name          string
		production    *bool
		o             Options
		check, detail string
		by            string
	}{
		{name: "run, flag", production: &yes, o: Options{ConfirmTarget: "lab"},
			check: "pass", detail: "--confirm-target", by: "flag"},
		{name: "run, not production", production: &no,
			check: "pass", detail: "not marked production", by: "not needed"},
		{name: "run, refused", production: &yes,
			check: "fail", detail: "--confirm-target=lab"},
		{name: "preflight only, production", production: &yes, o: Options{PreflightOnly: true, Prompt: strings.NewReader("lab\n")},
			check: "warn", detail: "a run asks"},
		{name: "preflight only, not production", production: &no, o: Options{PreflightOnly: true},
			check: "pass", detail: "not marked production"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			tc.o.Out = &out
			e := &engine{o: tc.o, r: &Result{Cluster: "lab", Replay: &ReplayInfo{}},
				cluster: &config.Cluster{Production: tc.production}}
			err := e.confirmTarget(context.Background(), "MkU3OEVBNTcwNTJENDM2Qk")
			if (err != nil) != (tc.check == "fail") {
				t.Fatalf("confirmTarget = %v", err)
			}
			if n := len(e.r.Preflight.Checks); n != 1 {
				t.Fatalf("%d checks, want 1: %+v", n, e.r.Preflight.Checks)
			}
			c := e.r.Preflight.Checks[0]
			if c.Name != "production" || c.Status != tc.check || !strings.Contains(c.Detail, tc.detail) {
				t.Errorf("check = %+v; want production %s naming %q", c, tc.check, tc.detail)
			}
			if rp := e.r.Replay; rp.Production != *tc.production || rp.ConfirmedBy != tc.by {
				t.Errorf("run.json replay: production %v, confirmed_by %q; want %v, %q", rp.Production, rp.ConfirmedBy, *tc.production, tc.by)
			}
			if strings.Contains(out.String(), "Type lab") {
				t.Errorf("prompted when it shouldn't: %q", out.String())
			}
		})
	}
}

func TestConfirmBrokerLoss(t *testing.T) {
	broker := func(id int32) *int32 { return &id }
	const head = "Broker loss: restart one broker of cluster lab now"
	const tail = "Understudy restarts nothing; it watches cluster metadata and measures.\nType broker-loss when you are about to restart it: "
	run := func(in io.Reader, b *int32, flag bool, wait time.Duration, ctx context.Context) (string, string, error, string, time.Duration) {
		var out bytes.Buffer
		start := time.Now()
		by, notRun, err := confirmBrokerLoss(ctx, &out, in, "lab", b, nil, flag, wait)
		return by, notRun, err, out.String(), time.Since(start)
	}
	bg := context.Background()

	by, _, err, out, _ := run(strings.NewReader("broker-loss\n"), broker(12), false, time.Minute, bg)
	if by != "prompt" || err != nil || out != head+" (broker 12, as tests.brokerLoss.broker says).\n"+tail {
		t.Errorf("typed broker-loss: by %q err %v out %q", by, err, out)
	}
	by, _, _, out, _ = run(strings.NewReader("broker-loss\n"), nil, false, time.Minute, bg)
	if by != "prompt" || out != head+".\n"+tail {
		t.Errorf("no broker: by %q out %q", by, out)
	}
	by, nr, _, out, _ := run(strings.NewReader("yes\n"), nil, false, time.Minute, bg)
	if by != "" || nr != "declined at the prompt" || strings.Contains(out, "yes") {
		t.Errorf("yes: by %q notRun %q out %q", by, nr, out)
	}
	by, nr, _, _, d := run(strings.NewReader(""), nil, false, time.Minute, bg)
	if by != "" || nr != "no answer at the prompt" || d > 100*time.Millisecond {
		t.Errorf("EOF: by %q notRun %q after %s", by, nr, d)
	}
	// PF35: an empty line, such as an Enter typed while keep-up and catch-up ran, asks again on
	// the same reader and deadline; anything else typed is still an answer.
	const reask = "\nType broker-loss when you are about to restart it: "
	by, nr, _, out, _ = run(strings.NewReader("\n\nbroker-loss\n"), nil, false, time.Minute, bg)
	if by != "prompt" || nr != "" || out != head+".\n"+tail+reask+reask {
		t.Errorf("two empty lines, then broker-loss: by %q notRun %q out %q; want prompt, asked twice more", by, nr, out)
	}
	by, nr, _, _, d = run(strings.NewReader("\n"), nil, false, time.Minute, bg)
	if by != "" || nr != "no answer at the prompt" || d > 100*time.Millisecond {
		t.Errorf("an empty line, then EOF: by %q notRun %q after %s; want no answer at once", by, nr, d)
	}
	for _, typed := range []string{"no\n", "\nno\n"} {
		if by, nr, _, _, _ = run(strings.NewReader(typed), nil, false, time.Minute, bg); by != "" || nr != "declined at the prompt" {
			t.Errorf("%q: by %q notRun %q; want declined at the prompt", typed, by, nr)
		}
	}
	// Empty lines every 10 ms for 2 s don't move the deadline: the 100 ms wait still ends it.
	stray, strayW := io.Pipe()
	go func() {
		for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if _, err := strayW.Write([]byte("\n")); err != nil {
				return
			}
		}
	}()
	by, nr, _, _, d = run(stray, nil, false, 100*time.Millisecond, bg)
	_ = stray.Close()
	if by != "" || nr != "no answer at the prompt" || d > time.Second {
		t.Errorf("an empty line every 10 ms with a 100 ms wait: by %q notRun %q after %s; want no answer at about 100 ms", by, nr, d)
	}
	pr, pw := io.Pipe()
	defer pw.Close()
	// The ctx timeout only bounds a broken wait timer: a working one answers at 50 ms.
	slow, stop := context.WithTimeout(bg, 3*time.Second)
	defer stop()
	by, nr, _, _, _ = run(pr, nil, false, 50*time.Millisecond, slow)
	if by != "" || nr != "no answer at the prompt" {
		t.Errorf("wait ran out: by %q notRun %q", by, nr)
	}
	by, nr, err, out, _ = run(strings.NewReader("broker-loss\n"), broker(1), true, time.Minute, bg)
	if by != "flag" || nr != "" || err != nil || out != "" {
		t.Errorf("flag: by %q notRun %q err %v out %q", by, nr, err, out)
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	pr2, pw2 := io.Pipe()
	defer pw2.Close()
	// A short wait bounds a broken cancel branch: a working one returns at once.
	_, _, err, _, _ = run(pr2, nil, false, 2*time.Second, ctx)
	if err == nil {
		t.Errorf("cancelled ctx: want an error")
	}
}

// fakeTerminal is the terminal under a tty: fg is whether this process is in its foreground,
// stop whether it stops a background process that writes to it (stty tostop). Read returns the
// lines sent on lines, and only in the foreground: in the background it fails with EIO, as a
// real terminal's read does there once SIGTTIN is ignored, including a read that was waiting
// when the run was moved there (Ctrl-Z, then bg). bgReads counts those failed reads.
type fakeTerminal struct {
	fg, stop atomic.Bool
	lines    chan string
	bgReads  atomic.Int32
}

func (f *fakeTerminal) Read(p []byte) (int, error) {
	for {
		if !f.fg.Load() {
			f.bgReads.Add(1)
			return 0, &os.PathError{Op: "read", Path: "/dev/ttys000", Err: syscall.EIO}
		}
		select {
		case l := <-f.lines:
			return copy(p, l), nil
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// fakeTTY is a tty on a fakeTerminal: in its foreground or not, stopping background writes or not.
func fakeTTY(fg, stop bool) (*tty, *fakeTerminal) {
	f := &fakeTerminal{lines: make(chan string, 1)}
	f.fg.Store(fg)
	f.stop.Store(stop)
	return &tty{in: f, foreground: f.fg.Load, tostop: f.stop.Load}, f
}

// eioTerminal is a terminal whose every read fails with EIO, in the foreground too.
type eioTerminal struct{}

func (eioTerminal) Read([]byte) (int, error) {
	return 0, &os.PathError{Op: "read", Path: "/dev/ttys000", Err: syscall.EIO}
}

// A run moved to the background after it started (Ctrl-Z, then bg) is stopped by its terminal
// if it reads it (SIGTTIN), or writes to it with stty tostop set (SIGTTOU): the run freezes, and
// broker-loss ends "not run" hours later. So the broker-loss prompt asks only in the foreground,
// which it checks every foregroundPoll. In the background it writes one line saying so, and
// only when the terminal lets it (stty -tostop); it asks as soon as the run is back (fg), within
// the same wait; and a wait that runs out there is no answer, saying why.
func TestConfirmBrokerLossInTheBackground(t *testing.T) {
	const question = "Broker loss: restart one broker of cluster lab now.\nUnderstudy restarts nothing; it watches cluster metadata and measures.\nType broker-loss when you are about to restart it: "
	const away = "\nBroker loss: the run is in the background, where it can't ask: bring it back with fg within "
	const bgReason = "no answer at the prompt, with the run in the background"
	type result struct {
		by, notRun string
		err        error
		took       time.Duration
	}
	start := func(ctx context.Context, term *tty, wait time.Duration) (*lockedOut, <-chan result) {
		out := &lockedOut{}
		done := make(chan result, 1)
		go func() {
			t0 := time.Now()
			by, notRun, err := confirmBrokerLoss(ctx, out, term, "lab", nil, nil, false, wait)
			done <- result{by, notRun, err, time.Since(t0)}
		}()
		return out, done
	}
	// waitFor waits until the prompt has written want, for a few polls at most.
	waitFor := func(t *testing.T, out *lockedOut, want string) {
		t.Helper()
		for end := time.Now().Add(3 * foregroundPoll); out.String() != want; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("out = %q; want %q", out.String(), want)
			}
		}
	}
	finish := func(t *testing.T, done <-chan result) result {
		t.Helper()
		select {
		case r := <-done:
			return r
		case <-time.After(10 * time.Second):
			t.Fatal("the prompt hadn't returned after 10 s")
		}
		return result{}
	}
	bg := context.Background()

	t.Run("in the foreground it asks as before", func(t *testing.T) {
		term, f := fakeTTY(true, true)
		f.lines <- "broker-loss\n"
		out, done := start(bg, term, time.Minute)
		if r := finish(t, done); r.by != "prompt" || r.notRun != "" || r.err != nil || out.String() != question {
			t.Errorf("by %q notRun %q err %v out %q; want prompt, asked once", r.by, r.notRun, r.err, out.String())
		}
	})
	t.Run("in the background, then back: one line, then it asks", func(t *testing.T) {
		term, f := fakeTTY(false, false)
		out, done := start(bg, term, time.Minute)
		// Over a poll in the background: still one line, and no question.
		time.Sleep(foregroundPoll + 500*time.Millisecond)
		if got, want := out.String(), away+"1 min to answer.\n"; got != want {
			t.Errorf("in the background: out %q; want only %q", got, want)
		}
		f.fg.Store(true)
		waitFor(t, out, away+"1 min to answer.\n"+question)
		f.lines <- "broker-loss\n"
		if r := finish(t, done); r.by != "prompt" || r.notRun != "" {
			t.Errorf("answered once back: by %q notRun %q; want prompt", r.by, r.notRun)
		}
	})
	t.Run("in the background through the wait: no answer, and why", func(t *testing.T) {
		// stty tostop: any write would stop the run, so nothing is written.
		term, f := fakeTTY(false, true)
		out, done := start(bg, term, foregroundPoll+500*time.Millisecond)
		r := finish(t, done)
		if r.by != "" || r.notRun != bgReason || r.err != nil || out.String() != "" {
			t.Errorf("by %q notRun %q err %v out %q; want %q, nothing written", r.by, r.notRun, r.err, out.String(), bgReason)
		}
		if r.took < foregroundPoll+500*time.Millisecond || r.took > 3*time.Second {
			t.Errorf("returned after %s; want at the 1.5 s wait", r.took)
		}
		// It reads once a poll there, not in a loop that would keep a core busy while the
		// run measures the host.
		if n := f.bgReads.Load(); n > 3 {
			t.Errorf("%d reads in the background in 1.5 s; want one a poll", n)
		}
	})
	t.Run("moved to the background while it waits: no answer, and why", func(t *testing.T) {
		term, f := fakeTTY(true, true)
		out, done := start(bg, term, 2*foregroundPoll+500*time.Millisecond)
		waitFor(t, out, question)
		// A poll in the foreground first: the question isn't asked twice.
		time.Sleep(foregroundPoll + 100*time.Millisecond)
		f.fg.Store(false) // Ctrl-Z, then bg: the waiting read fails with EIO
		r := finish(t, done)
		if r.by != "" || r.notRun != bgReason || r.err != nil || out.String() != question {
			t.Errorf("by %q notRun %q err %v out %q; want %q, nothing written after the question", r.by, r.notRun, r.err, out.String(), bgReason)
		}
	})
	t.Run("moved to the background while it waits, then back: it asks again", func(t *testing.T) {
		term, f := fakeTTY(true, false)
		out, done := start(bg, term, time.Minute)
		waitFor(t, out, question)
		// Moved at 1.2 s, seen at the second poll: 58 s of the minute are left.
		time.Sleep(foregroundPoll + 200*time.Millisecond)
		f.fg.Store(false)
		waitFor(t, out, question+away+"58 s to answer.\n")
		f.fg.Store(true)
		waitFor(t, out, question+away+"58 s to answer.\n"+question)
		f.lines <- "broker-loss\n"
		if r := finish(t, done); r.by != "prompt" || r.notRun != "" {
			t.Errorf("answered once back: by %q notRun %q; want prompt", r.by, r.notRun)
		}
	})
	t.Run("cancelled in the background: only the one line", func(t *testing.T) {
		term, _ := fakeTTY(false, false)
		ctx, cancel := context.WithCancel(bg)
		out, done := start(ctx, term, time.Minute)
		waitFor(t, out, away+"1 min to answer.\n")
		cancel()
		if r := finish(t, done); r.err == nil || out.String() != away+"1 min to answer.\n" {
			t.Errorf("err %v out %q; want an error, and nothing written after the line", r.err, out.String())
		}
	})
	t.Run("a read error in the foreground is no answer, at once", func(t *testing.T) {
		term := &tty{in: eioTerminal{}, foreground: func() bool { return true }, tostop: func() bool { return true }}
		out, done := start(bg, term, time.Minute)
		if r := finish(t, done); r.notRun != "no answer at the prompt" || r.took > 500*time.Millisecond || out.String() != question+"\n" {
			t.Errorf("notRun %q after %s, out %q; want no answer at once", r.notRun, r.took, out.String())
		}
	})
}

// A run moved to the background at the production prompt (Ctrl-Z, then bg) waits there: its
// read neither stops it nor ends the prompt (tty.Read), and the key typed once it is back (fg)
// confirms it, as STATUS.md says.
func TestConfirmWaitsInTheBackground(t *testing.T) {
	term, f := fakeTTY(false, true)
	done := make(chan error, 1)
	go func() {
		by, err := confirm(context.Background(), io.Discard, term, "lab", "id", true, "")
		if err == nil && by != "prompt" {
			err = errors.New("confirmed by " + by)
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the prompt ended in the background (%v); want it to wait", err)
	case <-time.After(foregroundPoll + 500*time.Millisecond):
	}
	f.fg.Store(true)
	f.lines <- "lab\n"
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("the key typed once back: %v; want confirmed at the prompt", err)
		}
	case <-time.After(3 * foregroundPoll):
		t.Fatal("the key typed once back wasn't read")
	}
}

func TestBrokerLossCheck(t *testing.T) {
	b := func(id int32) *int32 { return &id }
	three := []int32{11, 12, 13}
	ok := brokerLossPre{Terminal: true, Brokers: three, Bootstrap: []string{"localhost:9092"},
		Topics:  []kadmin.Topic{{Name: "t", ReplicationFactor: 3}},
		Tunings: []kadmin.Tuning{{Scope: "topic", Resource: "t", Key: "min.insync.replicas", Value: "2"}}}
	with := func(f func(*brokerLossPre)) brokerLossPre { c := ok; f(&c); return c }
	for _, tc := range []struct {
		name   string
		in     brokerLossPre
		status string
		has    []string
	}{
		{"managed beats no terminal", with(func(c *brokerLossPre) {
			c.Terminal = false
			c.Bootstrap = []string{"pkc-ab12.us-east-1.aws.confluent.cloud:9092"}
		}), "warn", []string{"a run won't do broker-loss: the target is Confluent Cloud"}},
		{"one broker", with(func(c *brokerLossPre) { c.Brokers = []int32{11} }), "warn", []string{"a run won't do broker-loss: the cluster has one broker"}},
		{"three brokers, without a ladder", with(func(c *brokerLossPre) { c.NoLadder, c.NoLoss = true, true }), "pass", nil},
		{"no terminal, no flag", with(func(c *brokerLossPre) { c.Terminal = false }), "fail",
			[]string{"there is no terminal to ask on: pass --confirm broker-loss to confirm the event ahead, or, on a run, leave broker-loss out (don't name it, or set enabled: false)"}},
		{"broker not listed", with(func(c *brokerLossPre) { c.Broker = b(14) }), "fail",
			[]string{"tests.brokerLoss.broker 14 isn't in the cluster's broker list (11, 12, 13)"}},
		{"RF 3 min ISR 3", with(func(c *brokerLossPre) {
			c.Tunings = []kadmin.Tuning{{Scope: "topic", Resource: "t", Key: "min.insync.replicas", Value: "3"}}
		}), "warn", []string{"t: replication factor 3, min.insync.replicas 3: losing a broker stops writes to the partitions it holds, so expect broker-loss to fail"}},
		{"RF 1", with(func(c *brokerLossPre) {
			c.Topics = []kadmin.Topic{{Name: "t", ReplicationFactor: 1}}
			c.Tunings = []kadmin.Tuning{{Scope: "topic", Resource: "t", Key: "min.insync.replicas", Value: "1"}}
		}), "warn", []string{"t: replication factor 1, min.insync.replicas 1: losing"}},
		{"two topics warn", with(func(c *brokerLossPre) {
			c.Topics = []kadmin.Topic{{Name: "t", ReplicationFactor: 1}, {Name: "u", ReplicationFactor: 1}}
			c.Tunings = append(c.Tunings, kadmin.Tuning{Scope: "topic", Resource: "u", Key: "min.insync.replicas", Value: "1"})
		}), "warn", []string{"t: replication factor 1", "; u: replication factor 1"}},
		{"RF 3 without tuning", with(func(c *brokerLossPre) { c.Tunings = nil }), "pass", nil},
		// PF37: the RF is known from metadata alone, so RF 1 warns when DescribeConfigs was denied.
		{"RF 1 without tuning", with(func(c *brokerLossPre) {
			c.Tunings = nil
			c.Topics = []kadmin.Topic{{Name: "t", ReplicationFactor: 1}}
		}), "warn", []string{"t: replication factor 1: losing a broker stops writes to the partitions it holds, so expect broker-loss to fail"}},
		{"RF 2 without tuning", with(func(c *brokerLossPre) {
			c.Tunings = nil
			c.Topics = []kadmin.Topic{{Name: "t", ReplicationFactor: 2}}
		}), "pass", nil},
		{"preflight alone, no terminal, no flag", with(func(c *brokerLossPre) { c.Terminal = false; c.PreflightOnly = true }), "pass",
			[]string{"a run asks you to type broker-loss; it watches the first broker to leave"}},
		{"preflight alone, flag", with(func(c *brokerLossPre) { c.Terminal = false; c.PreflightOnly = true; c.Flag = true }), "pass",
			[]string{"--confirm broker-loss given"}},
		{"RF 3 min ISR 2, flag", with(func(c *brokerLossPre) { c.Terminal = false; c.Flag = true }), "pass",
			[]string{"--confirm broker-loss given; it watches the first broker to leave"}},
		{"RF 3 min ISR 2, terminal, broker 12", with(func(c *brokerLossPre) { c.Broker = b(12) }), "pass",
			[]string{"a run asks you to type broker-loss; it watches broker 12"}},
	} {
		st, d := brokerLossCheck(tc.in)
		if st != tc.status {
			t.Errorf("%s: status %q (%s), want %q", tc.name, st, d, tc.status)
		}
		for _, h := range tc.has {
			if !strings.Contains(d, h) {
				t.Errorf("%s: detail %q lacks %q", tc.name, d, h)
			}
		}
	}
	// On one broker: a warning beside a ladder, and a refusal without one, which says how to
	// check no-loss there only when no-loss is on.
	const without = "keep-up is off, so only broker-loss would send traffic, and a run can't do it: the cluster has one broker"
	const warned = "a run won't do broker-loss: the cluster has one broker"
	for _, c := range []struct {
		noLadder, noLoss bool
		status, detail   string
	}{
		{true, false, "fail", without},
		{true, true, "fail", without + "; to check no-loss there, on a run, name it without broker-loss: keep-up's ladder comes with it"},
		{false, false, "warn", warned},
		{false, true, "warn", warned},
	} {
		one := with(func(p *brokerLossPre) { p.Brokers, p.NoLadder, p.NoLoss = []int32{11}, c.noLadder, c.noLoss })
		if st, d := brokerLossCheck(one); st != c.status || d != c.detail {
			t.Errorf("one broker, no ladder %v, no-loss %v: %q %q; want %q %q", c.noLadder, c.noLoss, st, d, c.status, c.detail)
		}
	}
	if st, d := brokerLossCheck(with(func(c *brokerLossPre) { c.Flag = true })); st != "pass" || !strings.Contains(d, "--confirm broker-loss given") {
		t.Errorf("flag with terminal: %q %q", st, d)
	}
	// RF 1 with its min.insync.replicas known warns once, with the tuning.
	rf1 := with(func(c *brokerLossPre) {
		c.Topics = []kadmin.Topic{{Name: "t", ReplicationFactor: 1}}
		c.Tunings = []kadmin.Tuning{{Scope: "topic", Resource: "t", Key: "min.insync.replicas", Value: "1"}}
	})
	if st, d := brokerLossCheck(rf1); st != "warn" || d != "t: replication factor 1, min.insync.replicas 1: losing a broker stops writes to the partitions it holds, so expect broker-loss to fail" {
		t.Errorf("RF 1, min.insync.replicas 1: %q %q; want one warning, with the tuning", st, d)
	}
}
