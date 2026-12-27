package run

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"
	"time"
)

// confirm is the production prompt (README "Safety"). It returns how a run may send load
// to the target cluster key (live cluster ID id): "not needed" when it isn't marked
// production, "flag" when --confirm-target named it, or "prompt" when the operator typed
// its key. Anything else refuses the run. A --confirm-target naming another cluster refuses
// it too, production or not: the operator meant a different target.
func confirm(ctx context.Context, out io.Writer, in io.Reader, key, id string, production bool, flagKey string) (string, error) {
	if flagKey != "" && flagKey != key {
		return "", fmt.Errorf("--confirm-target=%s names another cluster than the target, %s", flagKey, key)
	}
	switch {
	case !production:
		return "not needed", nil
	case flagKey == key:
		return "flag", nil
	case in == nil:
		return "", fmt.Errorf("cluster %s (ID %s) is marked production and there is no terminal to ask on: pass --confirm-target=%s", key, id, key)
	}
	fmt.Fprintf(out, "\nThe target cluster %s (ID %s) is marked production, and this run sends load to it.\nType %s to go on: ", key, id, key)
	type reply struct {
		line string
		err  error
	}
	answer := make(chan reply, 1)
	// On a cancelled run this goroutine stays blocked on the terminal; the process exits.
	go func() {
		line, err := bufio.NewReader(in).ReadString('\n')
		answer <- reply{line, err}
	}()
	select {
	case <-ctx.Done():
		fmt.Fprintln(out)
		return "", fmt.Errorf("production prompt for %s: %w", key, ctx.Err())
	case a := <-answer:
		got := strings.TrimSpace(a.line)
		switch {
		case got == key:
			return "prompt", nil
		case got == "" && a.err != nil:
			fmt.Fprintln(out)
			return "", fmt.Errorf("no answer at the production prompt for %s (input closed): to run without a terminal, pass --confirm-target=%s", key, key)
		}
		// What was typed isn't repeated: it could be anything.
		return "", fmt.Errorf("the answer isn't %s, the target cluster's key: nothing was sent", key)
	}
}

// confirmBrokerLoss asks the operator to restart one broker. by is "flag" (--confirm
// broker-loss, no prompt) or "prompt"; otherwise notRun says why the event doesn't run. A
// cancelled ctx is err. What was typed is never repeated. An empty line asks again, within the
// same wait (PF35): the terminal keeps an Enter typed during hours of keep-up and catch-up.
//
// On a terminal (Terminal), the run may have been moved to the background since it started
// (Ctrl-Z, then bg), where nobody can answer: a read there fails with EIO (Terminal ignores
// SIGTTIN). So it asks only in the foreground, which it checks every foregroundPoll. In the
// background it writes nothing but one line saying so, and only without stty tostop; it asks
// as soon as the run is back (fg), within the same wait, and asks again if it is moved there
// while it waits. A wait that ends in the background is no answer, and says so.
//
// left brings the broker that left while the prompt is up. A second restart would then take two
// down, so it says so at once, in the background too, as the run's progress lines are, and from
// then on that line is the question: it never asks for a restart again.
func confirmBrokerLoss(ctx context.Context, out io.Writer, in io.Reader, key string, broker *int32, left <-chan int32, flag bool, wait time.Duration) (by, notRun string, err error) {
	if flag {
		return "flag", "", nil
	}
	which := ""
	if broker != nil {
		which = fmt.Sprintf(" (broker %d, as tests.brokerLoss.broker says)", *broker)
	}
	ask := "Type broker-loss when you are about to restart it: "
	question := fmt.Sprintf("Broker loss: restart one broker of cluster %s now%s.\nUnderstudy restarts nothing; it watches cluster metadata and measures.\n%s", key, which, ask)
	// Any other reader (a test's) is always in the foreground.
	foreground, tostop := func() bool { return true }, func() bool { return true }
	if t, ok := in.(*tty); ok {
		foreground, tostop = t.foreground, t.tostop
	}
	type reply struct {
		line string
		err  error
	}
	answer := make(chan reply)
	done := make(chan struct{})
	defer close(done)
	// One reader for every line, so a line it buffered isn't lost. Once the prompt has its
	// outcome, or the run is cancelled, this goroutine stays blocked on the terminal: nothing
	// else reads it.
	go func() {
		rd := bufio.NewReader(in)
		for {
			line, err := rd.ReadString('\n')
			select {
			case answer <- reply{line, err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	poll := time.NewTicker(foregroundPoll)
	defer poll.Stop()
	end := time.Now().Add(wait)
	cancelled := ctx.Done()
	asked, away := false, false // the question is up in the foreground; the run is in the background
	for {
		switch fg := foreground(); {
		case fg && !asked:
			fmt.Fprint(out, question)
			asked, away = true, false
		case !fg && !away:
			if !tostop() {
				fmt.Fprintf(out, "\nBroker loss: the run is in the background, where it can't ask: bring it back with fg within %s to answer.\n", Span(time.Until(end)))
			}
			asked, away = false, true
		}
		select {
		case <-cancelled:
			if foreground() {
				fmt.Fprintln(out)
			}
			return "", "", fmt.Errorf("broker-loss prompt for %s: %w", key, ctx.Err())
		case <-timer.C:
			if !foreground() {
				return "", "no answer at the prompt, with the run in the background", nil
			}
			fmt.Fprintln(out)
			return "", "no answer at the prompt", nil
		case <-poll.C:
		case id := <-left:
			ask = fmt.Sprintf("broker-loss: broker %d has left: don't restart another; type broker-loss if this is the restart to measure\n", id)
			question = "\n" + ask // the last line written may still be open
			fmt.Fprint(out, question)
		case a := <-answer:
			typed := strings.TrimSpace(a.line)
			switch {
			case typed == "broker-loss":
				return "prompt", "", nil
			case typed == "" && a.err != nil:
				fmt.Fprintln(out)
				return "", "no answer at the prompt", nil
			case typed == "":
				fmt.Fprint(out, "\n"+ask)
				continue
			}
			return "", "declined at the prompt", nil
		}
	}
}

// confirmTarget is the last preflight check of a run that sends load. It records whether
// the target is production and how the run was confirmed. A preflight alone never prompts:
// it only says that a run will ask.
func (e *engine) confirmTarget(ctx context.Context, id string) error {
	key, production := e.r.Cluster, *e.cluster.Production
	e.r.Replay.Production = production
	if e.o.PreflightOnly {
		if production {
			e.check("production", "warn", "cluster %s (ID %s) is marked production: a run asks you to type %s, or takes --confirm-target=%s", key, id, key, key)
		} else {
			e.check("production", "pass", "cluster %s is not marked production: a run needs no confirmation", key)
		}
		return nil
	}
	by, err := confirm(ctx, e.o.Out, e.o.Prompt, key, id, production, e.o.ConfirmTarget)
	if err != nil {
		e.check("production", "fail", "%v", err)
		return err
	}
	e.r.Replay.ConfirmedBy = by
	switch by {
	case "not needed":
		e.check("production", "pass", "cluster %s is not marked production: no confirmation needed", key)
	case "flag":
		e.check("production", "pass", "cluster %s (ID %s) is marked production: confirmed by --confirm-target", key, id)
	default:
		e.check("production", "pass", "cluster %s (ID %s) is marked production: confirmed at the prompt", key, id)
	}
	return nil
}
