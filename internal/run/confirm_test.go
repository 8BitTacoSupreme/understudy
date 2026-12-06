package run

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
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
