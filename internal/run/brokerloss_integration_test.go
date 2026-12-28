//go:build integration

package run

// Broker-loss against the 3-broker lab (docker compose -f lab/compose.yaml up -d):  make it-lab3
//
// Known answer: the test's operator restarts broker-2 (node 12) when the wait begins (once a
// good metadata poll has seen the cluster whole, PF33), as an
// operator would from another shell. Understudy sees broker 12 leave the metadata list, come
// back, and every replayAs partition get its full ISR again, and times it. The tests create
// their topics with RF 3 (the lab's min.insync.replicas is 2), so losing one broker stops no
// writes. Only these tests run docker: Understudy itself restarts nothing.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// lab3Brokers are the 3-broker lab's node ids; broker-2 is node 12.
var lab3Brokers = []int32{11, 12, 13}

// lab3Timing is every lab3 test's: short steps, so a run takes a few minutes.
var lab3Timing = Timing{Warmup: 5 * time.Second, Step: 20 * time.Second, Baseline: 20 * time.Second}

// lab3 skips the test unless UNDERSTUDY_IT_LAB3 is set (make it-lab3), then waits up to 90 s
// for the lab to be whole (lab3Whole), failing the test if it isn't, so a test that follows a
// restart (-count=3) starts on a whole cluster. It returns the cluster's id.
func lab3(t *testing.T) string {
	t.Helper()
	if os.Getenv("UNDERSTUDY_IT_LAB3") == "" {
		t.Skip("UNDERSTUDY_IT_LAB3 is not set: broker-loss's tests run under make it-lab3")
	}
	id, err := lab3Whole(90 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// lab3Whole waits up to wait for brokers 11, 12 and 13 to be listed and every partition of
// every topic to have its full ISR, in uncached metadata. It returns the cluster's id, or
// what was still missing at the deadline.
func lab3Whole(wait time.Duration) (string, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP"), ",")...),
		kgo.ClientID("understudy-it-lab3"))
	if err != nil {
		return "", err
	}
	defer cl.Close()
	deadline := time.Now().Add(wait)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, cl) // nil Topics: every topic
		cancel()
		missing := lab3Missing(resp, err)
		if missing == "" {
			return *resp.ClusterID, nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("the 3-broker lab isn't whole after %s: %s", wait, missing)
		}
		time.Sleep(time.Second)
	}
}

// lab3Missing is what keeps a metadata response from showing the whole lab, or "".
func lab3Missing(resp *kmsg.MetadataResponse, err error) string {
	if err != nil {
		return err.Error()
	}
	var ids []int32
	for _, b := range resp.Brokers {
		ids = append(ids, b.NodeID)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, lab3Brokers) {
		return fmt.Sprintf("brokers %v listed, want %v", ids, lab3Brokers)
	}
	for _, t := range resp.Topics {
		name := kmsg.StringPtr("?")
		if t.Topic != nil {
			name = t.Topic
		}
		if t.ErrorCode != 0 {
			return fmt.Sprintf("topic %s: error code %d", *name, t.ErrorCode)
		}
		for _, p := range t.Partitions {
			if len(p.ISR) != len(p.Replicas) {
				return fmt.Sprintf("%s-%d: ISR %v of replicas %v", *name, p.Partition, p.ISR, p.Replicas)
			}
		}
	}
	if resp.ClusterID == nil {
		return "no cluster id"
	}
	return ""
}

// labCompose runs docker compose on the 3-broker lab: test setup only. It has its own
// context, so a run that ends can't kill a restart halfway and leave broker-2 down.
func labCompose(args ...string) error {
	f, err := filepath.Abs(filepath.Join("..", "..", "lab", "compose.yaml"))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", append([]string{"compose", "-f", f}, args...)...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker compose -f %s %s: %v: %s", f, strings.Join(args, " "), err, bytes.TrimSpace(out))
	}
	return nil
}

// lab3Mirror is every lab3 test's setup (brief line 225): a 6 s seeded window replayed at 1x
// into RF 3 topics, keep-up's one step, no-loss on, and broker-loss watching broker 12 with the
// lab's three exporters. It fails the test unless the source and replayAs topics have RF 3.
func lab3Mirror(t *testing.T, name string) (*config.Config, string, string, *kadm.Client) {
	t.Helper()
	id := lab3(t)
	cfg, p, dst, adm := lagMirrorWith(t, mirrorSetup{name: name, members: 1, commitMs: 1000, seed: 6 * time.Second,
		multiples: "[1]", refine: 0, noLoss: true, rf: 3, brokerLoss: true, broker: 12,
		exporters: []string{"localhost:9404", "localhost:9405", "localhost:9406"}, clusterID: id})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	src := cfg.Source.Topics[0].Name
	td, err := adm.ListTopics(ctx, src, dst)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{src, dst} {
		d, ok := td[name]
		if !ok || d.Err != nil || len(d.Partitions) == 0 {
			t.Fatalf("topic %s: %+v", name, d)
		}
		for _, pt := range d.Partitions {
			if len(pt.Replicas) != 3 {
				t.Fatalf("%s-%d has replicas %v, want RF 3", name, pt.Partition, pt.Replicas)
			}
		}
	}
	return cfg, p, dst, adm
}

// brokerLossPreflight is preflight's broker-loss check, or a zero Check.
func brokerLossPreflight(r *Result) Check {
	for _, c := range r.Preflight.Checks {
		if c.Name == "broker-loss" {
			return c
		}
	}
	return Check{}
}

// phases are the distinct phase labels in r's time series.
func phases(r *Result) []string {
	var ps []string
	for _, pt := range r.Series {
		if !slices.Contains(ps, pt.Phase) {
			ps = append(ps, pt.Phase)
		}
	}
	return ps
}

// TestLab3BrokerLossRestartOfBroker2 is the known answer (spec: measured on the 3-broker lab).
func TestLab3BrokerLossRestartOfBroker2(t *testing.T) {
	cfg, p, _, adm := lab3Mirror(t, "it-bl-restart")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var called atomic.Bool
	var restartAt time.Time // written before restarted is sent, read after it is received
	restarted := make(chan error, 1)
	operator := func(context.Context) {
		called.Store(true)
		restartAt = time.Now()
		restarted <- labCompose("restart", "broker-2")
	}
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: lab3Timing, ConfirmBrokerLoss: true, BrokerLossOperator: operator})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if !called.Load() {
		t.Fatal("the operator was never called, so broker-2 wasn't restarted")
	}
	select {
	case err := <-restarted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("docker compose restart broker-2 didn't return within 2 minutes")
	}
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if c := brokerLossPreflight(r); c.Status != "pass" || !strings.Contains(c.Detail, "--confirm broker-loss given") {
		t.Errorf("preflight broker-loss check %+v, want a pass with --confirm broker-loss given", c)
	}
	bl := r.BrokerLoss
	if bl == nil {
		t.Fatal("broker_loss is missing")
	}
	t.Logf("broker-loss: %+v", *bl)
	if bl.ConfirmedBy != "flag" {
		t.Errorf("confirmed by %q, want flag", bl.ConfirmedBy)
	}
	if bl.LeftBroker == nil || *bl.LeftBroker != 12 || bl.ReturnedAt.IsZero() || bl.IsrFullAt.IsZero() {
		t.Fatalf("left broker %v, returned %v, ISR full %v; want broker 12 left, returned and its ISR full",
			bl.LeftBroker, bl.ReturnedAt, bl.IsrFullAt)
	}
	if bl.Status != "pass" && bl.Status != "degraded" {
		t.Errorf("broker-loss %s: %q %q, want pass or degraded", bl.Status, bl.Verdict, bl.Reasons)
	}
	detection := bl.DetectedAt.Sub(restartAt)
	t.Logf("recovery %.1f s, detection delay %.1f s (left %.1f s after the restart began, clock from the ISR drop: %v), peak p99 %+v, verdict %s",
		*bl.RecoverySeconds, detection.Seconds(), bl.LeftAt.Sub(restartAt).Seconds(), bl.IsrDroppedAt != nil, bl.PeakP99Ms, bl.Verdict)
	if rec := *bl.RecoverySeconds; rec < 5 || rec > 60 {
		t.Errorf("recovery %.1f s, want 5 to 60 (12.6 s measured)", rec)
	}
	// The broker list drops broker 12 2.4 s after the SIGTERM (spec's lab timings), and polls
	// come every second: an uncached poll sees it within 5 s. kgo's cached metadata is up to
	// 5 s stale.
	if detection > 5*time.Second {
		t.Errorf("detected %.1f s after the restart began, want within 5 s", detection.Seconds())
	}
	// The controller takes broker 12 out of every ISR 2 s before it leaves the broker list
	// (spec's lab timings), so a poll every second sees that first and the clock starts there.
	// A cached poll, refreshed every 5 s, sees the drop only when a refresh falls in those 2 s,
	// and then sees the leave over 5 s late: one of these two fails.
	if bl.IsrDroppedAt == nil || !bl.LeftAt.Equal(*bl.IsrDroppedAt) || !bl.LeftAt.Before(bl.DetectedAt) {
		t.Errorf("isr dropped at %v, left %v, detected %v; want the clock from an ISR drop before the leave",
			bl.IsrDroppedAt, bl.LeftAt, bl.DetectedAt)
	}
	// The event ends at the first poll with full ISR, then the tail.
	if gap := bl.TailStarted.Sub(bl.IsrFullAt); gap < 0 || gap > 2*time.Second {
		t.Errorf("the tail started %.1f s after ISR was full, want within 2 s: the event ends at full ISR", gap.Seconds())
	}
	if bl.Sends.Failed != 0 {
		t.Errorf("%d sends failed in the event (%s), want 0", bl.Sends.Failed, bl.Sends.FirstError)
	}
	if r.NoLoss == nil || r.NoLoss.Status != "pass" {
		t.Errorf("no-loss %+v, want pass", r.NoLoss)
	}
	if line := "broker-loss: " + bl.Verdict; !strings.Contains(out.String(), line) {
		t.Errorf("the output doesn't print the verdict line %q", line)
	}
	ps := phases(r)
	for _, want := range []string{"broker-loss:baseline", "broker-loss:wait", "broker-loss:event", "broker-loss:tail"} {
		if !slices.Contains(ps, want) {
			t.Errorf("the time series has phases %v, want %s", ps, want)
		}
	}
	if len(r.KeepUp.Steps) != 1 {
		t.Errorf("%d keep-up steps, want 1: broker-loss adds none", len(r.KeepUp.Steps))
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// No broker leaves within the leave wait: broker-loss is not run, and keep-up and no-loss are
// judged as before.
func TestLab3BrokerLossNotRunWithoutALeave(t *testing.T) {
	cfg, p, _, adm := lab3Mirror(t, "it-bl-no-leave")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	tm := lab3Timing
	tm.LeaveWait = 10 * time.Second
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: tm, ConfirmBrokerLoss: true})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	want := "⚠️ Broker loss: not run: no broker left within 10 s of the confirmation."
	if bl := r.BrokerLoss; bl == nil || bl.Status != "not run" || bl.Verdict != want {
		t.Errorf("broker_loss %+v, want not run: %q", bl, want)
	}
	if len(r.KeepUp.Steps) != 1 {
		t.Fatalf("%d keep-up steps, want 1: broker-loss adds none", len(r.KeepUp.Steps))
	}
	if st := r.KeepUp.Steps[0]; st.Verdict.Status != "pass" {
		t.Errorf("keep-up's 1x step %s %q, want pass", st.Verdict.Status, st.Verdict.Reasons)
	}
	if r.NoLoss == nil || r.NoLoss.Status != "pass" {
		t.Errorf("no-loss %+v, want pass", r.NoLoss)
	}
}

// A signal while broker-loss waits for the leave: the run is aborted, broker-loss is
// inconclusive, no-loss doesn't run, and the session still deletes the group.
func TestLab3SignalDuringBrokerLossAbortsTheRun(t *testing.T) {
	cfg, p, _, adm := lab3Mirror(t, "it-bl-signal")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	out := &cancelOn{re: regexp.MustCompile(`broker-loss: waiting`), cancel: stop}
	r, err := Execute(rctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTPQuery,
		Timing: lab3Timing, ConfirmBrokerLoss: true})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	group := config.OwnGroupPrefix + r.RunID
	deleteGroupAfter(t, adm, group)
	if !out.fired() {
		t.Fatal("the waiting line never printed, so no signal was sent")
	}
	if want := "stopped by signal during broker-loss; its verdict is not judged"; r.Status != "aborted" || r.Reason != want {
		t.Errorf("status %q (%s), want aborted (%s)", r.Status, r.Reason, want)
	}
	want := "⚠️ Broker loss: stopped by signal before the event finished."
	if bl := r.BrokerLoss; bl == nil || bl.Status != "inconclusive" || bl.Verdict != want {
		t.Errorf("broker_loss %+v, want inconclusive: %q", bl, want)
	}
	if r.NoLoss != nil {
		t.Errorf("no-loss ran after the signal: %+v", r.NoLoss)
	}
	if s := groupState(t, adm, group); s != "Dead" {
		t.Errorf("after the aborted run, group %s is %q, want Dead (deleted)", group, s)
	}
}

// With no terminal and no --confirm broker-loss, preflight refuses the run before anything is
// sent.
func TestLab3BrokerLossRefusedWithoutTerminalOrFlag(t *testing.T) {
	cfg, p, dst, adm := lab3Mirror(t, "it-bl-refused")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	before, err := adm.ListEndOffsets(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	// A run that gets past preflight is stopped as its first step starts, so a regression sends
	// a step's start at most and never reaches broker-loss's prompt with no terminal.
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	out := &cancelOn{re: regexp.MustCompile(`step 0: 1x\n`), cancel: stop}
	r, err := Execute(rctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTPQuery, Timing: lab3Timing})
	t.Logf("run output:\n%s", out.String())
	if r != nil {
		deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	}
	if !errors.Is(err, ErrPreflight) {
		t.Fatalf("err %v (status %q), want a preflight failure", err, r.Status)
	}
	want := Check{Name: "broker-loss", Status: "fail",
		Detail: "there is no terminal to ask on: pass --confirm broker-loss to confirm the event ahead, or, on a run, leave broker-loss out (don't name it, or set enabled: false)"}
	if c := brokerLossPreflight(r); c != want {
		t.Errorf("preflight broker-loss check %+v, want %+v", c, want)
	}
	after, err := adm.ListEndOffsets(ctx, dst)
	if err == nil {
		err = after.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	after.Each(func(o kadm.ListedOffset) {
		n++
		if b, ok := before.Lookup(o.Topic, o.Partition); !ok || b.Offset != o.Offset {
			t.Errorf("%s-%d ends at %d, was %d: the refused run sent records", o.Topic, o.Partition, o.Offset, b.Offset)
		}
	})
	if n != 3 {
		t.Errorf("%d end offsets for %s, want its 3 partitions'", n, dst)
	}
}

// A preflight alone, with no terminal and no flag, never prompts: its broker-loss check says
// what a run would do instead of failing.
func TestLab3PreflightAloneSaysARunAsks(t *testing.T) {
	cfg, p, _, _ := lab3Mirror(t, "it-bl-preflight")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: lab3Timing, PreflightOnly: true})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "preflight-passed" {
		t.Errorf("status %q (%s), want preflight-passed", r.Status, r.Reason)
	}
	want := Check{Name: "broker-loss", Status: "pass", Detail: "a run asks you to type broker-loss; it watches broker 12"}
	if c := brokerLossPreflight(r); c != want {
		t.Errorf("preflight broker-loss check %+v, want %+v", c, want)
	}
	// The setup's three exporters, one per broker, so the event's URP and host windows read
	// every broker.
	var scraped []string
	for _, id := range r.Preflight.JMXBroker {
		scraped = append(scraped, id)
	}
	slices.Sort(scraped)
	if !slices.Equal(scraped, []string{"11", "12", "13"}) {
		t.Errorf("jmx exporters report brokers %v (%v), want 11, 12 and 13", scraped, r.Preflight.JMXBroker)
	}
}

// Ruling PF25: the operator stops broker-2 and it never comes back within the limit (2 ×
// recoverySeconds 10 s). Broker-loss fails, no-loss still runs, and the run's notes say no-loss
// ran with broker 12 out. The cleanup starts broker-2 and waits for the lab to be whole.
func TestLab3BrokerLossBrokerNeverReturns(t *testing.T) {
	cfg, p, _, adm := lab3Mirror(t, "it-bl-never")
	ten := 10
	cfg.Thresholds.RecoverySeconds = &ten
	// Registered now, in case the run fails, and again after the group's cleanup below, so it
	// runs first (cleanups run last-in first-out): kadm can't delete a group through broker 12
	// while it is down.
	restore := sync.OnceFunc(func() {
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
	stopped := make(chan error, 1)
	operator := func(context.Context) { stopped <- labCompose("stop", "broker-2") }
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTPQuery,
		Timing: lab3Timing, ConfirmBrokerLoss: true, BrokerLossOperator: operator})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	t.Cleanup(restore)
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("docker compose stop broker-2 didn't return within 2 minutes after the run, or the operator was never called")
	}
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	bl := r.BrokerLoss
	if bl == nil {
		t.Fatal("broker_loss is missing")
	}
	t.Logf("broker-loss: %+v", *bl)
	want := "❌ Broker loss: broker 12 never returned within 20 s."
	if bl.Status != "fail" || bl.Verdict != want || bl.LeftBroker == nil || *bl.LeftBroker != 12 || !bl.ReturnedAt.IsZero() {
		t.Errorf("broker-loss %s %q, left %v, returned %v; want fail %q, broker 12 left and never returned",
			bl.Status, bl.Verdict, bl.LeftBroker, bl.ReturnedAt, want)
	}
	if r.NoLoss == nil {
		t.Fatal("no-loss didn't run")
	}
	t.Logf("no-loss: %s %q", r.NoLoss.Status, r.NoLoss.Verdict)
	note := "No-loss ran after broker-loss with broker 12 still out of the cluster: a record it held that is unread at the deadline is inconclusive, not lost."
	if !slices.Contains(r.Notes, note) {
		t.Errorf("notes %q, want %q", r.Notes, note)
	}
}
