//go:build integration

package run

// Shadow's live known answers at the engine level, against the M1 lab (make it-aio): a run on
// Datagen's live topic keeps its rate (K1), a tail that falls behind is caught (K3), a pause
// that overflows the tail's memory share is Understudy's own limit (K3b), an idle topic is
// inconclusive (K7), and stragglers with nothing arriving leave catch-up not run (RS-T6b).

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// shadowSetup is what a liveShadow run varies. The zero values are the defaults named.
type shadowSetup struct {
	name string
	// src is the source topic ("": understudy.m1.datagen). idle makes a fresh, empty
	// understudy-it-shadow-idle-<suffix> of partitions partitions instead.
	src        string
	idle       bool
	partitions int    // the replayAs topic's partitions, and an idle source's (0: 6)
	multiples  string // tests.keepUp.multiples, in YAML
	noLoss     bool
	catchUp    bool    // catch-up on, with a 1-minute backlog: it runs only after a step at 1x or above passed
	conditions string  // the YAML under source.conditions ("": none)
	rack       string  // clusters.lab.rack ("": none)
	p99Ms      float64 // thresholds.p99Ms (0: 1000)
	timing     Timing  // zero: a 5 s warmup and a 20 s step
	seed       uint64  // Options.Seed, the jitter seed (0: drawn)
	// stragglers, on an idle source: 3 s after keep-up's first step starts, this many records
	// are written round-robin, and then nothing more.
	stragglers int
	// exporters are the JMX exporters (nil: localhost:9404); clusterID is the one id
	// allowClusterIds holds ("": the all-in-one lab's), as in mirrorSetup.
	exporters []string
	clusterID string
	// preflightOnly stops the run after preflight (Options.PreflightOnly): nothing is sent.
	preflightOnly bool
}

// liveShadow runs a shadow test on the lab UNDERSTUDY_IT_BOOTSTRAP names (comma-separated on
// the 3-broker lab) and returns its result and progress output. It tails s.src into a fresh
// understudy-it-shadow-dst-<suffix> (deleted in t.Cleanup) with
// refineSteps 0, so a failing step isn't bisected and each test knows its step count. It
// deletes the run's own group in t.Cleanup (deleteGroupAfter; a preflight alone makes none), logs how long preflight's
// replay half held its 30 s context, and checks that every client Execute made is closed when
// it returns.
func liveShadow(t *testing.T, s shadowSetup) (*Result, string) {
	t.Helper()
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	parts := cmp.Or(s.partitions, 6)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(boot, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the cleanups below
	adm := kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	dst := "understudy-it-shadow-dst-" + suffix
	src := cmp.Or(s.src, "understudy.m1.datagen")
	topics := []string{dst}
	if s.idle {
		src = "understudy-it-shadow-idle-" + suffix
		topics = append(topics, src)
	}
	if res, err := adm.CreateTopics(ctx, int32(parts), 1, nil, topics...); err != nil || res.Error() != nil {
		t.Fatalf("create topics %v: %v %v", topics, err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, topics...); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting topics %v: %v %v", topics, err, res.Error())
		}
	})
	onEveryBroker(t, ctx, cl, topics...)
	conditions := ""
	if s.conditions != "" {
		conditions = "  conditions:\n" + s.conditions
	}
	rack := ""
	if s.rack != "" {
		rack = "    rack: " + s.rack + "\n"
	}
	catchUp := "    enabled: false\n"
	if s.catchUp {
		catchUp = "    enabled: true\n    backlogMinutes: 1\n"
	}
	exporters := []string{"localhost:9404"}
	if s.exporters != nil {
		exporters = s.exporters
	}
	body := fmt.Sprintf(`version: 1
name: %s
source:
  mode: shadow
  cluster: lab
  topics:
    - name: %s
      replayAs: %s
%sclusters:
  lab:
    bootstrap: %s
    production: false
%s    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["%s"]
      node: ["localhost:9100"]
    placement:
      observer: same-host
target:
  cluster: lab
  allowClusterIds: ["%s"]
  producer:
    compression: none
tests:
  keepUp:
    multiples: %s
    refineSteps: 0
  catchUp:
%s  noLoss:
    enabled: %v
thresholds:
  p99Ms: %g
`, s.name, src, dst, conditions, boot, rack, strings.Join(exporters, `", "`), cmp.Or(s.clusterID, "MkU3OEVBNTcwNTJENDM2Qk"),
		s.multiples, catchUp, s.noLoss, cmp.Or(s.p99Ms, 1000))
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}

	out := &runLog{step0: make(chan struct{})}
	fctx, stopFeed := context.WithCancel(ctx)
	fed := make(chan struct{})
	go func() {
		defer close(fed)
		if s.stragglers > 0 {
			feedStragglers(fctx, t, cl, src, parts, s.stragglers, out.step0)
		}
	}()
	before := openKgoClients()
	if before == 0 {
		t.Fatal("no franz-go client found in this process's goroutines, though the test's own is open: the count can't see clients")
	}
	start := time.Now()
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: out, NTPQuery: noNTP,
		Timing: cmp.Or(s.timing, Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}), Seed: s.seed, PreflightOnly: s.preflightOnly})
	stopFeed()
	<-fed
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if !s.preflightOnly { // a preflight alone makes no group
		deleteGroupAfter(t, adm, config.OwnGroupPrefix+r.RunID)
	}
	out.logPreflight(t, start)
	if s.catchUp {
		stepped, ok1 := out.lineAt(func(l string) bool { return strings.HasPrefix(l, "  step ") && strings.Contains(l, ", landed ") }, true)
		gated, ok2 := out.lineAt(func(l string) bool { return strings.HasPrefix(l, "catch-up: ") }, false)
		if ok1 && ok2 {
			t.Logf("catch-up: its first line came %v after keep-up's last step line", gated.Sub(stepped).Round(time.Millisecond))
		}
	}
	// Every client the run made, the tail's admin client too (session.close's s.tail.Close), is
	// closed once Execute returns: a client's Close waits for its metadata loop to end.
	after := openKgoClients()
	for wait := time.Now().Add(5 * time.Second); after > before && time.Now().Before(wait); after = openKgoClients() {
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("franz-go clients open: %d before Execute, %d after it returned", before, after)
	if after != before {
		t.Errorf("%d franz-go clients were open before Execute and %d after it returned: the run left a client open", before, after)
	}
	return r, out.String()
}

// onEveryBroker waits up to 10 s for each broker's own metadata to list topics, with no topic
// or partition error. On the 3-broker lab a broker can answer for a moment without a topic
// CreateTopics just made, and preflight's metadata request may go to any broker.
func onEveryBroker(t *testing.T, ctx context.Context, cl *kgo.Client, topics ...string) {
	t.Helper()
	md, err := kadm.NewClient(cl).BrokerMetadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	for _, tp := range topics {
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = kmsg.StringPtr(tp)
		req.Topics = append(req.Topics, rt)
	}
	deadline := time.Now().Add(10 * time.Second)
	for _, b := range md.Brokers {
		for {
			resp, err := req.RequestWith(ctx, cl.Broker(int(b.NodeID)))
			missing := metadataMissing(resp, err, len(topics))
			if missing == "" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("setup: broker %d doesn't list %v 10 s after they were made: %s", b.NodeID, topics, missing)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// metadataMissing is what keeps a metadata response from listing its n topics whole, or "".
func metadataMissing(resp *kmsg.MetadataResponse, err error, n int) string {
	if err != nil {
		return err.Error()
	}
	if len(resp.Topics) != n {
		return fmt.Sprintf("%d of %d topics", len(resp.Topics), n)
	}
	for _, rt := range resp.Topics {
		if rt.ErrorCode != 0 {
			return fmt.Sprintf("a topic has error code %d", rt.ErrorCode)
		}
		for _, p := range rt.Partitions {
			if p.ErrorCode != 0 {
				return fmt.Sprintf("partition %d has error code %d", p.Partition, p.ErrorCode)
			}
		}
	}
	return ""
}

// feedStragglers waits for keep-up's first step to start, then 3 s more, so the tail's call has
// listed its start offsets, and writes n records round-robin to src's parts partitions. Nothing
// is written after them.
func feedStragglers(ctx context.Context, t *testing.T, cl *kgo.Client, src string, parts, n int, step0 <-chan struct{}) {
	select {
	case <-step0:
	case <-ctx.Done():
		return
	}
	began := time.Now()
	select {
	case <-time.After(3 * time.Second):
	case <-ctx.Done():
		return
	}
	for i := range n {
		cl.Produce(ctx, &kgo.Record{Topic: src, Partition: int32(i % parts), Value: []byte(strconv.Itoa(i))}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("straggler: %v", err)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		t.Errorf("stragglers: %v", err)
	}
	t.Logf("%d stragglers written and acked %v after keep-up's first step started", n, time.Since(began).Round(time.Millisecond))
}

// openKgoClients counts the franz-go clients open in this process: each runs updateMetadataLoop
// from NewClient until its Close returns.
func openKgoClients() int {
	buf := make([]byte, 1<<20)
	for {
		if n := runtime.Stack(buf, true); n < len(buf) {
			return strings.Count(string(buf[:n]), "kgo.(*Client).updateMetadataLoop(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// runLog is a run's progress output with the time each line was written: Execute writes one
// line a write. step0 is closed when keep-up's first step starts.
type runLog struct {
	mu    sync.Mutex
	b     strings.Builder
	lines []string
	at    []time.Time
	step0 chan struct{}
	began bool
}

func (l *runLog) Write(p []byte) (int, error) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.b.Write(p)
	line := strings.TrimSuffix(string(p), "\n")
	l.lines, l.at = append(l.lines, line), append(l.at, now)
	// "  step 0: 1x" starts the step; its result line says what landed.
	if !l.began && strings.HasPrefix(line, "  step 0: ") && !strings.Contains(line, "landed") {
		l.began = true
		close(l.step0)
	}
	return len(p), nil
}

func (l *runLog) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

// lineAt is when the first line that matches was written, or the last with last.
func (l *runLog) lineAt(match func(string) bool, last bool) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var at time.Time
	found := false
	for i, line := range l.lines {
		if match(line) && (last || !found) {
			at, found = l.at[i], true
		}
	}
	return at, found
}

// checked is when preflight printed check name ("  PASS name   detail").
func (l *runLog) checked(name string) (time.Time, bool) {
	return l.lineAt(func(line string) bool { return len(line) > 7 && strings.HasPrefix(line[7:], name+" ") }, false)
}

// logPreflight logs how long preflightReplay's 30 s context was in use, and checks that the
// arrival sample waited its 10 s. The context is made just after the isolation check prints;
// its last use is before the replay read load check, preflightTail's last, prints (the
// source is the target here). Within it: the source topics, no-loss's 3 s watch when on, the
// 10 s arrival sample, and the rack's broker configs when a rack is set.
func (l *runLog) logPreflight(t *testing.T, start time.Time) {
	t.Helper()
	iso, ok1 := l.checked("isolation")
	arr, ok2 := l.checked("arrival")
	last, ok3 := l.checked("replay read load")
	if !ok1 || !ok2 || !ok3 {
		t.Errorf("preflight printed isolation %v, arrival %v, replay read load %v; want all three", ok1, ok2, ok3)
		return
	}
	used := last.Sub(iso)
	t.Logf("preflight: %v from Execute's start to its last check; preflightReplay's 30 s context in use %v, the arrival sample done %v into it: margin %v",
		last.Sub(start).Round(time.Millisecond), used.Round(time.Millisecond), arr.Sub(iso).Round(time.Millisecond), (30*time.Second - used).Round(time.Millisecond))
	if used > 20*time.Second {
		t.Logf("CONCERN: preflightReplay's 30 s context has under 10 s left after the arrival sample (%v used)", used.Round(time.Millisecond))
	}
	if arr.Sub(iso) < arrivalSample {
		t.Errorf("the arrival check printed %v after the replay checks began: under the %v sample, so preflight didn't wait it out", arr.Sub(iso), arrivalSample)
	}
}

// checkNamed is r's preflight check name, or a zero Check.
func checkNamed(r *Result, name string) Check {
	for _, c := range r.Preflight.Checks {
		if c.Name == name {
			return c
		}
	}
	return Check{}
}

// near is whether got is within frac of want. Written so a NaN is never near.
func near(got, want, frac float64) bool { return math.Abs(got-want) <= frac*want }

// K1, and K2's group half: on Datagen's live topic, 1x and 2x keep the live rate. Each step
// schedules and lands M times what arrived, no-loss matches every copy in order (copies at
// 2x), and the run speaks of the live topics. Understudy's own group reads the copies (P-F1),
// and no other understudy- group is left (RS-T9a): the tail joins none.
func TestLiveShadowKeepsTheLiveRate(t *testing.T) {
	r, out := liveShadow(t, shadowSetup{name: "it-shadow-rate", multiples: "[1, 2]", noLoss: true})
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if r.SchemaVersion != 14 || r.Replay == nil || r.Replay.Mode != "shadow" || r.KeepUp == nil {
		t.Fatalf("schema %d, replay %+v, keep-up %v; want schema 14, a shadow replay and keep-up's steps", r.SchemaVersion, r.Replay, r.KeepUp != nil)
	}
	rate := r.Replay.ArrivalPerSec
	if rate == nil || !(*rate > 0) || r.Replay.WindowRecords != 0 || r.Replay.WindowOffsets != nil {
		t.Errorf("replay arrival %v, window records %d, window offsets %v; want a rate above 0 and no window (S3)", rate, r.Replay.WindowRecords, r.Replay.WindowOffsets)
	}
	if c := checkNamed(r, "arrival"); c.Status != "pass" || !strings.HasPrefix(c.Detail, "the source topics received ") || !strings.HasSuffix(c.Detail, " records/s over a 10 s sample") {
		t.Errorf("arrival check %+v, want a pass with the sampled rate", c)
	}
	// F5 (falsify M5): run.json's replay.quota_percent is source.quotaPercent, its default 20.
	if b, err := json.Marshal(r.Replay); err != nil || !strings.Contains(string(b), `"quota_percent":20,`) {
		t.Errorf("run.json's replay = %s (%v), want quota_percent 20, source.quotaPercent's default", b, err)
	}
	if rate != nil {
		if line := fmt.Sprintf("keep-up: the source topics receive %.0f records/s (10 s sample); ", *rate); !strings.Contains(out, "\n"+line) {
			t.Errorf("output has no keep-up opening line starting %q", line)
		}
	}
	own := config.OwnGroupPrefix + r.RunID
	if r.Consumer == nil || r.Consumer.Group != own {
		t.Errorf("consumer = %+v, want Understudy's own group %s", r.Consumer, own)
	}
	if len(r.KeepUp.Steps) != 2 {
		t.Fatalf("%d steps, want 1x and 2x", len(r.KeepUp.Steps))
	}
	for _, st := range r.KeepUp.Steps {
		tw, snd := st.Tail, st.Send
		if tw == nil {
			t.Errorf("%gx: no tail recorded for the step", st.Multiple)
			continue
		}
		want := st.Multiple * float64(tw.Arrived)
		t.Logf("%gx: %s %q; tail %+v; scheduled %d (%+.2f%%), acked %d (%+.2f%%) of %.0f (M × arrived); group E2E %+v",
			st.Multiple, st.Verdict.Status, st.Verdict.Reasons, *tw, snd.Scheduled, (float64(snd.Scheduled)/want-1)*100,
			snd.Acked, (float64(snd.Acked)/want-1)*100, want, st.GroupE2E.E2E)
		if !(tw.Arrived > 0) || !near(float64(snd.Scheduled), want, 0.02) || !near(float64(snd.Acked), want, 0.02) {
			t.Errorf("%gx: scheduled %d and acked %d, want both within 2%% of %gx the %d arrived", st.Multiple, snd.Scheduled, snd.Acked, st.Multiple, tw.Arrived)
		}
		if st.Verdict.Status != "pass" {
			t.Errorf("%gx: %s %q, want a pass", st.Multiple, st.Verdict.Status, st.Verdict.Reasons)
		}
		// P-F1: Understudy's own group reads the copies, in shadow as in mirror.
		if g := st.GroupE2E.E2E; !g.OK || g.N == 0 {
			t.Errorf("%gx: group E2E %+v (%s), want the own group's reads of the copies", st.Multiple, g, st.GroupE2E.Why)
		}
	}
	if nl := r.NoLoss; nl == nil || nl.Status != "pass" || nl.Acked == 0 || nl.Read != nl.Acked || nl.Lost != 0 || nl.OutOfOrder != 0 {
		t.Errorf("no-loss = %+v, want a pass: every acked copy read, none lost, none out of order", nl)
	}
	if !strings.Contains(r.KeepUp.Verdict, "the live topics' rate") {
		t.Errorf("keep-up verdict %q, want it to speak of the live topics' rate", r.KeepUp.Verdict)
	}
	if len(r.Notes) == 0 || !strings.HasPrefix(r.Notes[0], "Shadow mode:") {
		t.Errorf("notes %q, want shadow's mode note first", r.Notes)
	}
	if !strings.Contains(out, ", tail lag ") {
		t.Error("no step progress line names the tail's lag")
	}
	// RS-T9a: the run's own group is excluded by name, so a tail that joined a group fails here.
	cl, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ls, err := kadm.NewClient(cl).ListGroups(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, g := range ls.Groups() {
		if strings.HasPrefix(g, "understudy-") && g != own {
			left = append(left, g)
		}
	}
	t.Logf("after the run: %d groups on the lab, %d understudy- groups other than %s", len(ls.Groups()), len(left), own)
	if len(left) > 0 {
		t.Errorf("understudy- groups after the run, besides the run's own: %v", left)
	}
	rebuildCheck(t, r)
}

// K3: the tail falls behind. Its memory share is 16 KiB a partition (a 96 KiB budget), and the
// bracket test's 500,000 B/s producer quota holds 50x of Datagen (about 1.6 MB/s), so the
// producer's buffer fills and the tail pauses at its share. Scheduled still counts 50 × what
// arrived, more than the tail fetched, so the step falls behind schedule and the tail's pauses
// are named last. p99Ms is 60 s so a full buffer's slow acks don't make it "the cluster
// acknowledged…" (keepup.go's judge checks that first). Catch-up is on: keep-up's only step
// failed, so it isn't run, but it records D10's rate, the mean arrival rate over the window.
func TestLiveShadowFallingBehindIsCaught(t *testing.T) {
	tailBudget = 96 << 10
	t.Cleanup(func() { tailBudget = 0 })
	cl, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered before the quota's removal, so it runs after it
	setClientQuota(t, kadm.NewClient(cl), "understudy-replay", "producer_byte_rate", quotaBytesPerSec)
	r, out := liveShadow(t, shadowSetup{name: "it-shadow-behind", multiples: "[50]", catchUp: true, p99Ms: 60000})
	if r.Status != "complete" || r.KeepUp == nil || len(r.KeepUp.Steps) != 1 || r.KeepUp.Steps[0].Tail == nil {
		t.Fatalf("status %q (%s), keep-up %+v; want complete, one step with a tail", r.Status, r.Reason, r.KeepUp)
	}
	st := r.KeepUp.Steps[0]
	tw, snd, why := *st.Tail, st.Send, st.Verdict.Reasons
	fetched := tw.Arrived - (tw.LagEnd - tw.LagStart)
	t.Logf("50x: %s %q; tail %+v; scheduled %d (%+.2f%% of 50 × arrived), sent %d, acked %d, 50 × fetched %d; send delay p99 %.0f ms, ack p99 %.0f ms, throttled %+v",
		st.Verdict.Status, why, tw, snd.Scheduled, (float64(snd.Scheduled)/(50*float64(tw.Arrived))-1)*100, snd.Sent, snd.Acked, 50*fetched,
		snd.Delay.P99, snd.Ack.P99, snd.ThrottledMs)
	if st.Verdict.Status != "fail" {
		t.Errorf("50x: %s %q, want a fail: the quota's throttle held the step back", st.Verdict.Status, why)
	}
	if !slices.ContainsFunc(why, func(s string) bool {
		return strings.HasPrefix(s, "fell behind schedule") && strings.Contains(s, "; a broker returned ")
	}) {
		t.Errorf("reasons %q, want one that fell behind schedule and itself names the broker's throttle", why)
	}
	if tw.LagEnd <= 1000 {
		t.Errorf("tail lag at the window's end %d, want above 1000: the tail didn't fall behind", tw.LagEnd)
	}
	if !near(float64(snd.Scheduled), 50*float64(tw.Arrived), 0.03) || snd.Scheduled <= 50*fetched+1000 {
		t.Errorf("scheduled %d, want within 3%% of 50 × the %d arrived, and above 50 × the %d fetched + 1000", snd.Scheduled, tw.Arrived, fetched)
	}
	if tw.BudgetPausedSeconds <= 0 || len(why) == 0 || !strings.HasPrefix(why[len(why)-1], "Understudy's tail was paused ") {
		t.Errorf("budget-paused seconds %d, reasons %q; want above 0, and the last reason naming the tail's pauses", tw.BudgetPausedSeconds, why)
	}
	// D10, live: catch-up's rate is the mean arrival rate over keep-up's windows.
	a, z := fullSeconds(st.WindowStart, st.WindowEnd)
	rate := float64(tw.Arrived) / float64(z-a)
	cu := r.CatchUp
	if cu == nil || cu.Status != "not run" || !strings.Contains(cu.Verdict, "no keep-up step at 1× or above passed") || !(cu.PeakRate > 0) || cu.PeakRate != rate {
		t.Errorf("catch-up = %+v; want not run after the failed step, at a peak rate of %.3f records/s (%d arrived over %d s)", cu, rate, tw.Arrived, z-a)
	}
	if !strings.Contains(out, "\ncatch-up: ⚠️ Catch-up: not run: ") {
		t.Error("output has no catch-up line")
	}
}

// K3b (S4: the hollow pass the anti-goal names): a 24 s pause from 2 s into a 30 s window holds
// every arrival, and the tail's 16 KiB share a partition fills and pauses it, so its lag grows.
// At the flush, 26 s in, the cap lets the trailing 10 s window's arrivals plus 20% through: the
// tail is still about 12 s behind and the cap holds it to the end. What it fetched is sent on
// time, so without goal 5's adjustment this step would pass. With it, Scheduled counts what
// arrived: the step falls behind schedule, on no sign of the cluster's saturation, so it is
// inconclusive (Understudy itself may be the limit), and the tail's pauses are named last.
func TestLiveShadowPauseOverflowIsUnderstudysLimit(t *testing.T) {
	tailBudget = 96 << 10
	t.Cleanup(func() { tailBudget = 0 })
	r, out := liveShadow(t, shadowSetup{name: "it-shadow-pause", multiples: "[1]", p99Ms: 60000,
		timing: Timing{Warmup: 5 * time.Second, Step: 30 * time.Second}, conditions: "    events:\n      - at: 2s\n        pause: 24s\n"})
	if r.Status != "complete" || r.KeepUp == nil || len(r.KeepUp.Steps) != 1 || r.KeepUp.Steps[0].Tail == nil {
		t.Fatalf("status %q (%s), keep-up %+v; want complete, one step with a tail", r.Status, r.Reason, r.KeepUp)
	}
	st := r.KeepUp.Steps[0]
	tw, snd, why := *st.Tail, st.Send, st.Verdict.Reasons
	t.Logf("1x: %s %q; tail %+v; scheduled %d (%+.2f%% of arrived), sent %d, acked %d; send delay p99 %.0f ms, ack p99 %.0f ms; events %+v",
		st.Verdict.Status, why, tw, snd.Scheduled, (float64(snd.Scheduled)/float64(tw.Arrived)-1)*100, snd.Sent, snd.Acked,
		snd.Delay.P99, snd.Ack.P99, st.Events)
	if st.Verdict.Status != "inconclusive" {
		t.Errorf("status %s, want inconclusive", st.Verdict.Status)
	}
	if !slices.ContainsFunc(why, func(s string) bool {
		return strings.HasPrefix(s, "fell behind schedule") && strings.Contains(s, "Understudy itself may be the limit")
	}) {
		t.Errorf("reasons %q, want one that fell behind schedule with Understudy itself the limit", why)
	}
	if len(why) == 0 || !strings.HasPrefix(why[len(why)-1], "Understudy's tail was paused ") || !strings.Contains(why[len(why)-1], "at its memory share") {
		t.Errorf("reasons %q, want the last to name the tail's pauses at its memory share", why)
	}
	if tw.BudgetPausedSeconds < 15 || tw.CapPausedSeconds < 1 || tw.LagEnd <= 5000 {
		t.Errorf("tail %+v, want at least 15 s paused at its share, 1 s by the cap, and a lag above 5000 at the end", tw)
	}
	if !near(float64(snd.Scheduled), float64(tw.Arrived), 0.03) {
		t.Errorf("scheduled %d, want within 3%% of the %d arrived", snd.Scheduled, tw.Arrived)
	}
	// D8: shadow's conditions have no loop (Config.KeepUpConditions), so neither the terminal
	// line nor the verdict says the window replays once.
	if line := "keep-up: conditions on every step, timed from each window's start: pause at 2s (24s); catch-up and broker-loss replay without them"; !strings.Contains(out, "\n"+line+"\n") {
		t.Errorf("output has no line %q", line)
	}
	if suffix := " Steps ran under source.conditions: a pause."; !strings.HasSuffix(r.KeepUp.Verdict, suffix) {
		t.Errorf("keep-up verdict %q, want it to end with %q", r.KeepUp.Verdict, suffix)
	}
}

// K7: an idle source, a fresh empty topic, for 45 s. Preflight warns with D9's text, and the
// step is inconclusive, not failed: nothing was scheduled. An idle poll is no error, so the
// tail's call ends at the step's end, not in a replay error that would abort the run. The
// cluster's rack is set, and the lab's broker reports none: the rack check warns. Catch-up is
// on and records D10's rate, 0; it isn't run, and for the first of its gate's reasons, since
// no step passed (RS-T6b's own reason needs a passing step: the stragglers test below).
func TestLiveShadowIdleTopicIsInconclusive(t *testing.T) {
	r, _ := liveShadow(t, shadowSetup{name: "it-shadow-idle", idle: true, partitions: 3, multiples: "[1]", catchUp: true, rack: "it-rack",
		timing: Timing{Warmup: 5 * time.Second, Step: 40 * time.Second}})
	want := Check{Name: "arrival", Status: "warn", Detail: "the source topics received nothing in 10 s: steps may have nothing to send"}
	if c := checkNamed(r, "arrival"); c != want {
		t.Errorf("arrival check %+v, want %+v", c, want)
	}
	rack := Check{Name: "rack", Status: "warn", Detail: `no source broker reports rack "it-rack" (racks []): each partition's leader serves the tail`}
	if c := checkNamed(r, "rack"); c != rack || r.Replay == nil || r.Replay.Rack != "it-rack" {
		t.Errorf("rack check %+v, replay %+v; want %+v and the replay's rack it-rack", c, r.Replay, rack)
	}
	if r.Status != "complete" || r.Reason != "" || r.KeepUp == nil || len(r.KeepUp.Steps) != 1 {
		t.Fatalf("status %q (%q), keep-up %+v; want complete with no reason, one step", r.Status, r.Reason, r.KeepUp)
	}
	st := r.KeepUp.Steps[0]
	t.Logf("1x: %s %q; tail %+v; scheduled %d, sent %d", st.Verdict.Status, st.Verdict.Reasons, st.Tail, st.Send.Scheduled, st.Send.Sent)
	if st.Verdict.Status != "inconclusive" || !slices.Contains(st.Verdict.Reasons, "nothing was scheduled in the window") {
		t.Errorf("step %s %q, want inconclusive: nothing was scheduled in the window", st.Verdict.Status, st.Verdict.Reasons)
	}
	if st.Tail == nil || st.Tail.Arrived != 0 || st.Tail.LagEnd != 0 {
		t.Errorf("tail %+v, want one with nothing arrived and no lag", st.Tail)
	}
	if cu := r.CatchUp; cu == nil || cu.Status != "not run" || cu.PeakRate != 0 || !strings.Contains(cu.Verdict, "no keep-up step at 1× or above passed") {
		t.Errorf("catch-up = %+v; want not run, since no step passed, at a peak rate of 0", cu)
	}
}

// heldEndTicks holds the shadow tail's own ListOffsets answers (tailOpts) in its call's last two
// seconds, 1.5 s each, in kgo's read loop: those samples' reads time out, as on a source broker
// that hung at the window's end. The first answer is the call's start offsets, which date the
// call; dur is its length. Two seconds, not one: keep-up's window ends a few ms before its call
// does, so the window's last second is the call's last or the one before it.
type heldEndTicks struct {
	dur   time.Duration
	mu    sync.Mutex
	start time.Time // the first answer's
	held  []int64   // the seconds whose answers were held
}

func (h *heldEndTicks) OnBrokerRead(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	if key != kmsg.ListOffsets.Int16() {
		return
	}
	now := time.Now()
	h.mu.Lock()
	if h.start.IsZero() {
		h.start = now
	}
	last, sec := h.start.Add(h.dur).Unix(), now.Unix()
	hold := sec >= last-1 && sec <= last+1
	if hold {
		h.held = append(h.held, sec)
	}
	h.mu.Unlock()
	if hold {
		time.Sleep(1500 * time.Millisecond)
	}
}

// RS-F1 (4), live at the engine level: a keep-up step whose tail misses its sample at the
// window's end is inconclusive, naming that second, and records no tail, whatever the judge
// said. The source is datagen at 1x, a step K1 passes; the tail's reads in its call's last two
// seconds time out (heldEndTicks), two misses, so the call itself doesn't fail.
func TestLiveShadowUnmeasuredWindowIsInconclusive(t *testing.T) {
	timing := Timing{Warmup: 5 * time.Second, Step: 10 * time.Second}
	h := &heldEndTicks{dur: timing.Warmup + timing.Step}
	tailOpts = []kgo.Opt{kgo.WithHooks(h)}
	t.Cleanup(func() { tailOpts = nil })
	r, _ := liveShadow(t, shadowSetup{name: "it-shadow-unmeasured", multiples: "[1]", timing: timing})
	if r.Status != "complete" || r.Reason != "" || r.KeepUp == nil || len(r.KeepUp.Steps) != 1 {
		t.Fatalf("status %q (%q), keep-up %+v; want complete with no reason, one step", r.Status, r.Reason, r.KeepUp)
	}
	st := r.KeepUp.Steps[0]
	_, z := fullSeconds(st.WindowStart, st.WindowEnd)
	h.mu.Lock()
	held := slices.Clone(h.held)
	h.mu.Unlock()
	t.Logf("1x: %s %q; tail %+v; the window ends at %d; held the reads at %v", st.Verdict.Status, st.Verdict.Reasons, st.Tail, z, held)
	if !slices.Contains(held, z) {
		t.Fatalf("setup: the reads held were at %v, not at %d, the window's last second", held, z)
	}
	want := "Understudy's tail didn't measure its lag at the window's end, so the step's scheduled count isn't the window's: its read of the source's end offsets at " +
		time.Unix(z, 0).UTC().Format(time.RFC3339) + " failed or timed out"
	if st.Verdict.Status != "inconclusive" || !slices.Equal(st.Verdict.Reasons, []string{want}) {
		t.Errorf("step %s %q; want inconclusive, for %q alone", st.Verdict.Status, st.Verdict.Reasons, want)
	}
	if st.Tail != nil {
		t.Errorf("tail %+v; want none: its lag_end and arrived would be an earlier tick's", *st.Tail)
	}
}

// RS-T6b, live: a step can pass on stragglers while nothing arrives in its window. An idle
// topic gets 60 records once, 3 s into the step's 5 s warmup, under up to 5 s of jitter (the
// whole warmup, the most FM5-1 allows), so some are due in the window though they arrived
// before it: a delay of 2 to 3 s is enough, since the window counts whole seconds. Written 1 s
// in, they needed 4 to 5 s, and about 1 run in 13 had none that long. The 1x step passes with
// tail.arrived 0, so catch-up's rate (D10) is 0 and catch-up is not run, for that reason. The
// baseline is 5 s so that a catch-up that does run (the mutant) ends sooner.
func TestLiveShadowStragglersAloneLeaveCatchUpNotRun(t *testing.T) {
	r, _ := liveShadow(t, shadowSetup{name: "it-shadow-straggle", idle: true, partitions: 3, multiples: "[1]", catchUp: true,
		conditions: "    jitterMs: 5000\n", seed: 5252, stragglers: 60,
		timing: Timing{Warmup: 5 * time.Second, Step: 20 * time.Second, Baseline: 5 * time.Second}})
	if r.Status != "complete" || r.KeepUp == nil || len(r.KeepUp.Steps) != 1 || r.KeepUp.Steps[0].Tail == nil {
		t.Fatalf("status %q (%s), keep-up %+v; want complete, one step with a tail", r.Status, r.Reason, r.KeepUp)
	}
	st := r.KeepUp.Steps[0]
	t.Logf("1x: %s %q; tail %+v; scheduled %d, sent %d, acked %d", st.Verdict.Status, st.Verdict.Reasons, *st.Tail, st.Send.Scheduled, st.Send.Sent, st.Send.Acked)
	// The setup: the stragglers were due in the window and arrived before it, and the step passed.
	if st.Tail.Arrived != 0 || st.Send.Scheduled == 0 || st.Verdict.Status != "pass" {
		t.Fatalf("1x %s, tail arrived %d, scheduled %d; want a pass on stragglers alone (0 arrived, some scheduled)",
			st.Verdict.Status, st.Tail.Arrived, st.Send.Scheduled)
	}
	want := "⚠️ Catch-up: not run: the live topics received nothing in keep-up's windows."
	if cu := r.CatchUp; cu == nil || cu.Status != "not run" || cu.Verdict != want || cu.PeakRate != 0 {
		t.Errorf("catch-up = %+v; want not run at a peak rate of 0: %q", cu, want)
	}
}

// FM5-1's known answer: on Datagen at 1x, with 4 s of jitter, the 5 s warmup and a 60 s step,
// the step schedules within 1% of what arrived in its window, and passes. A busy partition's
// clock carries each record about jitterMs late, so the window's first sends are the warmup's
// last 4 s of arrivals, and its own last 4 s land past its end: the shift moves the counted
// window by up to jitterMs. On Datagen's steady rate the two 4 s edges differ only by their
// Poisson noise, about 77 records: 0.5% of a 20 s step, which put the 1% bound at about 2 sd
// (FM5-10), and under 0.2% of a 60 s one.
func TestLiveShadowJitterWithinTheWarmupSchedulesWhatArrived(t *testing.T) {
	r, _ := liveShadow(t, shadowSetup{name: "it-shadow-jitter", multiples: "[1]", conditions: "    jitterMs: 4000\n", seed: 4242,
		timing: Timing{Warmup: 5 * time.Second, Step: 60 * time.Second}})
	if c := checkNamed(r, "conditions"); c.Status != "pass" || !strings.HasPrefix(c.Detail, "jitter up to 4000 ms (seed 4242)") {
		t.Errorf("conditions check %+v, want a pass with 4000 ms of jitter", c)
	}
	if r.Status != "complete" || r.KeepUp == nil || len(r.KeepUp.Steps) != 1 || r.KeepUp.Steps[0].Tail == nil {
		t.Fatalf("status %q (%s), keep-up %+v; want complete, one step with a tail", r.Status, r.Reason, r.KeepUp)
	}
	st := r.KeepUp.Steps[0]
	tw, snd := *st.Tail, st.Send
	t.Logf("1x: %s %q; tail %+v; scheduled %d (%+.2f%% of arrived), sent %d, acked %d",
		st.Verdict.Status, st.Verdict.Reasons, tw, snd.Scheduled, (float64(snd.Scheduled)/float64(tw.Arrived)-1)*100, snd.Sent, snd.Acked)
	if !(tw.Arrived > 0) || !near(float64(snd.Scheduled), float64(tw.Arrived), 0.01) {
		t.Errorf("scheduled %d, want within 1%% of the %d arrived in the window", snd.Scheduled, tw.Arrived)
	}
	if st.Verdict.Status != "pass" {
		t.Errorf("1x: %s %q, want a pass", st.Verdict.Status, st.Verdict.Reasons)
	}
}
