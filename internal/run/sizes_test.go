package run

// Records too large to send, from the producer's count to the verdict, the run's note and run.json.

import (
	"context"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

const (
	oneTooLarge   = "1 record was too large for target.producer.batchBytes and never sent, so this isn't your whole traffic: set it to 866904 or more. If the cluster then refuses records, raise max.message.bytes on the replay topic"
	manyTooLarge  = "34 records were too large for target.producer.batchBytes and never sent, so this isn't your whole traffic: set it to 866904 or more. If the cluster then refuses records, raise max.message.bytes on the replay topic"
	manyLargeNote = "34 records were too large for target.producer.batchBytes (the largest needs 866904) and were never sent: no test counts them."
)

// A record that can't be sent makes a step inconclusive, never a failure, and its reason names the
// value to set, or says that there is none. A failure keeps its own reason, first. When all that was
// due was too large, that alone is why nothing was measured. A tail that fell behind still says so:
// nobody knows the sizes of what it didn't fetch.
func TestJudgeTooLarge(t *testing.T) {
	nothingSent := func(s *Step) {
		s.Send = SendSummary{ThrottledMs: val(0)}
		s.E2E = consume.Summary{}
	}
	// Shadow at 2x, nothing sent: scheduled has the growth of the tail's lag too.
	tail := func(scheduled, lagStart, lagEnd int64) func(*Step) {
		return func(s *Step) {
			nothingSent(s)
			s.Multiple, s.Send.Scheduled = 2, scheduled
			s.Tail = &replay.TailWindow{LagStart: lagStart, LagEnd: lagEnd}
		}
	}
	// The tail's lag grew by 50,000 while the source's brokers throttled it, and edit changes the rest.
	behind := func(edit func(*SendSummary)) func(*Step) {
		return func(s *Step) {
			tail(100_000, 0, 50_000)(s)
			s.Tail.SourceThrottledMs = 40_000
			edit(&s.Send)
		}
	}
	const (
		twoTooLarge   = "2 records were too large for target.producer.batchBytes and never sent, so this isn't your whole traffic: set it to 866904 or more. If the cluster then refuses records, raise max.message.bytes on the replay topic"
		tailThrottled = "Understudy's tail was throttled 40.0 s by the source's brokers"
	)
	notTheCluster := ": the cluster showed no sign of saturation, so Understudy itself may be the limit (" + hostEvidence(healthy(1).Host) + ")"
	for _, c := range []struct {
		name           string
		records, needs int64 // 0 records: none was too large
		edit           func(*Step)
		status         string
		reasons        []string
	}{
		{"none", 0, 0, nil, "pass", nil},
		{"one", 1, 866_904, nil, "inconclusive", []string{oneTooLarge}},
		{"many", 34, 866_904, nil, "inconclusive", []string{manyTooLarge}},
		{"thousands", 34_000, 866_904, nil, "inconclusive", []string{strings.Replace(manyTooLarge, "34 ", "34,000 ", 1)}},
		{"one over the producer's buffer", 1, 40_000_078, nil, "inconclusive",
			[]string{"1 record was too large to send, so this isn't your whole traffic: it needs a batch of 40000078 bytes, and Understudy sends at most 33554432"}},
		{"three, the largest over the producer's buffer", 3, 40_000_078, nil, "inconclusive",
			[]string{"3 records were too large to send, so this isn't your whole traffic: the largest needs a batch of 40000078 bytes, and Understudy sends at most 33554432"}},
		{"the whole buffer", 1, 33_554_432, nil, "inconclusive", []string{strings.Replace(oneTooLarge, "866904", "33554432", 1)}},
		{"one byte more than the buffer", 1, 33_554_433, nil, "inconclusive",
			[]string{"1 record was too large to send, so this isn't your whole traffic: it needs a batch of 33554433 bytes, and Understudy sends at most 33554432"}},
		{"with a produce error", 1, 866_904, func(s *Step) { s.Send.Failed, s.Send.LastError = 1, "NOT_ENOUGH_REPLICAS" }, "fail",
			[]string{"1 produce errors (last: NOT_ENOUGH_REPLICAS)", oneTooLarge}},
		// Of the reasons a step is inconclusive it is the first: the one that the user can fix.
		{"on a contended host", 1, 866_904, func(s *Step) { s.Nodes[0].Window.CPUSteal = val(0.12) }, "inconclusive",
			[]string{oneTooLarge, "host steal 12.0% on n: the host was contended, so this step says nothing about the platform"}},
		// It explains nothing about the records that were sent.
		{"and others weren't acknowledged", 1, 866_904, func(s *Step) { s.Send.Acked = 9000 }, "fail",
			[]string{"the cluster acknowledged 9000 of 10000 scheduled records (ack p99 5 ms)", oneTooLarge}},
		{"and others weren't measured", 1, 866_904, func(s *Step) { s.E2E = consume.Summary{} }, "inconclusive",
			[]string{oneTooLarge, "no E2E was measured"}},
		{"and none of the others was sent", 1, 866_904, func(s *Step) { nothingSent(s); s.Send.Scheduled = 100 }, "inconclusive",
			[]string{oneTooLarge, "no E2E was measured", "fell behind schedule: sent 0 of 100 scheduled records, p99 send delay 0 ms" + notTheCluster}},
		{"all that was due", 34, 866_904, nothingSent, "inconclusive", []string{manyTooLarge}},
		{"all, and the tail's lag shrank", 34, 866_904, tail(-4, 3, 1), "inconclusive", []string{manyTooLarge}},
		// 2 copies of 200, and then 2 of 199: up to 1% of what was due isn't falling behind.
		{"all, and the tail's lag grew by 1%", 198, 866_904, tail(2, 1, 2), "inconclusive",
			[]string{strings.Replace(manyTooLarge, "34 ", "198 ", 1)}},
		{"all, and the tail's lag grew by just over 1%", 197, 866_904, tail(2, 1, 2), "inconclusive",
			[]string{strings.Replace(manyTooLarge, "34 ", "197 ", 1), "fell behind schedule: sent 0 of 2 scheduled records, p99 send delay 0 ms" + notTheCluster}},
		{"all, and the tail fell behind", 2, 866_904, behind(func(*SendSummary) {}), "inconclusive",
			[]string{twoTooLarge, "fell behind schedule: sent 0 of 100000 scheduled records, p99 send delay 0 ms" + notTheCluster, tailThrottled}},
		{"all, the tail fell behind, and a produce error", 2, 866_904, behind(func(snd *SendSummary) { snd.Failed, snd.LastError = 1, "NOT_ENOUGH_REPLICAS" }), "fail",
			[]string{"1 produce errors (last: NOT_ENOUGH_REPLICAS)", "fell behind schedule: sent 0 of 100000 scheduled records, p99 send delay 0 ms", twoTooLarge, tailThrottled}},
		// Acknowledgements and throttle time count by the second they arrive, for records due before the window
		// too: they are signs against the cluster here as in any step that fell behind.
		{"all, the tail fell behind, and the target throttled", 2, 866_904, behind(func(snd *SendSummary) { snd.ThrottledMs = val(3_000) }), "fail",
			[]string{"fell behind schedule: sent 0 of 100000 scheduled records, p99 send delay 0 ms; a broker returned 3.0 s of throttle time in the window: a client quota or a cluster limit", twoTooLarge, tailThrottled}},
		{"all, the tail fell behind, and the target throttled under 5% of the window", 2, 866_904, behind(func(snd *SendSummary) { snd.ThrottledMs = val(2_999) }), "inconclusive",
			[]string{twoTooLarge, "fell behind schedule: sent 0 of 100000 scheduled records, p99 send delay 0 ms" + notTheCluster,
				"a broker returned 3.0 s of throttle time in the window: a client quota or a cluster limit", tailThrottled}},
		{"all, the tail fell behind, and acks were slow", 2, 866_904, behind(func(snd *SendSummary) { snd.Sent, snd.Acked, snd.Ack.P99 = 5, 5, 500 }), "fail",
			[]string{"fell behind schedule: sent 5 of 100000 scheduled records, p99 send delay 0 ms", twoTooLarge, tailThrottled}},
		// What was due before the window and sent in it doesn't make up for what the tail didn't fetch.
		{"all, the tail fell behind by 2, and 3 were sent", 34, 866_904, func(s *Step) { tail(2, 1, 2)(s); s.Send.Sent, s.Send.Acked = 3, 3 }, "inconclusive",
			[]string{manyTooLarge, "fell behind schedule: sent 3 of 2 scheduled records, p99 send delay 0 ms" + notTheCluster}},
		// Four copies that fit were due, and the lag's fall hides them in scheduled.
		{"not all, and the tail's lag shrank", 34, 866_904, tail(0, 3, 1), "inconclusive",
			[]string{manyTooLarge, "no E2E was measured", "nothing was scheduled in the window"}},
		{"nothing was due", 0, 0, nothingSent, "inconclusive", []string{"no E2E was measured", "nothing was scheduled in the window"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := healthy(1)
			if c.edit != nil {
				c.edit(&s)
			}
			if c.records > 0 {
				s.Send.TooLarge = &replay.TooLarge{Records: c.records, Needs: c.needs}
			}
			v := tailReason(judge(s, 100, lagRule{}), s.Tail)
			if v.Status != c.status || !slices.Equal(v.Reasons, c.reasons) {
				t.Errorf("%s, for\n%s\nwant %s, for\n%s", v.Status, strings.Join(v.Reasons, "\n"), c.status, strings.Join(c.reasons, "\n"))
			}
		})
	}
}

// When no batchBytes lets the largest through, the note doesn't name one either.
func TestTooLargeNoteOverTheBuffer(t *testing.T) {
	for _, c := range []struct {
		records, needs int64
		want           string
	}{
		{1, 33_554_432, "1 record was too large for target.producer.batchBytes (it needs 33554432) and was never sent: no test counts it."},
		{1, 33_554_433, "1 record was too large to send (it needs a batch of 33554433 bytes, and Understudy sends at most 33554432): no test counts it."},
		{3_000, 40_000_078, "3,000 records were too large to send (the largest needs a batch of 40000078 bytes, and Understudy sends at most 33554432): no test counts them."},
	} {
		if got := tooLargeNote(replay.TooLarge{Records: c.records, Needs: c.needs}); got != c.want {
			t.Errorf("%d that need %d: %s\nwant %s", c.records, c.needs, got, c.want)
		}
	}
}

// The whole run's count goes into run.json and a note, whenever the records were due: the warmups,
// catch-up and broker-loss send too. A step has only its own window's, by the second they were due.
func TestTooLargeOfTheRun(t *testing.T) {
	const oneNote = "1 record was too large for target.producer.batchBytes (it needs 866904) and was never sent: no test counts it."
	before, first, last, after := 119*time.Second, 120*time.Second, 179*time.Second, 180*time.Second
	for _, c := range []struct {
		name      string
		due       []time.Duration // the window is [120 s, 180 s); the first needs 866,904 and the others 140,076
		step, run *replay.TooLarge
		notes     []string
	}{
		{"none", nil, nil, nil, nil},
		{"one before the window", []time.Duration{before}, nil, &replay.TooLarge{Records: 1, Needs: 866_904}, []string{oneNote}},
		{"one after it", []time.Duration{after}, nil, &replay.TooLarge{Records: 1, Needs: 866_904}, []string{oneNote}},
		{"34 around it", slices.Repeat([]time.Duration{before, after}, 17), nil, &replay.TooLarge{Records: 34, Needs: 866_904}, []string{manyLargeNote}},
		{"3,000 before it", slices.Repeat([]time.Duration{before}, 3000), nil, &replay.TooLarge{Records: 3000, Needs: 866_904},
			[]string{strings.Replace(manyLargeNote, "34 ", "3,000 ", 1)}},
		{"two of 34 in it", append([]time.Duration{before, first, last}, slices.Repeat([]time.Duration{after}, 31)...),
			&replay.TooLarge{Records: 2, Needs: 140_076}, &replay.TooLarge{Records: 34, Needs: 866_904}, []string{manyLargeNote}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := aloneEngine(io.Discard, Options{})
				s := loadSession(t.Context(), e, &loadOnly{})
				start := time.Now()
				for i, due := range c.due {
					needs := int64(140_076)
					if i == 0 {
						needs = 866_904
					}
					s.stats.AddTooLarge(start.Add(due), needs)
				}
				time.Sleep(4 * time.Minute)
				st := Step{WindowStart: start.Add(first), WindowEnd: start.Add(after)}
				e.analyzeStep(&st, s.sc.ticks(), s.obs.Seconds(), s.stats, nil)
				s.close(e.r)
				if !reflect.DeepEqual(st.Send.TooLarge, c.step) {
					t.Errorf("the step's too large: %+v, want %+v", st.Send.TooLarge, c.step)
				}
				named := slices.ContainsFunc(judge(st, 100, lagRule{}).Reasons, func(r string) bool { return strings.Contains(r, "too large") })
				if want := c.step != nil; named != want {
					t.Errorf("the step's reasons name them: %v, want %v", named, want)
				}
				if !reflect.DeepEqual(e.r.Replay.TooLarge, c.run) {
					t.Errorf("the run's too large: %+v, want %+v", e.r.Replay.TooLarge, c.run)
				}
				if !slices.Equal(e.r.Notes, c.notes) {
					t.Errorf("notes %q, want %q", e.r.Notes, c.notes)
				}
			})
		})
	}
}

// sentAt has st count a record that was due, sent and acked in at's second, as ackedAt does for acks.
func sentAt(st *replay.Stats, at time.Time) {
	ackedAt(st, at, 1)
	secs := reflect.ValueOf(st).Elem().FieldByName("secs")
	b := (*(*map[int64]*replay.SendSecond)(secs.Addr().UnsafePointer()))[at.Unix()]
	b.Scheduled, b.Sent = 1, 1
}

// steps is a replayer for a ladder: each step lasts as long as it was asked to, or until a signal.
type steps struct{ replayer }

func (steps) ReaderConnects() int64 { return 0 }

func (steps) StepWith(ctx context.Context, _ float64, step time.Duration, _ replay.Conditions) (replay.Ran, error) {
	select {
	case <-ctx.Done():
		return replay.Ran{}, ctx.Err()
	case <-time.After(step):
		return replay.Ran{}, nil
	}
}

// A run that a signal ended in its second step names what was too large in the first one's warmup, in
// run.json and in its notes: the first step passed all the same, as none of them was due in its window.
// The note on how a step passes says what such a record does.
func TestTooLargeOfAStoppedRun(t *testing.T) {
	var stop chan struct{}
	opens(t, func(e *engine, ctx context.Context) (*session, error) {
		s := reader(ctx, e, 0, stop) // a record read in each second
		s.rp = steps{}
		for i := range 5 * 60 {
			sentAt(s.stats, time.Now().Add(time.Duration(i)*time.Second))
		}
		for range 34 {
			s.stats.AddTooLarge(time.Now().Add(time.Minute), 866_904)
		}
		return s, nil
	})
	synctest.Test(t, func(t *testing.T) {
		stop = make(chan struct{})
		defer close(stop)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		time.AfterFunc(5*time.Minute, cancel) // a step takes 4 min
		e := aloneEngine(io.Discard, Options{})
		e.cfg.WithTests([]string{"keep-up"})
		refine := 0
		e.cfg.Tests.KeepUp.Multiples, e.cfg.Tests.KeepUp.RefineSteps = []float64{1, 2}, &refine
		e.replay = &replayPlan{}
		e.mirror(ctx)
		if e.r.Status != "aborted" || len(e.r.KeepUp.Steps) != 1 || e.r.KeepUp.Steps[0].Verdict.Status != "pass" {
			t.Fatalf("status %q, steps %+v; want aborted, after one step that passed", e.r.Status, e.r.KeepUp.Steps)
		}
		if got, want := e.r.Replay.TooLarge, (&replay.TooLarge{Records: 34, Needs: 866_904}); !reflect.DeepEqual(got, want) {
			t.Errorf("the run's too large: %+v, want %+v", got, want)
		}
		if !slices.Contains(e.r.Notes, manyLargeNote) {
			t.Errorf("notes %q, want %q among them", e.r.Notes, manyLargeNote)
		}
		const rule = " A record too large for target.producer.batchBytes is never sent, and makes a step inconclusive."
		if !slices.ContainsFunc(e.r.Notes, func(n string) bool {
			return strings.HasPrefix(n, "A step passes when ") && strings.HasSuffix(n, " held it back."+rule)
		}) {
			t.Errorf("notes %q, want the one on how a step passes to end %q", e.r.Notes, rule)
		}
	})
}
