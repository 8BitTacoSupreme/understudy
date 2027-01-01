package run

// Record sizes: the records too large to send, and then the rules that judge bytes. Both from the
// producer's counts to the verdict, the run's notes and run.json.

import (
	"context"
	"encoding/json"
	"io"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/seedtest"
	"github.com/8BitTacoSupreme/understudy/internal/window"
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

// How far the records of a lot got, each further than the next.
const (
	inTime  = iota // read back in time
	tooLate        // read back, but not in time
	unread         // acknowledged, and never read back
	unacked        // never acknowledged
)

// lot is n records of size bytes that got equally far. Late ones were sent more than 1 s late.
type lot struct {
	n, size int64
	late    bool
	got     int
}

// counted is healthy(1) with the records of lots in place of its own, counted as Stats counts them. Of
// those in time, the ones over 1,000 B took longer than p99Ms: that is shown and never judged.
func counted(lots ...lot) Step {
	v := &replay.Volume{}
	for _, l := range lots {
		if l.n == 0 {
			continue
		}
		add := func(c *replay.Count, in bool) {
			if in {
				c.Records, c.Bytes = c.Records+l.n, c.Bytes+l.n*l.size
			}
		}
		leaveOut := func(c *replay.Count, missing bool) {
			if missing {
				c.LeftOut = max(c.LeftOut, l.size)
			}
		}
		fast := l.got == inTime && l.size <= 1000
		add(&v.Sent, true)
		add(&v.Late, l.late)
		add(&v.Acked, l.got < unacked)
		add(&v.Read, l.got < unread)
		add(&v.InTime, l.got == inTime)
		add(&v.WithinP99, fast)
		leaveOut(&v.Late, l.late)
		leaveOut(&v.InTime, l.got != inTime)
		leaveOut(&v.WithinP99, !fast)
		v.Sizes.Largest = max(v.Sizes.Largest, l.size)
	}
	s := healthy(1)
	s.Send.Scheduled, s.Send.Sent, s.Send.Acked = v.Sent.Records, v.Sent.Records, v.Acked.Records
	s.E2E.E2E.N, s.Volume = v.Read.Records, v
	return s
}

// How a reason for records that were sent late ends when nothing speaks against the cluster: today's, and the
// one for large records.
var (
	notTheCluster = ": the cluster showed no sign of saturation, so Understudy itself may be the limit (" + hostEvidence(healthy(1).Host) + ")"
	burst         = ": the cluster showed no sign of saturation, so a burst too large for the network or for Understudy's buffer, or Understudy itself, may be the limit (" + hostEvidence(healthy(1).Host) + ")"
)

// 900 records of 50,000 B among 100,000 hold 82% of the bytes, and no count of records sees them. So the
// bytes are judged too, by what arrived in time and by what was sent on schedule. The largest of the
// missing records is left out, and a share that isn't larger than that of the records says nothing.
func TestJudgeByBytes(t *testing.T) {
	const (
		large      = "900 of 100,000 records, with 82.0% of the bytes"
		notInTime  = ", didn't arrive within 1 s of their send (at most 1% of the bytes may)"
		sentLate   = "fell behind schedule with the large records: " + large + ", were sent more than 1 s late"
		throttling = "; a broker returned 3.0 s of throttle time in the window: a client quota or a cluster limit"
		allLate    = "fell behind schedule: sent 100000 of 100000 scheduled records, p99 send delay 1500 ms" // today's reason
		tail       = "Understudy's tail was throttled 40.0 s by the source's brokers"
	)
	unreadBy := func(n string) string {
		return notInTime + "; the cluster acknowledged " + n + " of them that Understudy never read"
	}
	notRead := func(n string) string { return unreadBy(n) + ", so Understudy itself may be the limit" }
	late := func(s *Step) { s.Send.Delay.P99 = 1500 }
	small := lot{99_100, 100, false, inTime}
	// The 900, and what is changed beside them.
	with := func(late bool, got int, edit func(*Step)) Step {
		s := counted(small, lot{900, 50_000, late, got})
		if edit != nil {
			edit(&s)
		}
		return s
	}
	// 10,000 records of 200 to 210 B. One in every so many is sent late and arrives late.
	nearly := func(every int64, edit func(*Step)) Step {
		var lots []lot
		for i := range int64(10_000) {
			l := lot{1, 200 + i%11, false, inTime}
			if i%every == every/2 {
				l.late, l.got = true, tooLate
			}
			lots = append(lots, l)
		}
		s := counted(lots...)
		edit(&s)
		return s
	}
	older := with(true, unacked, nil)
	older.Volume = nil
	for _, c := range []struct {
		name    string
		s       Step
		p99Ms   float64
		status  string
		reasons []string
	}{
		{"all in time", with(false, inTime, nil), 100, "pass", nil},
		{"never acknowledged", with(false, unacked, nil), 100, "fail", []string{large + notInTime + "; the cluster hadn't confirmed 900 of them"}},
		{"read too late", with(false, tooLate, nil), 100, "fail", []string{large + notInTime}},
		{"read too late, with a p99Ms over 1 s", with(false, tooLate, nil), 2000, "fail",
			[]string{large + ", didn't arrive within 2 s of their send (at most 1% of the bytes may)"}},
		{"never read", with(false, unread, nil), 100, "inconclusive", []string{large + notRead("900")}},
		// The reason has all that is missing, and how many of them were never read.
		{"never read, and 10 small ones too late", counted(lot{99_090, 100, false, inTime}, lot{10, 100, false, tooLate}, lot{900, 50_000, false, unread}), 100,
			"inconclusive", []string{"910 of 100,000 records, with 82.0% of the bytes" + notRead("900")}},
		{"one never read, and 11 too late", counted(small, lot{888, 50_000, false, inTime}, lot{1, 50_000, false, unread}, lot{11, 50_000, false, tooLate}), 100,
			"inconclusive", []string{"12 of 100,000 records, with 1.1% of the bytes" + notRead("1")}},
		// With those that were never read taken as in time, 11 or 12 are missing, and one of them is left out:
		// 10 have 0.9% of the bytes, and 11 have 1.002%.
		{"889 never read, and 11 too late", counted(small, lot{889, 50_000, false, unread}, lot{11, 50_000, false, tooLate}), 100, "inconclusive",
			[]string{large + notRead("889")}},
		{"888 never read, and 12 too late", counted(small, lot{888, 50_000, false, unread}, lot{12, 50_000, false, tooLate}), 100, "fail",
			[]string{large + notInTime}},
		// The records that were never read don't count as missing either: 1,010 of 100,000 are over 1.002%.
		{"888 and 110 small ones never read, and 12 too late", counted(lot{98_990, 100, false, inTime}, lot{110, 100, false, unread},
			lot{888, 50_000, false, unread}, lot{12, 50_000, false, tooLate}), 100, "fail",
			[]string{"1,010 of 100,000 records, with 82.0% of the bytes" + notInTime}},
		{"11 too late", counted(small, lot{889, 50_000, false, inTime}, lot{11, 50_000, false, tooLate}), 100, "pass", nil},
		{"12 too late", counted(small, lot{888, 50_000, false, inTime}, lot{12, 50_000, false, tooLate}), 100, "fail",
			[]string{"12 of 100,000 records, with 1.1% of the bytes" + notInTime}},
		// Today's rule excuses the cluster for records of any size that went out late, unless the bytes failed the
		// step. Shadow still finds its reason, by how it starts.
		{"read too late, and all sizes were sent late", with(false, tooLate, late), 100, "fail", []string{large + notInTime, allLate}},
		{"read too late, and all sizes were sent late by a tail that was throttled", with(false, tooLate, func(s *Step) {
			late(s)
			s.Tail = &replay.TailWindow{SourceThrottledMs: 40_000}
		}), 100, "fail", []string{large + notInTime, allLate, tail}},
		{"never read, and all sizes were sent late", with(false, unread, late), 100, "inconclusive", []string{allLate + notTheCluster, large + notRead("900")}},
		// Also where that isn't the first of the reasons that would leave the step undecided.
		{"read too late, all sizes were sent late, and one too large", with(false, tooLate, func(s *Step) {
			late(s)
			s.Send.TooLarge = &replay.TooLarge{Records: 1, Needs: 866_904}
		}), 100, "fail", []string{large + notInTime, oneTooLarge, allLate}},
		// Nor is the cluster excused for what was never read, once something failed the step.
		{"never read, and a produce error", with(false, unread, func(s *Step) { s.Send.Failed, s.Send.LastError = 1, "NOT_ENOUGH_REPLICAS" }), 100, "fail",
			[]string{"1 produce errors (last: NOT_ENOUGH_REPLICAS)", large + unreadBy("900")}},
		// That a small one was never acknowledged is no sign against the cluster.
		{"never read, and a small one never acknowledged", counted(lot{99_099, 100, false, inTime}, lot{900, 50_000, false, unread}, lot{1, 100, false, unacked}), 100,
			"inconclusive", []string{"901 of 100,000 records, with 82.0% of the bytes" + notRead("900")}},
		// 2 of 100 records, and 100 of 5,000 B with one of them left out: 2% of both.
		{"the same share of the bytes as of the records", counted(lot{94, 50, false, inTime}, lot{4, 25, false, inTime}, lot{2, 100, true, tooLate}), 100, "pass", nil},

		{"sent late", with(true, inTime, nil), 100, "inconclusive", []string{sentLate + burst}},
		{"sent late, and nothing measured", with(true, inTime, func(s *Step) { s.E2E = consume.Summary{} }), 100, "inconclusive",
			[]string{"no E2E was measured", sentLate + burst}},
		{"sent late, and all sizes were too", with(true, inTime, late), 100, "inconclusive", []string{allLate + notTheCluster, sentLate + burst}},
		{"sent late, throttled for 5% of the window", with(true, inTime, func(s *Step) { s.Send.ThrottledMs = val(3000) }), 100, "fail", []string{sentLate + throttling}},
		{"sent late, and acks were slow", with(true, inTime, func(s *Step) { s.Send.Ack.P99 = 101 }), 100, "fail", []string{sentLate}},
		{"sent late, and a produce error", with(true, inTime, func(s *Step) { s.Send.Failed, s.Send.LastError = 1, "NOT_ENOUGH_REPLICAS" }), 100, "fail",
			[]string{"1 produce errors (last: NOT_ENOUGH_REPLICAS)", sentLate}},
		// Shadow names the tail's own pauses beside a reason that starts so.
		{"sent late, by a tail that was throttled", with(true, inTime, func(s *Step) { s.Tail = &replay.TailWindow{SourceThrottledMs: 40_000} }), 100, "inconclusive",
			[]string{sentLate + burst, tail}},

		{"one of 10 MB, never acknowledged", counted(lot{9_999, 100, false, inTime}, lot{1, 10_000_000, false, unacked}), 100, "pass", nil},
		{"one of 10 MB, sent late", counted(lot{9_999, 100, false, inTime}, lot{1, 10_000_000, true, inTime}), 100, "pass", nil},
		{"400 never acknowledged, and a larger one in time", counted(lot{99_000, 100, false, inTime}, lot{1, 25_000_000, false, inTime}, lot{400, 50_000, false, unacked}), 100, "fail",
			[]string{"400 of 99,401 records, with 36.4% of the bytes" + notInTime + "; the cluster hadn't confirmed 400 of them"}},
		// Each topic's are under 1% of the records.
		{"two topics, one never acknowledged and one 30 s late", counted(lot{98_420, 100, false, inTime}, lot{790, 50_000, false, unacked}, lot{790, 50_000, false, tooLate}), 100, "fail",
			[]string{"1,580 of 100,000 records, with 88.9% of the bytes" + notInTime + "; the cluster hadn't confirmed 790 of them"}},

		{"never acknowledged, and nothing measured", with(false, unacked, func(s *Step) { s.E2E = consume.Summary{} }), 100, "inconclusive", []string{"no E2E was measured"}},
		{"a run.json without the counts", older, 100, "pass", nil},
		// Lag that grew beside another failure is a failure.
		{"read too late, and the consumer's lag grew", with(false, tooLate, func(s *Step) {
			s.Consumer = &StepConsumer{LagGrowthPerMin: val(120), LagLast: val(3400), LagAllowance: 1000, ThrottledMs: val(0)}
		}), 100, "fail", []string{large + notInTime, "consumer lag grew 120 records/min (limit 0), 3400 behind at the window's end (one commit interval explains 1000)"}},

		{"nearly one size, 1% late", nearly(100, func(*Step) {}), 100, "pass", nil},
		{"nearly one size, 2% late", nearly(50, func(s *Step) { s.E2E.E2E.P99, s.Send.Delay.P99 = 1500, 1500 }), 100, "fail",
			[]string{"E2E p99 1500.0 ms is over the 100 ms threshold", "fell behind schedule: sent 10000 of 10000 scheduled records, p99 send delay 1500 ms"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			v := tailReason(judge(c.s, c.p99Ms, lagRule{On: c.s.Consumer != nil}), c.s.Tail)
			if v.Status != c.status || !slices.Equal(v.Reasons, c.reasons) {
				t.Errorf("%s, for\n%s\nwant %s, for\n%s", v.Status, strings.Join(v.Reasons, "\n"), c.status, strings.Join(c.reasons, "\n"))
			}
		})
	}
}

// At a window's end a sender may be 1 s and 1% of the window behind its schedule because it waited for
// the cluster. More fails the step, unless all records have one size, or something else failed it before.
// Records that were only sent late, whatever their size, didn't.
func TestJudgeASenderBehindAtTheEnd(t *testing.T) {
	step := func(s Step, long time.Duration, behindMs float64) Step {
		s.WindowEnd = s.WindowStart.Add(long)
		s.Send.BehindMs, s.Send.BehindTopic = behindMs, "payments-docs"
		return s
	}
	// It blames no topic: the senders share the buffer, so the one furthest behind can wait for another's records.
	tooSlow := func(behind, limit string) string {
		return "the cluster acknowledged records too slowly: at the window's end Understudy was " + behind + " s behind on payments-docs (at most " + limit + " s) because its buffer was full, and what it couldn't send is in no count"
	}
	// 5 s behind at the end of 2 minutes, and what is changed beside that.
	behind := func(s Step, edit func(*Step)) Step {
		s = step(s, 2*time.Minute, 5_000)
		edit(&s)
		return s
	}
	oneSize := step(healthy(1), 20*time.Minute, 291_500)
	oneSize.Send.OneSize = true
	failed := step(healthy(1), 20*time.Minute, 291_500)
	failed.E2E.E2E.P99 = 150
	contended := step(healthy(1), 20*time.Minute, 291_500)
	contended.Nodes[0].Window.CPUSteal = val(0.12)
	replicating := step(healthy(1), 2*time.Minute, 5_000)
	replicating.Brokers[0].Window.UnderReplicatedMax = val(1)
	allLate := step(healthy(1), 2*time.Minute, 5_000)
	allLate.Send.Delay.P99 = 1500
	small, large := lot{99_100, 100, false, inTime}, lot{900, 50_000, true, inTime}
	const sentLate = "fell behind schedule with the large records: 900 of 100,000 records, with 82.0% of the bytes, were sent more than 1 s late"
	missing := large
	missing.got = tooLate
	for _, c := range []struct {
		name    string
		s       Step
		status  string
		reasons []string
	}{
		{"20 min, 13 s", step(healthy(1), 20*time.Minute, 13_000), "pass", nil},
		{"20 min, 13.001 s", step(healthy(1), 20*time.Minute, 13_001), "fail", []string{tooSlow("13.0", "13")}},
		{"20 min, 291.5 s", step(healthy(1), 20*time.Minute, 291_500), "fail", []string{tooSlow("291.5", "13")}},
		{"2 min, 2.2 s", step(healthy(1), 2*time.Minute, 2_200), "pass", nil},
		{"2 min, 2.201 s", step(healthy(1), 2*time.Minute, 2_201), "fail", []string{tooSlow("2.2", "2.2")}},
		{"1 min, 1.6 s", step(healthy(1), time.Minute, 1_600), "pass", nil},
		{"1 min, 1.601 s", step(healthy(1), time.Minute, 1_601), "fail", []string{tooSlow("1.6", "1.6")}},
		{"all records have one size", oneSize, "pass", nil},
		{"a count of records failed the step", failed, "fail", []string{"E2E p99 150.0 ms is over the 100 ms threshold"}},
		{"a broker failed the step", replicating, "fail", []string{"1 under-replicated partitions on broker 1"}},
		{"the host was contended", contended, "fail",
			[]string{tooSlow("291.5", "13"), "host steal 12.0% on n: the host was contended, so this step says nothing about the platform"}},
		// A cluster that took records too slowly isn't excused for what went out late.
		{"and all sizes were sent late", allLate, "fail",
			[]string{tooSlow("5.0", "2.2"), "fell behind schedule: sent 10000 of 10000 scheduled records, p99 send delay 1500 ms"}},
		{"and large ones were sent late", step(counted(small, large), 20*time.Minute, 291_500), "fail", []string{tooSlow("291.5", "13"), sentLate}},
		// Its reason stays in front of theirs: the verdict line names the first one.
		{"and large ones were sent late, with slow acks", behind(counted(small, large), func(s *Step) { s.Send.Ack.P99 = 101 }), "fail", []string{tooSlow("5.0", "2.2"), sentLate}},
		{"and they came too late", step(counted(small, missing), 20*time.Minute, 291_500), "fail",
			[]string{"900 of 100,000 records, with 82.0% of the bytes, didn't arrive within 1 s of their send (at most 1% of the bytes may)", tooSlow("291.5", "13"), sentLate}},
		// Neither of the two reasons that would excuse it does.
		{"and large ones were never read, and all sizes were sent late", behind(counted(small, lot{900, 50_000, false, unread}), func(s *Step) { s.Send.Delay.P99 = 1500 }), "fail",
			[]string{tooSlow("5.0", "2.2"), "fell behind schedule: sent 100000 of 100000 scheduled records, p99 send delay 1500 ms",
				"900 of 100,000 records, with 82.0% of the bytes, didn't arrive within 1 s of their send (at most 1% of the bytes may); the cluster acknowledged 900 of them that Understudy never read"}},
		{"and nothing was taken in the window", behind(healthy(1), func(s *Step) {
			s.Send.Scheduled, s.Send.Sent, s.Send.Acked, s.E2E = 0, 0, 0, consume.Summary{}
		}), "fail", []string{tooSlow("5.0", "2.2"), "no E2E was measured", "nothing was scheduled in the window"}},
		{"and nothing was measured", behind(healthy(1), func(s *Step) { s.E2E = consume.Summary{} }), "fail", []string{tooSlow("5.0", "2.2"), "no E2E was measured"}},
		{"and a broker throttled Understudy", behind(healthy(1), func(s *Step) { s.Send.ThrottledMs = val(6_000) }), "fail",
			[]string{tooSlow("5.0", "2.2"), "a broker returned 6.0 s of throttle time in the window: a client quota or a cluster limit"}},
		{"and one record was too large", behind(healthy(1), func(s *Step) { s.Send.TooLarge = &replay.TooLarge{Records: 1, Needs: 866_904} }), "fail",
			[]string{tooSlow("5.0", "2.2"), oneTooLarge}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if v := judge(c.s, 100, lagRule{}); v.Status != c.status || !slices.Equal(v.Reasons, c.reasons) {
				t.Errorf("%s, for\n%s\nwant %s, for\n%s", v.Status, strings.Join(v.Reasons, "\n"), c.status, strings.Join(c.reasons, "\n"))
			}
		})
	}
}

// Promised to whoever replays records of one size: the rules on bytes change neither a verdict nor a
// reason. The random cases are around every limit, and up to 40 s behind at the end.
func TestAllThreeRulesChangeNothingForOneSize(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	statuses, over, changed := map[string]int{}, 0, 0
	const cases = 200_000
	for range cases {
		n, size := 1+rng.Int64N(5_000), 1+rng.Int64N(2_000_000)
		// Of the eight ways that a record can fare, the good one has what is left: each other has none in
		// two cases of three, and else up to 1.2%.
		rest, lots := n, []lot{}
		for i := 1; i < 8; i++ {
			l := lot{0, size, i%2 == 1, i / 2}
			if rng.IntN(3) == 0 {
				l.n = min(rest, rng.Int64N(n*12/1000+2))
			}
			rest -= l.n
			lots = append(lots, l)
		}
		s := counted(append(lots, lot{rest, size, false, inTime})...)
		s.WindowEnd = s.WindowStart.Add(time.Duration(60+rng.IntN(1200)) * time.Second)
		s.Send.Scheduled += rng.Int64N(n*12/1000 + 2)
		s.E2E.E2E.OK, s.E2E.E2E.P99 = s.E2E.E2E.N > 0, 80+25*rng.Float64()
		s.Send.Delay.P99, s.Send.Ack.P99 = 1200*rng.Float64(), 80+25*rng.Float64()
		s.Send.ThrottledMs = []window.Value{val(0), val(100), val(70_000)}[rng.IntN(3)]
		s.Send.BehindMs, s.Send.BehindTopic, s.Send.OneSize = 1000+39_000*rng.Float64(), "payments", true

		today := s
		today.Volume, today.Send.BehindMs, today.Send.BehindTopic, today.Send.OneSize = nil, 0, "", false
		want := judge(today, 100, lagRule{})
		if got := judge(s, 100, lagRule{}); !reflect.DeepEqual(got, want) {
			t.Fatalf("%d records of %d B, %.0f ms behind, %+v:\n%+v\nwithout the rules on bytes\n%+v", n, size, s.Send.BehindMs, *s.Volume, got, want)
		}
		statuses[want.Status]++
		if _, bytes := s.Volume.Missing(s.Volume.InTime); bytes > 0.01 {
			over++
		}
		s.Send.OneSize = false
		if !reflect.DeepEqual(judge(s, 100, lagRule{}), want) {
			changed++
		}
	}
	t.Logf("%d cases: %v; over 1%% of the bytes not in time in %d; %d would have changed without the exception", cases, statuses, over, changed)
	if changed == 0 || over == 0 || statuses["pass"] == 0 || statuses["fail"] == 0 || statuses["inconclusive"] == 0 {
		t.Error("the cases don't test the rules")
	}
}

// Records with known sizes, of which the large ones are never acknowledged: 0.5% of them are too few for
// the counts of records, and 1.5% aren't.
func TestMixedSizesInTheRules(t *testing.T) {
	const missing = ", didn't arrive within 1 s of their send (at most 1% of the bytes may); the cluster hadn't confirmed "
	for _, c := range []struct {
		name    string
		share   float64
		large   int
		today   string // the status by the counts of records alone
		reasons []string
	}{
		{"0.5%", 0.005, 120_000, "pass", []string{"140 of 28,000 records, with 85.8% of the bytes" + missing + "140 of them"}},
		{"1.5%", 0.015, 40_000, "fail", []string{"the cluster acknowledged 27580 of 28000 scheduled records (ack p99 5 ms)",
			"420 of 28,000 records, with 85.9% of the bytes" + missing + "420 of them"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			records := seedtest.Mixed("orders", "orders-docs", windowStart, time.Minute, 28_000, 100, c.large, c.share)
			var lots []lot
			for _, r := range records {
				l := lot{1, int64(len(r.Value)), false, inTime}
				if r.Topic == "orders-docs" {
					l.got = unacked
				}
				lots = append(lots, l)
			}
			s := counted(lots...)
			if got, want := s.Volume.Sent.Bytes, seedtest.Bytes(records); got != want {
				t.Fatalf("%d bytes counted, want %d", got, want)
			}
			if v := judge(s, 100, lagRule{}); v.Status != "fail" || !slices.Equal(v.Reasons, c.reasons) {
				t.Errorf("%s, for\n%s\nwant fail, for\n%s", v.Status, strings.Join(v.Reasons, "\n"), strings.Join(c.reasons, "\n"))
			}
			s.Volume = nil
			if v := judge(s, 100, lagRule{}); v.Status != c.today {
				t.Errorf("without the bytes: %+v, want %s", v, c.today)
			}
		})
	}
}

// private is one of st's own fields: a producer fills them, and a test of this package has none.
func private[T any](st *replay.Stats, field string) *T {
	return (*T)(reflect.ValueOf(st).Elem().FieldByName(field).Addr().UnsafePointer())
}

// A finished step has the counts of its window's seconds, also when nothing was sent, and how far behind
// a sender was at the window's end. run.json leaves out what wasn't behind, and the counts only where a
// step has none: in an older folder.
func TestAnalyzeStepHasVolume(t *testing.T) {
	e := &engine{cfg: &config.Config{}}
	from := windowStart.Unix()
	step := func(st *replay.Stats) (Step, string) {
		s := Step{WindowStart: windowStart, WindowEnd: windowStart.Add(20 * time.Second)}
		e.analyzeStep(&s, nil, nil, st, nil)
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		return s, string(b)
	}
	// has checks which of the new names run.json has.
	has := func(name, js string, want ...string) {
		t.Helper()
		for _, key := range []string{`"volume":`, `"behind_ms":`, `"behind_topic":`, `"one_size":`} {
			if got := strings.Contains(js, key); got != slices.ContainsFunc(want, func(w string) bool { return strings.HasPrefix(w, key) }) {
				t.Errorf("%s: %s in run.json: %v; want only %q in\n%s", name, key, got, want, js)
			}
		}
		for _, w := range want {
			if !strings.Contains(js, w) {
				t.Errorf("%s: no %s in run.json:\n%s", name, w, js)
			}
		}
	}

	s, js := step(replay.NewStats())
	if !reflect.DeepEqual(s.Volume, &replay.Volume{}) {
		t.Errorf("nothing counted: volume %+v, want one of zeros", s.Volume)
	}
	has("nothing counted", js, `"volume":{"sent":{"records":0,"bytes":0}`)

	st := replay.NewStats()
	// As a run's: a second counts once its records can't be read back in time any more. The window's last one
	// does by now.
	st.Reads(replay.NewJoiner(func(time.Time, time.Duration) {}), 100*time.Millisecond)
	for i, n := range map[int64]int64{-1: 1000, 0: 1, 19: 20, 20: 3000} {
		(*private[map[int64]*replay.SendSecond](st, "secs"))[from+i] = &replay.SendSecond{Unix: from + i, Sent: n, Bytes: 100 * n}
	}
	behind := *private[map[int64]replay.Behind](st, "behind")
	behind[from], behind[from+19] = replay.Behind{Topic: "orders", By: time.Minute}, replay.Behind{Topic: "orders", By: time.Minute}
	behind[from+20] = replay.Behind{Topic: "payments-docs", By: 2500 * time.Millisecond}
	s, js = step(st)
	if want := (replay.Count{Records: 21, Bytes: 2100}); s.Volume == nil || s.Volume.Sent != want {
		t.Errorf("volume %+v, want %+v sent", s.Volume, want)
	}
	if s.Send.BehindMs != 2500 || s.Send.BehindTopic != "payments-docs" || s.Send.OneSize {
		t.Errorf("%v ms behind on %q, one size %v; want 2500 on payments-docs, and false", s.Send.BehindMs, s.Send.BehindTopic, s.Send.OneSize)
	}
	has("behind", js, `"volume":{"sent":{"records":21,"bytes":2100}`, `"behind_ms":2500,`, `"behind_topic":"payments-docs"`)

	*private[int64](st, "smallest"), *private[int64](st, "largest") = 100, 100
	if s, js = step(st); !s.Send.OneSize {
		t.Error("all records had 100 bytes, and one size is false")
	}
	has("one size", js, `"volume":{"sent":{"records":21,"bytes":2100}`, `"behind_ms":2500,`, `"behind_topic":"payments-docs"`, `"one_size":true`)

	b, err := json.Marshal(Step{})
	if err != nil {
		t.Fatal(err)
	}
	has("an older step", string(b))
}

// The run's notes say how bytes are judged, right after how a step passes. Without a ladder there is no step.
func TestBytesNote(t *testing.T) {
	const at100 = "Bytes are judged too, because a few large records can hold most of them. A step doesn't pass when over 1% of its bytes were sent more than 1 s late, or didn't arrive within 1 s of their send, and that is a larger share than of its records; the limits on records judge the rest. The largest of those records is left out of the bytes, so a single record never fails these two checks. A step also fails when, at the window's end, a partition is behind by more than 1 s plus 1% of the window because the cluster hadn't acknowledged what was sent before; that isn't judged when all records have one size. A burst of large records can need more than 1 s to arrive on a healthy cluster that is far away or behind a slow link: a thresholds.p99Ms above 1000 raises the limit on arriving, for every record. The one on sending stays at 1 s."
	above := func(p99Ms, seconds string) string {
		return strings.NewReplacer("within 1 s of their send", "within "+seconds+" s of their send", "can need more than 1 s to", "can need more than "+seconds+" s to",
			"p99Ms above 1000", "p99Ms above "+p99Ms).Replace(at100)
	}
	// From here on a record of the window's end can still arrive in time when the step is judged.
	leavesOut := func(p99Ms, seconds, last string) string {
		const both = " never fails these two checks."
		return strings.Replace(above(p99Ms, seconds), both, both+" With a thresholds.p99Ms of "+p99Ms+" they leave out what was sent in about the last "+last+
			" s of a window: it can still arrive in time when the step is judged, 4.2 s after the window.", 1)
	}
	at2000, at30000 := above("2000", "2"), leavesOut("30000", "30", "26")
	for p99Ms, want := range map[float64]string{100: at100, 1000: at100, 1500: above("1500", "1.5"), 2000: at2000, 4200: above("4200", "4.2"),
		4300: leavesOut("4300", "4.3", "1"), 30_000: at30000} {
		if got := bytesNote(p99Ms, 4200*time.Millisecond); got != want {
			t.Errorf("p99Ms %g:\n%s\nwant\n%s", p99Ms, got, want)
		}
	}

	clusterShows(t, always(poll(0, all3, fullISR...)))
	opens(t, func(e *engine, ctx context.Context) (*session, error) {
		s := loadSession(ctx, e, &loadOnly{})
		if e.cfg.KeepUpOn() {
			s.rp = steps{}
		}
		return s, nil
	})
	for _, c := range []struct {
		name, test string
		p99Ms      float64
		want       string // "": none
	}{{"a ladder", "keep-up", 100, at100}, {"a ladder, with a p99Ms over 1 s", "keep-up", 2000, at2000},
		{"a ladder, with a p99Ms of 30 s", "keep-up", 30_000, at30000}, {"no ladder", "broker-loss", 100, ""}} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := aloneEngine(io.Discard, Options{})
				e.cfg.WithTests([]string{c.test})
				e.cfg.Thresholds.P99Ms = &c.p99Ms
				refine := 0
				e.cfg.Tests.KeepUp.Multiples, e.cfg.Tests.KeepUp.RefineSteps = []float64{1}, &refine
				e.replay = &replayPlan{}
				e.mirror(t.Context())
				i := slices.IndexFunc(e.r.Notes, func(n string) bool { return strings.HasPrefix(n, "Bytes are judged too") })
				switch {
				case c.want == "" && (i >= 0 || !slices.Contains(e.r.Notes, noLadderNote)):
					t.Errorf("notes %q; want the one on a run without a ladder, and none on bytes", e.r.Notes)
				case c.want != "" && (i < 1 || e.r.Notes[i] != c.want || !strings.HasPrefix(e.r.Notes[i-1], "A step passes when ")):
					t.Errorf("notes %q; want\n%s\nright after the one on how a step passes", e.r.Notes, c.want)
				}
			})
		})
	}
}
