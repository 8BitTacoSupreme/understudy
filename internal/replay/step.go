package replay

import (
	"cmp"
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// sendEarly: a record due within this is sent now rather than slept for, because a
// shorter sleep is mostly scheduler wake-up latency. Send delays are measured against the
// schedule either way.
const sendEarly = time.Millisecond

// Replayer replays the approved routes, one keep-up step at a time.
type Replayer struct {
	// Source reaches the cluster the window is read from (kconn.Opts).
	Source []kgo.Opt
	Ranges Ranges
	Routes []Route
	// Window has From, Length and Loop; Step sets the multiple.
	Window   Schedule
	Producer *Producer

	readerConnects atomic.Int64
	passes         int64 // passes of earlier steps: a pass's copy number is passes + its pass
	// Tests only: readAheadBytes replaces the reader's budget when set, and passStarted
	// runs when a partition's sender takes its first record of a pass, with the bytes
	// already read ahead for it.
	readAheadBytes int64
	passStarted    func(topic string, p int32, pass int, ready int64)
	// passRead, when set (tests only), runs as a pass starts being read, with how many
	// earlier passes still have a sender running.
	passRead func(pass, sending int)
}

// ReaderConnects is how many broker connections the replay reader has opened so far: its
// load on the source cluster, which may be the cluster under test.
func (r *Replayer) ReaderConnects() int64 { return r.readerConnects.Load() }

// Step replays the window at multiple for step, starting now. Each source partition has
// its own sender, which keeps the partition's log order and sends each record when the
// schedule says. Sending stops when the step ends; records the producer still holds are
// acked after it. Step returns the reader's error, if any.
func (r *Replayer) Step(ctx context.Context, multiple float64, step time.Duration) error {
	return r.StepUntil(ctx, context.Background(), multiple, step)
}

// StepUntil is Step, but the step also ends when until does: the senders stop and the
// reader returns nil, as at the step's deadline. ctx stays the producer's, so records
// already handed to it are still sent and acked.
func (r *Replayer) StepUntil(ctx, until context.Context, multiple float64, step time.Duration) error {
	return r.stepUntil(ctx, until, multiple, step, Conditions{}, nil, nil)
}

// StepWith is Step under c: keep-up's call, the only one with conditions (Ruling R1). It
// returns the call's start, the passes it planned and each event as it ran.
func (r *Replayer) StepWith(ctx context.Context, multiple float64, step time.Duration, c Conditions) (Ran, error) {
	var ran Ran
	t := &tally{n: make([]int64, len(c.Events))}
	err := r.stepUntil(ctx, context.Background(), multiple, step, c, &ran, t)
	ran.Events = realized(ran.Started, c.Events, t.n) // every sender is done: stepUntil waits for them
	return ran, err
}

// PassLength is one pass's step time at multiple under c: r.Window, with c's Timeline, at
// multiple.
func (r *Replayer) PassLength(multiple float64, c Conditions) time.Duration {
	s := r.Window
	s.Multiple, s.Timeline = multiple, NewTimeline(c.Events)
	return s.PassLength()
}

// stepUntil is StepUntil under c. When ran isn't nil it gets the call's start and passes;
// when counts isn't nil, each sender adds its events' records to it once it is done.
func (r *Replayer) stepUntil(ctx, until context.Context, multiple float64, step time.Duration, c Conditions, ran *Ran, counts *tally) error {
	s := r.Window
	s.Multiple = multiple
	s.Timeline, s.JitterMax = NewTimeline(c.Events), c.Jitter.Max
	if c.Once {
		s.Loop = false
	}
	if err := s.Check(step); err != nil {
		return err
	}
	read := Ranges{}
	for _, rt := range r.Routes {
		read[rt.Source] = map[int32]Range{}
		for p, rg := range r.Ranges[rt.Source] {
			if rg.End > rg.Start {
				read[rt.Source][p] = rg
			}
		}
	}
	rd, err := newReader(r.Source, read, cmp.Or(r.readAheadBytes, readAheadBytes), &r.readerConnects)
	if err != nil {
		return err
	}
	defer rd.close()
	rd.passStarted = r.passStarted
	start := time.Now()
	end := start.Add(step)
	if ran != nil {
		ran.Started = start
		ran.Passes = s.Passes(step)
	}
	sctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	defer context.AfterFunc(until, cancel)()
	clocks := map[string]map[int32]*PartitionClock{}
	base := r.passes
	r.passes += int64(s.Passes(step))
	// Each pass is read as soon as the one before it has been read, while that one is still
	// being sent, so its first records are waiting when they're due. Read after the previous
	// pass was sent, they came one fetch late: a send-delay spike at every pass boundary. A
	// partition's sender starts a pass once its sender for the previous pass is done, which
	// keeps the partition's order. At most two passes are held (readAheadBytes splits over
	// two): a pass is read once the senders two passes back are done.
	var wg sync.WaitGroup
	defer wg.Wait()
	var prev, older map[string]map[int32]chan struct{} // closed when that sender's pass is done
	var dones []map[string]map[int32]chan struct{}     // every pass's, for passRead
	for pass := 0; pass < s.Passes(step) && sctx.Err() == nil; pass++ {
		if !allDone(sctx, older) {
			break // the step ended
		}
		out := map[string]map[int32]chan *kgo.Record{}
		done := map[string]map[int32]chan struct{}{}
		for _, rt := range r.Routes {
			out[rt.Source] = map[int32]chan *kgo.Record{}
			done[rt.Source] = map[int32]chan struct{}{}
			if clocks[rt.Source] == nil {
				clocks[rt.Source] = map[int32]*PartitionClock{}
			}
			for p := range read[rt.Source] {
				if clocks[rt.Source][p] == nil {
					clocks[rt.Source][p] = &PartitionClock{}
				}
				ch := make(chan *kgo.Record) // the read-ahead is the reader's queue, counted in bytes
				out[rt.Source][p] = ch
				d := make(chan struct{})
				done[rt.Source][p] = d
				wg.Add(1)
				go func(rt Route, p int32, clock *PartitionClock, ch <-chan *kgo.Record, pass int, after <-chan struct{}, d chan struct{}) {
					defer wg.Done()
					defer close(d)
					if after != nil {
						<-after
					}
					k := newShaper(s, c, rt.Source, p, pass)
					// Each event's records, counted here and added up once, below: no per-record lock (R19).
					held := make([]int64, len(c.Events))
					r.Producer.sendPass(ctx, sctx, start, end, &k, clock, ch, rt, base+int64(pass), held)
					if counts != nil {
						counts.add(held)
					}
				}(rt, p, clocks[rt.Source][p], ch, pass, prev[rt.Source][p], d)
			}
		}
		if r.passRead != nil {
			r.passRead(pass, sending(dones))
			dones = append(dones, done)
		}
		if err := rd.pass(sctx, pass, out); err != nil {
			return err
		}
		older, prev = prev, done
	}
	return nil
}

// sendPass sends one partition's pass from ch, each record when k has it due, and adds to held
// each event's records, without those too large to send.
func (p *Producer) sendPass(ctx, step context.Context, start, end time.Time, k *shaper, clock *PartitionClock,
	ch <-chan *kgo.Record, rt Route, copy int64, held []int64) {
	for rec := range ch { // past the step: drain until the reader stops
		due, ev := k.sendTime(start, clock, rec.Timestamp, rec.Offset)
		if ev >= 0 && due.Before(end) && batchSize(rec) <= p.batchBytes {
			held[ev]++
		}
		p.sendAt(ctx, step, end, rec, rt, due, copy)
	}
}

// sendAt sends rec when due, unless the step (which ends at end) is over by then.
func (p *Producer) sendAt(ctx, step context.Context, end time.Time, rec *kgo.Record, rt Route, due time.Time, copy int64) {
	if !due.Before(end) || step.Err() != nil {
		p.pastEnd.Add(1)
		return
	}
	p.stats.scheduled(due)
	if wait := time.Until(due); wait > sendEarly {
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-step.Done():
			t.Stop()
			p.pastEnd.Add(1)
			return
		}
	}
	p.Send(ctx, rec, rt, due, copy)
}

// sending counts the passes with a sender still running (for passRead).
func sending(dones []map[string]map[int32]chan struct{}) int {
	n := 0
	for _, done := range dones {
		open := false
		for _, ps := range done {
			for _, d := range ps {
				select {
				case <-d:
				default:
					open = true
				}
			}
		}
		if open {
			n++
		}
	}
	return n
}

// allDone waits until every channel in done is closed, and reports false if ctx ends first.
func allDone(ctx context.Context, done map[string]map[int32]chan struct{}) bool {
	for _, ps := range done {
		for _, d := range ps {
			select {
			case <-d:
			case <-ctx.Done():
				return false
			}
		}
	}
	return true
}

func sortSeconds(s []SendSecond) { sort.Slice(s, func(i, j int) bool { return s[i].Unix < s[j].Unix }) }
