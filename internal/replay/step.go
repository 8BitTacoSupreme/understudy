package replay

import (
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
	SourceBrokers []string
	Ranges        Ranges
	Routes        []Route
	// Window has From, Length and Loop; Step sets the multiple.
	Window   Schedule
	Producer *Producer

	readerConnects atomic.Int64
	// passStarted, when set (tests only), runs as a partition's sender starts a pass, with
	// how many of the pass's records were already read and waiting for it.
	passStarted func(topic string, p int32, pass, ready int)
}

// ReaderConnects is how many broker connections the replay reader has opened so far: its
// load on the source cluster, which may be the cluster under test.
func (r *Replayer) ReaderConnects() int64 { return r.readerConnects.Load() }

// Step replays the window at multiple for step, starting now. Each source partition has
// its own sender, which keeps the partition's log order and sends each record when the
// schedule says. Sending stops when the step ends; records the producer still holds are
// acked after it. Step returns the reader's error, if any.
func (r *Replayer) Step(ctx context.Context, multiple float64, step time.Duration) error {
	s := r.Window
	s.Multiple = multiple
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
	rd, err := newReader(r.SourceBrokers, read, &r.readerConnects)
	if err != nil {
		return err
	}
	defer rd.close()
	start := time.Now()
	end := start.Add(step)
	sctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	clocks := map[string]map[int32]*PartitionClock{}
	// Each pass is read as soon as the one before it has been read, while that one is still
	// being sent, so its first records are waiting when they're due. Read after the previous
	// pass was sent, they came one fetch late: a send-delay spike at every pass boundary. A
	// partition's sender starts a pass once its sender for the previous pass is done, which
	// keeps the partition's order.
	var wg sync.WaitGroup
	defer wg.Wait()
	var prev map[string]map[int32]chan struct{} // closed when that sender's pass is done
	for pass := 0; pass < s.Passes(step) && sctx.Err() == nil; pass++ {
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
				ch := make(chan *kgo.Record, readAhead)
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
					if r.passStarted != nil {
						r.passStarted(rt.Source, p, pass, len(ch))
					}
					for rec := range ch {
						due := start.Add(clock.Next(s.At(rec.Timestamp, pass)))
						if !due.Before(end) || sctx.Err() != nil {
							continue // past the step: drain until the reader stops
						}
						r.Producer.stats.scheduled(due)
						if wait := time.Until(due); wait > sendEarly {
							t := time.NewTimer(wait)
							select {
							case <-t.C:
							case <-sctx.Done():
								t.Stop()
								continue
							}
						}
						r.Producer.Send(ctx, rec, rt, due)
					}
				}(rt, p, clocks[rt.Source][p], ch, pass, prev[rt.Source][p], d)
			}
		}
		if err := rd.pass(sctx, out); err != nil {
			return err
		}
		prev = done
	}
	return nil
}

func sortSeconds(s []SendSecond) { sort.Slice(s, func(i, j int) bool { return s[i].Unix < s[j].Unix }) }
