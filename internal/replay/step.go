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
	for pass := 0; pass < s.Passes(step) && sctx.Err() == nil; pass++ {
		out := map[string]map[int32]chan *kgo.Record{}
		var wg sync.WaitGroup
		for _, rt := range r.Routes {
			out[rt.Source] = map[int32]chan *kgo.Record{}
			if clocks[rt.Source] == nil {
				clocks[rt.Source] = map[int32]*PartitionClock{}
			}
			for p := range read[rt.Source] {
				if clocks[rt.Source][p] == nil {
					clocks[rt.Source][p] = &PartitionClock{}
				}
				ch := make(chan *kgo.Record, readAhead)
				out[rt.Source][p] = ch
				wg.Add(1)
				go func(rt Route, clock *PartitionClock, ch <-chan *kgo.Record, pass int) {
					defer wg.Done()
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
				}(rt, clocks[rt.Source][p], ch, pass)
			}
		}
		err := rd.pass(sctx, out)
		wg.Wait()
		if err != nil {
			return err
		}
	}
	return nil
}

func sortSeconds(s []SendSecond) { sort.Slice(s, func(i, j int) bool { return s[i].Unix < s[j].Unix }) }
