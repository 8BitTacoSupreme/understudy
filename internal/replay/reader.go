package replay

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// readAhead is how many records each partition holds in memory ahead of its schedule.
// Payloads never touch disk (ADR-0004), so this bounds memory: partitions × readAhead ×
// record size.
const readAhead = 4096

// stuckAfter fails a pass whose reader makes no progress for this long: a window that
// ends on a transaction marker, or a source that became unreachable.
const stuckAfter = 30 * time.Second

// Range is one partition's part of the window: offsets [Start, End).
type Range struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// Ranges is the window per topic and partition.
type Ranges map[string]map[int32]Range

// Offsets is the number of offsets in the window: the record count, unless compaction
// or transaction markers left gaps.
func (rs Ranges) Offsets() int64 {
	var n int64
	for _, ps := range rs {
		for _, r := range ps {
			n += r.End - r.Start
		}
	}
	return n
}

// WindowOffsets finds the offsets that hold [from, to) in each topic: from the first
// record at or after from, up to but not including the first at or after to. The notes
// say where retention may have deleted the start of the window.
func WindowOffsets(ctx context.Context, adm *kadm.Client, topics []string, from, to time.Time) (Ranges, []string, error) {
	start, err := adm.ListOffsetsAfterMilli(ctx, from.UnixMilli(), topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("offsets at window start: %w", err)
	}
	end, err := adm.ListOffsetsAfterMilli(ctx, to.UnixMilli(), topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("offsets at window end: %w", err)
	}
	logStart, err := adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("log start offsets: %w", err)
	}
	rs, notes := Ranges{}, []string(nil)
	for _, t := range topics {
		ps, ok := start[t]
		if !ok {
			return nil, nil, fmt.Errorf("topic %s: not found", t)
		}
		rs[t] = map[int32]Range{}
		for p, s := range ps {
			e := end[t][p]
			if s.Err != nil || e.Err != nil {
				return nil, nil, fmt.Errorf("topic %s partition %d: %v", t, p, errors.Join(s.Err, e.Err))
			}
			r := Range{Start: s.Offset, End: max(e.Offset, s.Offset)}
			rs[t][p] = r
			if ls := logStart[t][p]; ls.Offset > 0 && r.Start == ls.Offset && r.End > r.Start {
				notes = append(notes, fmt.Sprintf("%s[%d]: the window starts at the oldest record still kept (offset %d): retention may have deleted its beginning", t, p, ls.Offset))
			}
		}
	}
	sort.Strings(notes)
	return rs, notes, nil
}

// readPass reads one pass of the window and sends each record to its partition's channel,
// in log order. It closes every channel when it returns. Each partition has its own reader,
// so a partition whose channel is full (its sender waiting for the schedule) never holds
// up another: one shared reader blocked like that and starved the rest.
func readPass(ctx context.Context, brokers []string, rs Ranges, out map[string]map[int32]chan *kgo.Record) error {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	for t, ps := range out {
		for p, ch := range ps {
			wg.Add(1)
			go func(t string, p int32, rg Range, ch chan *kgo.Record) {
				defer wg.Done()
				defer close(ch)
				if rg.End <= rg.Start {
					return
				}
				if err := readPartition(ctx, brokers, t, p, rg, ch); err != nil {
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
				}
			}(t, p, rs[t][p], ch)
		}
	}
	wg.Wait()
	return first
}

// readPartition reads one partition's part of the window into ch, in log order.
func readPartition(ctx context.Context, brokers []string, topic string, p int32, rg Range, ch chan<- *kgo.Record) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("understudy-replay-reader"),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {p: kgo.NewOffset().At(rg.Start)}}),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()))
	if err != nil {
		return err
	}
	defer cl.Close()
	for {
		pctx, cancel := context.WithTimeout(ctx, stuckAfter)
		fs := cl.PollFetches(pctx)
		timedOut := pctx.Err() != nil && ctx.Err() == nil
		cancel()
		if ctx.Err() != nil {
			return nil // the step ended
		}
		if timedOut {
			return fmt.Errorf("replay reader: %s[%d] made no progress for %v, short of the window's end at offset %d", topic, p, stuckAfter, rg.End)
		}
		for _, fe := range fs.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) && !errors.Is(fe.Err, context.Canceled) {
				return fmt.Errorf("replay reader: %s[%d]: %w", fe.Topic, fe.Partition, fe.Err)
			}
		}
		done := false
		for _, rec := range fs.Records() {
			if rec.Offset >= rg.End {
				done = true // fetched past the window
				break
			}
			select {
			case ch <- rec:
			case <-ctx.Done():
				return nil // the step ended mid-pass
			}
			if rec.Offset >= rg.End-1 {
				done = true
				break
			}
		}
		if done {
			return nil
		}
	}
}
