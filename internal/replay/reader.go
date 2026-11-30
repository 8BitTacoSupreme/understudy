package replay

import (
	"context"
	"errors"
	"fmt"
	"sort"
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
// in log order. It closes every channel when it returns.
func readPass(ctx context.Context, brokers []string, rs Ranges, out map[string]map[int32]chan *kgo.Record) error {
	defer func() {
		for _, ps := range out {
			for _, ch := range ps {
				close(ch)
			}
		}
	}()
	offsets := map[string]map[int32]kgo.Offset{}
	remaining := 0
	for t, ps := range rs {
		for p, r := range ps {
			if r.End > r.Start && out[t][p] != nil {
				if offsets[t] == nil {
					offsets[t] = map[int32]kgo.Offset{}
				}
				offsets[t][p] = kgo.NewOffset().At(r.Start)
				remaining++
			}
		}
	}
	if remaining == 0 {
		return nil
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("understudy-replay-reader"),
		kgo.ConsumePartitions(offsets), kgo.FetchIsolationLevel(kgo.ReadUncommitted()))
	if err != nil {
		return err
	}
	defer cl.Close()
	done := map[string]map[int32]bool{}
	for remaining > 0 {
		pctx, cancel := context.WithTimeout(ctx, stuckAfter)
		fs := cl.PollFetches(pctx)
		timedOut := pctx.Err() != nil && ctx.Err() == nil
		cancel()
		if ctx.Err() != nil {
			return nil // the step ended
		}
		if timedOut {
			return fmt.Errorf("replay reader: no progress for %v with %d partitions short of the window's end", stuckAfter, remaining)
		}
		for _, fe := range fs.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) && !errors.Is(fe.Err, context.Canceled) {
				return fmt.Errorf("replay reader: %s[%d]: %w", fe.Topic, fe.Partition, fe.Err)
			}
		}
		var stop error
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if stop != nil || done[fp.Topic][fp.Partition] {
				return
			}
			end := rs[fp.Topic][fp.Partition].End
			for _, r := range fp.Records {
				if r.Offset >= end {
					break // fetched past the window
				}
				select {
				case out[fp.Topic][fp.Partition] <- r:
				case <-ctx.Done():
					stop = ctx.Err()
					return
				}
			}
			if n := len(fp.Records); n > 0 && fp.Records[n-1].Offset >= end-1 {
				if done[fp.Topic] == nil {
					done[fp.Topic] = map[int32]bool{}
				}
				done[fp.Topic][fp.Partition] = true
				cl.PauseFetchPartitions(map[string][]int32{fp.Topic: {fp.Partition}})
				remaining--
			}
		})
		if stop != nil {
			return nil // the step ended mid-pass
		}
	}
	return nil
}
