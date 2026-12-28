// Package wizard is `understudy init`: it asks about a cluster and its topics, finds the topics'
// busiest window, and writes understudy.yaml. It only reads the cluster.
package wizard

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

const bucket = 5 * time.Minute       // the grid the search counts on, in UTC
const callTimeout = 30 * time.Second // one boundary's answer

// offsetsAt is each partition's first offset stamped at or after ms, or its end offset.
type offsetsAt func(ctx context.Context, ms int64) (kadm.ListedOffsets, error)

type part struct {
	topic string
	p     int32
}

func (p part) String() string { return fmt.Sprintf("%s[%d]", p.topic, p.p) }

// grid is the offsets at each boundary of a range: at[i][j] is parts[j]'s at start + i×bucket.
type grid struct {
	start time.Time
	parts []part
	at    [][]int64
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// sample asks for the offsets at every boundary from start to end, both on the grid, one call at a
// time. It stops at the first answer that can't be trusted. tenth is told at each tenth of the calls.
func sample(ctx context.Context, list offsetsAt, parts []part, start, end time.Time, tenth func(done, calls int)) (*grid, error) {
	g := &grid{start: start, parts: parts}
	calls := int(end.Sub(start)/bucket) + 1
	var last kadm.ListedOffsets // the answer for the boundary before
	for done := 1; done <= calls; done++ {
		t := start.Add(time.Duration(done-1) * bucket)
		cctx, cancel := context.WithTimeout(ctx, callTimeout)
		got, err := list(cctx, t.UnixMilli())
		cancel()
		if err != nil {
			return nil, fmt.Errorf("offsets at %s: %w", stamp(t), err)
		}
		row := make([]int64, len(parts))
		for j, p := range parts {
			o, ok := got.Lookup(p.topic, p.p)
			switch {
			case !ok:
				// kadm gives a topic's own error, such as a deleted topic's, under partition -1.
				if all, _ := got.Lookup(p.topic, -1); all.Err != nil {
					return nil, fmt.Errorf("offsets at %s: %s: %w", stamp(t), p.topic, all.Err)
				}
				return nil, fmt.Errorf("offsets at %s: no answer for %s", stamp(t), p)
			case o.Err != nil:
				return nil, fmt.Errorf("offsets at %s: %s: %w", stamp(t), p, o.Err)
			case done > 1 && o.Offset < g.at[done-2][j]:
				// A record that arrived between kadm's two requests made the end of the log before too high.
				if was, _ := last.Lookup(p.topic, p.p); was.Timestamp != -1 || o.Timestamp == -1 {
					return nil, fmt.Errorf("offsets at %s: %s went back from %d to %d", stamp(t), p, g.at[done-2][j], o.Offset)
				}
				// Such a record can't lower the boundary two before: below it, the log was cut back.
				if done > 2 && o.Offset < g.at[done-3][j] {
					return nil, fmt.Errorf("offsets at %s: %s went back from %d to %d", stamp(t), p, g.at[done-3][j], o.Offset)
				}
				g.at[done-2][j] = o.Offset
			}
			row[j] = o.Offset
		}
		g.at, last = append(g.at, row), got
		if done*10/calls > (done-1)*10/calls {
			tenth(done, calls)
		}
	}
	return g, nil
}
