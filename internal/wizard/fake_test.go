package wizard

import (
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// fakeLog is a topic's partitions, each its records' stamps in log order. at answers as a broker
// does: the first record in log order stamped at or after ms, else the end offset with -1.
type fakeLog [][]time.Time

func (l fakeLog) at(topic string, ms int64) kadm.ListedOffsets {
	ps := map[int32]kadm.ListedOffset{}
	for p, stamps := range l {
		o := kadm.ListedOffset{Topic: topic, Partition: int32(p), Timestamp: -1, Offset: int64(len(stamps))}
		if i := slices.IndexFunc(stamps, func(t time.Time) bool { return t.UnixMilli() >= ms }); i >= 0 {
			o.Timestamp, o.Offset = stamps[i].UnixMilli(), int64(i)
		}
		ps[int32(p)] = o
	}
	return kadm.ListedOffsets{topic: ps}
}

// firstTwo is the stamps of the first two records in each of topic's ranges that has two.
func (l fakeLog) firstTwo(topic string, rs replay.Ranges) map[part][2]time.Time {
	two := map[part][2]time.Time{}
	for p, r := range rs[topic] {
		if r.End-r.Start >= 2 {
			two[part{topic, p}] = [2]time.Time{l[p][r.Start], l[p][r.Start+1]}
		}
	}
	return two
}

// gridOf is a grid of one partition, orders[0], with counts records in its buckets.
func gridOf(start time.Time, counts ...int64) *grid {
	g := &grid{start: start, parts: ordersParts[:1], at: [][]int64{{0}}}
	var end int64
	for _, n := range counts {
		end += n
		g.at = append(g.at, []int64{end})
	}
	return g
}
