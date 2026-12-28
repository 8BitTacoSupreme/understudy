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

// firstRecords is the stamps of the first records in each of topic's ranges that has two or more.
func (l fakeLog) firstRecords(topic string, rs replay.Ranges) map[part][]time.Time {
	first := map[part][]time.Time{}
	for p, r := range rs[topic] {
		if r.End-r.Start >= 2 {
			first[part{topic, p}] = l[p][r.Start:min(r.End, r.Start+fewRecords)]
		}
	}
	return first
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
