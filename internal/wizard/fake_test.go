package wizard

import (
	"context"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// fakeCluster is one broker, b1, and no topic. Its ID is MkU3.
func fakeCluster() *cluster {
	return &cluster{
		id:      "MkU3",
		brokers: []kadmin.Broker{{ID: 1, Host: "b1.example.net", Port: 9092}},
		topics:  map[string]topic{},
		close:   func() {},
	}
}

// connectTo is an Options.connect that reaches c, whatever the answers were.
func connectTo(c *cluster) func(context.Context, *config.Cluster, func(string) string) (*cluster, error) {
	return func(context.Context, *config.Cluster, func(string) string) (*cluster, error) { return c, nil }
}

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

// clusterOf is fakeCluster with logs as its topics: RF 3, seven days of retention, and every right.
func clusterOf(logs map[string]fakeLog) *cluster {
	c := fakeCluster()
	for name, l := range logs {
		c.topics[name] = topic{partitions: len(l), rf: 3}
	}
	type list = func(context.Context, ...string) (kadm.ListedOffsets, error)
	each := func(answer func(name string) kadm.ListedOffsets) list {
		return func(_ context.Context, topics ...string) (kadm.ListedOffsets, error) {
			all := kadm.ListedOffsets{}
			for _, name := range topics {
				maps.Copy(all, answer(name))
			}
			return all, nil
		}
	}
	after := func(ms int64) list {
		return each(func(name string) kadm.ListedOffsets { return logs[name].at(name, ms) })
	}
	c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
		return after(ms)(ctx, topics...)
	}
	c.starts, c.ends = after(0), after(math.MaxInt64) // every log here starts at 0
	c.newest = each(func(name string) kadm.ListedOffsets {
		newest := logs[name].at(name, math.MaxInt64)
		for p, stamps := range logs[name] {
			if o := newest[name][int32(p)]; len(stamps) > 0 {
				o.Timestamp = slices.MaxFunc(stamps, time.Time.Compare).UnixMilli()
				newest[name][int32(p)] = o
			}
		}
		return newest
	})
	c.configs = func(context.Context, string) (map[string]string, error) {
		return map[string]string{"cleanup.policy": "delete", "retention.ms": "604800000", "retention.bytes": "-1",
			"message.timestamp.type": "CreateTime"}, nil
	}
	c.rights = func(context.Context, string) ([]kadm.ACLOperation, error) {
		return []kadm.ACLOperation{kadm.OpRead, kadm.OpWrite, kadm.OpDescribe}, nil
	}
	c.groups = func(context.Context) (bool, error) { return true, nil }
	c.sizes = func(context.Context, ...string) map[part]int64 { return nil }
	c.firstRecords = func(_ context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
		first := map[part][]time.Time{}
		for name := range rs {
			maps.Copy(first, logs[name].firstRecords(name, rs))
		}
		return first, nil
	}
	c.window = func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error) {
		start, _ := after(from.UnixMilli())(ctx, topics...)
		end, _ := after(to.UnixMilli())(ctx, topics...)
		rs := replay.Ranges{}
		start.Each(func(o kadm.ListedOffset) {
			if rs[o.Topic] == nil {
				rs[o.Topic] = map[int32]replay.Range{}
			}
			rs[o.Topic][o.Partition] = replay.Range{Start: o.Offset, End: max(end[o.Topic][o.Partition].Offset, o.Offset)}
		})
		return rs, nil, nil
	}
	return c
}

// evenly is n stamps for each of the buckets from from to to, spread over the bucket.
func evenly(from, to time.Time, n int) []time.Time {
	var stamps []time.Time
	for t := from; t.Before(to); t = t.Add(bucket) {
		for k := range n {
			stamps = append(stamps, t.Add(time.Duration(k)*bucket/time.Duration(n)))
		}
	}
	return stamps
}

// busyNight is two partitions with 5 records a bucket each for the 48 hours before noon, and 25 in
// the four from sampleStart, 2026-11-30T21:00:00Z: that window holds 200.
func busyNight() fakeLog {
	end := sampleStart.Add(windowLength)
	one := slices.Concat(evenly(noon.Add(-48*time.Hour), sampleStart, 5), evenly(sampleStart, end, 25), evenly(end, noon, 5))
	return fakeLog{one, one}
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
