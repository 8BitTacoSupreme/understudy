package wizard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/kconn"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

const (
	dialTimeout = 20 * time.Second // preflight's
	readTimeout = 20 * time.Second // for a window's first records
)

type topic struct {
	partitions, rf int
	internal       bool // the broker says so
}

// readAt is one of the ranges that readFirst was asked for: two that start at the same offset can hold
// different records.
type readAt struct {
	part
	replay.Range
}

// stored is records and their bytes as a broker holds them, the batches' headers included.
type stored struct{ bytes, records int64 }

// cluster is what init asks a cluster. It only reads.
type cluster struct {
	id                   string
	brokers              []kadmin.Broker
	topics               map[string]topic // every topic this user may describe
	offsetsAt            func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error)
	starts, ends, newest func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error)
	configs              func(ctx context.Context, topic string) (map[string]string, error)
	rights               func(ctx context.Context, topic string) ([]kadm.ACLOperation, error) // empty: unknown
	groups               func(ctx context.Context) (bool, error)                              // false: "not authorized" for a group of Understudy's
	sizes                func(ctx context.Context, topics ...string) map[part]int64           // each log's bytes, as far as the brokers say
	firstRecords         stamps
	heads                map[readAt]stored // what firstRecords has read
	window               func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error)
	close                func()
}

// dial connects to cl, and hears from every broker, because the search needs every leader (R11).
func dial(ctx context.Context, cl *config.Cluster, getenv func(string) string) (*cluster, error) {
	opts, err := kconn.Opts(cl, getenv)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cl.Bootstrap, err)
	}
	opts = append(opts, kgo.ClientID("understudy-init"))
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cl.Bootstrap, err)
	}
	// PLAIN sends the password, and a broker can put it in its own message, which is dropped then.
	// Every function of cluster needs this: any call can log in again, as after an idle connection.
	unquoted := func(err error) error {
		if cl.Security.SASL != nil && cl.Security.SASL.Mechanism == "PLAIN" {
			return withoutMessage(err)
		}
		return err
	}
	adm := kadm.NewClient(kc)
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	md, err := adm.Metadata(dctx)
	if err != nil && dctx.Err() != nil {
		err = fmt.Errorf("no answer in %d s: is that port open from here?", int(dialTimeout.Seconds()))
	}
	if err != nil {
		kc.Close()
		return nil, fmt.Errorf("%s: %w", cl.Bootstrap, unquoted(err))
	}
	if len(md.Brokers) == 0 { // c.groups asks the first of them
		kc.Close()
		return nil, fmt.Errorf("%s: the cluster lists no broker", cl.Bootstrap)
	}
	// Question 9 shows the ID and the hosts.
	if !printable(md.Cluster) {
		kc.Close()
		return nil, fmt.Errorf("%s: the cluster's ID, %q, holds a character that can't be printed", cl.Bootstrap, md.Cluster)
	}
	c := &cluster{id: md.Cluster, topics: map[string]topic{}, heads: map[readAt]stored{}, close: kc.Close}
	for _, b := range md.Brokers {
		if !printable(b.Host) {
			kc.Close()
			return nil, fmt.Errorf("%s: the host of broker %d, %q, holds a character that can't be printed", cl.Bootstrap, b.NodeID, b.Host)
		}
		id, err := clusterID(dctx, kc, b.NodeID)
		if err != nil {
			kc.Close()
			return nil, fmt.Errorf("broker %d (%s) didn't answer: %w", b.NodeID, address(b.Host, b.Port), unquoted(err))
		}
		// A test cluster cloned from production can still advertise production's addresses. The load
		// would go there, under the clone's approval.
		if id != nil && *id != md.Cluster {
			kc.Close()
			return nil, fmt.Errorf("broker %d (%s) is in cluster %q, but %s is in %q: the broker's advertised address leads to another cluster",
				b.NodeID, address(b.Host, b.Port), *id, cl.Bootstrap, md.Cluster)
		}
		c.brokers = append(c.brokers, kadmin.Broker{ID: b.NodeID, Host: b.Host, Port: b.Port})
	}
	for name, td := range md.Topics {
		t := topic{partitions: len(td.Partitions), internal: td.IsInternal}
		for _, p := range td.Partitions {
			t.rf = max(t.rf, len(p.Replicas))
		}
		c.topics[name] = t
	}

	listed := func(ask listing) listing {
		return func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
			offsets, err := ask(ctx, topics...)
			return offsets, unquoted(err)
		}
	}
	c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
		offsets, err := adm.ListOffsetsAfterMilli(ctx, ms, topics...)
		return offsets, unquoted(err)
	}
	c.starts, c.ends = listed(adm.ListStartOffsets), listed(adm.ListEndOffsets)
	c.newest = listed(func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
		versions, err := adm.ApiVersions(ctx)
		if err != nil {
			return nil, err
		}
		for _, v := range versions { // an older broker may answer with something else (R14)
			if most, _ := v.KeyMaxVersion(kmsg.ListOffsets.Int16()); most < 7 {
				return nil, fmt.Errorf("broker %d can't say a topic's newest time: it needs Kafka 3.0", v.NodeID)
			}
		}
		return adm.ListMaxTimestampOffsets(ctx, topics...)
	})
	// One topic a request, here and in rights: one that is refused fails the whole request.
	c.configs = func(ctx context.Context, topic string) (map[string]string, error) {
		rcs, err := adm.DescribeTopicConfigs(ctx, topic)
		if err != nil {
			return nil, unquoted(err)
		}
		rc, err := rcs.On(topic, nil)
		if err = errors.Join(err, rc.Err); err != nil {
			return nil, err
		}
		values := map[string]string{}
		for _, kv := range rc.Configs {
			values[kv.Key] = kv.MaybeValue()
		}
		return values, nil
	}
	c.rights = func(ctx context.Context, topic string) ([]kadm.ACLOperation, error) {
		md, err := adm.Metadata(kadm.WithAuthorizedOps(ctx), topic)
		if err != nil {
			return nil, unquoted(err)
		}
		return md.Topics[topic].AuthorizedOperations, md.Topics[topic].Err
	}
	c.groups = func(ctx context.Context) (bool, error) {
		// To a broker itself: kadm would look for the group's coordinator first, and a broker that is asked
		// for one creates __consumer_offsets when the cluster never had a group. Each checks the right first.
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = []string{config.OwnGroupPrefix + "init-check"}
		resp, err := kc.Broker(int(c.brokers[0].ID)).RetriableRequest(ctx, req)
		if err != nil {
			return false, unquoted(err)
		}
		return !slices.ContainsFunc(resp.(*kmsg.DescribeGroupsResponse).Groups, func(g kmsg.DescribeGroupsResponseGroup) bool {
			return g.ErrorCode == kerr.GroupAuthorizationFailed.Code
		}), nil
	}
	c.sizes = func(ctx context.Context, topics ...string) map[part]int64 {
		logs := kadm.TopicsSet{} // must not be empty: that means every log there is
		for _, name := range topics {
			for p := range c.topics[name].partitions {
				logs.Add(name, int32(p))
			}
		}
		dirs, _ := adm.DescribeAllLogDirs(ctx, logs) // a broker that refuses, as without DESCRIBE on the cluster, isn't in dirs
		sizes := map[part]int64{}
		dirs.Each(func(d kadm.DescribedLogDir) {
			d.Topics.Each(func(log kadm.DescribedLogDirPartition) {
				p := part{log.Topic, log.Partition}
				sizes[p] = max(sizes[p], log.Size) // the largest replica: one that catches up is smaller
			})
		})
		return sizes
	}
	c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
		first, err := readFirst(ctx, opts, rs, c.heads)
		return first, unquoted(err)
	}
	c.window = func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error) {
		rs, notes, err := replay.WindowOffsets(ctx, adm, topics, from, to)
		return rs, notes, unquoted(err)
	}
	return c, nil
}

// clusterID is the ID of the cluster that a listed broker itself says it is in, nil when it says none.
func clusterID(ctx context.Context, kc *kgo.Client, broker int32) (*string, error) {
	if _, err := kadmin.RTTFloor(ctx, kc, broker, 1); err != nil {
		return nil, err
	}
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{} // none: nil would ask for all
	// Without retries, which for a broker that is gone would take all of dial's time.
	resp, err := kc.Broker(int(broker)).Request(ctx, req)
	if err != nil {
		return nil, err
	}
	return resp.(*kmsg.MetadataResponse).ClusterID, nil
}

// withoutMessage is err without what a broker said. kgo writes the broker's message after the code's
// text, so what stands before it, the step that failed, is kept. An error without that text could
// hold the message anywhere, and only its code is left.
func withoutMessage(err error) error {
	code, ok := errors.AsType[*kerr.Error](err)
	if !ok {
		return err
	}
	before, _, found := strings.Cut(err.Error(), code.Error())
	if !found {
		return code
	}
	return fmt.Errorf("%s%w", before, code)
}

// batches is a hook that adds up the whole batches with a range's first fewRecords records: an answer has
// others behind them, which can be from hours after a window. It is for a mean, not for a sum: when one
// partition is done, the client can drop what it has of others, and what it reads again can count twice.
// In a compacted log, a range has fewer records than offsets, and batches from behind it can count too.
type batches struct {
	of   replay.Ranges
	mu   sync.Mutex // fetches from several brokers call the hook at once
	read map[part]stored
}

const batchHeader = 61 // bytes, which CompressedBytes leaves out

func (b *batches) OnFetchBatchRead(_ kgo.BrokerMetadata, topic string, p int32, m kgo.FetchBatchMetrics) {
	if m.NumRecords == 0 {
		return // compaction can empty a batch and leave its header
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	r, was := b.of[topic][p], b.read[part{topic, p}]
	if was.records >= min(fewRecords, r.End-r.Start) {
		return
	}
	b.read[part{topic, p}] = stored{was.bytes + int64(m.CompressedBytes) + batchHeader, was.records + int64(m.NumRecords)}
}

// readFirst is the times of the first fewRecords records of each range that has two or more. It
// reads with a client of its own, over the options that reach the cluster. In heads, unless that is
// nil, it puts what the whole batches with those records hold, for a range of one record too.
func readFirst(ctx context.Context, opts []kgo.Opt, rs replay.Ranges, heads map[readAt]stored) (map[part][]time.Time, error) {
	const doing = "reading the first records"
	from, f := map[string]map[int32]kgo.Offset{}, few{map[part]replay.Range{}, map[part][]time.Time{}}
	for name, ps := range rs {
		for p, r := range ps {
			if r.Start >= r.End {
				continue
			}
			if from[name] == nil {
				from[name] = map[int32]kgo.Offset{}
			}
			from[name][p], f.left[part{name, p}] = kgo.NewOffset().At(r.Start), r
		}
	}
	sum := &batches{of: rs, read: map[part]stored{}}
	cl, err := kgo.NewClient(slices.Concat(opts, []kgo.Opt{
		kgo.WithHooks(sum),
		kgo.ConsumePartitions(from),
		kgo.KeepControlRecords(), // or a range that ends in a transaction marker never finishes
		// An answer holds a batch larger than this for only one partition, so each such batch costs a round trip.
		kgo.FetchMaxPartitionBytes(256 << 10),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
	})...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", doing, err)
	}
	defer func() {
		cl.Close() // after it nothing calls the hook
		if heads == nil {
			return
		}
		for p, s := range sum.read {
			heads[readAt{p, rs[p.topic][p.p]}] = s
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	for len(f.left) > 0 {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%s: no answer in %d s", doing, int(readTimeout.Seconds()))
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return nil, fmt.Errorf("%s: %s: %w", doing, part{errs[0].Topic, errs[0].Partition}, errs[0].Err)
		}
		cl.RemoveConsumePartitions(f.take(fetches.Records()))
	}
	for p, times := range f.first {
		if len(times) < 2 {
			delete(f.first, p)
		}
	}
	return f.first, nil
}

// few is what readFirst has so far: the ranges it still reads, and the first records' times.
type few struct {
	left  map[part]replay.Range
	first map[part][]time.Time
}

// take adds records, each partition's in log order, and gives the partitions that are done: those with
// fewRecords, and those at the end of their range. In a compacted log the offset End-1 can be missing.
func (f *few) take(records []*kgo.Record) map[string][]int32 {
	done := map[string][]int32{}
	for _, rec := range records {
		p := part{rec.Topic, rec.Partition}
		r, reading := f.left[p]
		if !reading {
			continue
		}
		if rec.Offset < r.End && !rec.Attrs.IsControl() {
			f.first[p] = append(f.first[p], rec.Timestamp)
		}
		if len(f.first[p]) == fewRecords || rec.Offset >= r.End-1 {
			delete(f.left, p)
			done[p.topic] = append(done[p.topic], p.p)
		}
	}
	return done
}
