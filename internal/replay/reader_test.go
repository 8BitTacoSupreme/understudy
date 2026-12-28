package replay

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The reader's per-partition logic, without a broker: pausing and resuming only change
// the client's own fetch state, and nothing here makes it dial.

func offlineClient(t *testing.T) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func records(offsets ...int64) []*kgo.Record {
	rs := make([]*kgo.Record, len(offsets))
	for i, o := range offsets {
		rs[i] = &kgo.Record{Topic: "t", Offset: o}
	}
	return rs
}

// newPartition's queue may hold share bytes; records(...) are recordOverhead bytes each.
func newPartition(rg Range, share int64) *partition {
	return &partition{topic: "t", p: 0, rg: rg, ch: make(chan *kgo.Record), share: share,
		more: make(chan struct{}, 1), next: rg.Start, progress: time.Now()}
}

func isPaused(pt *partition) bool {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	return pt.paused
}

func queued(pt *partition) []int64 {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	var os []int64
	for _, r := range pt.queue {
		os = append(os, r.Offset)
	}
	return os
}

// pausedInClient is what the client won't fetch.
func pausedInClient(cl *kgo.Client) map[string][]int32 { return cl.PauseFetchPartitions(nil) }

var pausedT0 = map[string][]int32{"t": {0}}

func TestReaderStartsAtTheWindowStart(t *testing.T) {
	rd, err := newReader([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, Ranges{"t": {0: {Start: 5, End: 9}}}, readAheadBytes, new(atomic.Int64))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.close()
	got := rd.cl.OptValue(kgo.ConsumePartitions).(map[string]map[int32]kgo.Offset)
	if o := got["t"][0].EpochOffset().Offset; o != 5 {
		t.Errorf("starts at offset %d; want the window's start, 5", o)
	}
}

// A record of the window that the log no longer holds is an error, never a skip to the log's
// start: franz-go's default resumes there, and the step replays a fraction of the traffic.
// TestLiveStepFailsWhenTheSourceLosesRecordsMidPass shows both on a broker.
func TestReaderNeverSkipsToTheLogStart(t *testing.T) {
	rd, err := newReader([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, Ranges{"t": {0: {Start: 5, End: 9}}}, readAheadBytes, new(atomic.Int64))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.close()
	if got := rd.cl.OptValue(kgo.ConsumeResetOffset); got != kgo.NoResetOffset() {
		t.Errorf("ConsumeResetOffset = %+v; want NoResetOffset", got)
	}
}

// A fetch error names its partition and keeps its cause; an offset out of range also says
// what happened to the source.
func TestFetchErrSaysWhatHappened(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{kerr.OffsetOutOfRange, "replay reader: orders[3]: the source no longer holds the window's next record: retention or a delete moved the log past it during the run: OFFSET_OUT_OF_RANGE: The requested offset is not within the range of offsets maintained by the server."},
		{kerr.TopicAuthorizationFailed, "replay reader: orders[3]: TOPIC_AUTHORIZATION_FAILED: Not authorized to access topics: [Topic authorization failed.]"},
	} {
		got := fetchErr(kgo.FetchError{Topic: "orders", Partition: 3, Err: c.err})
		if got.Error() != c.want {
			t.Errorf("fetchErr = %q\nwant       %q", got, c.want)
		}
		if !errors.Is(got, c.err) {
			t.Errorf("fetchErr(%v) doesn't wrap it", c.err)
		}
	}
}

// fetched is one partition's part of a poll.
func fetched(p int32, logStart int64, offsets ...int64) kgo.FetchPartition {
	return kgo.FetchPartition{Partition: p, LogStartOffset: logStart, Records: records(offsets...)}
}

func poll(ps ...kgo.FetchPartition) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "t", Partitions: ps}}}}
}

// NoResetOffset doesn't cover a client whose first metadata answer for the topic is an error:
// franz-go then starts at the log's start without a word (partition.lost). A fetch that skips
// the next record is that only at the pass's start, and when the log's start has passed it too.
func TestReaderFailsWhenTheLogsStartPassedTheNextRecord(t *testing.T) {
	const start = 10
	for _, c := range []struct {
		name     string
		took     []int64 // by this pass, before the fetch
		logStart int64
		offsets  []int64
		lost     bool
		queued   []int64
		finished bool
	}{
		{name: "the log was cut past the next record", logStart: 12, offsets: []int64{12, 13}, lost: true},
		{name: "the log was cut past the next record, and its first one left is compacted away", logStart: 11, offsets: []int64{12, 13}, lost: true},
		{name: "a gap after the log's start: compaction or a marker", logStart: 3, offsets: []int64{12, 13}, queued: []int64{12, 13}},
		{name: "a gap at the log's start", logStart: start, offsets: []int64{12, 13}, queued: []int64{12, 13}},
		{name: "the next record, fetched before the cut", logStart: 12, offsets: []int64{10, 11}, queued: []int64{10, 11}},
		{name: "in mid-pass, markers at 15 and 16 that the log's start passed", took: []int64{10, 11, 12, 13, 14}, logStart: 17, offsets: []int64{17, 18},
			queued: []int64{10, 11, 12, 13, 14, 17, 18}},
		{name: "all read but a marker at the window's last offset, and the log's start passed it", took: []int64{10, 11, 12, 13, 14, 15, 16, 17, 18}, logStart: 20, offsets: []int64{20},
			queued: []int64{10, 11, 12, 13, 14, 15, 16, 17, 18}, finished: true},
		{name: "a finished partition", took: []int64{20}, logStart: 25, offsets: []int64{25}, finished: true}, // the first record past the window ends it
		{name: "an empty fetch", logStart: 12},
		{name: "a broker that sends no log start", logStart: -1, offsets: []int64{12, 13}, queued: []int64{12, 13}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cl := offlineClient(t)
			pt := newPartition(Range{Start: start, End: 20}, 10*recordOverhead)
			pt.take(cl, records(c.took...))
			next := pt.next
			err := takeAll(cl, poll(fetched(0, c.logStart, c.offsets...)), map[string]map[int32]*partition{"t": {0: pt}})
			if errors.Is(err, kerr.OffsetOutOfRange) != c.lost || (err != nil) != c.lost {
				t.Errorf("next offset %d, log start %d, fetched %v: error %v; want a lost window: %v", next, c.logStart, c.offsets, err, c.lost)
			}
			if q := queued(pt); !reflect.DeepEqual(q, c.queued) || pt.finished != c.finished {
				t.Errorf("next offset %d, log start %d, fetched %v: queued %v, finished %v; want %v, %v", next, c.logStart, c.offsets, q, pt.finished, c.queued, c.finished)
			}
		})
	}
}

// The error names the partition that lost its records, as an OFFSET_OUT_OF_RANGE does. The
// other's records are taken wherever they are in the poll, and none of the lost one's.
func TestReaderNamesThePartitionThatLostItsRecords(t *testing.T) {
	healthy, lost := fetched(0, 0, 10, 11), fetched(1, 12, 12, 13)
	for _, c := range []struct {
		name string
		fs   kgo.Fetches
	}{
		{"healthy first", poll(healthy, lost)},
		{"lost first", poll(lost, healthy)},
	} {
		t.Run(c.name, func(t *testing.T) {
			cl := offlineClient(t)
			rg := Range{Start: 10, End: 20}
			pts := map[int32]*partition{0: newPartition(rg, 10*recordOverhead), 1: newPartition(rg, 10*recordOverhead)}
			err := takeAll(cl, c.fs, map[string]map[int32]*partition{"t": pts})
			want := fetchErr(kgo.FetchError{Topic: "t", Partition: 1, Err: kerr.OffsetOutOfRange})
			if err == nil || err.Error() != want.Error() {
				t.Errorf("error %v\nwant  %v", err, want)
			}
			if q := queued(pts[0]); !reflect.DeepEqual(q, []int64{10, 11}) {
				t.Errorf("the healthy partition queued %v; want [10 11]", q)
			}
			if q := queued(pts[1]); q != nil {
				t.Errorf("the lost partition queued %v; want none", q)
			}
		})
	}
}

func TestPartitionStopsAtTheWindowsLastOffset(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 10, End: 13}, 10*recordOverhead)
	pt.take(cl, records(10, 11, 12))
	if q := queued(pt); !reflect.DeepEqual(q, []int64{10, 11, 12}) || !pt.finished {
		t.Errorf("queued %v, finished %v; want [10 11 12], finished", q, pt.finished)
	}
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Errorf("client pauses %v; want %v: nothing past the window is fetched", p, pausedT0)
	}
}

// The window's last offset can be a transaction marker or a compaction gap, which is
// never returned: the first record past the window ends it.
func TestPartitionStopsAtTheFirstRecordPastTheWindow(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 10, End: 13}, 10*recordOverhead)
	pt.take(cl, records(10, 11, 14, 15))
	if q := queued(pt); !reflect.DeepEqual(q, []int64{10, 11}) || !pt.finished {
		t.Errorf("queued %v, finished %v; want [10 11], finished", q, pt.finished)
	}
}

func TestPartitionSkipsWhatThisPassAlreadyRead(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 10, End: 20}, 10*recordOverhead)
	pt.take(cl, records(8, 9, 10, 11))
	pt.take(cl, records(11, 12))
	if q := queued(pt); !reflect.DeepEqual(q, []int64{10, 11, 12}) {
		t.Errorf("queued %v; want [10 11 12]: each offset once, none before the window", q)
	}
}

// A sender waiting for the schedule must not hold up other partitions or fill memory:
// its partition stops being fetched, and resumes once its queue has drained.
func TestPartitionPausesWhileItsSenderIsBehind(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 100}, 3*recordOverhead)
	pt.take(cl, records(0, 1, 2)) // three records fill the share
	if p := pausedInClient(cl); !pt.paused || !reflect.DeepEqual(p, pausedT0) {
		t.Fatalf("paused %v, client pauses %v; want paused: the queue holds its share", pt.paused, p)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := make(chan struct{}, 1)
	go pt.forward(ctx, cl, wake)
	for want := int64(0); want < 3; want++ {
		if rec := <-pt.ch; rec.Offset != want {
			t.Fatalf("forwarded offset %d; want %d (log order)", rec.Offset, want)
		}
	}
	select {
	case <-wake:
	case <-time.After(5 * time.Second):
		t.Fatal("no wake after the queue drained")
	}
	pt.mu.Lock()
	paused := pt.paused
	pt.mu.Unlock()
	if p := pausedInClient(cl); paused || len(p) != 0 {
		t.Errorf("paused %v, client pauses %v; want fetching again", paused, p)
	}
}

func TestPartitionClosesItsChannelWhenThePassIsDone(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 2}, 10*recordOverhead)
	pt.take(cl, records(0, 1))
	go pt.forward(context.Background(), cl, make(chan struct{}, 1))
	var got []int64
	timeout := time.After(5 * time.Second)
	for {
		select {
		case rec, ok := <-pt.ch:
			if !ok {
				if !reflect.DeepEqual(got, []int64{0, 1}) {
					t.Errorf("forwarded %v; want [0 1]", got)
				}
				return
			}
			got = append(got, rec.Offset)
		case <-timeout:
			t.Fatalf("channel not closed after the window's end; forwarded %v", got)
		}
	}
}

// A partition that reaches the window's end while paused stays paused: resuming it
// would fetch past the window until the next pass.
func TestPartitionThatFinishesWhilePausedStaysPaused(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 5}, 2*recordOverhead)
	pt.take(cl, records(0, 1, 2))
	pt.take(cl, records(3, 4))
	go pt.forward(context.Background(), cl, make(chan struct{}, 1))
	timeout := time.After(5 * time.Second)
	for open := true; open; {
		select {
		case _, open = <-pt.ch:
		case <-timeout:
			t.Fatal("channel not closed after the window's end")
		}
	}
	if p := pausedInClient(cl); !reflect.DeepEqual(p, pausedT0) {
		t.Errorf("client pauses %v; want %v", p, pausedT0)
	}
}

func TestPartitionForwarderStopsWhenTheStepEnds(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 100}, 10*recordOverhead)
	pt.take(cl, records(0, 1, 2)) // nobody receives: the forwarder blocks on its first send
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { pt.forward(ctx, cl, make(chan struct{}, 1)); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("forwarder still running after the step ended")
	}
	if _, open := <-pt.ch; open {
		t.Error("channel still open after the forwarder stopped")
	}
}

// The read-ahead is counted in bytes: large records fill a partition's share with fewer
// of them, so memory holds whatever the record size.
func TestPartitionShareIsCountedInBytes(t *testing.T) {
	one := recordOverhead + 4<<10 + headerOverhead + 2*1 + 1<<10 // a 4 KiB value and a header "h" of 1 KiB (its key counted twice)
	big := records(0, 1, 2)
	for _, r := range big {
		r.Value = make([]byte, 4<<10)
		r.Headers = []kgo.RecordHeader{{Key: "h", Value: make([]byte, 1<<10)}}
	}
	share := 3 * one
	cl := offlineClient(t)
	small := newPartition(Range{Start: 0, End: 100}, share)
	small.take(cl, records(0, 1, 2))
	if small.paused {
		t.Errorf("three bare records (%d bytes) paused a %d-byte share", small.queued, share)
	}
	large := newPartition(Range{Start: 0, End: 100}, share)
	large.take(cl, big)
	if !large.paused || large.queued != share {
		t.Errorf("three 5 KiB records: queued %d bytes, paused %v; want %d bytes (key, value, headers and the record), paused", large.queued, large.paused, share)
	}
}

// A paused partition resumes once half its share has been sent: the other half covers
// the next fetch.
func TestPartitionResumesAtHalfItsShare(t *testing.T) {
	cl := offlineClient(t)
	pt := newPartition(Range{Start: 0, End: 100}, 4*recordOverhead)
	pt.take(cl, records(0, 1, 2, 3))
	if !isPaused(pt) {
		t.Fatal("four records didn't pause a four-record share")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := make(chan struct{}, 1)
	go pt.forward(ctx, cl, wake)
	<-pt.ch // offset 0 sent: three of four left
	// Once offset 1 has left the queue, the forwarder has decided with three left, and
	// waits for the sender: still paused.
	deadline := time.Now().Add(5 * time.Second)
	for len(queued(pt)) != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if q := queued(pt); len(q) != 2 || !isPaused(pt) {
		t.Fatalf("with three records of four left: queue %v, paused %v; want [2 3], paused", q, isPaused(pt))
	}
	<-pt.ch // offset 1 sent: half left
	select {
	case <-wake:
	case <-time.After(5 * time.Second):
		t.Fatal("not resumed with half the share left")
	}
	pt.mu.Lock()
	paused, left := pt.paused, pt.queued
	pt.mu.Unlock()
	if paused || left != 2*recordOverhead || len(pausedInClient(cl)) != 0 {
		t.Errorf("paused %v with %d bytes left, client pauses %v; want fetching again with half the share (%d) still read ahead", paused, left, pausedInClient(cl), 2*recordOverhead)
	}
}

// tunings.csv states both byte caps, so a report says how much the replay could hold.
func TestSettingsStateTheByteCaps(t *testing.T) {
	if got := ReaderSettings()["read.ahead.bytes"]; !strings.HasPrefix(got, "268435456 ") {
		t.Errorf("read.ahead.bytes = %q, want 268435456 (256 MiB) first", got)
	}
	if got := ProducerSettings(mirrorConfig(t).Target.Producer, "send")["buffer.memory"]; !strings.HasPrefix(got, "33554432 ") {
		t.Errorf("buffer.memory = %q, want 33554432 (32 MiB) first", got)
	}
}

// A pass that fits the read-ahead is read in seconds, then the reader waits up to a pass
// for the senders two passes back. With franz-go's 30 s idle timeout every later pass
// reconnected on the lab (3-minute window): 4 to 12 connections a step instead of 3.
func TestReaderKeepsItsConnectionsBetweenPasses(t *testing.T) {
	rd, err := newReader([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, Ranges{"t": {0: {Start: 0, End: 9}}}, 8<<20, new(atomic.Int64))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.close()
	if got := rd.cl.OptValue(kgo.ConnIdleTimeout); got != 9*time.Minute {
		t.Errorf("ConnIdleTimeout = %v; want 9m0s, the Java client's connections.max.idle.ms", got)
	}
	if got := ReaderSettings()["connections.max.idle.ms"]; !strings.HasPrefix(got, "540000 ") {
		t.Errorf("connections.max.idle.ms = %q, want 540000 (9 minutes) first", got)
	}
}

// The reader and the tail state the client ID they connect with, as run.json's replay.reader.
func TestReaderSettingsNameTheReaderClientID(t *testing.T) {
	const want = "understudy-replay-reader"
	for name, got := range map[string]string{
		"ReaderClientID":              ReaderClientID,
		"ReaderSettings()[client.id]": ReaderSettings()["client.id"],
		"TailSettings()[client.id]":   TailSettings("", 20)["client.id"],
	} {
		if got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestReaderUsesReaderClientID(t *testing.T) {
	rd, err := newReader([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, Ranges{"t": {0: {Start: 0, End: 9}}}, 8<<20, new(atomic.Int64))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.close()
	if got := rd.cl.OptValue(kgo.ClientID); got != "understudy-replay-reader" {
		t.Errorf("client.id = %v, want understudy-replay-reader", got)
	}
}

// The budget is split evenly over the partitions and the two passes in flight, and each
// fetch is a 32nd of a share, at most franz-go's default 1 MiB.
func TestSharesSplitTheBudget(t *testing.T) {
	for _, c := range []struct {
		budget       int64
		n            int
		share, fetch int64
	}{
		{256 << 20, 6, (256 << 20) / 12, (256 << 20) / 12 / 32},        // the lab: 21 MiB each, 683 KiB fetches
		{256 << 20, 1000, (256 << 20) / 2000, (256 << 20) / 2000 / 32}, // 128 KiB each, 4 KiB fetches
		{256 << 20, 0, 128 << 20, 1 << 20},
	} {
		if share, fetch := shares(c.budget, c.n); share != c.share || fetch != c.fetch {
			t.Errorf("shares(%d, %d) = %d, %d; want %d, %d", c.budget, c.n, share, fetch, c.share, c.fetch)
		}
	}
	rd, err := newReader([]kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, Ranges{"t": {0: {Start: 0, End: 9}, 1: {Start: 0, End: 9}}}, 8<<20, new(atomic.Int64))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.close()
	if got := rd.cl.OptValue(kgo.FetchMaxPartitionBytes); rd.share != 2<<20 || got != int32(64<<10) {
		t.Errorf("8 MiB over 2 partitions: share %d, FetchMaxPartitionBytes %v; want 2 MiB and 64 KiB", rd.share, got)
	}
}

// A rerun's recorded window must still lie within each partition's log. The refusal names
// the first range, by topic then partition, that doesn't; an empty range is never read, so
// it is exempt.
func TestOutsideNamesTheFirstRangeTheLogNoLongerHolds(t *testing.T) {
	rs := Ranges{"b": {0: {10, 20}}, "a": {1: {5, 5}, 0: {100, 200}}}
	set := func(l kadm.ListedOffsets, topic string, p int32, f func(*kadm.ListedOffset)) {
		o := l[topic][p]
		f(&o)
		l[topic][p] = o
	}
	cases := []struct {
		name string
		edit func(lo, hi kadm.ListedOffsets)
		want string // "" for no error
	}{
		{"the logs still hold the window", func(_, _ kadm.ListedOffsets) {}, ""},
		{"a[0]'s log start passed its range", func(lo, _ kadm.ListedOffsets) {
			set(lo, "a", 0, func(o *kadm.ListedOffset) { o.Offset = 150 })
		}, "a[0]: the recorded window is offsets [100, 200), but the partition now holds [150, 300)"},
		{"a[0]'s log ends inside its range", func(_, hi kadm.ListedOffsets) {
			set(hi, "a", 0, func(o *kadm.ListedOffset) { o.Offset = 199 })
		}, "a[0]: the recorded window is offsets [100, 200), but the partition now holds [0, 199)"},
		{"a[0] and b[0] both out", func(lo, hi kadm.ListedOffsets) {
			set(lo, "a", 0, func(o *kadm.ListedOffset) { o.Offset = 150 })
			set(hi, "b", 0, func(o *kadm.ListedOffset) { o.Offset = 19 })
		}, "a[0]: the recorded window is offsets [100, 200), but the partition now holds [150, 300)"},
		{"a[0]'s start failed to list", func(lo, _ kadm.ListedOffsets) {
			set(lo, "a", 0, func(o *kadm.ListedOffset) { o.Err = errors.New("boom") })
		}, "a[0]: boom"},
		{"a[0]'s end failed to list", func(_, hi kadm.ListedOffsets) {
			set(hi, "a", 0, func(o *kadm.ListedOffset) { o.Err = errors.New("boom") })
		}, "a[0]: boom"},
		{"b[0] missing from the end offsets", func(_, hi kadm.ListedOffsets) { delete(hi["b"], 0) }, "b[0]: not listed"},
		{"b[0] missing from the start offsets", func(lo, _ kadm.ListedOffsets) { delete(lo["b"], 0) }, "b[0]: not listed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// a[1]'s empty range lies below its log start, 9.
			lo := kadm.ListedOffsets{
				"a": {0: {Topic: "a", Partition: 0, Offset: 0}, 1: {Topic: "a", Partition: 1, Offset: 9}},
				"b": {0: {Topic: "b", Partition: 0, Offset: 10}}, // where b[0]'s range starts
			}
			hi := kadm.ListedOffsets{
				"a": {0: {Topic: "a", Partition: 0, Offset: 300}, 1: {Topic: "a", Partition: 1, Offset: 50}},
				"b": {0: {Topic: "b", Partition: 0, Offset: 20}},
			}
			c.edit(lo, hi)
			got := ""
			if err := outside(rs, lo, hi); err != nil {
				got = err.Error()
			}
			if got != c.want {
				t.Errorf("outside = %q\nwant      %q", got, c.want)
			}
		})
	}
}
