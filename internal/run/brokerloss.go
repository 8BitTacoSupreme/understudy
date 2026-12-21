package run

import (
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	// brokerLossPoll is the metadata poll interval during broker-loss, and each poll's timeout.
	brokerLossPoll = time.Second
	// isrDropLookback is how far before a broker leaves the list its drop out of every ISR
	// may be, and still start the clock (controlled shutdown leaves the ISRs first).
	isrDropLookback = 30 * time.Second
)

// partitionISR is one partition of a replayAs topic in a metadata poll.
type partitionISR struct {
	Topic     string
	Partition int32
	Replicas  []int32
	ISR       []int32
}

// brokerPoll is one uncached metadata read during broker-loss.
type brokerPoll struct {
	At         time.Time
	Err        error          // a failed poll: never read as absent, present, short or full
	Brokers    []int32        // the Metadata broker list
	Partitions []partitionISR // every partition of the replayAs topics
}

// pollOf reads a Metadata response for topics. A request error, or a topic that is
// missing, carries a topic error or has no partitions, makes the poll a failed one.
func pollOf(at time.Time, resp *kmsg.MetadataResponse, err error, topics []string) brokerPoll {
	p := brokerPoll{At: at}
	if err != nil {
		p.Err = fmt.Errorf("metadata: %w", err)
		return p
	}
	for _, b := range resp.Brokers {
		p.Brokers = append(p.Brokers, b.NodeID)
	}
	byName := make(map[string]kmsg.MetadataResponseTopic, len(resp.Topics))
	for _, t := range resp.Topics {
		if t.Topic != nil {
			byName[*t.Topic] = t
		}
	}
	for _, name := range topics {
		t, ok := byName[name]
		switch {
		case !ok:
			p.Err = fmt.Errorf("metadata: topic %s missing from the response", name)
		case t.ErrorCode != 0:
			p.Err = fmt.Errorf("metadata: topic %s: %w", name, kerr.ErrorForCode(t.ErrorCode))
		case len(t.Partitions) == 0:
			p.Err = fmt.Errorf("metadata: topic %s has no partitions", name)
		}
		if p.Err != nil {
			return p
		}
		for _, mp := range t.Partitions {
			p.Partitions = append(p.Partitions, partitionISR{Topic: name, Partition: mp.Partition, Replicas: mp.Replicas, ISR: mp.ISR})
		}
	}
	return p
}

func (p brokerPoll) listed(id int32) bool { return slices.Contains(p.Brokers, id) }

// sameSet reports whether a and b hold the same broker ids, in any order.
func sameSet(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for _, id := range a {
		if !slices.Contains(b, id) {
			return false
		}
	}
	return true
}

// short counts the partitions whose ISR is not every replica.
func (p brokerPoll) short() int {
	n := 0
	for _, pt := range p.Partitions {
		if !sameSet(pt.ISR, pt.Replicas) {
			n++
		}
	}
	return n
}

// full: a good poll with ISR == replicas on every partition.
func (p brokerPoll) full() bool { return p.Err == nil && p.short() == 0 }

// outOfEveryISR: id replicates at least one partition and is in none of those ISRs.
func (p brokerPoll) outOfEveryISR(id int32) bool {
	replicates := false
	for _, pt := range p.Partitions {
		if !slices.Contains(pt.Replicas, id) {
			continue
		}
		replicates = true
		if slices.Contains(pt.ISR, id) {
			return false
		}
	}
	return replicates
}

// watch folds metadata polls into the broker-loss event's times.
type watch struct {
	// set by newWatch
	want    *int32        // tests.brokerLoss.broker; nil: the first broker to leave
	initial []int32       // preflight's broker list
	limit   time.Duration // 2 × K, counted from LeftAt
	// results
	Watched                                                 int32
	Left, WrongBroker                                       bool
	OtherLeft                                               []int32 // other initial brokers absent after the leave
	IsrDroppedAt, DetectedAt, LeftAt, ReturnedAt, IsrFullAt time.Time
	PollErrors, Short                                       int           // Short: at the last good poll
	LongestGap                                              time.Duration // between good polls from DetectedAt

	dropAt   map[int32]time.Time // before the leave: first poll each listed broker was out of every ISR
	lastGood time.Time           // the last good poll at or after DetectedAt
}

func newWatch(want *int32, initial []int32, limit time.Duration) *watch {
	return &watch{want: want, initial: initial, limit: limit, dropAt: map[int32]time.Time{}}
}

// absent lists the initial brokers missing from p's broker list, lowest first.
func (w *watch) absent(p brokerPoll) []int32 {
	var ids []int32
	for _, id := range w.initial {
		if !p.listed(id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (w *watch) add(p brokerPoll) {
	if p.Err != nil {
		w.PollErrors++
		return
	}
	if !w.Left {
		if gone := w.absent(p); len(gone) > 0 {
			w.leave(p, gone)
		} else {
			w.noteDrops(p)
		}
		return
	}
	if gap := p.At.Sub(w.lastGood); gap > w.LongestGap {
		w.LongestGap = gap
	}
	w.lastGood = p.At
	w.Short = p.short()
	for _, id := range w.absent(p) {
		if id != w.Watched && !slices.Contains(w.OtherLeft, id) {
			w.OtherLeft = append(w.OtherLeft, id)
		}
	}
	listed := p.listed(w.Watched)
	if !listed {
		w.ReturnedAt = time.Time{}
		w.IsrFullAt = time.Time{}
	} else if w.ReturnedAt.IsZero() {
		w.ReturnedAt = p.At
	}
	if listed && p.full() && w.IsrFullAt.IsZero() {
		w.IsrFullAt = p.At
	}
}

// noteDrops keeps, before the leave, the first poll in which each listed initial broker
// was out of every ISR it replicates. A full poll forgets them.
func (w *watch) noteDrops(p brokerPoll) {
	if p.full() {
		clear(w.dropAt)
		return
	}
	for _, id := range w.initial {
		if _, seen := w.dropAt[id]; !seen && p.outOfEveryISR(id) {
			w.dropAt[id] = p.At
		}
	}
}

// leave records the first poll with an initial broker absent (R2 picks which one).
func (w *watch) leave(p brokerPoll, gone []int32) {
	w.Left = true
	w.DetectedAt, w.LeftAt, w.lastGood = p.At, p.At, p.At
	w.Short = p.short()
	w.Watched = gone[0]
	if w.want != nil {
		if slices.Contains(gone, *w.want) {
			w.Watched = *w.want
		} else {
			w.WrongBroker = true
		}
	}
	for _, id := range gone {
		if id != w.Watched {
			w.OtherLeft = append(w.OtherLeft, id)
		}
	}
	if drop, ok := w.dropAt[w.Watched]; ok && w.DetectedAt.Sub(drop) <= isrDropLookback {
		w.IsrDroppedAt = drop
		w.LeftAt = drop
	}
}

// recovered: the watched broker left, and one poll since found it listed with full ISR.
func (w *watch) recovered() bool { return w.Left && !w.IsrFullAt.IsZero() }

func (w *watch) overLimit(now time.Time) bool { return w.Left && now.Sub(w.LeftAt) >= w.limit }

// finish folds the gap from the last good poll to end into LongestGap.
func (w *watch) finish(end time.Time) {
	if w.Left {
		if gap := end.Sub(w.lastGood); gap > w.LongestGap {
			w.LongestGap = gap
		}
	}
}
