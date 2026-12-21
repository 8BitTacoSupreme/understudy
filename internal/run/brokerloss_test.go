package run

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// at is sec seconds after t0 (analyze_test.go).
func at(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

func poll(sec int, brokers []int32, parts ...partitionISR) brokerPoll {
	return brokerPoll{At: at(sec), Brokers: brokers, Partitions: parts}
}

func failedPoll(sec int) brokerPoll {
	return brokerPoll{At: at(sec), Err: errors.New("metadata: timeout")}
}

func part(p int32, replicas, isr []int32) partitionISR {
	return partitionISR{Topic: "orders", Partition: p, Replicas: replicas, ISR: isr}
}

var (
	all3      = []int32{11, 12, 13}
	no12      = []int32{11, 13}
	fullISR   = []partitionISR{part(0, all3, all3), part(1, all3, all3), part(2, all3, all3)}
	short12   = []partitionISR{part(0, all3, no12), part(1, all3, no12), part(2, all3, no12)}
	partShort = []partitionISR{part(0, all3, all3), part(1, all3, no12), part(2, all3, all3)}
)

func ptr(id int32) *int32 { return &id }

// feed adds polls from..to (inclusive), one a second, with the same brokers and partitions.
func feed(w *watch, from, to int, brokers []int32, parts []partitionISR) {
	for s := from; s <= to; s++ {
		w.add(poll(s, brokers, parts...))
	}
}

func metaTopic(name string, code int16, parts ...kmsg.MetadataResponseTopicPartition) kmsg.MetadataResponseTopic {
	t := kmsg.NewMetadataResponseTopic()
	t.Topic = &name
	t.ErrorCode = code
	t.Partitions = parts
	return t
}

func metaPart(p int32, replicas, isr []int32) kmsg.MetadataResponseTopicPartition {
	mp := kmsg.NewMetadataResponseTopicPartition()
	mp.Partition, mp.Replicas, mp.ISR = p, replicas, isr
	return mp
}

func metaResp(brokers []int32, topics ...kmsg.MetadataResponseTopic) *kmsg.MetadataResponse {
	r := kmsg.NewPtrMetadataResponse()
	for _, id := range brokers {
		b := kmsg.NewMetadataResponseBroker()
		b.NodeID = id
		r.Brokers = append(r.Brokers, b)
	}
	r.Topics = topics
	return r
}

func TestPollOf(t *testing.T) {
	topics := []string{"orders", "payments"}

	p := pollOf(at(0), metaResp(all3,
		metaTopic("orders", 0, metaPart(0, all3, []int32{13, 11, 12})),
		metaTopic("payments", 0, metaPart(0, []int32{12, 13}, []int32{13, 12}), metaPart(1, all3, all3)),
	), nil, topics)
	if p.Err != nil || !p.full() || p.short() != 0 || len(p.Partitions) != 3 || !reflect.DeepEqual(p.Brokers, all3) {
		t.Errorf("ISR in another order than the replicas: err %v full %v short %d parts %d brokers %v; want full, 3 parts",
			p.Err, p.full(), p.short(), len(p.Partitions), p.Brokers)
	}
	if !p.listed(12) || p.listed(14) {
		t.Errorf("listed(12) %v listed(14) %v; want true, false", p.listed(12), p.listed(14))
	}

	p = pollOf(at(0), metaResp(all3,
		metaTopic("orders", 0, metaPart(0, all3, all3), metaPart(1, all3, no12)),
		metaTopic("payments", 0, metaPart(0, all3, all3)),
	), nil, topics)
	if p.Err != nil || p.full() || p.short() != 1 {
		t.Errorf("one partition short: err %v full %v short %d; want not full, short 1", p.Err, p.full(), p.short())
	}

	for _, c := range []struct {
		name string
		resp *kmsg.MetadataResponse
		err  error
		want string
	}{
		{"a topic missing from the response", metaResp(all3, metaTopic("orders", 0, metaPart(0, all3, all3))), nil, "payments missing"},
		{"topic ErrorCode 3", metaResp(all3, metaTopic("orders", 0, metaPart(0, all3, all3)), metaTopic("payments", 3, metaPart(0, all3, all3))), nil, "payments: UNKNOWN_TOPIC_OR_PARTITION"},
		{"a topic with no partitions", metaResp(all3, metaTopic("orders", 0), metaTopic("payments", 0, metaPart(0, all3, all3))), nil, "orders"},
		{"a request error", nil, errors.New("context deadline exceeded"), "deadline"},
	} {
		p := pollOf(at(0), c.resp, c.err, topics)
		if p.Err == nil || !strings.Contains(p.Err.Error(), c.want) {
			t.Errorf("%s: Err %v; want an error naming %q", c.name, p.Err, c.want)
		}
		if p.full() {
			t.Errorf("%s: a failed poll reads as full", c.name)
		}
	}
}

func TestOutOfEveryISR(t *testing.T) {
	if p := poll(0, all3, short12...); !p.outOfEveryISR(12) {
		t.Error("12 in no ISR of the 3 partitions it replicates: want true")
	}
	if p := poll(0, all3, partShort...); p.outOfEveryISR(12) {
		t.Error("12 in two of three ISRs: want false")
	}
	if p := poll(0, all3, part(0, all3, no12), part(1, all3, no12), part(2, all3, all3)); p.outOfEveryISR(12) {
		t.Error("12 in one ISR: want false")
	}
	if p := poll(0, all3, part(0, no12, no12)); p.outOfEveryISR(12) {
		t.Error("12 replicating nothing: want false")
	}
}

func TestWatchLeaveReturnFull(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	feed(w, 0, 2, all3, fullISR)
	feed(w, 3, 12, no12, short12)
	feed(w, 13, 16, all3, short12)
	if w.recovered() {
		t.Fatal("recovered while the ISR is short")
	}
	w.add(poll(17, all3, fullISR...))
	if !w.Left || w.Watched != 12 || w.WrongBroker || w.OtherLeft != nil {
		t.Errorf("Left %v Watched %d WrongBroker %v OtherLeft %v; want left, 12, no flags", w.Left, w.Watched, w.WrongBroker, w.OtherLeft)
	}
	if !w.DetectedAt.Equal(at(3)) || !w.LeftAt.Equal(at(3)) || !w.ReturnedAt.Equal(at(13)) || !w.IsrFullAt.Equal(at(17)) {
		t.Errorf("detected %v left %v returned %v full %v; want 3, 3, 13, 17",
			w.DetectedAt.Sub(t0), w.LeftAt.Sub(t0), w.ReturnedAt.Sub(t0), w.IsrFullAt.Sub(t0))
	}
	if !w.IsrDroppedAt.IsZero() || w.Short != 0 || !w.recovered() {
		t.Errorf("IsrDroppedAt %v Short %d recovered %v; want zero, 0, true", w.IsrDroppedAt, w.Short, w.recovered())
	}
}

func TestWatchFailedPollIsNeverAbsent(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	w.add(failedPoll(1))
	w.add(poll(2, all3, fullISR...))
	if w.Left || w.PollErrors != 1 {
		t.Errorf("Left %v PollErrors %d; want no leave, 1 error", w.Left, w.PollErrors)
	}

	w.add(poll(3, no12, short12...))
	w.add(failedPoll(4))
	w.add(poll(5, no12, short12...))
	if !w.Left || !w.ReturnedAt.IsZero() || !w.IsrFullAt.IsZero() || w.PollErrors != 2 {
		t.Errorf("Left %v ReturnedAt %v IsrFullAt %v PollErrors %d; want left, not returned, 2 errors",
			w.Left, w.ReturnedAt, w.IsrFullAt, w.PollErrors)
	}
	if w.Short != 3 {
		t.Errorf("Short %d after a failed poll; want 3 from the last good poll", w.Short)
	}
}

func TestWatchClockStartsAtTheISRDrop(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	feed(w, 1, 2, all3, short12)
	w.add(poll(3, no12, short12...))
	if !w.IsrDroppedAt.Equal(at(1)) || !w.LeftAt.Equal(at(1)) || !w.DetectedAt.Equal(at(3)) {
		t.Errorf("drop then absence: dropped %v left %v detected %v; want 1, 1, 3",
			w.IsrDroppedAt.Sub(t0), w.LeftAt.Sub(t0), w.DetectedAt.Sub(t0))
	}

	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	w.add(poll(3, no12, short12...))
	if !w.IsrDroppedAt.IsZero() || !w.LeftAt.Equal(w.DetectedAt) || !w.DetectedAt.Equal(at(3)) {
		t.Errorf("absence alone: dropped %v left %v detected %v; want zero, 3, 3", w.IsrDroppedAt, w.LeftAt.Sub(t0), w.DetectedAt.Sub(t0))
	}

	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	feed(w, 1, 60, all3, short12)
	if w.Left {
		t.Error("an ISR drop with 12 always listed read as a leave")
	}

	for _, c := range []struct {
		absentAt   int
		wantLeftAt int
		used       bool
	}{{32, 32, false}, {31, 1, true}} {
		w = newWatch(ptr(12), all3, 240*time.Second)
		w.add(poll(0, all3, fullISR...))
		w.add(poll(1, all3, short12...))
		w.add(poll(c.absentAt, no12, short12...))
		if !w.LeftAt.Equal(at(c.wantLeftAt)) || w.IsrDroppedAt.IsZero() == c.used {
			t.Errorf("drop %d s before the absence: left %v dropped %v; want left %d, drop used %v",
				c.absentAt-1, w.LeftAt.Sub(t0), w.IsrDroppedAt, c.wantLeftAt, c.used)
		}
	}

	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	w.add(poll(1, all3, short12...))
	w.add(poll(2, all3, fullISR...))
	w.add(poll(3, no12, short12...))
	if !w.IsrDroppedAt.IsZero() || !w.LeftAt.Equal(at(3)) {
		t.Errorf("drop, full, absence: dropped %v left %v; want zero, 3", w.IsrDroppedAt, w.LeftAt.Sub(t0))
	}
}

func TestWatchBrokerAbsentAtTheFirstPoll(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, no12, short12...))
	if !w.Left || w.Watched != 12 || !w.DetectedAt.Equal(at(0)) || !w.LeftAt.Equal(at(0)) {
		t.Errorf("Left %v Watched %d detected %v left %v; want left 12 at 0, 0", w.Left, w.Watched, w.DetectedAt.Sub(t0), w.LeftAt.Sub(t0))
	}
}

func TestWatchBrokerWithNoReplicas(t *testing.T) {
	rf2 := []partitionISR{part(0, no12, no12), part(1, no12, no12)}
	w := newWatch(ptr(12), all3, 240*time.Second)
	feed(w, 0, 2, all3, rf2)
	feed(w, 3, 9, no12, rf2)
	if w.recovered() {
		t.Fatal("recovered while 12 is absent")
	}
	w.add(poll(10, all3, rf2...))
	if !w.IsrDroppedAt.IsZero() || !w.LeftAt.Equal(at(3)) || !w.IsrFullAt.Equal(at(10)) || !w.recovered() {
		t.Errorf("dropped %v left %v full %v recovered %v; want zero, 3, 10, true",
			w.IsrDroppedAt, w.LeftAt.Sub(t0), w.IsrFullAt.Sub(t0), w.recovered())
	}
}

func TestWatchWhichBroker(t *testing.T) {
	for _, c := range []struct {
		name      string
		want      *int32
		absent    []int32 // initial brokers absent at t=3
		listed    []int32
		later     []int32 // brokers listed at t=8; nil: unchanged
		watched   int32
		wrong     bool
		otherLeft []int32
	}{
		{"want 12, 12 leaves", ptr(12), []int32{12}, no12, nil, 12, false, nil},
		{"want 12, 13 leaves first", ptr(12), []int32{13}, []int32{11, 12}, nil, 13, true, nil},
		{"12 leaves, then 11 is absent at t=8", ptr(12), []int32{12}, no12, []int32{13}, 12, false, []int32{11}},
		{"want nil, 13 leaves", nil, []int32{13}, []int32{11, 12}, nil, 13, false, nil},
		{"want 12, 12 and 13 absent", ptr(12), []int32{12, 13}, []int32{11}, nil, 12, false, []int32{13}},
		{"want 13, 12 and 13 absent", ptr(13), []int32{12, 13}, []int32{11}, nil, 13, false, []int32{12}},
	} {
		w := newWatch(c.want, all3, 240*time.Second)
		feed(w, 0, 2, all3, fullISR)
		feed(w, 3, 7, c.listed, short12)
		if c.later != nil {
			feed(w, 8, 10, c.later, short12)
		}
		if !w.Left || w.Watched != c.watched || w.WrongBroker != c.wrong || !reflect.DeepEqual(w.OtherLeft, c.otherLeft) {
			t.Errorf("%s: Left %v Watched %d WrongBroker %v OtherLeft %v; want %d, %v, %v",
				c.name, w.Left, w.Watched, w.WrongBroker, w.OtherLeft, c.watched, c.wrong, c.otherLeft)
		}
	}
}

func TestWatchFlappingBroker(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	feed(w, 0, 2, all3, fullISR)
	feed(w, 3, 12, no12, short12)
	w.add(poll(13, all3, short12...))
	feed(w, 14, 19, no12, short12)
	feed(w, 20, 21, all3, partShort)
	if w.recovered() {
		t.Fatal("recovered while the ISR is short")
	}
	w.add(poll(22, all3, fullISR...))
	if !w.ReturnedAt.Equal(at(20)) || !w.IsrFullAt.Equal(at(22)) || !w.recovered() {
		t.Errorf("returned %v full %v recovered %v; want 20, 22, true", w.ReturnedAt.Sub(t0), w.IsrFullAt.Sub(t0), w.recovered())
	}
}

func TestWatchLimit(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	if w.overLimit(at(1000)) {
		t.Error("over the limit before any leave")
	}
	w.add(poll(3, no12, short12...))
	if !w.overLimit(w.LeftAt.Add(240 * time.Second)) {
		t.Error("overLimit(LeftAt+240s): want true")
	}
	if w.overLimit(w.LeftAt.Add(240*time.Second - time.Millisecond)) {
		t.Error("overLimit(LeftAt+240s-1ms): want false")
	}
}

func TestWatchLongestGap(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	w.add(poll(3, no12, short12...))
	for s := 4; s <= 8; s++ {
		w.add(failedPoll(s))
	}
	w.add(poll(9, no12, short12...))
	w.add(poll(10, no12, short12...))
	if w.LongestGap != 6*time.Second {
		t.Errorf("good polls at 3 and 9: LongestGap %v; want 6s", w.LongestGap)
	}
	w.finish(at(17))
	if w.LongestGap != 7*time.Second {
		t.Errorf("finish 7 s after the last good poll: LongestGap %v; want 7s", w.LongestGap)
	}
}
