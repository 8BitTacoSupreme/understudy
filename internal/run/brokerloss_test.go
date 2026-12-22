package run

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/window"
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
		{"a partition with no replicas", metaResp(all3, metaTopic("orders", 0, metaPart(0, all3, all3)), metaTopic("payments", 0, metaPart(0, nil, nil))), nil, "no replicas"},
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

func TestLeaveWait(t *testing.T) {
	e := &engine{cfg: &config.Config{}, o: Options{Timing: Timing{Step: time.Second}}}
	if got := e.leaveWait(); got != 5*time.Minute {
		t.Errorf("leaveWait with LeaveWait unset = %v; want 5m", got)
	}
	e.o.Timing = Timing{Step: time.Second, LeaveWait: 7 * time.Second}
	if got := e.leaveWait(); got != 7*time.Second {
		t.Errorf("leaveWait with LeaveWait 7s = %v; want 7s", got)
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

// PF33 (b): broker 12 already absent at the first good poll is still the leave, at that poll,
// but it may have left long before the watch began, so when it left is unknown: the verdict is
// inconclusive, and the event's numbers are still kept.
func TestWatchBrokerAbsentAtTheFirstPoll(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	w.add(failedPoll(0)) // a failed poll is not the first good one
	w.add(poll(1, no12, short12...))
	if !w.Left || w.Watched != 12 || !w.DetectedAt.Equal(at(1)) || !w.LeftAt.Equal(at(1)) || !w.GoneAtStart {
		t.Errorf("Left %v Watched %d detected %v left %v gone at start %v; want left 12 at 1, 1, gone at start",
			w.Left, w.Watched, w.DetectedAt.Sub(t0), w.LeftAt.Sub(t0), w.GoneAtStart)
	}
	feed(w, 2, 5, all3, short12)
	w.add(poll(6, all3, fullISR...))
	f := passFacts()
	f.fromWatch(w)
	status, verdict, _ := judgeBrokerLoss(f)
	if want := "⚠️ Broker loss: broker 12 was already gone at the first metadata poll, so when it left is unknown; not judged."; status != "inconclusive" || verdict != want {
		t.Errorf("judged %q %q; want inconclusive %q", status, verdict, want)
	}
	bl := &BrokerLoss{}
	bl.record(f, w)
	if bl.LeftBroker == nil || bl.RecoverySeconds == nil || *bl.RecoverySeconds != 5 || bl.OutSeconds == nil || *bl.OutSeconds != 1 {
		t.Errorf("result %+v; want the numbers kept: broker 12, recovery 5 s, out 1 s", bl)
	}

	// Out of every ISR it replicates at the first good poll is a sign of the leave too.
	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, short12...))
	w.add(poll(2, no12, short12...))
	if !w.GoneAtStart || !w.LeftAt.Equal(at(0)) {
		t.Errorf("out of every ISR at the first poll, absent at 2: gone at start %v, left %v; want true, 0", w.GoneAtStart, w.LeftAt.Sub(t0))
	}

	// Seen listed and in its ISRs before the leave: when it left is bounded.
	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	w.add(poll(1, no12, short12...))
	if w.GoneAtStart {
		t.Error("listed and in every ISR at 0, absent at 1: gone at start; want false")
	}
	// Out of every ISR at the first poll, back in two of its ISRs at 1, absent at 2: seen at 1.
	// The clock still starts at 0 (no full poll since the drop): later than the leave it can't be.
	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, short12...))
	w.add(poll(1, all3, partShort...))
	w.add(poll(2, no12, short12...))
	if w.GoneAtStart || !w.LeftAt.Equal(at(0)) {
		t.Errorf("drop at 0, in two ISRs at 1, absent at 2: gone at start %v, left %v; want false, 0", w.GoneAtStart, w.LeftAt.Sub(t0))
	}
}

// PF33 (a): failed polls around the leave can hide when it happened, so the gap from the last
// good poll that saw the watched broker listed and in its ISRs to the leave counts in the
// longest gap; over maxPollGap, the verdict is inconclusive and the gap is recorded.
func TestWatchGapBeforeTheLeave(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	for s := 1; s <= 8; s++ {
		w.add(failedPoll(s))
	}
	w.add(poll(9, no12, short12...))
	feed(w, 10, 12, all3, short12)
	w.add(poll(13, all3, fullISR...))
	if w.LongestGap != 9*time.Second || w.GoneAtStart {
		t.Errorf("good poll at 0, failed 1-8, absent at 9: LongestGap %v gone at start %v; want 9s, false", w.LongestGap, w.GoneAtStart)
	}
	f := passFacts()
	f.fromWatch(w)
	status, verdict, _ := judgeBrokerLoss(f)
	if want := "⚠️ Broker loss: metadata unreadable for 9 s during the event; not judged."; status != "inconclusive" || verdict != want {
		t.Errorf("judged %q %q; want inconclusive %q", status, verdict, want)
	}
	bl := &BrokerLoss{}
	bl.record(f, w)
	if bl.LongestPollGapSeconds != 9 {
		t.Errorf("longest_poll_gap_seconds %v; want 9", bl.LongestPollGapSeconds)
	}

	// Backdated: the gap runs from the last poll that saw 12 in its ISRs (0) to the drop (7).
	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	for s := 1; s <= 6; s++ {
		w.add(failedPoll(s))
	}
	w.add(poll(7, all3, short12...))
	w.add(poll(9, no12, short12...))
	if !w.LeftAt.Equal(at(7)) || w.LongestGap != 7*time.Second {
		t.Errorf("seen at 0, failed 1-6, dropped at 7, absent at 9: left %v, LongestGap %v; want 7, 7s", w.LeftAt.Sub(t0), w.LongestGap)
	}

	// A gap before the last poll that saw 12 listed and in its ISRs doesn't bear on the leave,
	// even one that ended at a poll with 12 out of every ISR.
	w = newWatch(ptr(12), all3, 240*time.Second)
	w.add(poll(0, all3, fullISR...))
	for s := 1; s <= 8; s++ {
		w.add(failedPoll(s))
	}
	w.add(poll(9, all3, short12...))
	w.add(poll(10, all3, fullISR...))
	w.add(poll(11, no12, short12...))
	if w.LongestGap != time.Second || !w.LeftAt.Equal(at(11)) {
		t.Errorf("seen at 0, failed 1-8, out of every ISR at 9, seen at 10, absent at 11: LongestGap %v, left %v; want 1s, 11",
			w.LongestGap, w.LeftAt.Sub(t0))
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

func TestManagedHost(t *testing.T) {
	for _, tc := range []struct {
		bootstrap []string
		want      string
	}{
		{[]string{"pkc-ab12.us-east-1.aws.confluent.cloud:9092"}, "pkc-ab12.us-east-1.aws.confluent.cloud"},
		{[]string{"localhost:9092", "PKC-AB12.US-EAST-1.AWS.CONFLUENT.CLOUD:9092"}, "PKC-AB12.US-EAST-1.AWS.CONFLUENT.CLOUD"},
		{[]string{"kafka.confluent.cloud.example.com:9092"}, ""},
		{[]string{"localhost:9092"}, ""},
	} {
		if got := managedHost(tc.bootstrap); got != tc.want {
			t.Errorf("managedHost(%q) = %q; want %q", tc.bootstrap, got, tc.want)
		}
	}
}

func TestBrokerLossGate(t *testing.T) {
	cloud := []string{"pkc-ab12.us-east-1.aws.confluent.cloud:9092"}
	lab := []string{"localhost:9092"}
	for _, tc := range []struct {
		name        string
		bootstrap   []string
		brokers     int
		capacityLow float64
		want        string
	}{
		{"managed beats one broker", cloud, 1, 0.5, "the target is Confluent Cloud (pkc-ab12.us-east-1.aws.confluent.cloud), whose brokers you can't restart"},
		{"one broker beats no 1x pass", lab, 1, 0.5, "the cluster has one broker"},
		{"no 1x pass", lab, 3, 0.5, "no keep-up step at 1× or above passed"},
		{"1x with 3 brokers runs", lab, 3, 1, ""},
		{"1x with 2 brokers runs", lab, 2, 1, ""},
	} {
		if got := brokerLossGate(tc.bootstrap, tc.brokers, tc.capacityLow); got != tc.want {
			t.Errorf("%s: brokerLossGate = %q; want %q", tc.name, got, tc.want)
		}
	}
}

// observed builds consume.Seconds through a real Observer: one E2E per entry, keyed by the
// second after t0.
func observed(e2e map[int]time.Duration) []consume.Second {
	o := consume.NewObserver()
	for sec, d := range e2e {
		o.RecordE2E(at(sec), d)
	}
	return o.Seconds()
}

func TestBaselineP99(t *testing.T) {
	secs := observed(map[int]time.Duration{0: 50 * time.Millisecond, 1: 8 * time.Millisecond, 2: 7 * time.Millisecond, 3: 12 * time.Millisecond})
	got := baselineP99(secs, at(1), at(4))
	if want := secs[3].Latency().P99; !got.OK || got.V != want {
		t.Errorf("baselineP99 over 8, 7, 12 (50 before from) = %+v; want %v (the 12 ms second)", got, want)
	}
	if got := baselineP99(secs, at(1), at(3)); !got.OK || got.V != secs[1].Latency().P99 {
		t.Errorf("baselineP99 over [1, 3) = %+v; want the 8 ms second's %v (to is excluded)", got, secs[1].Latency().P99)
	}
	want := window.Value{Why: "the observer read nothing in the baseline minute"}
	if got := baselineP99(secs, at(10), at(70)); got != want {
		t.Errorf("baselineP99 with no seconds = %+v; want %+v", got, want)
	}
}

// sendSecs gives each listed second after t0 n records sent.
func sendSecs(sent map[int]int64) []replay.SendSecond {
	var out []replay.SendSecond
	for sec, n := range sent {
		out = append(out, replay.SendSecond{Unix: at(sec).Unix(), Sent: n})
	}
	return out
}

func TestEventLatency(t *testing.T) {
	ms := time.Millisecond
	busy := sendSecs(map[int]int64{0: 500, 1: 500, 2: 500, 3: 500, 4: 500, 5: 500, 6: 500})

	secs := observed(map[int]time.Duration{0: 8 * ms, 1: 459 * ms, 2: 14 * ms})
	peak, over, stall := eventLatency(secs, busy, at(0), at(3), 100)
	if want := secs[1].Latency().P99; !peak.OK || peak.V != want || over != 1 || stall != 0 {
		t.Errorf("p99s 8, 459, 14 at P 100: peak %+v, over %d, stall %d; want peak %v, over 1, stall 0", peak, over, stall, want)
	}

	// A p99 exactly at P is not over (HDR reads 100 ms as its bucket top, so P is that).
	secs = observed(map[int]time.Duration{0: 100 * ms})
	if _, over, _ := eventLatency(secs, busy, at(0), at(1), secs[0].Latency().P99); over != 0 {
		t.Errorf("a p99 exactly at P: over %d; want 0", over)
	}

	// Second 1 sent 500 and read nothing: a stall, over P.
	secs = observed(map[int]time.Duration{0: 8 * ms, 2: 9 * ms})
	if _, over, stall := eventLatency(secs, busy, at(0), at(3), 100); over != 1 || stall != 1 {
		t.Errorf("one sent, unread second: over %d, stall %d; want 1, 1", over, stall)
	}

	// Seconds 1 and 2 unread, 3 read, 4 unread: the longest run is 2.
	secs = observed(map[int]time.Duration{0: 8 * ms, 3: 9 * ms})
	if _, over, stall := eventLatency(secs, busy, at(0), at(5), 100); over != 3 || stall != 2 {
		t.Errorf("unread seconds 1, 2 and 4: over %d, stall %d; want 3, 2", over, stall)
	}

	// Second 1 sent nothing and read nothing: neither over nor a stall, and it ends a run.
	quiet := sendSecs(map[int]int64{0: 500, 2: 500, 3: 500})
	secs = observed(map[int]time.Duration{})
	if peak, over, stall := eventLatency(secs, quiet, at(0), at(4), 100); over != 3 || stall != 2 || peak != (window.Value{Why: "no reads in the event"}) {
		t.Errorf("sent 0, 2, 3, read nothing: peak %+v, over %d, stall %d; want unknown (no reads in the event), 3, 2", peak, over, stall)
	}
	if _, over, stall := eventLatency(secs, quiet, at(1), at(2), 100); over != 0 || stall != 0 {
		t.Errorf("a second with nothing sent and nothing read: over %d, stall %d; want 0, 0", over, stall)
	}

	// A read outside [from, to) is not the event's.
	secs = observed(map[int]time.Duration{0: 459 * ms, 1: 8 * ms, 3: 459 * ms})
	if peak, over, _ := eventLatency(secs, busy, at(1), at(3), 100); over != 1 || peak.V != secs[1].Latency().P99 {
		t.Errorf("459 ms just outside the event: peak %+v, over %d; want the 8 ms second's p99 and 1 stall second", peak, over)
	}
}

func TestUnderstudyBehind(t *testing.T) {
	event := 60 * time.Second
	behind := replay.SendWindow{Scheduled: 12000, Sent: 9000, Acked: 9000, Delay: hdr.Latency{OK: true, P99: 2400}, Ack: hdr.Latency{OK: true, P99: 12}}
	if !understudyBehind(behind, event, 100) {
		t.Error("sent 9000 of 12000 with ack p99 12 ms: false; want true (Understudy was the limit)")
	}
	slow := behind
	slow.Ack.P99 = 459
	if understudyBehind(slow, event, 100) {
		t.Error("sent 9000 of 12000 with ack p99 459 ms: true; want false (the cluster held the sends)")
	}
	held := behind
	held.Throttle = 3 * time.Second // 5% of the event
	if understudyBehind(held, event, 100) {
		t.Error("throttled 5% of the event: true; want false (a broker held the sends)")
	}
	kept := replay.SendWindow{Scheduled: 12000, Sent: 12000, Acked: 12000, Delay: hdr.Latency{OK: true, P99: 4}, Ack: hdr.Latency{OK: true, P99: 12}}
	if understudyBehind(kept, event, 100) {
		t.Error("on schedule: true; want false")
	}
}

// I2 / PF34: a recovered event in which Understudy sent nothing (the replayed window is quiet
// there: Scheduled 0) and the observer read nothing has no per-second p99, so it is inconclusive,
// not a pass stating a p99 it never measured (the final review's probe 1).
func TestJudgeBrokerLossQuietEvent(t *testing.T) {
	w := newWatch(ptr(12), all3, 240*time.Second)
	feed(w, 0, 2, all3, fullISR)
	feed(w, 3, 12, no12, short12)
	w.add(poll(13, all3, fullISR...))
	bl := &BrokerLoss{TailStarted: at(13), EndedAt: at(18)}
	f := brokerLossFacts{Want: ptr(12), Threshold: 120 * time.Second, Limit: 240 * time.Second, P99Ms: 100, Baseline: window.Value{V: 8, OK: true}}
	f.fromWatch(w)
	nothing := func(int64, int64) replay.SendWindow { return replay.SendWindow{} }
	eventFacts(&f, w, bl, nothing, func() string { return "" }, nil, nil)
	status, verdict, reasons := judgeBrokerLoss(f)
	if want := "⚠️ Broker loss: no end-to-end latency was measured during the event; not judged."; status != "inconclusive" || verdict != want || reasons != nil {
		t.Errorf("sent nothing, read nothing, recovered in 10 s: %q %q %q; want inconclusive %q", status, verdict, reasons, want)
	}
}

// passFacts is a broker-loss event that passes: broker 12 asked for and left, back and full
// in 12.6 s, p99 under 100 ms throughout.
func passFacts() brokerLossFacts {
	want := int32(12)
	return brokerLossFacts{
		Want: &want, Watched: 12, Left: true, Returned: true, Full: true,
		Recovery: 12600 * time.Millisecond, Threshold: 120 * time.Second, Limit: 240 * time.Second,
		Baseline: window.Value{V: 8, OK: true}, Peak: window.Value{V: 41, OK: true}, P99Ms: 100,
		Sends: replay.SendWindow{Scheduled: 12000, Sent: 12000, Acked: 12000},
	}
}

func TestJudgeBrokerLoss(t *testing.T) {
	behindText := "Understudy fell behind its own schedule during the event (sent 9,000 of 12,000 scheduled, ack p99 12 ms); not judged."
	goneText := "broker 12 was already gone at the first metadata poll, so when it left is unknown; not judged."
	noP99Text := "no end-to-end latency was measured during the event; not judged."
	behind := func(f *brokerLossFacts) {
		f.Behind = true
		f.Sends = replay.SendWindow{Scheduled: 12000, Sent: 9000, Acked: 9000, Ack: hdr.Latency{OK: true, P99: 12}}
	}
	for _, tc := range []struct {
		name    string
		change  func(*brokerLossFacts)
		status  string
		verdict string
		reasons []string
	}{
		{"pass", func(*brokerLossFacts) {}, "pass", "✅ Broker loss: broker 12 recovered in 13 s; p99 stayed under 100 ms (peak 41 ms).", nil},
		{"recovery rounds up", func(f *brokerLossFacts) { f.Recovery = 12100 * time.Millisecond }, "pass", "✅ Broker loss: broker 12 recovered in 13 s; p99 stayed under 100 ms (peak 41 ms).", nil},
		{"recovery at the threshold passes", func(f *brokerLossFacts) { f.Recovery = 120 * time.Second }, "pass", "✅ Broker loss: broker 12 recovered in 120 s; p99 stayed under 100 ms (peak 41 ms).", nil},
		{"recovery 1 ms over fails", func(f *brokerLossFacts) { f.Recovery = 120*time.Second + time.Millisecond }, "fail", "❌ Broker loss: broker 12 left; ISR was full again after 121 s, over the 120 s limit.", nil},
		{"recovery 170 s", func(f *brokerLossFacts) { f.Recovery = 170 * time.Second }, "fail", "❌ Broker loss: broker 12 left; ISR was full again after 170 s, over the 120 s limit.", nil},
		// Never returned, with no partitions to name: no "short on 0 partitions" reason.
		{"not returned", func(f *brokerLossFacts) { f.Returned, f.Full = false, false }, "fail", "❌ Broker loss: broker 12 never returned within 240 s.", nil},
		{"short 14", func(f *brokerLossFacts) { f.Full, f.Short = false, 14 }, "fail", "❌ Broker loss: ISR still short on 14 partitions 240 s after broker 12 left.", nil},
		{"short 1", func(f *brokerLossFacts) { f.Full, f.Short = false, 1 }, "fail", "❌ Broker loss: ISR still short on 1 partition 240 s after broker 12 left.", nil},
		{"failed sends", func(f *brokerLossFacts) { f.Sends.Failed, f.FirstErr = 312, "NOT_ENOUGH_REPLICAS" }, "fail", "❌ Broker loss: 312 sends failed during the event (NOT_ENOUGH_REPLICAS).", nil},
		{"failed sends, no error text", func(f *brokerLossFacts) { f.Sends.Failed = 1312 }, "fail", "❌ Broker loss: 1,312 sends failed during the event.", nil},
		{"one failed send", func(f *brokerLossFacts) { f.Sends.Failed = 1 }, "fail", "❌ Broker loss: 1 send failed during the event.", nil},
		// Before any leave, only the outcome's own text: no event row applies.
		{"signal before any leave", func(f *brokerLossFacts) {
			f.Left, f.Returned, f.Full, f.Recovery, f.Signal = false, false, false, 0, true
			behind(f)
			f.Sends.Failed = 3
		}, "inconclusive", "⚠️ Broker loss: stopped by signal before the event finished.", nil},
		{"replay error before any leave", func(f *brokerLossFacts) {
			f.Left, f.Returned, f.Full, f.Recovery, f.Err = false, false, false, 0, "replay: boom"
		}, "inconclusive", "⚠️ Broker loss: replay: boom.", nil},
		{"no leave and nothing else", func(f *brokerLossFacts) { f.Left, f.Returned, f.Full, f.Recovery = false, false, false, 0 }, "inconclusive",
			"⚠️ Broker loss: no broker left; not judged.", nil},
		{"not run from its gate", func(f *brokerLossFacts) {
			*f = brokerLossFacts{NotRun: brokerLossGate([]string{"localhost:9092"}, 1, 1)}
		}, "not run", "⚠️ Broker loss: not run: the cluster has one broker.", nil},
		{"p99 over", func(f *brokerLossFacts) {
			f.Recovery, f.Peak, f.Over = 48*time.Second, window.Value{V: 410, OK: true}, 3
		}, "degraded",
			"⚠️ Broker loss: recovered in 48 s, but p99 hit 410 ms during the event.", nil},
		{"stall only", func(f *brokerLossFacts) { f.Recovery, f.Over, f.Stall = 48*time.Second, 4, 4 }, "degraded",
			"⚠️ Broker loss: recovered in 48 s, but the observer read nothing for 4 s during the event.", nil},
		// PF38: a stall with no reads at all is measured (records were due, none were read), so
		// degraded; PF34: no p99 and no stall (nothing was due) is unmeasured, so inconclusive.
		{"stall only, no reads at all", func(f *brokerLossFacts) {
			f.Recovery, f.Peak, f.Over, f.Stall = 48*time.Second, window.Value{Why: "no reads in the event"}, 4, 4
		}, "degraded", "⚠️ Broker loss: recovered in 48 s, but the observer read nothing for 4 s during the event.", nil},
		{"no event p99", func(f *brokerLossFacts) { f.Peak = window.Value{Why: "no reads in the event"} }, "inconclusive", "⚠️ Broker loss: " + noP99Text, nil},
		{"no leave, no event p99", func(f *brokerLossFacts) {
			f.Left, f.Returned, f.Full, f.Recovery, f.Peak = false, false, false, 0, window.Value{Why: "no reads in the event"}
		}, "inconclusive", "⚠️ Broker loss: no broker left; not judged.", nil},
		{"failed sends beat no event p99", func(f *brokerLossFacts) { f.Sends.Failed, f.Peak = 2, window.Value{Why: "no reads in the event"} }, "fail",
			"❌ Broker loss: 2 sends failed during the event.", []string{noP99Text}},
		{"no baseline beats no event p99", func(f *brokerLossFacts) {
			f.Baseline, f.Peak = window.Value{Why: "gone"}, window.Value{Why: "no reads in the event"}
		}, "inconclusive", "⚠️ Broker loss: no baseline p99 (gone); not judged.", []string{noP99Text}},
		{"p99 over and a stall", func(f *brokerLossFacts) {
			f.Recovery, f.Peak, f.Over, f.Stall = 48*time.Second, window.Value{V: 410, OK: true}, 5, 2
		}, "degraded",
			"⚠️ Broker loss: recovered in 48 s, but p99 hit 410 ms and the observer read nothing for 2 s during the event.", nil},
		{"wrong broker", func(f *brokerLossFacts) { f.WrongBroker, f.Watched = true, 13 }, "inconclusive",
			"⚠️ Broker loss: broker 13 left, not broker 12 (tests.brokerLoss.broker); not judged.", nil},
		{"other left", func(f *brokerLossFacts) { f.OtherLeft = []int32{11} }, "inconclusive", "⚠️ Broker loss: broker 11 also left during the event; not judged.", nil},
		{"two others left", func(f *brokerLossFacts) { f.OtherLeft = []int32{11, 13} }, "inconclusive", "⚠️ Broker loss: broker 11, 13 also left during the event; not judged.", nil},
		{"signal", func(f *brokerLossFacts) { f.Signal = true }, "inconclusive", "⚠️ Broker loss: stopped by signal before the event finished.", nil},
		{"replay error", func(f *brokerLossFacts) { f.Err = "replay: reading the source: EOF" }, "inconclusive", "⚠️ Broker loss: replay: reading the source: EOF.", nil},
		{"gap 5 s passes", func(f *brokerLossFacts) { f.Gap = 5 * time.Second }, "pass", "✅ Broker loss: broker 12 recovered in 13 s; p99 stayed under 100 ms (peak 41 ms).", nil},
		{"gap 5.2 s", func(f *brokerLossFacts) { f.Gap = 5200 * time.Millisecond }, "inconclusive", "⚠️ Broker loss: metadata unreadable for 6 s during the event; not judged.", nil},
		{"gone at the first poll", func(f *brokerLossFacts) { f.GoneAtStart = true }, "inconclusive", "⚠️ Broker loss: " + goneText, nil},
		{"behind", behind, "inconclusive", "⚠️ Broker loss: " + behindText, nil},
		{"no baseline", func(f *brokerLossFacts) {
			f.Baseline = window.Value{Why: "the observer read nothing in the baseline minute"}
		}, "inconclusive",
			"⚠️ Broker loss: no baseline p99 (the observer read nothing in the baseline minute); not judged.", nil},
		{"not run", func(f *brokerLossFacts) {
			*f = brokerLossFacts{NotRun: "no broker left within 5 min of the confirmation"}
		}, "not run",
			"⚠️ Broker loss: not run: no broker left within 5 min of the confirmation.", nil},
		// Precedence.
		{"not run beats wrong broker", func(f *brokerLossFacts) { f.NotRun, f.WrongBroker = "declined at the prompt", true }, "not run",
			"⚠️ Broker loss: not run: declined at the prompt.", nil},
		{"wrong broker beats not returned", func(f *brokerLossFacts) { f.WrongBroker, f.Watched, f.Returned, f.Full = true, 13, false, false }, "inconclusive",
			"⚠️ Broker loss: broker 13 left, not broker 12 (tests.brokerLoss.broker); not judged.",
			[]string{"broker 13 never returned within 240 s."}},
		{"signal beats gap", func(f *brokerLossFacts) { f.Signal, f.Gap = true, 9*time.Second }, "inconclusive",
			"⚠️ Broker loss: stopped by signal before the event finished.", []string{"metadata unreadable for 9 s during the event; not judged."}},
		{"signal beats gone at the first poll", func(f *brokerLossFacts) { f.Signal, f.GoneAtStart = true, true }, "inconclusive",
			"⚠️ Broker loss: stopped by signal before the event finished.", []string{goneText}},
		{"gone at the first poll beats gap", func(f *brokerLossFacts) { f.GoneAtStart, f.Gap = true, 9*time.Second }, "inconclusive",
			"⚠️ Broker loss: " + goneText, []string{"metadata unreadable for 9 s during the event; not judged."}},
		{"gone at the first poll beats not returned", func(f *brokerLossFacts) { f.GoneAtStart, f.Returned, f.Full = true, false, false }, "inconclusive",
			"⚠️ Broker loss: " + goneText, []string{"broker 12 never returned within 240 s."}},
		{"not returned beats behind", func(f *brokerLossFacts) { behind(f); f.Returned, f.Full, f.Short = false, false, 6 }, "fail",
			"❌ Broker loss: broker 12 never returned within 240 s.",
			[]string{"ISR still short on 6 partitions 240 s after broker 12 left.", behindText}},
		{"failed sends beat a replay error", func(f *brokerLossFacts) { f.Sends.Failed, f.Err = 2, "replay: boom" }, "fail",
			"❌ Broker loss: 2 sends failed during the event.", []string{"replay: boom."}},
		{"a replay error beats behind", func(f *brokerLossFacts) { behind(f); f.Err = "replay: boom" }, "inconclusive",
			"⚠️ Broker loss: replay: boom.", []string{behindText}},
		{"behind beats over", func(f *brokerLossFacts) { behind(f); f.Over = 3 }, "inconclusive", "⚠️ Broker loss: " + behindText, nil},
		{"no baseline beats over", func(f *brokerLossFacts) { f.Baseline, f.Over = window.Value{Why: "gone"}, 3 }, "inconclusive",
			"⚠️ Broker loss: no baseline p99 (gone); not judged.", nil},
	} {
		f := passFacts()
		tc.change(&f)
		status, verdict, reasons := judgeBrokerLoss(f)
		if status != tc.status || verdict != tc.verdict || !reflect.DeepEqual(reasons, tc.reasons) {
			t.Errorf("%s:\n got %q %q %q\nwant %q %q %q", tc.name, status, verdict, reasons, tc.status, tc.verdict, tc.reasons)
		}
	}
}
