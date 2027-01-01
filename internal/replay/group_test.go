package replay

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A reset must reach every partition it was given: one that lands in a rebalance can find
// a partition held by no member, and skipping it silently would carry a backlog into the
// step. Members each report what they set; together they must cover ends.
func TestUnresetNamesThePartitionsNoMemberReset(t *testing.T) {
	ends := map[string]map[int32]int64{"orders": {0: 100, 1: 100, 2: 100}, "refunds": {0: 7}}
	set := func(topic string, ps ...int32) kadm.TopicsSet {
		s := kadm.TopicsSet{}
		s.Add(topic, ps...)
		return s
	}
	all := set("orders", 0, 1, 2)
	all.Add("refunds", 0)
	cases := []struct {
		name    string
		members []kadm.TopicsSet
		want    string // "" for no error
	}{
		{"one member reset everything", []kadm.TopicsSet{all}, ""},
		{"two members cover everything between them", []kadm.TopicsSet{set("orders", 0, 2), func() kadm.TopicsSet { s := set("orders", 1); s.Add("refunds", 0); return s }()}, ""},
		{"one partition missing", []kadm.TopicsSet{set("orders", 0, 2), set("refunds", 0)},
			"3 of 4 partitions reset (not reset: orders[1]): the group was rebalancing"},
		{"a member with nothing, another missing two", []kadm.TopicsSet{nil, set("orders", 1)},
			"1 of 4 partitions reset (not reset: orders[0], orders[2], refunds[0]): the group was rebalancing"},
	}
	for _, c := range cases {
		got := fmt.Sprint(unreset(ends, c.members...))
		if c.want == "" && got != "<nil>" || c.want != "" && got != c.want {
			t.Errorf("%s: unreset = %s, want %q", c.name, got, c.want)
		}
	}
}

// A rebalance counts once however many members saw it: members of one rebalance share its
// generation. Both ends of the window count.
func TestRebalancesCountsGenerationsInTheWindow(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	events := []groupEvent{
		{At: at(1), Generation: 1},
		{At: at(2), Generation: 2}, // two members in the same rebalance
		{At: at(2), Generation: 2},
		{At: at(9), Generation: 3},
	}
	cases := []struct {
		name     string
		events   []groupEvent
		from, to time.Time
		want     int
	}{
		{"two generations, three events", events, at(0), at(5), 2},
		{"a window before every event", events, at(-10), at(-1), 0},
		{"events before the window don't count", events, at(5), at(10), 1},
		{"an event on the window's end", events, at(0), at(2), 2},
		{"an event on the window's start", events, at(2), at(5), 1},
		{"no events", nil, at(0), at(5), 0},
	}
	for _, c := range cases {
		if got := rebalances(c.events, c.from, c.to); got != c.want {
			t.Errorf("%s: rebalances = %d, want %d", c.name, got, c.want)
		}
	}
}

// The group is ready once its stable generation gives every partition to a member, the
// member has taken it (its assign callback ran), and every member has joined. Any one alone
// lets a rebalance land after "ready": in a cooperative revoke round the group assigns
// fewer partitions than the members still hold; a stable group's assignment reaches a
// member before its callback runs; and the first member, joining alone (the lab's
// group.initial.rebalance.delay.ms is 0), holds every partition until the others join.
func TestGroupIsReadyOnceEveryPartitionAndMemberIs(t *testing.T) {
	start := map[string]map[int32]int64{"orders": {0: 0, 1: 0, 2: 0}}
	set := func(ps ...int32) kadm.TopicsSet {
		s := kadm.TopicsSet{}
		s.Add("orders", ps...)
		return s
	}
	cases := []struct {
		name           string
		state          string
		joined         int
		inGroup, taken kadm.TopicsSet
		want           string
	}{
		{"ready", "Stable", 4, set(0, 1, 2), set(0, 1, 2), ""},
		{"cooperative revoke round", "Stable", 4, set(0), set(0, 1, 2), "1 of 3 partitions assigned"},
		{"an assign callback still to run", "Stable", 4, set(0, 1, 2), set(0, 1), "2 of 3 partitions assigned"},
		{"rebalancing", "PreparingRebalance", 4, set(0, 1, 2), set(0, 1, 2), "0 of 3 partitions assigned"},
		{"the first member alone holds every partition", "Stable", 1, set(0, 1, 2), set(0, 1, 2), "1 of 4 members joined"},
	}
	for _, c := range cases {
		if got := notReady(start, 4, c.state, c.joined, c.inGroup, c.taken); got != c.want {
			t.Errorf("%s: notReady = %q, want %q", c.name, got, c.want)
		}
	}
}

// Rejoin on a group whose members still run would start more beside them, and its failure
// path would block on the old poll loops. It refuses, and leaves the running members to
// their owner (Stop, Close). The group here has no client: the guard must come first.
func TestRejoinRefusesWhileMembersStillRun(t *testing.T) {
	g := &Group{name: "understudy-x", members: []*member{{}}}
	err := g.Rejoin(t.Context(), time.Second)
	if want := "consumer group understudy-x: rejoin: members still running"; err == nil || err.Error() != want {
		t.Errorf("Rejoin with a member running: %v; want %q", err, want)
	}
	if len(g.members) != 1 {
		t.Errorf("Rejoin left %d members; want the caller's 1 untouched", len(g.members))
	}
}

// limitHook keeps the fetch limit of the client it is given to, before that client does anything.
type limitHook struct{ limit any }

func (h *limitHook) OnNewClient(cl *kgo.Client) { h.limit = cl.OptValue(kgo.FetchMaxPartitionBytes) }

// A member asks for at most 1 MiB of a partition in a fetch, whatever the run's batchBytes: the report
// writes that number beside the observer's limit. No client here can reach a network.
func TestGroupMemberKeepsTheDefaultFetchLimit(t *testing.T) {
	noNetwork := kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("this test has no network")
	})
	admCl, err := kgo.NewClient(noNetwork)
	if err != nil {
		t.Fatal(err)
	}
	defer admCl.Close()
	h := &limitHook{}
	g := &Group{name: "understudy-x", adm: kadm.NewClient(admCl), st: NewStats(), conn: []kgo.Opt{kgo.WithHooks(h), noNetwork},
		topics: []string{"bench.payments"}, nmembers: 1, commitInterval: time.Second,
		start: map[string]map[int32]int64{"bench.payments": {0: 0}}}
	done, cancel := context.WithCancel(t.Context())
	cancel()
	if err := g.join(done, kgo.NewOffset().AtEnd(), 0); err == nil {
		t.Error("join without a network gives no error")
	}
	g.leave()
	if h.limit != int32(1<<20) {
		t.Errorf("a member asks for at most %v bytes of a partition in a fetch, want %d", h.limit, 1<<20)
	}
}

// Every record a member's fetch buffered goes to the joiner with the time it was buffered,
// taken before anything else, as the observer's hook takes it.
func TestReadHookTimesTheBufferedRecord(t *testing.T) {
	type call struct {
		topic     string
		partition int32
		offset    int64
		at        time.Time
	}
	var calls []call
	h := readHook{read: func(topic string, partition int32, offset int64, at time.Time) {
		calls = append(calls, call{topic, partition, offset, at})
	}}
	before := time.Now()
	h.OnFetchRecordBuffered(&kgo.Record{Topic: "t", Partition: 2, Offset: 41})
	after := time.Now()
	if len(calls) != 1 {
		t.Fatalf("read called %d times, want 1", len(calls))
	}
	c := calls[0]
	if c.topic != "t" || c.partition != 2 || c.offset != 41 {
		t.Errorf("read got (%s, %d, %d), want (t, 2, 41)", c.topic, c.partition, c.offset)
	}
	if c.at.Before(before) || c.at.After(after) {
		t.Errorf("read time %v, want within [%v, %v]", c.at, before, after)
	}
}
