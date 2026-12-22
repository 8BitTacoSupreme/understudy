package replay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// GroupClientID is the client.id of every member of Understudy's own consumer group: a
// broker quota can name it, and preflight can find one.
const GroupClientID = "understudy-consumer"

// groupPoll bounds each member's poll, so a reset is served even when nothing flows.
const groupPoll = 250 * time.Millisecond

// groupCleanup bounds removing the group after a failed start.
const groupCleanup = 30 * time.Second

// Group is Understudy's own consumer group on the target: members that read the replayed
// topics and drop every record, so the group's lag says whether a consumer keeps up.
type Group struct {
	name    string
	admCl   *kgo.Client
	adm     *kadm.Client
	members []*member
	st      *Stats       // the broker throttle the members were given
	read    atomic.Int64 // records the members polled
	onRead  func(topic string, partition int32, offset int64, at time.Time)

	// What a rejoin needs to start members again.
	conn           []kgo.Opt
	topics         []string
	nmembers       int
	commitInterval time.Duration
	start          map[string]map[int32]int64 // the partitions readiness checks

	stop context.CancelFunc // the members' poll loops
	wg   sync.WaitGroup

	mu     sync.Mutex
	events []groupEvent
}

// readHook gives the joiner each record a member's fetch buffered, timed as the observer times its reads.
type readHook struct {
	read func(topic string, partition int32, offset int64, at time.Time)
}

func (h readHook) OnFetchRecordBuffered(r *kgo.Record) {
	at := time.Now() // first, as the observer's hook does
	h.read(r.Topic, r.Partition, r.Offset, at)
}

var _ kgo.HookFetchRecordBuffered = readHook{}

// member is one client of the group, with the partitions its callbacks say it holds.
type member struct {
	cl     *kgo.Client
	resets chan reset

	mu    sync.Mutex
	owned kadm.TopicsSet
}

// reset asks a member to move its partitions to ends and commit them, reporting on done.
type reset struct {
	ctx  context.Context
	ends map[string]map[int32]int64
	done chan<- resetDone
}

// resetDone is what one member reset: the partitions it set and committed, or its error.
type resetDone struct {
	set kadm.TopicsSet
	err error
}

// groupEvent is one assign, revoke or loss a member's callback saw, with the member's
// generation then.
type groupEvent struct {
	At         time.Time
	Generation int32
}

// rebalances is the number of distinct generations among events in [from, to]: the
// members of one rebalance share its generation, so it counts once however many saw it.
func rebalances(events []groupEvent, from, to time.Time) int {
	gens := map[int32]bool{}
	for _, e := range events {
		if !e.At.Before(from) && !e.At.After(to) {
			gens[e.Generation] = true
		}
	}
	return len(gens)
}

// notReady says what the group still lacks, or "" once it is ready. A partition in start
// is assigned when the group's stable generation gives it to a member (inGroup) and a
// member has taken it (taken: its assign callback ran). Then every member must have
// joined. Members join one at a time, so each condition alone lets a rebalance land after
// "ready": see TestGroupIsReadyOnceEveryPartitionAndMemberIs.
func notReady(start map[string]map[int32]int64, members int, state string, joined int, inGroup, taken kadm.TopicsSet) string {
	if state != "Stable" {
		inGroup = nil // a rebalancing group's assignment is its last generation's
	}
	n, m := 0, 0
	for t, ps := range start {
		for p := range ps {
			m++
			if inGroup.Lookup(t, p) && taken.Lookup(t, p) {
				n++
			}
		}
	}
	if n < m {
		return fmt.Sprintf("%d of %d partitions assigned", n, m)
	}
	if joined != members {
		return fmt.Sprintf("%d of %d members joined", joined, members)
	}
	return ""
}

// unreset names the partitions in ends that no member reset, or is nil when the members
// (each reporting what it set and committed) cover them all. A member resets only what it
// holds, so a reset that lands in a rebalance finds partitions held by no one.
func unreset(ends map[string]map[int32]int64, members ...kadm.TopicsSet) error {
	var missing []string
	n := 0
	for _, t := range slices.Sorted(maps.Keys(ends)) {
		for _, p := range slices.Sorted(maps.Keys(ends[t])) {
			n++
			if !slices.ContainsFunc(members, func(s kadm.TopicsSet) bool { return s.Lookup(t, p) }) {
				missing = append(missing, fmt.Sprintf("%s[%d]", t, p))
			}
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("%d of %d partitions reset (not reset: %s): the group was rebalancing", n-len(missing), n, strings.Join(missing, ", "))
}

// StartGroup commits start for the new group name, then starts members clients that read
// start's topics from there, and returns once every partition in start is assigned and
// every member has joined. If that takes longer than wait, or the commit or a client
// fails, it stops what it started and says why, with the ACL the group needs; if ctx ends
// it, it still stops what it started, and the error is ctx's. conn reaches the target
// (kconn.Opts). When read isn't nil, every member gives it each record its fetch buffered,
// with the time it was buffered.
func StartGroup(ctx context.Context, conn []kgo.Opt, name string, members int, commitInterval time.Duration,
	start map[string]map[int32]int64, wait time.Duration, read func(topic string, partition int32, offset int64, at time.Time)) (*Group, error) {
	fail := func(cause error) error {
		if errors.Is(cause, ctx.Err()) { // the caller ended the start (ctx.Err() is nil until then): no ACL to blame
			return fmt.Errorf("consumer group %s: %w", name, cause)
		}
		return fmt.Errorf("consumer group %s: %w: Understudy's own group needs READ on consumer groups prefixed %q; set target.consumers.members: 0 to run without it",
			name, cause, config.OwnGroupPrefix)
	}
	admCl, err := kgo.NewClient(slices.Concat(conn, []kgo.Opt{kgo.ClientID(GroupClientID)})...)
	if err != nil {
		return nil, fail(err)
	}
	g := &Group{name: name, admCl: admCl, adm: kadm.NewClient(admCl), st: NewStats()}
	// abort stops what StartGroup started, on a ctx of its own: ctx may be what ended the
	// start, and a dead one would leave the group and its commit behind.
	abort := func(cause error) error {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), groupCleanup)
		defer cancel()
		return errors.Join(fail(cause), g.Close(cctx))
	}
	// The group is new and empty, so a plain commit is accepted: lag is defined from the
	// first tick, and the members start where it says.
	var offsets kadm.Offsets
	topics := make([]string, 0, len(start))
	for t, ps := range start {
		topics = append(topics, t)
		for p, o := range ps {
			offsets.AddOffset(t, p, o, -1)
		}
	}
	rs, err := g.adm.CommitOffsets(ctx, name, offsets)
	if err == nil {
		err = rs.Error()
	}
	if err != nil {
		admCl.Close()
		return nil, fail(err)
	}
	g.conn, g.topics, g.nmembers, g.commitInterval, g.start, g.onRead = conn, topics, members, commitInterval, start, read
	if err := g.join(ctx, kgo.NewOffset().AtEnd(), wait); err != nil {
		return nil, abort(err)
	}
	return g, nil
}

// join starts the group's members, which read from resetTo where the group has no commit
// (or its commit is out of range), and returns once every partition in start is assigned
// and every member has joined, or wait has passed. On an error the members it started are
// still running: the caller stops them.
func (g *Group) join(ctx context.Context, resetTo kgo.Offset, wait time.Duration) error {
	pctx, stop := context.WithCancel(context.Background())
	g.stop = stop
	for range g.nmembers {
		m := &member{resets: make(chan reset)}
		opts := []kgo.Opt{
			kgo.ClientID(GroupClientID),
			kgo.ConsumerGroup(g.name),
			kgo.ConsumeTopics(g.topics...),
			kgo.AutoCommitInterval(g.commitInterval),
			kgo.BlockRebalanceOnPoll(),
			kgo.ConsumeResetOffset(resetTo),
			kgo.OnPartitionsAssigned(func(_ context.Context, cl *kgo.Client, ps map[string][]int32) { g.moved(cl, m, ps, true) }),
			kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, ps map[string][]int32) {
				g.moved(cl, m, ps, false)
				// This callback replaces franz-go's default, which commits what was polled. It
				// still must, or the next owner reads it again. On close too: members commit
				// and leave. A failed commit only means records read twice.
				_ = cl.CommitUncommittedOffsets(ctx)
			}),
			kgo.OnPartitionsLost(func(_ context.Context, cl *kgo.Client, ps map[string][]int32) { g.moved(cl, m, ps, false) }),
			kgo.WithHooks(throttleHook{g.st}),
		}
		if g.onRead != nil {
			opts = append(opts, kgo.WithHooks(readHook{g.onRead}))
		}
		cl, err := kgo.NewClient(slices.Concat(g.conn, opts)...)
		if err != nil {
			return err
		}
		m.cl = cl
		g.members = append(g.members, m)
		g.wg.Go(func() { g.poll(pctx, m) })
	}
	return g.ready(ctx, g.start, g.nmembers, wait)
}

// leave stops the members' poll loops, then has every member commit what it read and
// leave the group. The group and its commits stay.
func (g *Group) leave() {
	if g.stop != nil {
		g.stop()
	}
	g.wg.Wait()
	var left sync.WaitGroup
	for _, m := range g.members {
		left.Go(m.cl.CloseAllowingRebalance)
	}
	left.Wait()
	g.members = nil
}

// Stop makes the members leave the group, each committing what it read first. The group
// stays, with its commits, so lag still builds against them. Calling it twice is safe.
func (g *Group) Stop() { g.leave() }

// Rejoin starts new members, which resume from the group's commits (from the log's start
// where a commit is gone: retention deleted past it), and returns once the group is ready,
// or wait has passed. If it fails, the new members are stopped. Their sends and reads
// count with the earlier ones.
func (g *Group) Rejoin(ctx context.Context, wait time.Duration) error {
	if len(g.members) > 0 { // not leave(): those members are the caller's, to Stop or Close
		return fmt.Errorf("consumer group %s: rejoin: members still running", g.name)
	}
	if err := g.join(ctx, kgo.NewOffset().AtStart(), wait); err != nil {
		g.leave() // the members join started
		return fmt.Errorf("consumer group %s: rejoin: %w", g.name, err)
	}
	return nil
}

// Read is how many records the members have polled so far.
func (g *Group) Read() int64 { return g.read.Load() }

// ready checks every 100 ms until notReady says the group is ready. Once wait has passed,
// the last check's answer is the error.
func (g *Group) ready(ctx context.Context, start map[string]map[int32]int64, members int, wait time.Duration) error {
	deadline := time.Now().Add(wait)
	for {
		ds, err := g.adm.DescribeGroups(ctx, g.name)
		if err == nil {
			err = ds.Error()
		}
		if err == nil {
			d := ds[g.name]
			why := notReady(start, members, d.State, len(d.Members), d.AssignedPartitions(), g.taken())
			if why == "" {
				return nil
			}
			err = fmt.Errorf("%s after %v", why, wait)
		}
		if time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// taken is every partition the members' callbacks say they hold.
func (g *Group) taken() kadm.TopicsSet {
	all := kadm.TopicsSet{}
	for _, m := range g.members {
		m.mu.Lock()
		all.Merge(m.owned)
		m.mu.Unlock()
	}
	return all
}

// moved records that member m took (an assign) or gave up (a revoke or a loss) ps. Any
// partition moving is a rebalance event, at the member's generation.
func (g *Group) moved(cl *kgo.Client, m *member, ps map[string][]int32, took bool) {
	n := 0
	m.mu.Lock()
	for t, p := range ps {
		n += len(p)
		if took {
			m.owned.Add(t, p...)
		} else {
			m.owned.Delete(t, p...)
		}
	}
	m.mu.Unlock()
	if n == 0 {
		return
	}
	_, gen := cl.GroupMetadata()
	g.mu.Lock()
	g.events = append(g.events, groupEvent{At: time.Now(), Generation: gen})
	g.mu.Unlock()
}

// poll is a member's loop: it polls and drops the records, serves a reset between polls,
// while BlockRebalanceOnPoll holds off any rebalance, then lets the group rebalance.
func (g *Group) poll(ctx context.Context, m *member) {
	for ctx.Err() == nil {
		pctx, cancel := context.WithTimeout(ctx, groupPoll)
		g.read.Add(int64(m.cl.PollFetches(pctx).NumRecords()))
		cancel()
		select {
		case r := <-m.resets:
			set, err := m.reset(r.ctx, r.ends)
			r.done <- resetDone{set, err}
		default:
		}
		m.cl.AllowRebalance()
	}
}

// reset moves m's partitions that are in ends to those offsets and commits exactly them:
// the offsets it set, not what franz-go tracks as uncommitted, so the commit doesn't
// depend on what the member has polled. It returns the partitions it set and committed.
func (m *member) reset(ctx context.Context, ends map[string]map[int32]int64) (kadm.TopicsSet, error) {
	set := map[string]map[int32]kgo.EpochOffset{}
	var done kadm.TopicsSet
	m.mu.Lock()
	m.owned.Each(func(t string, p int32) {
		if o, ok := ends[t][p]; ok {
			if set[t] == nil {
				set[t] = map[int32]kgo.EpochOffset{}
			}
			set[t][p] = kgo.EpochOffset{Epoch: -1, Offset: o}
			done.Add(t, p)
		}
	})
	m.mu.Unlock()
	if len(set) == 0 {
		return nil, nil
	}
	m.cl.SetOffsets(set)
	var err error
	m.cl.CommitOffsetsSync(ctx, set, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, cerr error) {
		if err = cerr; err != nil {
			return // resp is nil
		}
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if err == nil {
					err = kerr.ErrorForCode(p.ErrorCode)
				}
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return done, nil
}

// ResetTo moves every member's partitions to ends and commits them. Each member does it
// in its own poll loop, between polls. It returns once every member has, with the first
// error, or with unreset's error when the members together didn't reset all of ends.
func (g *Group) ResetTo(ctx context.Context, ends map[string]map[int32]int64) error {
	done := make(chan resetDone, len(g.members))
	for _, m := range g.members {
		select {
		case m.resets <- reset{ctx: ctx, ends: ends, done: done}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	sets := make([]kadm.TopicsSet, 0, len(g.members))
	for range g.members {
		select {
		case r := <-done:
			if r.err != nil {
				return r.err
			}
			sets = append(sets, r.set)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return unreset(ends, sets...)
}

// Rebalances is how many rebalances the members saw in [from, to].
func (g *Group) Rebalances(from, to time.Time) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return rebalances(g.events, from, to)
}

// Throttle is the most throttle any one broker gave the members in the unix seconds
// [from, to).
func (g *Group) Throttle(from, to int64) time.Duration { return g.st.Window(from, to).Throttle }

// Name is the group's name.
func (g *Group) Name() string { return g.name }

// Close closes every member (each commits and leaves the group), then deletes the group.
// It returns the delete's error.
func (g *Group) Close(ctx context.Context) error {
	g.leave()
	defer g.admCl.Close()
	rs, err := g.adm.DeleteGroups(ctx, g.name)
	if err == nil {
		err = rs.Error()
	}
	return err
}
