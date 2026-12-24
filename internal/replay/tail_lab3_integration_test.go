//go:build integration

package replay

// K5 on the 3-broker lab (make it-lab3): the tail fetches from its rack's follower. The lab's
// brokers 11, 12 and 13 are in rack-11, rack-12 and rack-13 and run RackAwareReplicaSelector
// (lab/compose.yaml), so a leader points a client in a follower's rack at that follower
// (KIP-392). Only the tail sends a rack (D7).

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// nodeRecords sums the records a client's fetches brought, by the broker that served them.
type nodeRecords struct {
	mu sync.Mutex
	n  map[int32]int64
}

func (c *nodeRecords) OnFetchBatchRead(meta kgo.BrokerMetadata, _ string, _ int32, m kgo.FetchBatchMetrics) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n[meta.NodeID] += int64(m.NumRecords)
}

// rackCall is a 15 s call at 1x by a fresh rig's tail on src with rack ("": none), and the
// records its fetches brought, by node and in all.
func rackCall(t *testing.T, ctx context.Context, boot, src, rack string) (map[int32]int64, int64) {
	t.Helper()
	r := liveTailRig(t, ctx, boot, src, 1)
	hook := &nodeRecords{n: map[int32]int64{}}
	r.tail.Rack, r.tail.hooks = rack, []kgo.Hook{hook}
	if _, err := r.tail.StepWith(ctx, 1, 15*time.Second, Conditions{}); err != nil {
		t.Fatal(err)
	}
	r.finish(t)
	hook.mu.Lock()
	defer hook.mu.Unlock()
	var all int64
	for _, n := range hook.n {
		all += n
	}
	return maps.Clone(hook.n), all
}

// K5. A tail in rack-<F>, where F is a follower of the source's one partition, fetches at
// least 95% of what it reads from F, and at most 5% from the leader L. A control tail with no
// rack fetches at least 95% from L, which proves the hook tells the brokers apart. The source
// is a test-owned RF 3 topic fed 50 records a second throughout.
//
// Planner ruling, 95%: a follower may not yet hold the newest offset, and franz-go then
// fetches once from the leader. Widen the share only with the run's counts written beside it.
func TestLab3TailReadsFromItsRack(t *testing.T) {
	if os.Getenv("UNDERSTUDY_IT_LAB3") == "" {
		t.Skip("UNDERSTUDY_IT_LAB3 is not set: K5 runs under make it-lab3")
	}
	boot := liveBootstrap(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(boot, ",")...), kgo.ClientID("understudy-it-rack-seed"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	src := "understudy-it-rack-src-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	liveTopic(t, ctx, cl, src, 1, 3)
	td, err := kadm.NewClient(cl).ListTopics(ctx, src)
	if err == nil {
		err = td.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	p0 := td[src].Partitions[0]
	leader, follower := p0.Leader, int32(-1)
	for _, id := range p0.Replicas {
		if id != leader {
			follower = id
			break
		}
	}
	if len(p0.Replicas) != 3 || follower < 0 {
		t.Fatalf("setup: %s[0] has leader %d and replicas %v; want RF 3", src, leader, p0.Replicas)
	}
	stopFeed := feed(t, ctx, cl, src, 1, 20*time.Millisecond)
	rack := fmt.Sprintf("rack-%d", follower)
	inRack, inAll := rackCall(t, ctx, boot, src, rack)
	ctrl, ctrlAll := rackCall(t, ctx, boot, src, "")
	stopFeed()
	t.Logf("%s[0]: leader %d, follower %d, replicas %v; records fetched by node with rack %s: %v of %d; with no rack: %v of %d",
		src, leader, follower, p0.Replicas, rack, inRack, inAll, ctrl, ctrlAll)

	if inRack[follower] == 0 || float64(inRack[follower]) < 0.95*float64(inAll) {
		t.Errorf("with rack %s the tail fetched %d of its %d records from follower %d; want above 0 and at least 95%%",
			rack, inRack[follower], inAll, follower)
	}
	if float64(inRack[leader]) > 0.05*float64(inAll) {
		t.Errorf("with rack %s the tail fetched %d of its %d records from leader %d; want at most 5%%", rack, inRack[leader], inAll, leader)
	}
	if ctrl[leader] == 0 || float64(ctrl[leader]) < 0.95*float64(ctrlAll) {
		t.Errorf("with no rack the tail fetched %d of its %d records from leader %d; want above 0 and at least 95%%: the hook can't tell the brokers apart",
			ctrl[leader], ctrlAll, leader)
	}
}
