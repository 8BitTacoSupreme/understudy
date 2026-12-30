//go:build integration

package run

// The rules on bytes on the 3-broker lab (make it-lab3): a few large records among many small ones, replayed
// at 1x, 0.98 MB/s. The large ones are held back in the producer's own connections (refuser) or by a quota on
// the replay's reader, so the cluster itself stays healthy.

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/seedtest"
)

const (
	sizesSpan    = 20 * time.Second // the window, and the step
	sizesRecords = 28_000           // in the window: 1,400 a second
	sizesP99Ms   = 2000             // so a record is in time for 2 s
)

// sizesSetup is what a sizesRun varies.
type sizesSetup struct {
	share  float64       // of the records that are large; 0: all have one size, large
	large  int           // bytes of a large one; the small ones have 100
	refuse time.Duration // from the producer's first request on; 0: never, below 0: always
	quota  float64       // consumer_byte_rate of the replay's reader; 0: none
	warmup time.Duration // 0: 5 s
}

// sizesRun seeds a window with s's records, replays it once at 1x and returns the step. The small and the large
// records have a topic each, of one partition: broker 11 leads the small ones' and broker 12 the large ones'.
// Each broker applies a quota by itself, so one that is high enough for the small ones holds only the large
// ones back. A run that should refuse batches, and refused none, fails.
func sizesRun(t *testing.T, s sizesSetup) Step {
	t.Helper()
	clusterID := lab3(t)
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(boot, ",")...), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the cleanups below
	adm := kadm.NewClient(cl)

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	name := func(kind string) string { return "understudy-it-sizes-" + kind + "-" + suffix }
	small, smallCopy, large, largeCopy := name("small-src"), name("small-dst"), name("large-src"), name("large-dst")
	replicas := map[string][]int32{small: {11, 12, 13}, smallCopy: {11, 12, 13}} // the first one leads
	routes := fmt.Sprintf("    - {name: %s, replayAs: %s}\n", small, smallCopy)
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	var records []*kgo.Record
	if s.share > 0 {
		replicas[large], replicas[largeCopy] = []int32{12, 13, 11}, []int32{12, 13, 11}
		routes += fmt.Sprintf("    - {name: %s, replayAs: %s}\n", large, largeCopy)
		records = seedtest.Mixed(small, large, from, sizesSpan, sizesRecords, 100, s.large, s.share)
	} else {
		records = seedtest.Same(small, from, sizesSpan, sizesRecords, s.large)
	}
	ids := createLed(t, ctx, cl, adm, replicas)
	if err := cl.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	rf := &refuser{topic: largeCopy, id: ids[largeCopy], hold: s.refuse}
	if s.refuse != 0 {
		orig := newProducer
		t.Cleanup(func() { newProducer = orig })
		newProducer = func(ctx context.Context, conn []kgo.Opt, a *replay.Approved, tg config.Target, j *replay.Joiner, st *replay.Stats) (*replay.Producer, error) {
			return orig(ctx, append(slices.Clone(conn), kgo.Dialer(rf.dial)), a, tg, j, st)
		}
	}
	if s.quota > 0 {
		setClientQuota(t, adm, replay.ReaderClientID, "consumer_byte_rate", s.quota)
	}

	body := fmt.Sprintf(`version: 1
name: it-sizes
source:
  mode: mirror
  topics:
%s  window: {from: "%s", to: "%s"}
  conditions: {loop: true}
clusters:
  lab:
    bootstrap: %s
    production: false
    security: {protocol: PLAINTEXT}
    metrics:
      prometheus: ["localhost:9404", "localhost:9405", "localhost:9406"]
      node: ["localhost:9100"]
    placement: {observer: same-host}
target:
  cluster: lab
  allowClusterIds: ["%s"]
  producer: {compression: none}
  consumers: {members: 0}
tests:
  keepUp: {multiples: [1], refineSteps: 0}
  catchUp: {enabled: false}
  noLoss: {enabled: false}
thresholds: {p99Ms: %d}
`, routes, from.Format(time.RFC3339), from.Add(sizesSpan).Format(time.RFC3339), boot, clusterID, sizesP99Ms)
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	r, err := Execute(ctx, Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out, NTPQuery: noNTP,
		Timing: Timing{Warmup: cmp.Or(s.warmup, 5*time.Second), Step: sizesSpan}})
	t.Logf("run output:\n%s", out.String())
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" || len(r.KeepUp.Steps) != 1 {
		t.Fatalf("status %q (%s) with %d steps, want complete with 1", r.Status, r.Reason, len(r.KeepUp.Steps))
	}
	st := r.KeepUp.Steps[0]
	volume, _ := json.Marshal(st.Volume)
	send, _ := json.Marshal(st.Send)
	t.Logf("%s, for %q\nvolume %s\nsend %s\n%d batches refused", st.Verdict.Status, st.Verdict.Reasons, volume, send, rf.batches())
	if s.refuse != 0 && rf.batches() == 0 {
		t.Error("no batch was refused, so this run shows nothing")
	}
	return st
}

// createLed creates each topic with one partition on its replicas, led by the first, and deletes them all when
// the test ends. It returns their IDs.
func createLed(t *testing.T, ctx context.Context, cl *kgo.Client, adm *kadm.Client, replicas map[string][]int32) map[string][16]byte {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.TimeoutMillis = 20_000
	var names []string
	for name, on := range replicas {
		assigned := kmsg.NewCreateTopicsRequestTopicReplicaAssignment() // of partition 0
		assigned.Replicas = on
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, -1, -1 // the assignment has both
		topic.ReplicaAssignment = append(topic.ReplicaAssignment, assigned)
		req.Topics = append(req.Topics, topic)
		names = append(names, name)
	}
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("creating %v: %v", names, err)
	}
	ids := map[string][16]byte{}
	for _, topic := range resp.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			t.Errorf("creating %s: %v", topic.Topic, err)
			continue
		}
		ids[topic.Topic] = topic.TopicID
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for name := range ids {
			if _, err := adm.DeleteTopic(ctx, name); err != nil {
				t.Errorf("cleanup: deleting %s: %v", name, err)
			}
		}
	})
	if len(ids) != len(names) {
		t.Fatalf("%d of %d topics were created", len(ids), len(names))
	}
	return ids
}

// wantVerdict fails unless v has this status and exactly these reasons. Each is a pattern for all of one.
func wantVerdict(t *testing.T, what string, v StepVerdict, status string, reasons ...string) {
	t.Helper()
	if v.Status != status || !slices.EqualFunc(v.Reasons, reasons, func(got, want string) bool {
		return regexp.MustCompile(`^(?:` + want + `)$`).MatchString(got)
	}) {
		t.Errorf("%s: %s, for\n%s\nwant %s, for\n%s", what, v.Status, strings.Join(v.Reasons, "\n"), status, strings.Join(reasons, "\n"))
	}
}

// wantWithoutBytes is the control: the rules on records alone, on the same step. Without the step's Volume and
// the three fields of the rule on what couldn't be sent, judge says what it said before there were rules on
// bytes. With them it has to say what the run did, or the control isn't one.
func wantWithoutBytes(t *testing.T, st Step, status string, reasons ...string) {
	t.Helper()
	if v := judge(st, sizesP99Ms, lagRule{}); !reflect.DeepEqual(v, st.Verdict) {
		t.Errorf("judged again the step is %+v, and in the run it was %+v", v, st.Verdict)
	}
	st.Volume = nil
	st.Send.BehindMs, st.Send.BehindTopic, st.Send.OneSize = 0, "", false
	wantVerdict(t, "by its records alone", judge(st, sizesP99Ms, lagRule{}), status, reasons...)
}

// The start of the reason for records that didn't arrive in time.
const sizesNotInTime = `[\d,]+ of [\d,]+ records, with \d+\.\d% of the bytes, didn't arrive within 2 s of their send \(at most 1% of the bytes may\)`

// The brokers never acknowledge a large record. With 0.5% of the records large only their bytes show it, and
// with 1.5% the count of acknowledged records does too.
func TestLab3LargeRecordsNeverAcknowledged(t *testing.T) {
	lab3(t) // with every case skipped this test would pass
	const unconfirmed = sizesNotInTime + `; the cluster hadn't confirmed [\d,]+ of them`
	t.Run("0.5% of the records", func(t *testing.T) {
		st := sizesRun(t, sizesSetup{share: 0.005, large: 120_000, refuse: -1})
		wantVerdict(t, "the step", st.Verdict, "fail", unconfirmed)
		wantWithoutBytes(t, st, "pass")
	})
	t.Run("1.5% of the records", func(t *testing.T) {
		const acknowledged = `the cluster acknowledged \d+ of \d+ scheduled records \(ack p99 \d+ ms\)`
		st := sizesRun(t, sizesSetup{share: 0.015, large: 40_000, refuse: -1})
		wantVerdict(t, "the step", st.Verdict, "fail", acknowledged, unconfirmed)
		wantWithoutBytes(t, st, "fail", acknowledged)
	})
}

// The large records are refused for 15 s, until 10 s into the window, and go through at the producer's next try.
// So all are acknowledged in the end, and at least those of the window's first 8 s come too late.
func TestLab3LargeRecordsLate(t *testing.T) {
	st := sizesRun(t, sizesSetup{share: 0.005, large: 120_000, refuse: 15 * time.Second})
	wantVerdict(t, "the step", st.Verdict, "fail", sizesNotInTime)
	wantWithoutBytes(t, st, "pass")
}

// The large records are refused until 5 s after the window's end. Those of the first 40 s fill the producer's
// 32 MiB, 10 s before the window starts. The next one waits for room all through it, so none is sent in the
// window and none is missing in its counts. The small ones still get through for the window's first 10 s. Then
// the seeded window would have to be read for a fourth time, and that waits until its second pass is sent.
func TestLab3LargeRecordsFillTheBuffer(t *testing.T) {
	st := sizesRun(t, sizesSetup{share: 0.005, large: 120_000, warmup: 50 * time.Second, refuse: 75 * time.Second})
	wantVerdict(t, "the step", st.Verdict, "fail", `the cluster acknowledged records too slowly: `+
		`at the window's end Understudy was \d+\.\d s behind on understudy-it-sizes-large-src-\w+ \(at most 1\.2 s\) because its buffer was full, and what it couldn't send is in no count`)
	wantWithoutBytes(t, st, "pass")
}

// The reader may read 400,000 B/s from each broker. The large records need 840,000: they reach the producer
// late, and that isn't the cluster's fault. The small ones need 155,000, but 200,000 would hold them back too.
// A broker takes the rate over 10 s and answers a fetch that goes over the quota with nothing, and the reader
// fetches 1 MiB at a time. So at 200,000 it gets two fetches, with at most 13.6 s of small records, and the
// third about 15 s later. At 400,000 the first 10 s have room for the small records' whole pass, 3.1 MB.
func TestLab3LargeRecordsLateAtTheSource(t *testing.T) {
	st := sizesRun(t, sizesSetup{share: 0.005, large: 120_000, quota: 400_000})
	wantVerdict(t, "the step", st.Verdict, "inconclusive", `fell behind schedule with the large records: `+
		`[\d,]+ of [\d,]+ records, with \d+\.\d% of the bytes, were sent more than 1 s late: the cluster showed no sign of saturation, `+
		`so a burst too large for the network or for Understudy's buffer, or Understudy itself, may be the limit \(.+\)`)
	wantWithoutBytes(t, st, "pass")
}

// The same mix, and nothing holds it back. The bytes that were acknowledged and read are those that were sent:
// no unit test sees what the real Producer.Send hands on for them, or that a run counts what is read at all.
// It counts them by thresholds.p99Ms. That is over 1 s here, so it is the limit for both of the last two counts.
func TestLab3LargeRecordsLand(t *testing.T) {
	st := sizesRun(t, sizesSetup{share: 0.005, large: 120_000})
	wantVerdict(t, "the step", st.Verdict, "pass")
	v := st.Volume
	if v.Sizes.Largest != 120_000 || v.Acked != v.Sent || v.Read != v.Sent {
		t.Errorf("sent %+v with a largest of %d B, acknowledged %+v, read %+v; want all three the same, and a largest of 120000",
			v.Sent, v.Sizes.Largest, v.Acked, v.Read)
	}
	if v.InTime.Records == 0 || v.WithinP99 != v.InTime {
		t.Errorf("%+v within p99Ms and %+v in time; want both the same", v.WithinP99, v.InTime)
	}
}

// Every record has 1,000 B.
func TestLab3OneSize(t *testing.T) {
	st := sizesRun(t, sizesSetup{large: 1000})
	wantVerdict(t, "the step", st.Verdict, "pass")
}
