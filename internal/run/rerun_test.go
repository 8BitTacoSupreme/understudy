package run

import (
	"maps"
	"slices"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// A rerun reads its window only from the source it was recorded on: the same cluster, the
// same topics with the same IDs, and the same partitions. The first difference, in R5's
// order, is the refusal.
func TestRecordedSourceRefusesAnotherSource(t *testing.T) {
	cases := []struct {
		name string
		edit func(rp *ReplayInfo, src *kadmin.Cluster)
		want string // "" for no error
	}{
		{"the recorded source", func(*ReplayInfo, *kadmin.Cluster) {}, ""},
		{"another cluster", func(_ *ReplayInfo, src *kadmin.Cluster) { src.ClusterID = "c2" },
			"the recorded window belongs to cluster c1; source lab is cluster c2"},
		{"a topic created again", func(_ *ReplayInfo, src *kadmin.Cluster) { src.Topics[0].ID = "id-2" },
			"source topic orders has topic ID id-2; the recorded window's has id-1: it was deleted and created again, so its offsets hold other records"},
		{"another partition", func(_ *ReplayInfo, src *kadmin.Cluster) { src.Topics[0].Partitions = []int32{0, 1, 2, 3} },
			"source topic orders has partitions [0 1 2 3]; the recorded window has [0 1 2]"},
		{"another topic in the window", func(rp *ReplayInfo, _ *kadmin.Cluster) {
			rp.WindowOffsets["payments"] = map[int32]replay.Range{0: {Start: 0, End: 5}}
		}, "the recorded window has topics [orders payments]; the source topics are [orders]"},
		{"another cluster and a topic created again", func(_ *ReplayInfo, src *kadmin.Cluster) {
			src.ClusterID, src.Topics[0].ID = "c2", "id-2"
		}, "the recorded window belongs to cluster c1; source lab is cluster c2"},
		// Kafka before 2.8 has no topic IDs and reports the zero ID.
		{"no topic IDs then, one now", func(rp *ReplayInfo, _ *kadmin.Cluster) { rp.SourceTopicIDs["orders"] = "AAAAAAAAAAAAAAAAAAAAAA==" },
			"source topic orders has topic ID id-1; the original's source had no topic IDs (Kafka before 2.8), so whether it is the same topic can't be checked"},
		{"no topic IDs then or now", func(rp *ReplayInfo, src *kadmin.Cluster) {
			rp.SourceTopicIDs["orders"], src.Topics[0].ID = "AAAAAAAAAAAAAAAAAAAAAA==", "AAAAAAAAAAAAAAAAAAAAAA=="
		}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src := &kadmin.Cluster{ClusterID: "c1", Topics: []kadmin.Topic{{Name: "orders", ID: "id-1", Partitions: []int32{0, 1, 2}}}}
			rp := &ReplayInfo{SourceClusterID: "c1", SourceTopicIDs: map[string]string{"orders": "id-1"},
				WindowOffsets: replay.Ranges{"orders": {0: {Start: 100, End: 200}, 1: {Start: 40, End: 40}, 2: {Start: 0, End: 30}}}}
			c.edit(rp, src)
			got := ""
			if err := recordedSource(rp, "lab", src); err != nil {
				got = err.Error()
			}
			if got != c.want {
				t.Errorf("recordedSource = %q\nwant              %q", got, c.want)
			}
		})
	}
}

// Every source topic is checked, not only the first, whatever order the config lists them in
// (examples/understudy.yaml lists payments before accounts). Within a topic the ID comes
// before the partitions (R5).
func TestRecordedSourceChecksEveryTopic(t *testing.T) {
	const created = "source topic accounts has topic ID id-9; the recorded window's has id-a: it was deleted and created again, so its offsets hold other records"
	for _, c := range []struct {
		name string
		edit func(accounts *kadmin.Topic)
		want string // "" for no error
	}{
		{"the recorded source", func(*kadmin.Topic) {}, ""},
		{"the second topic created again", func(a *kadmin.Topic) { a.ID = "id-9" }, created},
		{"the second topic has another partition", func(a *kadmin.Topic) { a.Partitions = []int32{0, 1} },
			"source topic accounts has partitions [0 1]; the recorded window has [0]"},
		{"both", func(a *kadmin.Topic) { a.ID, a.Partitions = "id-9", []int32{0, 1} }, created},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := &kadmin.Cluster{ClusterID: "c1", Topics: []kadmin.Topic{
				{Name: "payments", ID: "id-p", Partitions: []int32{0}}, {Name: "accounts", ID: "id-a", Partitions: []int32{0}}}}
			rp := &ReplayInfo{SourceClusterID: "c1", SourceTopicIDs: map[string]string{"payments": "id-p", "accounts": "id-a"},
				WindowOffsets: replay.Ranges{"payments": {0: {Start: 0, End: 30}}, "accounts": {0: {Start: 5, End: 20}}}}
			c.edit(&src.Topics[1])
			got := ""
			if err := recordedSource(rp, "lab", src); err != nil {
				got = err.Error()
			}
			if got != c.want {
				t.Errorf("recordedSource = %q\nwant              %q", got, c.want)
			}
		})
	}
}

// What a rerun reports and doesn't refuse: the read load moving off the target (or, under
// another key for one cluster, staying on it), other connection settings, and other target
// partition counts, in that order.
func TestRerunNotes(t *testing.T) {
	const (
		readLoadGone  = "the original read and wrote lab; this rerun reads lab and writes lab2, so the read load is no longer on the target"
		readLoadStays = "the original read and wrote lab; this rerun reads lab and writes lab2; both keys reach cluster c1, so the reads are still load on the target"
		twoKeysGone   = "the original read and wrote one cluster, src-cl and lab; this rerun reads src-cl and writes lab2, so the read load is no longer on the target"
		twoKeysStays  = "the original read and wrote one cluster, src-cl and lab; this rerun reads src-cl and writes lab2; both keys reach cluster c1, so the reads are still load on the target"
		repointed     = "the original read and wrote one cluster, src-cl and lab; this rerun reads src-cl and writes lab, so the read load is no longer on the target"
		hashLab       = "the target's connection settings differ from the original's: cluster lab hashes to bbbbbbbbbbbb, the original's cluster lab to aaaaaaaaaaaa"
		hashLab2      = "the target's connection settings differ from the original's: cluster lab2 hashes to bbbbbbbbbbbb, the original's cluster lab to aaaaaaaaaaaa"
		partitions    = "replayAs topic orders-replay has 6 partitions; the original's had 3: the same records go in the same order within each source partition, but can land on other target partitions than in the original, keyed ones included"
		fewer         = "replayAs topic orders-replay has 3 partitions; the original's had 6: the same records go in the same order within each source partition, but can land on other target partitions than in the original, keyed ones included"
		same, other   = "aaaaaaaaaaaaZZ", "bbbbbbbbbbbbZZ"
	)
	recorded := []replay.Route{{Source: "orders", Target: "orders-replay", SourcePartitions: 3, TargetPartitions: 3, KeepPartition: true}}
	six := []replay.Route{{Source: "orders", Target: "orders-replay", SourcePartitions: 3, TargetPartitions: 6}}
	two := func(second int) []replay.Route {
		return []replay.Route{{Source: "payments", Target: "payments-replay", TargetPartitions: 6}, {Source: "orders", Target: "orders-replay", TargetPartitions: second}}
	}
	cases := []struct {
		name         string
		origSource   string // the original's replay.source_cluster; the original wrote lab
		origSame     bool   // the original's replay.same_cluster
		origRoutes   []replay.Route
		source       string // this rerun's source.cluster, pinned to origSource
		target       string
		hash         string
		srcID, dstID string
		routes       []replay.Route
		want         []string
	}{
		{"the same target, hash and routes", "lab", true, recorded, "lab", "lab", same, "c1", "c1", recorded, nil},
		{"another target cluster", "lab", true, recorded, "lab", "lab2", same, "c1", "c2", recorded, []string{readLoadGone}},
		{"another key for the same cluster", "lab", true, recorded, "lab", "lab2", same, "c1", "c1", recorded, []string{readLoadStays}},
		{"the original's target key now names another cluster", "src-cl", true, recorded, "src-cl", "lab", same, "c1", "c2", recorded, []string{repointed}},
		{"two keys for one cluster, rerun on another cluster", "src-cl", true, recorded, "src-cl", "lab2", same, "c1", "c2", recorded, []string{twoKeysGone}},
		{"two keys for one cluster, rerun on a third key for it", "src-cl", true, recorded, "src-cl", "lab2", same, "c1", "c1", recorded, []string{twoKeysStays}},
		{"two keys for one cluster, rerun on its own keys", "src-cl", true, recorded, "src-cl", "lab", same, "c1", "c1", recorded, nil},
		{"two keys for one cluster, rerun onto its source key", "src-cl", true, recorded, "src-cl", "src-cl", same, "c1", "c1", recorded, nil},
		{"an original that read another cluster", "src-cl", false, recorded, "src-cl", "lab2", same, "c0", "c2", recorded, nil},
		{"two clusters under one key", "lab", false, recorded, "lab", "lab2", same, "c0", "c2", recorded, nil},
		{"two clusters, rerun on a third key for the source's", "src-cl", false, recorded, "src-cl", "lab2", same, "c0", "c0", recorded, nil},
		{"other connection settings", "lab", true, recorded, "lab", "lab", other, "c1", "c1", recorded, []string{hashLab}},
		{"other target partitions", "lab", true, recorded, "lab", "lab", same, "c1", "c1", six, []string{partitions}},
		{"a target count now equal to the source's", "lab", true, six, "lab", "lab", same, "c1", "c1", recorded, []string{fewer}},
		{"two routes, the second one's count changed", "lab", true, two(3), "lab", "lab", same, "c1", "c1", two(6), []string{partitions}},
		{"all three", "lab", true, recorded, "lab", "lab2", other, "c1", "c2", six, []string{readLoadGone, hashLab2, partitions}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rr := &Rerun{Cluster: "lab", ClusterHash: same, Replay: &ReplayInfo{SourceCluster: c.origSource, SameCluster: c.origSame, Routes: c.origRoutes}}
			cfg := &config.Config{}
			cfg.Source.Cluster, cfg.Target.Cluster = c.source, c.target
			got := rerunNotes(rr, cfg, c.hash, c.srcID, c.dstID, c.routes)
			if !slices.Equal(got, c.want) {
				t.Errorf("rerunNotes =\n  %q\nwant\n  %q", got, c.want)
			}
		})
	}
}

// The warning comes last, after the note on a route's target partitions, and only when the original was
// judged by counts of records only.
func TestRerunNotesSayWhenTheOriginalWasJudgedByRecordsOnly(t *testing.T) {
	const (
		hash       = "the target's connection settings differ from the original's: cluster lab hashes to bbbbbbbbbbbb, the original's cluster lab to aaaaaaaaaaaa"
		partitions = "replayAs topic orders.replay has 6 partitions; the original's had 3: the same records go in the same order within each source partition, but can land on other target partitions than in the original, keyed ones included"
		records    = "the original was judged by counts of records only; this build judges their bytes too, so with record sizes that differ this rerun can fail where the original passed"
	)
	routes := func(targets int) []replay.Route {
		return []replay.Route{{Source: "orders", Target: "orders.replay", TargetPartitions: targets}}
	}
	rr := &Rerun{Cluster: "lab", ClusterHash: "aaaaaaaaaaaaZZ", Replay: &ReplayInfo{SourceCluster: "lab", Routes: routes(3)}, RecordsOnly: true}
	cfg := &config.Config{}
	cfg.Source.Cluster, cfg.Target.Cluster = "lab", "lab"
	if got, want := rerunNotes(rr, cfg, "bbbbbbbbbbbbZZ", "c1", "c1", routes(6)), []string{hash, partitions, records}; !slices.Equal(got, want) {
		t.Errorf("rerunNotes =\n  %q\nwant\n  %q", got, want)
	}
	rr.RecordsOnly = false
	if got, want := rerunNotes(rr, cfg, "bbbbbbbbbbbbZZ", "c1", "c1", routes(6)), []string{hash, partitions}; !slices.Equal(got, want) {
		t.Errorf("of an original judged by bytes too, rerunNotes =\n  %q\nwant\n  %q", got, want)
	}
}

// A source without topic IDs can't show that a topic was created again: the rerun says so,
// once however many topics it reads, before its other notes.
func TestRerunNotesSayWhenTheSourceHasNoTopicIDs(t *testing.T) {
	const zero = "AAAAAAAAAAAAAAAAAAAAAA=="
	rr := &Rerun{Cluster: "lab", ClusterHash: "aaaaaaaaaaaaZZ", Replay: &ReplayInfo{SourceCluster: "lab",
		SourceTopicIDs: map[string]string{"orders": zero, "payments": zero}}}
	cfg := &config.Config{}
	cfg.Source.Cluster, cfg.Target.Cluster = "lab", "lab"
	want := []string{
		"the source has no topic IDs (Kafka before 2.8): a topic deleted and created again since the original can't be noticed",
		"the target's connection settings differ from the original's: cluster lab hashes to bbbbbbbbbbbb, the original's cluster lab to aaaaaaaaaaaa",
	}
	if got := rerunNotes(rr, cfg, "bbbbbbbbbbbbZZ", "c1", "c1", nil); !slices.Equal(got, want) {
		t.Errorf("rerunNotes =\n  %q\nwant\n  %q", got, want)
	}
	rr.Replay.SourceTopicIDs = map[string]string{"orders": "id-1", "payments": "id-2"}
	if got := rerunNotes(rr, cfg, "bbbbbbbbbbbbZZ", "c1", "c1", nil); !slices.Equal(got, want[1:]) {
		t.Errorf("with topic IDs, rerunNotes =\n  %q\nwant\n  %q", got, want[1:])
	}
}

// replay.source_topic_ids holds each source topic's ID by name.
func TestTopicIDs(t *testing.T) {
	got := topicIDs(&kadmin.Cluster{Topics: []kadmin.Topic{{Name: "a", ID: "x"}, {Name: "b", ID: "y"}}})
	if want := map[string]string{"a": "x", "b": "y"}; !maps.Equal(got, want) {
		t.Errorf("topicIDs = %v, want %v", got, want)
	}
}
