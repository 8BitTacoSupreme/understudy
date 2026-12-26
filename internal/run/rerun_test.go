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

// What a rerun reports and doesn't refuse: the read load moving off the target (or, under
// two keys for one cluster, staying on it), other connection settings, and other target
// partition counts, in that order.
func TestRerunNotes(t *testing.T) {
	const (
		readLoadGone  = "the original read and wrote lab; this rerun reads lab and writes lab2, so the read load is no longer on the target"
		readLoadStays = "the original read and wrote lab; this rerun reads lab and writes lab2; both keys reach cluster c1, so the reads are still load on the target"
		hashLab       = "the target's connection settings differ from the original's: cluster lab hashes to bbbbbbbbbbbb, the original's cluster lab to aaaaaaaaaaaa"
		hashLab2      = "the target's connection settings differ from the original's: cluster lab2 hashes to bbbbbbbbbbbb, the original's cluster lab to aaaaaaaaaaaa"
		partitions    = "replayAs topic orders-replay has 6 partitions; the original's had 3: the same records go in the same order, but a record with no key lands where the sticky partitioner puts it"
		same, other   = "aaaaaaaaaaaaZZ", "bbbbbbbbbbbbZZ"
	)
	recorded := []replay.Route{{Source: "orders", Target: "orders-replay", SourcePartitions: 3, TargetPartitions: 3, KeepPartition: true}}
	six := []replay.Route{{Source: "orders", Target: "orders-replay", SourcePartitions: 3, TargetPartitions: 6}}
	cases := []struct {
		name         string
		origSource   string // the original's replay.source_cluster; the original wrote lab
		source       string // this rerun's source.cluster, pinned to origSource
		target       string
		hash         string
		srcID, dstID string
		routes       []replay.Route
		want         []string
	}{
		{"the same target, hash and routes", "lab", "lab", "lab", same, "c1", "c1", recorded, nil},
		{"another target cluster", "lab", "lab", "lab2", same, "c1", "c2", recorded, []string{readLoadGone}},
		{"another key for the same cluster", "lab", "lab", "lab2", same, "c1", "c1", recorded, []string{readLoadStays}},
		{"an original that read another cluster", "src-cl", "src-cl", "lab2", same, "c0", "c2", recorded, nil},
		{"other connection settings", "lab", "lab", "lab", other, "c1", "c1", recorded, []string{hashLab}},
		{"other target partitions", "lab", "lab", "lab", same, "c1", "c1", six, []string{partitions}},
		{"all three", "lab", "lab", "lab2", other, "c1", "c2", six, []string{readLoadGone, hashLab2, partitions}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rr := &Rerun{Cluster: "lab", ClusterHash: same, Replay: &ReplayInfo{SourceCluster: c.origSource, Routes: recorded}}
			cfg := &config.Config{}
			cfg.Source.Cluster, cfg.Target.Cluster = c.source, c.target
			got := rerunNotes(rr, cfg, c.hash, c.srcID, c.dstID, c.routes)
			if !slices.Equal(got, c.want) {
				t.Errorf("rerunNotes =\n  %q\nwant\n  %q", got, c.want)
			}
		})
	}
}

// replay.source_topic_ids holds each source topic's ID by name.
func TestTopicIDs(t *testing.T) {
	got := topicIDs(&kadmin.Cluster{Topics: []kadmin.Topic{{Name: "a", ID: "x"}, {Name: "b", ID: "y"}}})
	if want := map[string]string{"a": "x", "b": "y"}; !maps.Equal(got, want) {
		t.Errorf("topicIDs = %v, want %v", got, want)
	}
}
