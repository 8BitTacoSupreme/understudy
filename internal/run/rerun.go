package run

import (
	"fmt"
	"maps"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// noTopicID is every topic's ID on a broker without topic IDs, Kafka before 2.8: all zeros.
var noTopicID = kadm.TopicID{}.String()

// recordedSource checks that src, the source cluster as preflight described it, is the one
// rp's window belongs to (D4, D5, R5): its cluster ID, topic set, topic IDs and partitions.
// Without topic IDs then and now, it can't tell a topic created again: rerunNotes says so.
func recordedSource(rp *ReplayInfo, srcKey string, src *kadmin.Cluster) error {
	if src.ClusterID != rp.SourceClusterID {
		return fmt.Errorf("the recorded window belongs to cluster %s; source %s is cluster %s", rp.SourceClusterID, srcKey, src.ClusterID)
	}
	rec := slices.Sorted(maps.Keys(rp.WindowOffsets))
	var now []string
	for _, t := range src.Topics {
		now = append(now, t.Name)
	}
	slices.Sort(now)
	if !slices.Equal(rec, now) {
		return fmt.Errorf("the recorded window has topics %v; the source topics are %v", rec, now)
	}
	for _, t := range src.Topics { // config order
		if id := rp.SourceTopicIDs[t.Name]; t.ID != id {
			if id == noTopicID {
				return fmt.Errorf("source topic %s has topic ID %s; the original's source had no topic IDs (Kafka before 2.8), so whether it is the same topic can't be checked", t.Name, t.ID)
			}
			return fmt.Errorf("source topic %s has topic ID %s; the recorded window's has %s: it was deleted and created again, so its offsets hold other records", t.Name, t.ID, id)
		}
		if ps := slices.Sorted(maps.Keys(rp.WindowOffsets[t.Name])); !slices.Equal(ps, t.Partitions) {
			return fmt.Errorf("source topic %s has partitions %v; the recorded window has %v", t.Name, t.Partitions, ps)
		}
	}
	return nil
}

// rerunNotes is what a rerun reports and doesn't refuse (D4, R6, R7), in this order: a source
// without topic IDs, the read load, the target's connection settings, each route's target
// partitions, then an original judged by counts of records only. recordedSource passed, so
// the recorded topic IDs are the live ones.
func rerunNotes(rr *Rerun, cfg *config.Config, clusterHash, srcID, dstID string, routes []replay.Route) []string {
	src, tgt := cfg.SourceCluster(), cfg.Target.Cluster
	var out []string
	if slices.Contains(slices.Collect(maps.Values(rr.Replay.SourceTopicIDs)), noTopicID) {
		out = append(out, "the source has no topic IDs (Kafka before 2.8): a topic deleted and created again since the original can't be noticed")
	}
	if rr.Replay.SameCluster {
		was := rr.Cluster
		if rr.Replay.SourceCluster != rr.Cluster {
			was = fmt.Sprintf("one cluster, %s and %s", rr.Replay.SourceCluster, rr.Cluster)
		}
		if srcID != dstID {
			out = append(out, fmt.Sprintf("the original read and wrote %s; this rerun reads %s and writes %s, so the read load is no longer on the target", was, src, tgt))
		} else if tgt != rr.Cluster && tgt != src {
			out = append(out, fmt.Sprintf("the original read and wrote %s; this rerun reads %s and writes %s; both keys reach cluster %s, so the reads are still load on the target", was, src, tgt, dstID))
		}
	}
	if clusterHash != rr.ClusterHash {
		out = append(out, fmt.Sprintf("the target's connection settings differ from the original's: cluster %s hashes to %s, the original's cluster %s to %s", tgt, clusterHash[:12], rr.Cluster, rr.ClusterHash[:12]))
	}
	for _, rt := range routes {
		for _, old := range rr.Replay.Routes {
			if old.Source == rt.Source && old.TargetPartitions != rt.TargetPartitions {
				out = append(out, fmt.Sprintf("replayAs topic %s has %d partitions; the original's had %d: the same records go in the same order within each source partition, but can land on other target partitions than in the original, keyed ones included", rt.Target, rt.TargetPartitions, old.TargetPartitions))
			}
		}
	}
	if rr.RecordsOnly {
		out = append(out, "the original was judged by counts of records only; this build judges their bytes too, so with record sizes that differ this rerun can fail where the original passed")
	}
	return out
}

// topicIDs is replay.source_topic_ids: each source topic's ID by name.
func topicIDs(src *kadmin.Cluster) map[string]string {
	ids := map[string]string{}
	for _, t := range src.Topics {
		ids[t.Name] = t.ID
	}
	return ids
}
