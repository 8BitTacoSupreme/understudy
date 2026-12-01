// Package replay is the replay engine (ADR-0004). It reads a recorded window from the
// source topics and produces it to the replayAs topics at a multiple of the recorded rate.
package replay

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

// Route is one source topic and the topic its records are replayed to.
type Route struct {
	Source           string `json:"source"`
	Target           string `json:"target"`
	SourcePartitions int    `json:"source_partitions"`
	TargetPartitions int    `json:"target_partitions"`
	// KeepPartition: both topics have the same partition count, so every record goes to
	// its source partition number and the replay keeps the source's skew.
	KeepPartition bool `json:"keep_partition"`
}

// Approved is a replay the guards let through. Only Guard makes one, and the producer
// needs one, so nothing can be sent unless the guards passed.
type Approved struct {
	clusterID string
	routes    []Route
	notes     []string
}

// ClusterID is the target cluster the guards approved.
func (a *Approved) ClusterID() string { return a.clusterID }

// Routes are the source-to-target topic pairs, in config order.
func (a *Approved) Routes() []Route { return a.routes }

// Notes are things the report should say about the routes.
func (a *Approved) Notes() []string { return a.notes }

// Guard checks, before any producer exists, that the replay may write to the target. src
// and dst are the described source and target clusters (the same value when they are one
// cluster). Every problem is reported at once.
func Guard(cfg *config.Config, src, dst *kadmin.Cluster) (*Approved, error) {
	var problems []string
	add := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }

	// The production guard: the live ID, not the config's name for the cluster, decides.
	if !slices.Contains(cfg.Target.AllowClusterIDs, dst.ClusterID) {
		add("cluster ID %q is not in target.allowClusterIds %v: nothing will be sent to it",
			dst.ClusterID, cfg.Target.AllowClusterIDs)
	}
	sameCluster := src.ClusterID == dst.ClusterID
	a := &Approved{clusterID: dst.ClusterID}
	for _, tp := range cfg.Source.Topics {
		s, sok := find(src, tp.Name)
		d, dok := find(dst, tp.ReplayAs)
		if !sok {
			add("source topic %s doesn't exist on the source cluster", tp.Name)
		}
		if !dok {
			add("replayAs topic %s doesn't exist on the target cluster: create it first (Understudy never changes a cluster)", tp.ReplayAs)
		}
		// Config can only compare cluster keys; two keys can name one cluster.
		if sameCluster {
			for _, other := range cfg.Source.Topics {
				if other.Name == tp.ReplayAs {
					add("replayAs topic %s is source topic %s on the same cluster (%s): the replay would read back what it writes",
						tp.ReplayAs, other.Name, dst.ClusterID)
				}
			}
		}
		if !sok || !dok {
			continue
		}
		r := Route{Source: tp.Name, Target: tp.ReplayAs, SourcePartitions: len(s.Partitions), TargetPartitions: len(d.Partitions)}
		r.KeepPartition = r.SourcePartitions == r.TargetPartitions
		if !r.KeepPartition {
			a.notes = append(a.notes, fmt.Sprintf("%s has %d partitions and %s has %d: keys are hashed again, so the replay's partition skew can differ from the source's",
				r.Target, r.TargetPartitions, r.Source, r.SourcePartitions))
		}
		a.routes = append(a.routes, r)
	}
	if len(problems) > 0 {
		return nil, errors.New("replay refused:\n  " + strings.Join(problems, "\n  "))
	}
	return a, nil
}

func find(c *kadmin.Cluster, name string) (kadmin.Topic, bool) {
	for _, t := range c.Topics {
		if t.Name == name {
			return t, true
		}
	}
	return kadmin.Topic{}, false
}
