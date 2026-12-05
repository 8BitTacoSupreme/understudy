package replay

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

const labID = "MkU3OEVBNTcwNTJENDM2Qk"

// mirrorConfig replays two source topics on cluster "lab" into copies on the same cluster.
func mirrorConfig(t *testing.T) *config.Config {
	return loadMirror(t, "", "users.replay")
}

// loadMirror reads the source from sourceKey ("" means the target cluster) and replays
// topic users as usersReplayAs.
func loadMirror(t *testing.T, sourceKey, usersReplayAs string) *config.Config {
	t.Helper()
	src := ""
	if sourceKey != "" {
		src = "  cluster: " + sourceKey + "\n"
	}
	body := `version: 1
name: guard
source:
  mode: mirror
` + src + `  topics:
    - name: users
      replayAs: ` + usersReplayAs + `
    - name: orders
      replayAs: orders.replay
  window:
    from: "2026-11-30T10:00:00Z"
    to: "2026-11-30T10:10:00Z"
clusters:
  lab:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
  lab-again:
    bootstrap: 127.0.0.1:9092
    security:
      protocol: PLAINTEXT
target:
  cluster: lab
  allowClusterIds: ["` + labID + `"]
`
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func topic(name string, partitions int) kadmin.Topic {
	t := kadmin.Topic{Name: name, ReplicationFactor: 1}
	for p := 0; p < partitions; p++ {
		t.Partitions = append(t.Partitions, int32(p))
		t.Leaders = append(t.Leaders, 1)
	}
	return t
}

func cluster(id string, topics ...kadmin.Topic) *kadmin.Cluster {
	return &kadmin.Cluster{ClusterID: id, Topics: topics}
}

func TestGuardApprovesAnAllowedCluster(t *testing.T) {
	lab := cluster(labID, topic("users", 6), topic("orders", 6), topic("users.replay", 6), topic("orders.replay", 12))
	a, err := Guard(mirrorConfig(t), lab, lab)
	if err != nil {
		t.Fatal(err)
	}
	if a.ClusterID() != labID {
		t.Errorf("approved cluster ID = %q", a.ClusterID())
	}
	routes := a.Routes()
	if len(routes) != 2 {
		t.Fatalf("routes = %+v", routes)
	}
	// Same partition count: each record keeps its partition number, so the replay has the
	// same skew as the source. Different counts: keys are hashed again.
	if r := routes[0]; r.Source != "users" || r.Target != "users.replay" || !r.KeepPartition || r.SourcePartitions != 6 || r.TargetPartitions != 6 {
		t.Errorf("users route = %+v", r)
	}
	if r := routes[1]; r.Source != "orders" || r.KeepPartition || r.SourcePartitions != 6 || r.TargetPartitions != 12 {
		t.Errorf("orders route = %+v", r)
	}
	if !strings.Contains(strings.Join(a.Notes(), "\n"), "orders.replay has 12 partitions and orders has 6: keys are hashed again") {
		t.Errorf("a re-hashed route must be noted, got %q", a.Notes())
	}
}

// Only the target's ID is checked against the allowlist: the source is only read. And on
// two different clusters a topic can keep its name.
func TestGuardChecksTheTargetNotTheSource(t *testing.T) {
	src := cluster("prod-source-id", topic("users", 6), topic("orders", 6))
	dst := cluster(labID, topic("users", 6), topic("orders.replay", 6))
	a, err := Guard(loadMirror(t, "lab-again", "users"), src, dst)
	if err != nil {
		t.Fatal(err)
	}
	if a.ClusterID() != labID {
		t.Errorf("approved cluster ID = %q, want the target's %q", a.ClusterID(), labID)
	}
	if r := a.Routes()[0]; r.Source != "users" || r.Target != "users" {
		t.Errorf("route = %+v", r)
	}
}

func TestGuardRefuses(t *testing.T) {
	full := func(id string) *kadmin.Cluster {
		return cluster(id, topic("users", 6), topic("orders", 6), topic("users.replay", 6), topic("orders.replay", 6))
	}
	cases := []struct {
		name     string
		cfg      *config.Config
		src, dst *kadmin.Cluster
		want     []string
	}{
		{"cluster not allowed", mirrorConfig(t), full("prod-cluster-id"), full("prod-cluster-id"),
			[]string{`cluster ID "prod-cluster-id" is not in target.allowClusterIds [` + labID + `]: nothing will be sent to it`}},
		{"replayAs missing", mirrorConfig(t), full(labID), cluster(labID, topic("users", 6), topic("orders", 6), topic("users.replay", 6)),
			[]string{"replayAs topic orders.replay doesn't exist on the target cluster: create it first (Understudy never changes a cluster)"}},
		{"source missing", mirrorConfig(t), cluster(labID, topic("users", 6), topic("users.replay", 6), topic("orders.replay", 6)), full(labID),
			[]string{"source topic orders doesn't exist on the source cluster"}},
		// Two cluster keys that are one cluster: the config check compares keys, so only the
		// live cluster IDs can catch a replay into its own source.
		{"one cluster under two keys", loadMirror(t, "lab-again", "users"), full(labID), full(labID),
			[]string{`replayAs topic users is source topic users on the same cluster (` + labID + `)`}},
		{"every problem at once", mirrorConfig(t), cluster("other"), cluster("other"),
			[]string{"is not in target.allowClusterIds", "source topic users doesn't exist", "replayAs topic orders.replay doesn't exist"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			a, err := Guard(c.cfg, c.src, c.dst)
			if err == nil {
				t.Fatalf("Guard approved %+v", a)
			}
			if a != nil {
				t.Errorf("a refusal must not return an approval")
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q\nis missing %q", err, w)
				}
			}
		})
	}
}
