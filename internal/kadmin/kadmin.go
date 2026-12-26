// Package kadmin reads cluster metadata and effective configs, and measures the round-trip
// floor to each broker. It only reads: Metadata, DescribeConfigs and ApiVersions.
package kadmin

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Tuning is one effective config value with where it came from. Effective values come
// from DescribeConfigs, never from server.properties alone: in the P0 lab a cluster-wide
// DYNAMIC_DEFAULT_BROKER_CONFIG outranked the static file.
type Tuning struct {
	Scope     string `json:"scope"`    // broker | topic
	Resource  string `json:"resource"` // broker id or topic name
	Key       string `json:"key"`
	Value     string `json:"value"`
	Source    string `json:"source"`
	IsDefault bool   `json:"is_default"`
	Synonyms  string `json:"synonyms,omitempty"` // "SOURCE=value; ..." in order of precedence
}

// Tunings flattens DescribeConfigs results, non-default values first, then by resource and key.
func Tunings(scope string, rcs kadm.ResourceConfigs) ([]Tuning, error) {
	var out []Tuning
	for _, rc := range rcs {
		if rc.Err != nil {
			return nil, fmt.Errorf("describe %s %s: %v %s", scope, rc.Name, rc.Err, rc.ErrMessage)
		}
		for _, c := range rc.Configs {
			t := Tuning{
				Scope:     scope,
				Resource:  rc.Name,
				Key:       c.Key,
				Value:     strValue(c.Value, c.Sensitive),
				Source:    c.Source.String(),
				IsDefault: c.Source == kmsg.ConfigSourceDefaultConfig,
			}
			var syn []string
			for _, s := range c.Synonyms {
				syn = append(syn, s.Source.String()+"="+strValue(s.Value, c.Sensitive))
			}
			t.Synonyms = strings.Join(syn, "; ")
			out = append(out, t)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.IsDefault != b.IsDefault {
			return !a.IsDefault
		}
		if a.Resource != b.Resource {
			return a.Resource < b.Resource
		}
		return a.Key < b.Key
	})
	return out, nil
}

func strValue(v *string, sensitive bool) string {
	switch {
	case sensitive:
		return "(sensitive)"
	case v == nil:
		return "(null)"
	}
	return *v
}

// Broker is one broker from metadata.
type Broker struct {
	ID   int32  `json:"id"`
	Host string `json:"host"`
	Port int32  `json:"port"`
	Rack string `json:"rack,omitempty"`
}

// Topic is one target topic's layout.
type Topic struct {
	Name string `json:"name"`
	// ID is the topic's ID (kadm's TopicID.String(), base64), for replay.source_topic_ids;
	// json:"-" keeps preflight.cluster as schema 12 wrote it. A broker without IDs gives the zero ID.
	ID                string  `json:"-"`
	Partitions        []int32 `json:"partitions"`
	ReplicationFactor int     `json:"replication_factor"`
	Leaders           []int32 `json:"leaders"` // per partition, same order as Partitions
}

// Cluster is what preflight learns about the cluster.
type Cluster struct {
	ClusterID  string   `json:"cluster_id"`
	Controller int32    `json:"controller"`
	Brokers    []Broker `json:"brokers"`
	Topics     []Topic  `json:"topics"`
}

// Describe reads metadata for the target topics. A missing topic is an error, so the
// observer never waits on a topic that doesn't exist.
func Describe(ctx context.Context, adm *kadm.Client, topics []string) (*Cluster, error) {
	md, err := adm.Metadata(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("metadata: %w", err)
	}
	c := &Cluster{ClusterID: md.Cluster, Controller: md.Controller}
	for _, b := range md.Brokers {
		br := Broker{ID: b.NodeID, Host: b.Host, Port: b.Port}
		if b.Rack != nil {
			br.Rack = *b.Rack
		}
		c.Brokers = append(c.Brokers, br)
	}
	for _, name := range topics {
		td, ok := md.Topics[name]
		if !ok || td.Err != nil {
			e := "not in metadata"
			if ok {
				e = td.Err.Error()
			}
			return nil, fmt.Errorf("topic %s: %s", name, e)
		}
		t := Topic{Name: name, ID: td.ID.String()}
		for _, p := range td.Partitions.Sorted() {
			t.Partitions = append(t.Partitions, p.Partition)
			t.Leaders = append(t.Leaders, p.Leader)
			if len(p.Replicas) > t.ReplicationFactor {
				t.ReplicationFactor = len(p.Replicas)
			}
		}
		c.Topics = append(c.Topics, t)
	}
	return c, nil
}

// RTTFloor is the fastest of n ApiVersions round trips to one broker: the network plus
// the broker's cheapest request. E2E can't be below it when one clock stamps and
// receives (ADR-0003).
func RTTFloor(ctx context.Context, cl *kgo.Client, broker int32, n int) (time.Duration, error) {
	b := cl.Broker(int(broker))
	return fastest(n, func() (time.Duration, error) {
		req := kmsg.NewPtrApiVersionsRequest()
		req.ClientSoftwareName = "understudy"
		req.ClientSoftwareVersion = "m1"
		start := time.Now()
		if _, err := b.Request(ctx, req); err != nil {
			return 0, fmt.Errorf("ApiVersions to broker %d: %w", broker, err)
		}
		return time.Since(start), nil
	})
}

// fastest returns the smallest of n samples; any error stops it.
func fastest(n int, sample func() (time.Duration, error)) (time.Duration, error) {
	if n < 1 {
		return 0, fmt.Errorf("need at least one sample, got %d", n)
	}
	best := time.Duration(-1)
	for i := 0; i < n; i++ {
		d, err := sample()
		if err != nil {
			return 0, err
		}
		if best < 0 || d < best {
			best = d
		}
	}
	return best, nil
}
