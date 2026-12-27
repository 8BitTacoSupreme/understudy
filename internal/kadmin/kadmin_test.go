package kadmin

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func sp(s string) *string { return &s }

func TestTuningsKeepSourceAndSynonyms(t *testing.T) {
	// The shape the P0 lab returned for min.insync.replicas: a cluster-wide dynamic
	// default that outranks the static file.
	rcs := kadm.ResourceConfigs{{
		Name: "1",
		Configs: []kadm.Config{
			{Key: "num.io.threads", Value: sp("8"), Source: kmsg.ConfigSourceDefaultConfig},
			{Key: "min.insync.replicas", Value: sp("1"), Source: kmsg.ConfigSourceDynamicDefaultBrokerConfig,
				Synonyms: []kadm.ConfigSynonym{
					{Key: "min.insync.replicas", Value: sp("1"), Source: kmsg.ConfigSourceDynamicDefaultBrokerConfig},
					{Key: "min.insync.replicas", Value: sp("2"), Source: kmsg.ConfigSourceStaticBrokerConfig},
				}},
			{Key: "ssl.keystore.password", Sensitive: true, Source: kmsg.ConfigSourceStaticBrokerConfig,
				Synonyms: []kadm.ConfigSynonym{{Key: "ssl.keystore.password", Value: sp("leaked"), Source: kmsg.ConfigSourceStaticBrokerConfig}}},
		},
	}}
	got, err := Tunings("broker", rcs)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d tunings, want 3", len(got))
	}
	// Non-defaults first, then by key: min.insync.replicas, ssl.keystore.password, num.io.threads.
	order := []string{got[0].Key, got[1].Key, got[2].Key}
	if order[0] != "min.insync.replicas" || order[1] != "ssl.keystore.password" || order[2] != "num.io.threads" {
		t.Errorf("order = %v", order)
	}
	mir := got[0]
	if mir.Value != "1" || mir.Source != "DYNAMIC_DEFAULT_BROKER_CONFIG" || mir.IsDefault {
		t.Errorf("min.insync.replicas = %+v", mir)
	}
	if mir.Synonyms != "DYNAMIC_DEFAULT_BROKER_CONFIG=1; STATIC_BROKER_CONFIG=2" {
		t.Errorf("synonyms = %q", mir.Synonyms)
	}
	// A sensitive value is never written, not even through a synonym.
	if got[1].Value != "(sensitive)" || got[1].Synonyms != "STATIC_BROKER_CONFIG=(sensitive)" {
		t.Errorf("sensitive config leaked: %+v", got[1])
	}
	if !got[2].IsDefault {
		t.Errorf("num.io.threads should be marked default")
	}
}

func TestFastestPicksTheMinimum(t *testing.T) {
	samples := []time.Duration{5 * time.Millisecond, time.Millisecond, 3 * time.Millisecond}
	i := 0
	got, err := fastest(len(samples), func() (time.Duration, error) { d := samples[i]; i++; return d, nil })
	if err != nil || got != time.Millisecond {
		t.Errorf("fastest = %v, %v; want 1ms", got, err)
	}
	if _, err := fastest(0, nil); err == nil {
		t.Error("zero samples must be an error, not a zero RTT")
	}
	_, err = fastest(3, func() (time.Duration, error) { return 0, errors.New("broker down") })
	if err == nil {
		t.Error("a failed sample was swallowed")
	}
}

func TestTuningsFailOnResourceError(t *testing.T) {
	_, err := Tunings("topic", kadm.ResourceConfigs{{Name: "nope", Err: errors.New("UNKNOWN_TOPIC_OR_PARTITION")}})
	if err == nil {
		t.Fatal("a resource error was swallowed")
	}
}

// run.json's preflight.cluster.topics is written as schema 12 wrote it: a topic's ID is
// recorded only in replay.source_topic_ids.
func TestTopicIDStaysOutOfRunJSON(t *testing.T) {
	b, err := json.Marshal(Topic{Name: "orders", ID: "q7Lb3kKZTq2bWlvqVYcWYQ==", Partitions: []int32{0}, Leaders: []int32{1}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"name":"orders","partitions":[0],"replication_factor":0,"leaders":[1]}`; string(b) != want {
		t.Errorf("Topic = %s\nwant    %s", b, want)
	}
}
