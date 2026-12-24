//go:build integration

package run

// Shadow's rack check on the 3-broker lab (make it-lab3). The lab's brokers 11, 12 and 13 are
// in rack-11, rack-12 and rack-13 and run RackAwareReplicaSelector (lab/compose.yaml). On the
// all-in-one lab no broker reports a rack, so the check warns before it reads any broker's
// replica.selector.class: only here does preflight's DescribeBrokerConfigs read reach it.

import (
	"fmt"
	"testing"
)

// A shadow preflight with clusters.lab.rack rack-12 passes the rack check, naming broker 12 in
// that rack and RackAwareReplicaSelector on every broker, as each broker's config gives it.
// The source is an idle test-owned topic: the rack check needs no arrivals.
func TestLab3ShadowRackCheckReadsEachBrokersSelector(t *testing.T) {
	id := lab3(t)
	r, _ := liveShadow(t, shadowSetup{name: "it-shadow-rack", idle: true, multiples: "[1]", rack: "rack-12",
		exporters: []string{"localhost:9404", "localhost:9405", "localhost:9406"}, clusterID: id, preflightOnly: true})
	if r.Status != "preflight-passed" {
		t.Errorf("status %q (%s); want preflight-passed", r.Status, r.Reason)
	}
	want := Check{Name: "rack", Status: "pass", Detail: fmt.Sprintf(
		`brokers [12] are in rack "rack-12"; replica.selector.class org.apache.kafka.common.replica.RackAwareReplicaSelector on brokers %v`, lab3Brokers)}
	if c := checkNamed(r, "rack"); c != want {
		t.Errorf("rack check %+v\nwant %+v", c, want)
	}
}
