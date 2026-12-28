package wizard

import (
	"slices"
	"testing"
)

func TestMirrorMakerNames(t *testing.T) {
	as := aliases([]string{"east.checkpoints.internal", "mm2-offsets.eu.west.internal", "mm2-offset-syncs.south.internal",
		"east.heartbeats", "iot.heartbeats", "orders"})
	if want := []string{"eu.west", "east"}; !slices.Equal(as, want) {
		t.Errorf("aliases = %v, want %v", as, want)
	}
	// Two topics that prove one alias give it once.
	// mm2-configs alone proves west.
	got := aliases([]string{"mm2-configs.west.internal", "mm2-status.east.internal", "east.checkpoints.internal"})
	if !slices.Equal(got, []string{"east", "west"}) {
		t.Errorf("aliases = %v, want [east west]", got)
	}
	// The cases below hold whatever aliases gave.
	as = []string{"eu.west", "east"}
	for _, tc := range []struct{ topic, alias, original string }{
		{"east.orders", "east", "orders"},
		{"eu.west.orders", "eu.west", "orders"},
		{"eu.orders", "", ""},
		{"payments.orders", "", ""},
		{"south.orders", "", ""},
		{"iot.temps", "", ""},
		{"orders", "", ""},
		{"east.", "", ""},
		{"east.checkpoints.internal", "", ""},
	} {
		alias, original, ok := mirrorOf(as, tc.topic)
		if alias != tc.alias || original != tc.original || ok != (tc.alias != "") {
			t.Errorf("mirrorOf(%s) = %q, %q, %t, want %q, %q", tc.topic, alias, original, ok, tc.alias, tc.original)
		}
	}
	for topic, want := range map[string]bool{
		"east.checkpoints.internal":       true,
		"mm2-offsets.eu.west.internal":    true,
		"mm2-offset-syncs.south.internal": true,
		"east.heartbeats":                 true,
		"iot.heartbeats":                  false,
		"orders":                          false,
	} {
		if got := ownTopic(as, topic); got != want {
			t.Errorf("ownTopic(%s) = %t, want %t", topic, got, want)
		}
	}
	// With a and a.b both proven, the longer one is the source.
	as = aliases([]string{"a.checkpoints.internal", "mm2-status.a.b.internal"})
	if alias, original, ok := mirrorOf(as, "a.b.orders"); alias != "a.b" || original != "orders" || !ok {
		t.Errorf("mirrorOf(a.b.orders) = %q, %q, %t with %v, want orders from a.b", alias, original, ok, as)
	}
}
