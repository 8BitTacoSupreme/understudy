package config

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
)

// The JSON Schema is the published contract and the Go types are what Load actually
// accepts. Load decodes strictly, so a field in the schema but not in Go would make a
// schema-valid config fail to load; these tests keep the two from drifting apart.

const schemaPath = "../../schema/understudy.schema.json"

type schemaNode map[string]any

func readSchema(t *testing.T) schemaNode {
	t.Helper()
	b, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatal(err)
	}
	var s schemaNode
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// walkSchema visits every property path. Objects add ".name", arrays add "[]", and maps
// (additionalProperties with a schema) add ".*". Conditional subschemas (allOf/if/then)
// only constrain values, so they are not walked.
func walkSchema(root, n schemaNode, path string, visit func(path string, n schemaNode)) {
	if ref, ok := n["$ref"].(string); ok {
		name := strings.TrimPrefix(ref, "#/$defs/")
		n = schemaNode(root["$defs"].(map[string]any)[name].(map[string]any))
	}
	if path != "" {
		visit(path, n)
	}
	if props, ok := n["properties"].(map[string]any); ok {
		for k, v := range props {
			walkSchema(root, schemaNode(v.(map[string]any)), strings.TrimPrefix(path+"."+k, "."), visit)
		}
	}
	if ap, ok := n["additionalProperties"].(map[string]any); ok {
		walkSchema(root, schemaNode(ap), path+".*", visit)
	}
	if it, ok := n["items"].(map[string]any); ok {
		walkSchema(root, schemaNode(it), path+"[]", visit)
	}
}

// walkGo visits every yaml path of a type the same way walkSchema does.
func walkGo(t reflect.Type, path string, visit func(string)) {
	if path != "" {
		visit(path)
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("yaml"), ",")
			if name == "" || name == "-" {
				continue
			}
			walkGo(f.Type, strings.TrimPrefix(path+"."+name, "."), visit)
		}
	case reflect.Slice:
		walkGo(t.Elem(), path+"[]", visit)
	case reflect.Map:
		walkGo(t.Elem(), path+".*", visit)
	}
}

func TestSchemaAndStructHaveTheSameFields(t *testing.T) {
	root := readSchema(t)
	var fromSchema, fromGo []string
	walkSchema(root, root, "", func(p string, _ schemaNode) { fromSchema = append(fromSchema, p) })
	walkGo(reflect.TypeOf(Config{}), "", func(p string) { fromGo = append(fromGo, p) })
	sort.Strings(fromSchema)
	sort.Strings(fromGo)
	if len(fromSchema) < 50 {
		t.Fatalf("walked only %d schema paths; the walker is broken", len(fromSchema))
	}
	for _, p := range fromSchema {
		if !slices.Contains(fromGo, p) {
			t.Errorf("in the schema but not in Config (Load would reject it): %s", p)
		}
	}
	for _, p := range fromGo {
		if !slices.Contains(fromSchema, p) {
			t.Errorf("in Config but not in the schema (undocumented): %s", p)
		}
	}
	t.Logf("%d paths compared", len(fromSchema))
}

func TestSchemaAndStructHaveTheSameEnums(t *testing.T) {
	root := readSchema(t)
	fromSchema := map[string][]string{}
	walkSchema(root, root, "", func(p string, n schemaNode) {
		if e, ok := n["enum"].([]any); ok {
			for _, v := range e {
				fromSchema[p] = append(fromSchema[p], fmt.Sprint(v))
			}
		}
	})
	if len(fromSchema) < 8 {
		t.Fatalf("found only %d enums in the schema; the walker is broken", len(fromSchema))
	}
	for p, want := range fromSchema {
		if got, ok := Enums[p]; !ok || !slices.Equal(got, want) {
			t.Errorf("enum %s: Go %v, schema %v", p, got, want)
		}
	}
	for p := range Enums {
		if _, ok := fromSchema[p]; !ok {
			t.Errorf("Go validates enum %s, which the schema doesn't have", p)
		}
	}
}

// Every schema default must be the value Load fills in.
func TestSchemaDefaultsAreTheLoadDefaults(t *testing.T) {
	// A mirror config with every defaulted field left out.
	const minimal = `version: 1
name: minimal
source:
  mode: mirror
  topics:
    - name: a
      replayAs: b
  window:
    from: "2026-10-31T21:00:00Z"
    to: "2026-11-01T01:00:00Z"
  conditions:
    events:
      - at: 1m
        pause: 1s
clusters:
  x:
    bootstrap: x:9092
    security:
      sasl: {mechanism: SCRAM-SHA-512, username: u, passwordEnv: P}
target:
  cluster: x
  allowClusterIds: [id]
`
	c := mustLoad(t, minimal, nil)
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var loaded map[string]any
	if err := json.Unmarshal(b, &loaded); err != nil {
		t.Fatal(err)
	}
	root := readSchema(t)
	n := 0
	walkSchema(root, root, "", func(p string, node schemaNode) {
		want, ok := node["default"]
		if !ok {
			return
		}
		n++
		got, found := lookupPath(loaded, p)
		if !found {
			t.Errorf("default %s = %v in the schema, but Load left it unset", p, want)
			return
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("default %s: Load gives %v, schema says %v", p, got, want)
		}
	})
	if n < 20 {
		t.Fatalf("checked only %d defaults; the walker or the fixture is broken", n)
	}
	t.Logf("%d schema defaults checked", n)
}

// The schema is what an editor shows: batchBytes is also the largest record that is sent.
func TestSchemaSaysWhatBatchBytesLimits(t *testing.T) {
	const want = "The largest batch the producer sends, in bytes before compression. A record that doesn't fit is never sent and makes a keep-up step inconclusive."
	root := readSchema(t)
	var got any
	walkSchema(root, root, "", func(p string, node schemaNode) {
		if p == "target.producer.batchBytes" {
			got = node["description"]
		}
	})
	if got != want {
		t.Errorf("target.producer.batchBytes: description %v, want %q", got, want)
	}
}

// lookupPath reads a schema path from decoded JSON. ".*" takes the first map entry.
func lookupPath(v any, path string) (any, bool) {
	for _, part := range strings.Split(path, ".") {
		m, ok := v.(map[string]any)
		if !ok {
			return nil, false
		}
		if part == "*" {
			keys := make([]string, 0, len(m))
			for k := range m {
				keys = append(keys, k)
			}
			if len(keys) == 0 {
				return nil, false
			}
			sort.Strings(keys)
			v = m[keys[0]]
			continue
		}
		if v, ok = m[part]; !ok {
			return nil, false
		}
	}
	return v, true
}

// The repo's own configs: the schema's example and the lab configs must load, and the
// lab configs must be runnable by this build.
func TestRepoConfigsLoad(t *testing.T) {
	lookup := env(map[string]string{"UNDERSTUDY_LINODE_HOST": "203.0.113.7"})
	if _, err := Load("../../examples/understudy.yaml", lookup); err != nil {
		t.Errorf("examples/understudy.yaml: %v", err)
	}
	for _, p := range []string{"../../lab/m1-datagen.yaml", "../../lab/m1-datagen-5x.yaml"} {
		c, err := Load(p, lookup)
		if err != nil {
			t.Errorf("%s: %v", p, err)
			continue
		}
		for _, name := range []string{"laptop-docker", "linode"} {
			if err := c.WithCluster(name); err != nil {
				t.Errorf("%s: %v", p, err)
				continue
			}
			if u := c.Unsupported(); len(u) != 0 {
				t.Errorf("%s on %s is not runnable: %q", p, name, u)
			}
		}
	}
	// M3's SASL_SSL ladder is M2's keep-up test on another cluster: the same test hash.
	window := env(map[string]string{"UNDERSTUDY_WINDOW_FROM": "2026-12-05T10:00:00Z", "UNDERSTUDY_WINDOW_TO": "2026-12-05T10:03:00Z"})
	m2, err := Load("../../lab/m2-keepup.yaml", window)
	if err != nil {
		t.Fatalf("lab/m2-keepup.yaml: %v", err)
	}
	m3, err := Load("../../lab/m3-sasl.yaml", window)
	if err != nil {
		t.Fatalf("lab/m3-sasl.yaml: %v", err)
	}
	if u := m3.Unsupported(); len(u) != 0 {
		t.Errorf("lab/m3-sasl.yaml is not runnable: %q", u)
	}
	if m3.Hash() != m2.Hash() || m3.TargetCluster().Security.Protocol != "SASL_SSL" {
		t.Errorf("lab/m3-sasl.yaml: test hash %s, protocol %s; want m2-keepup's %s over SASL_SSL",
			m3.Hash()[:12], m3.TargetCluster().Security.Protocol, m2.Hash()[:12])
	}
	// M4's broker-loss config for the 3-broker lab: runnable, with broker-loss on.
	bl, err := Load("../../lab/m4-brokerloss.yaml", window)
	if err != nil {
		t.Fatalf("lab/m4-brokerloss.yaml: %v", err)
	}
	if u := bl.Unsupported(); len(u) != 0 || !*bl.Tests.BrokerLoss.Enabled {
		t.Errorf("lab/m4-brokerloss.yaml: unsupported %q, broker-loss on: %v; want runnable with broker-loss on", u, *bl.Tests.BrokerLoss.Enabled)
	}
	// Lab ladders run under nohup, with no terminal to answer the production prompt.
	for _, p := range []string{"m1-datagen", "m1-datagen-5x", "m2-keepup", "m3-sasl", "m4-brokerloss"} {
		c, err := Load("../../lab/"+p+".yaml", func(k string) (string, bool) {
			if v, ok := window(k); ok {
				return v, ok
			}
			return lookup(k)
		})
		if err != nil {
			t.Fatalf("lab/%s.yaml: %v", p, err)
		}
		for key, cl := range c.Clusters {
			if *cl.Production {
				t.Errorf("lab/%s.yaml: cluster %s is production (the default); a lab sets production: false", p, key)
			}
		}
	}
}
