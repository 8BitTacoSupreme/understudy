package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// write puts content at dir/name and returns the path.
func write(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

const validTest = `
schema_version: 1
name: m1-datagen-observe
mode: observe
duration_seconds: 300
warmup_seconds: 60
traffic_source:
  kind: datagen
  generator_config: gen.json
  target_topics:
    - name: understudy.m1.datagen
      sla_p99_latency_ms: 500
test_modules:
  passive_e2e_latency:
    enabled: true
    check_ntp_skew: true
  jmx_broker_telemetry:
    enabled: true
output:
  directory: results
`

func TestLoadTestAppliesDefaults(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "gen.json", `{"max.interval": "10"}`)
	tc, err := LoadTest(write(t, dir, "t.yaml", validTest))
	if err != nil {
		t.Fatal(err)
	}
	// Defaults the file leaves out.
	if got := tc.TestModules.JMXBrokerTelemetry.ScrapeIntervalMs; got != 5000 {
		t.Errorf("scrape_interval_ms default = %d, want 5000", got)
	}
	if got := tc.TestModules.PassiveE2ELatency.MaxNTPSkewMs; got != 2.0 {
		t.Errorf("max_ntp_skew_ms default = %v, want 2.0", got)
	}
	// generator_config resolves against the test file's directory, not the cwd.
	if want := filepath.Join(dir, "gen.json"); tc.TrafficSource.GeneratorConfigPath != want {
		t.Errorf("generator config path = %q, want %q", tc.TrafficSource.GeneratorConfigPath, want)
	}
	if tc.TrafficSource.GeneratorConfigSHA256 == "" {
		t.Error("generator config was not hashed")
	}
	noOutput := strings.Replace(validTest, "output:\n  directory: results\n", "", 1)
	tc, err = LoadTest(write(t, dir, "t2.yaml", noOutput))
	if err != nil {
		t.Fatal(err)
	}
	if tc.Output.Directory != "results" {
		t.Errorf("output.directory default = %q, want results", tc.Output.Directory)
	}
}

func TestLoadTargetAppliesDefaults(t *testing.T) {
	body := strings.Replace(strings.Replace(validTarget,
		"  security_protocol: PLAINTEXT\n", "", 1),
		"clock:\n  ntp_server: \"${UNDERSTUDY_NTP:-time.cloudflare.com}\"\n", "", 1)
	if body == validTarget {
		t.Fatal("fixture edit did not apply")
	}
	tg, err := LoadTarget(write(t, t.TempDir(), "target.yaml", body), env(map[string]string{"UNDERSTUDY_HOST": "h"}))
	if err != nil {
		t.Fatal(err)
	}
	if tg.Clock.NTPServer != "time.cloudflare.com" {
		t.Errorf("ntp_server default = %q", tg.Clock.NTPServer)
	}
	if tg.ClusterEndpoints.SecurityProtocol != "PLAINTEXT" {
		t.Errorf("security_protocol default = %q", tg.ClusterEndpoints.SecurityProtocol)
	}
}

func TestLoadTestRejects(t *testing.T) {
	cases := []struct {
		name, edit, want string
	}{
		// Strict parsing: a typo must not be silently ignored.
		{"unknown field", "  kind: datagen\n  kindd: x\n", "field kindd not found"},
		{"unknown kind", "  kind: kafka-magic\n", `traffic_source.kind: "kafka-magic" is not one of`},
		{"no topics", "", "traffic_source.target_topics: at least one topic"},
		{"ladder not built yet", "", "mode: \"ladder\" is not implemented yet"},
		{"short window", "", "duration_seconds: 5 is below the minimum of 10"},
		{"scrape slower than window", "", "scrape_interval_ms: 400000 must be shorter than duration_seconds"},
		{"wrong schema version", "", "schema_version: 2 is not supported"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			write(t, dir, "gen.json", "{}")
			body := validTest
			switch c.name {
			case "ladder not built yet":
				body = strings.Replace(body, "mode: observe", "mode: ladder", 1)
			case "short window":
				body = strings.Replace(body, "duration_seconds: 300", "duration_seconds: 5", 1)
			case "scrape slower than window":
				body = strings.Replace(body, "  jmx_broker_telemetry:\n    enabled: true\n",
					"  jmx_broker_telemetry:\n    enabled: true\n    scrape_interval_ms: 400000\n", 1)
			case "no topics":
				body = strings.Replace(body,
					"  target_topics:\n    - name: understudy.m1.datagen\n      sla_p99_latency_ms: 500\n",
					"  target_topics: []\n", 1)
			case "wrong schema version":
				body = strings.Replace(body, "schema_version: 1", "schema_version: 2", 1)
			default:
				body = strings.Replace(body, "  kind: datagen\n", c.edit, 1)
			}
			_, err := LoadTest(write(t, dir, "t.yaml", body))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error = %v, want it to contain %q", err, c.want)
			}
		})
	}
}

func TestLoadTestKeepsAbsoluteGeneratorPath(t *testing.T) {
	genDir, testDir := t.TempDir(), t.TempDir()
	gen := write(t, genDir, "gen.json", "{}")
	body := strings.Replace(validTest, "generator_config: gen.json", "generator_config: "+gen, 1)
	tc, err := LoadTest(write(t, testDir, "t.yaml", body))
	if err != nil {
		t.Fatal(err)
	}
	if tc.TrafficSource.GeneratorConfigPath != gen {
		t.Errorf("absolute path became %q", tc.TrafficSource.GeneratorConfigPath)
	}
}

func TestLoadTestMissingGeneratorConfigFails(t *testing.T) {
	dir := t.TempDir() // gen.json deliberately absent
	_, err := LoadTest(write(t, dir, "t.yaml", validTest))
	if err == nil || !strings.Contains(err.Error(), "traffic_source.generator_config") {
		t.Fatalf("error = %v, want a traffic_source.generator_config error", err)
	}
}

// The test hash is what makes "the same exact test" checkable across targets.
func TestTestHashIsSemantic(t *testing.T) {
	load := func(body, gen, genName string) string {
		t.Helper()
		dir := t.TempDir()
		write(t, dir, genName, gen)
		body = strings.Replace(body, "generator_config: gen.json", "generator_config: "+genName, 1)
		tc, err := LoadTest(write(t, dir, "t.yaml", body))
		if err != nil {
			t.Fatal(err)
		}
		return tc.Hash()
	}
	base := load(validTest, `{"max.interval": "10"}`, "gen.json")

	// Same values, written differently: a comment, two keys swapped, a value quoted.
	reformatted := "# a comment that changes nothing\n" + strings.Replace(
		strings.Replace(validTest, "duration_seconds: 300\nwarmup_seconds: 60", "warmup_seconds: 60 # warm\nduration_seconds: 300", 1),
		"name: m1-datagen-observe", `name: "m1-datagen-observe"`, 1)
	if reformatted == "# a comment that changes nothing\n"+validTest {
		t.Fatal("reformatting changed nothing; the equality check below would be vacuous")
	}
	if got := load(reformatted, `{"max.interval": "10"}`, "gen.json"); got != base {
		t.Errorf("comments and indentation changed the hash: %s vs %s", got, base)
	}
	if got := load(validTest, `{"max.interval": "10"}`, "renamed.json"); got != base {
		t.Errorf("renaming the generator file (same content) changed the hash")
	}
	if got := load(strings.Replace(validTest, "duration_seconds: 300", "duration_seconds: 301", 1),
		`{"max.interval": "10"}`, "gen.json"); got == base {
		t.Errorf("a different duration kept the same hash")
	}
	if got := load(validTest, `{"max.interval": "20"}`, "gen.json"); got == base {
		t.Errorf("a different generator config kept the same hash")
	}
}

const validTarget = `
schema_version: 1
name: linode
environment_tag: linode-dedicated-x86
cluster_endpoints:
  bootstrap_servers: ["${UNDERSTUDY_HOST}:9092"]
  security_protocol: PLAINTEXT
  jmx_endpoints: ["${UNDERSTUDY_HOST}:9404"]
  node_exporter_endpoints: ["http://${UNDERSTUDY_HOST}:9100/metrics"]
placement:
  observer: isolated
  generator: observer-host
clock:
  ntp_server: "${UNDERSTUDY_NTP:-time.cloudflare.com}"
`

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestLoadTargetInterpolatesAndNormalizes(t *testing.T) {
	dir := t.TempDir()
	tg, err := LoadTarget(write(t, dir, "target.yaml", validTarget), env(map[string]string{"UNDERSTUDY_HOST": "203.0.113.7"}))
	if err != nil {
		t.Fatal(err)
	}
	ce := tg.ClusterEndpoints
	if ce.BootstrapServers[0] != "203.0.113.7:9092" {
		t.Errorf("bootstrap = %q", ce.BootstrapServers[0])
	}
	// host:port becomes a full /metrics URL; a full URL is kept as written.
	if ce.JMXEndpoints[0] != "http://203.0.113.7:9404/metrics" {
		t.Errorf("jmx endpoint = %q", ce.JMXEndpoints[0])
	}
	if ce.NodeExporterEndpoints[0] != "http://203.0.113.7:9100/metrics" {
		t.Errorf("node endpoint = %q", ce.NodeExporterEndpoints[0])
	}
	if tg.Clock.NTPServer != "time.cloudflare.com" {
		t.Errorf("ntp default not applied: %q", tg.Clock.NTPServer)
	}
}

func TestLoadTargetRejects(t *testing.T) {
	cases := []struct {
		name, from, to, want string
		env                  map[string]string
	}{
		{"unset variable", "", "", "cluster_endpoints.bootstrap_servers[0]: ${UNDERSTUDY_HOST} is not set", map[string]string{}},
		{"sasl not built yet", "security_protocol: PLAINTEXT", "security_protocol: SASL_SSL",
			`cluster_endpoints.security_protocol: "SASL_SSL" is not implemented yet`, nil},
		{"placement required", "  observer: isolated\n", "", "placement.observer: required", nil},
		{"placement enum", "observer: isolated", "observer: nearby", `placement.observer: "nearby" is not one of`, nil},
		{"no jmx endpoints", `jmx_endpoints: ["${UNDERSTUDY_HOST}:9404"]`, "jmx_endpoints: []",
			"cluster_endpoints.jmx_endpoints: at least one endpoint", nil},
		{"bad endpoint", `jmx_endpoints: ["${UNDERSTUDY_HOST}:9404"]`, `jmx_endpoints: ["ftp://x/metrics"]`,
			`cluster_endpoints.jmx_endpoints[0]: "ftp://x/metrics" must be host:port or an http(s) URL`, nil},
		{"unknown field", "  ntp_server:", "  ntp_serv:", "field ntp_serv not found", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := c.env
			if e == nil {
				e = map[string]string{"UNDERSTUDY_HOST": "h"}
			}
			body := validTarget
			if c.from != "" {
				body = strings.Replace(body, c.from, c.to, 1)
			}
			_, err := LoadTarget(write(t, t.TempDir(), "target.yaml", body), env(e))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error = %v, want it to contain %q", err, c.want)
			}
		})
	}
}
