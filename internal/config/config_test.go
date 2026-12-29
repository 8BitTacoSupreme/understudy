package config

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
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

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

var benchEnv = env(map[string]string{"BENCH_HOST": "203.0.113.7"})

// edit replaces old with new exactly once, and fails the test if old isn't there, so a
// stale fixture edit can't turn a rejection test into a test of the unedited fixture.
func edit(t *testing.T, body, old, new string) string {
	t.Helper()
	if strings.Count(body, old) != 1 {
		t.Fatalf("fixture edit: %q occurs %d times, need exactly 1", old, strings.Count(body, old))
	}
	return strings.Replace(body, old, new, 1)
}

// A mirror-mode config that uses every cluster field.
const validMirror = `version: 1
name: payments-month-end
source:
  mode: mirror
  topics:
    - name: payments.cdc.v1
      replayAs: bench.payments.cdc.v1
  window:
    from: "2026-10-31T21:00:00Z"
    to: "2026-11-01T01:00:00Z"
clusters:
  bench:
    bootstrap: ${BENCH_HOST}:9092, ${BENCH_HOST}:9093
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["${BENCH_HOST}:9404"]
      node: ["http://${BENCH_HOST}:9100/metrics"]
    environmentTag: lab-x86
    placement:
      observer: isolated
    ntpServer: "${NTP:-time.cloudflare.com}"
  other:
    bootstrap: other:9092
    security:
      protocol: PLAINTEXT
target:
  cluster: bench
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
`

// M1's observe test, in understudy.yaml form.
const validObserve = `version: 1
name: m1-datagen-observe
source:
  mode: observe
  topics:
    - name: understudy.m1.datagen
  generator:
    kind: datagen
    config: gen.json
clusters:
  laptop-docker:
    bootstrap: broker:29092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["broker:9404"]
      node: ["node-exporter:9100"]
    placement:
      observer: same-host
      generator: observer-host
target:
  cluster: laptop-docker
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
tests:
  keepUp:
    stepMinutes: 5
    warmupMinutes: 1
  catchUp:
    enabled: false
  noLoss:
    enabled: false
thresholds:
  p99Ms: 500
`

// load writes body (and gen.json) to a fresh dir and loads it.
func load(t *testing.T, body string, lookup func(string) (string, bool)) (*Config, error) {
	t.Helper()
	dir := t.TempDir()
	write(t, dir, "gen.json", `{"max.interval": "10"}`)
	return Load(write(t, dir, "understudy.yaml", body), lookup)
}

func mustLoad(t *testing.T, body string, lookup func(string) (string, bool)) *Config {
	t.Helper()
	c, err := load(t, body, lookup)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestLoadAppliesSchemaDefaults(t *testing.T) {
	// Protocol left out: the schema's default is SASL_SSL, which needs the sasl block.
	body := edit(t, validMirror, "  other:\n    bootstrap: other:9092\n    security:\n      protocol: PLAINTEXT\n",
		"  other:\n    bootstrap: other:9092\n    security:\n      sasl: {mechanism: PLAIN, username: u, passwordEnv: P}\n")
	c := mustLoad(t, body, benchEnv)
	ku := c.Tests.KeepUp
	if !*ku.Enabled || !slices.Equal(ku.Multiples, []float64{1, 2, 3, 5}) || *ku.StepMinutes != 20 || *ku.WarmupMinutes != 3 || *ku.RefineSteps != 2 {
		t.Errorf("keepUp defaults = enabled %v, multiples %v, step %d, warmup %d, refine %d", *ku.Enabled, ku.Multiples, *ku.StepMinutes, *ku.WarmupMinutes, *ku.RefineSteps)
	}
	if !*c.Tests.CatchUp.Enabled || *c.Tests.CatchUp.BacklogMinutes != 60 {
		t.Errorf("catchUp defaults = %v, %d", *c.Tests.CatchUp.Enabled, *c.Tests.CatchUp.BacklogMinutes)
	}
	if *c.Tests.BrokerLoss.Enabled || !*c.Tests.NoLoss.Enabled {
		t.Errorf("brokerLoss.enabled = %v (want false), noLoss.enabled = %v (want true)", *c.Tests.BrokerLoss.Enabled, *c.Tests.NoLoss.Enabled)
	}
	th := c.Thresholds
	if *th.P99Ms != 100 || *th.MaxLagGrowthPerMin != 0 || *th.RecoverySeconds != 120 {
		t.Errorf("threshold defaults = %v, %v, %v", *th.P99Ms, *th.MaxLagGrowthPerMin, *th.RecoverySeconds)
	}
	p := c.Target.Producer
	if p.Acks != "all" || !*p.Idempotent || p.Compression != "zstd" || *p.LingerMs != 5 || *p.BatchBytes != 131072 {
		t.Errorf("producer defaults = %+v", p)
	}
	if c.Target.Timestamps != "send" {
		t.Errorf("timestamps default = %q, want send", c.Target.Timestamps)
	}
	if c.Output.Dir != "results" {
		t.Errorf("output.dir default = %q", c.Output.Dir)
	}
	if got := c.Clusters["other"]; got.Security.Protocol != "SASL_SSL" || got.NTPServer != DefaultNTPServer ||
		got.Placement.Observer != "unknown" || got.Placement.Generator != "unknown" {
		t.Errorf("cluster defaults = protocol %q, ntp %q, placement %+v", got.Security.Protocol, got.NTPServer, got.Placement)
	}
	if *c.Source.QuotaPercent != 20 {
		t.Errorf("quotaPercent default = %v", *c.Source.QuotaPercent)
	}
}

// Without a list of formats a run writes all four, and run.json records that. No list changes the test.
func TestFormatsDefault(t *testing.T) {
	base := mustLoad(t, validMirror, benchEnv).Hash()
	all := []string{"html", "md", "json", "csv"}
	for _, c := range []struct {
		name, output string
		want         []string
	}{
		{"no output", "", all},
		{"no list", "output:\n  dir: elsewhere\n", all},
		{"an empty list", "output:\n  formats: []\n", all},
		{"md", "output:\n  formats: [md]\n", []string{"md"}},
	} {
		got := mustLoad(t, edit(t, validMirror, "target:\n", c.output+"target:\n"), benchEnv)
		if !slices.Equal(got.Output.Formats, c.want) {
			t.Errorf("%s: output.formats is %q, want %q", c.name, got.Output.Formats, c.want)
		}
		if got.Hash() != base {
			t.Errorf("%s: the test hash changed", c.name)
		}
	}
}

// In observe mode Understudy can't raise the rate, so the only multiple is 1.
func TestObserveDefaultsToOneMultiple(t *testing.T) {
	c := mustLoad(t, validObserve, nil)
	if !slices.Equal(c.Tests.KeepUp.Multiples, []float64{1}) {
		t.Errorf("observe multiples default = %v, want [1]", c.Tests.KeepUp.Multiples)
	}
}

// A step can be as short as a minute: a ladder that only looks for the multiple where a step
// fails needn't spend five on each.
func TestOneMinuteStepLoads(t *testing.T) {
	c := mustLoad(t, edit(t, validObserve, "stepMinutes: 5", "stepMinutes: 1"), nil)
	if *c.Tests.KeepUp.StepMinutes != 1 {
		t.Errorf("stepMinutes = %d, want 1", *c.Tests.KeepUp.StepMinutes)
	}
}

func TestLoadResolvesClusters(t *testing.T) {
	c := mustLoad(t, validMirror, benchEnv)
	b := c.Clusters["bench"]
	if !slices.Equal(b.Brokers, []string{"203.0.113.7:9092", "203.0.113.7:9093"}) {
		t.Errorf("brokers = %q", b.Brokers)
	}
	// host:port becomes a /metrics URL; a full URL is kept as written.
	if b.Metrics.Prometheus[0] != "http://203.0.113.7:9404/metrics" || b.Metrics.Node[0] != "http://203.0.113.7:9100/metrics" {
		t.Errorf("metrics = %+v", b.Metrics)
	}
	if b.NTPServer != "time.cloudflare.com" {
		t.Errorf("ntpServer = %q (the ${NTP:-...} default was not applied)", b.NTPServer)
	}
	if got := c.TargetCluster(); got != b {
		t.Errorf("TargetCluster() = %p, want bench %p", got, b)
	}
	// Mirror mode with no source.cluster reads from the target cluster.
	if c.SourceCluster() != "bench" {
		t.Errorf("SourceCluster() = %q, want bench", c.SourceCluster())
	}
}

// The window can come from variables (a lab replays "the last few minutes"). It is part of
// the test, so an unset one is always an error, and the expanded value is what's hashed.
func TestWindowFromVariables(t *testing.T) {
	body := edit(t, edit(t, validMirror, `from: "2026-10-31T21:00:00Z"`, `from: "${W_FROM}"`), `to: "2026-11-01T01:00:00Z"`, `to: "${W_TO}"`)
	c := mustLoad(t, body, env(map[string]string{"BENCH_HOST": "h", "W_FROM": "2026-10-31T22:00:00+01:00", "W_TO": "2026-11-01T01:00:00Z"}))
	if c.Source.Window.From != "2026-10-31T21:00:00Z" {
		t.Errorf("window.from = %q, want the expanded, normalized time", c.Source.Window.From)
	}
	if c.Hash() != mustLoad(t, validMirror, benchEnv).Hash() {
		t.Error("the same window written as variables must hash the same")
	}
	_, err := load(t, body, env(map[string]string{"BENCH_HOST": "h", "W_TO": "2026-11-01T01:00:00Z"}))
	if err == nil || !strings.Contains(err.Error(), "source.window.from: ${W_FROM} is not set") {
		t.Errorf("unset window variable: %v", err)
	}
}

func TestGeneratorConfigIsHashedAndResolvedAgainstTheFile(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "gen.json", `{"max.interval": "10"}`)
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	c, err := Load(write(t, sub, "understudy.yaml", edit(t, validObserve, "config: gen.json", "config: ../gen.json")), nil)
	if err != nil {
		t.Fatal(err)
	}
	g := c.Source.Generator
	if want := filepath.Join(sub, "..", "gen.json"); g.ConfigPath != want {
		t.Errorf("generator path = %q, want %q (relative to the config file, not the cwd)", g.ConfigPath, want)
	}
	if len(g.ConfigSHA256) != 64 {
		t.Errorf("generator config sha256 = %q", g.ConfigSHA256)
	}
	abs := write(t, t.TempDir(), "abs.json", "{}")
	c, err = Load(write(t, sub, "abs.yaml", edit(t, validObserve, "config: gen.json", "config: "+abs)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Source.Generator.ConfigPath != abs {
		t.Errorf("absolute generator path became %q", c.Source.Generator.ConfigPath)
	}
}

func TestLoadRejects(t *testing.T) {
	type tc struct {
		name, base, old, new, want string
	}
	m, o := validMirror, validObserve
	// Shadow mode: tails a live topic on another cluster, so no window.
	s := edit(t, edit(t, m, "  mode: mirror\n", "  mode: shadow\n  cluster: other\n"),
		"  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n", "")
	if _, err := load(t, s, benchEnv); err != nil {
		t.Fatalf("the shadow base must be valid: %v", err)
	}
	cases := []tc{
		// Strict parsing: a typo must never be silently ignored.
		{"unknown field", m, "    environmentTag: lab-x86\n", "    environmentTagg: lab-x86\n", "field environmentTagg not found"},
		{"version", m, "version: 1", "version: 2", "version: 2 is not supported"},
		{"name pattern", m, "name: payments-month-end", "name: Payments_Month", `name: "Payments_Month" must match`},
		{"mode", m, "mode: mirror", "mode: replay", `source.mode: "replay" is not one of`},
		{"no topics", m, "  topics:\n    - name: payments.cdc.v1\n      replayAs: bench.payments.cdc.v1\n", "  topics: []\n", "source.topics: at least one topic"},
		{"topic name", m, "    - name: payments.cdc.v1\n", "    - name: \"\"\n", "source.topics[0].name: required"},
		{"duplicate topic", m, "      replayAs: bench.payments.cdc.v1\n",
			"      replayAs: bench.payments.cdc.v1\n    - name: payments.cdc.v1\n      replayAs: bench.payments.cdc.v2\n", `source.topics[1].name: "payments.cdc.v1" is listed twice`},
		{"replayAs required", m, "      replayAs: bench.payments.cdc.v1\n", "", "source.topics[0].replayAs: required in mirror mode"},
		{"replay into the source", m, "replayAs: bench.payments.cdc.v1", "replayAs: payments.cdc.v1",
			`source.topics[0].replayAs: "payments.cdc.v1" is a source topic on the same cluster`},
		{"mirror needs a window", m, "  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n", "", "source.window: required in mirror mode"},
		{"window timestamp", m, `from: "2026-10-31T21:00:00Z"`, `from: "Oct 31"`, `source.window.from: "Oct 31" is not an RFC 3339 date-time`},
		{"window order", m, `to: "2026-11-01T01:00:00Z"`, `to: "2026-10-31T20:00:00Z"`, "source.window: from must be before to"},
		{"window outside mirror", o, "  generator:\n", "  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n  generator:\n", "source.window: only mirror mode replays a window"},
		{"generator in mirror", m, "  window:\n", "  generator:\n    kind: datagen\n  window:\n", "source.generator: only observe mode has an external generator"},
		{"generator kind", o, "kind: datagen", "kind: jmeter", `source.generator.kind: "jmeter" is not one of`},
		{"generator kind required", o, "    kind: datagen\n", "", "source.generator.kind: required, one of"},
		{"replayAs in observe", o, "    - name: understudy.m1.datagen\n", "    - name: understudy.m1.datagen\n      replayAs: copy\n",
			"source.topics[0].replayAs: only mirror and shadow modes write to another topic"},
		{"generator file missing", o, "config: gen.json", "config: missing.json", "source.generator.config: open"},
		{"conditions in observe", o, "  generator:\n", "  conditions:\n    jitterMs: 5\n  generator:\n", "source.conditions: replay modes only"},
		{"loop in shadow", s, "  cluster: other\n", "  cluster: other\n  conditions:\n    loop: true\n", "source.conditions.loop: mirror mode only"},
		{"event at", m, "  window:\n", "  conditions:\n    events:\n      - at: soon\n        pause: 3m\n  window:\n", `source.conditions.events[0].at: "soon" must look like 90s, 10m or 1h`},
		{"event burst and pause", m, "  window:\n", "  conditions:\n    events:\n      - at: 10m\n        pause: 3m\n        burst: { compress: 60s, into: 5s }\n  window:\n",
			"source.conditions.events[0]: exactly one of burst and pause"},
		{"burst duration", m, "  window:\n", "  conditions:\n    events:\n      - at: 10m\n        burst: { compress: 60s, into: 5 }\n  window:\n",
			`source.conditions.events[0].burst.into: "5" must look like`},
		{"quotaPercent", s, "  cluster: other\n", "  cluster: other\n  quotaPercent: 0\n", "source.quotaPercent: 0 is outside 1..100"},
		{"shadow needs source.cluster", s, "  cluster: other\n", "", "source.cluster: required in shadow mode"},
		{"unknown source cluster", m, "  mode: mirror\n", "  mode: mirror\n  cluster: nope\n", `source.cluster: "nope" is not a key in clusters`},
		{"unknown target cluster", m, "  cluster: bench\n  allowClusterIds", "  cluster: nope\n  allowClusterIds", `target.cluster: "nope" is not a key in clusters`},
		{"cluster key", m, "  other:\n", "  Other_Cluster:\n", `clusters: key "Other_Cluster" must match`},
		{"no clusters", o, "clusters:\n  laptop-docker:\n    bootstrap: broker:29092\n    security:\n      protocol: PLAINTEXT\n    metrics:\n      prometheus: [\"broker:9404\"]\n      node: [\"node-exporter:9100\"]\n    placement:\n      observer: same-host\n      generator: observer-host\n",
			"clusters: {}\n", "clusters: at least one cluster"},
		{"bootstrap", m, "    bootstrap: other:9092\n", "    bootstrap: \" , \"\n", "clusters.other.bootstrap: at least one host:port"},
		{"unset variable", m, "${BENCH_HOST}:9092, ", "${NOPE}:9092, ", "clusters.bench.bootstrap: ${NOPE} is not set"},
		{"metrics URL", m, `node: ["http://${BENCH_HOST}:9100/metrics"]`, `node: ["ftp://x/metrics"]`, `clusters.bench.metrics.node[0]: "ftp://x/metrics" must be host:port or an http(s) URL`},
		{"protocol", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: TLS\n    metrics:", `clusters.bench.security.protocol: "TLS" is not one of`},
		{"sasl mechanism", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SASL_SSL\n      sasl:\n        mechanism: MD5\n    metrics:", `clusters.bench.security.sasl.mechanism: "MD5" is not one of`},
		// The protocol and its blocks must agree, and SASL needs a user and a password variable.
		{"sasl required", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SASL_PLAINTEXT\n    metrics:",
			"clusters.bench.security.sasl: required with protocol SASL_PLAINTEXT"},
		{"sasl required by the default protocol", m, "    security:\n      protocol: PLAINTEXT\n    metrics:", "    metrics:",
			"clusters.bench.security.sasl: required with protocol SASL_SSL (the default)"},
		{"sasl without SASL", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SSL\n      sasl: {mechanism: PLAIN, username: u, passwordEnv: P}\n    metrics:",
			"clusters.bench.security.sasl: set, but protocol SSL doesn't use SASL"},
		{"tls without TLS", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SASL_PLAINTEXT\n      sasl: {mechanism: PLAIN, username: u, passwordEnv: P}\n      tls: {caFile: ca.pem}\n    metrics:",
			"clusters.bench.security.tls: set, but protocol SASL_PLAINTEXT doesn't use TLS"},
		{"sasl username", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SASL_SSL\n      sasl: {mechanism: SCRAM-SHA-512, passwordEnv: P}\n    metrics:",
			"clusters.bench.security.sasl.username: required with SCRAM-SHA-512"},
		{"sasl passwordEnv", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SASL_SSL\n      sasl: {mechanism: PLAIN, username: u}\n    metrics:",
			"clusters.bench.security.sasl.passwordEnv: required with PLAIN"},
		{"certFile without keyFile", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SSL\n      tls: {certFile: c.pem}\n    metrics:",
			"clusters.bench.security.tls: certFile and keyFile go together"},
		{"keyFile without certFile", m, "      protocol: PLAINTEXT\n    metrics:", "      protocol: SSL\n      tls: {keyFile: k.pem}\n    metrics:",
			"clusters.bench.security.tls: certFile and keyFile go together"},
		{"placement", m, "observer: isolated", "observer: nearby", `clusters.bench.placement.observer: "nearby" is not one of`},
		{"allowClusterIds", m, `  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]`, "  allowClusterIds: []", "target.allowClusterIds: at least one cluster ID"},
		{"acks", m, "  allowClusterIds", "  producer:\n    acks: \"2\"\n  allowClusterIds", `target.producer.acks: "2" is not one of`},
		{"compression", m, "  allowClusterIds", "  producer:\n    compression: brotli\n  allowClusterIds", `target.producer.compression: "brotli" is not one of`},
		{"acks without idempotence", m, "  allowClusterIds", "  producer:\n    acks: \"1\"\n  allowClusterIds", "target.producer.idempotent: needs acks: all"},
		{"lingerMs", m, "  allowClusterIds", "  producer:\n    lingerMs: -1\n  allowClusterIds", "target.producer.lingerMs: -1 is below the minimum of 0"},
		{"batchBytes", m, "  allowClusterIds", "  producer:\n    batchBytes: 512\n  allowClusterIds", "target.producer.batchBytes: 512 is below the minimum of 1024"},
		{"timestamps", m, "  allowClusterIds", "  timestamps: broker\n  allowClusterIds", `target.timestamps: "broker" is not one of`},
		{"members below 0", m, "  allowClusterIds", "  consumers:\n    members: -1\n  allowClusterIds", "target.consumers.members: -1 is below the minimum of 0"},
		{"commit interval", m, "  allowClusterIds", "  consumers:\n    commitIntervalMs: 50\n  allowClusterIds", "target.consumers.commitIntervalMs: 50 is below the minimum of 100"},
		{"empty group", m, "  allowClusterIds", "  observeGroups: [\"\"]\n  allowClusterIds", "target.observeGroups[0]: empty"},
		{"duplicate group", m, "  allowClusterIds", "  observeGroups: [a, a]\n  allowClusterIds", `target.observeGroups[1]: "a" is listed twice`},
		{"own prefix", m, "  allowClusterIds", "  observeGroups: [understudy-x]\n  allowClusterIds", `target.observeGroups[0]: "understudy-x" starts with "understudy-", the prefix of Understudy's own groups`},
		{"flink jobs", m, "target:\n", "flink:\n  rest: http://flink:8081\n  jobs: []\ntarget:\n", "flink.jobs: at least one job"},
		{"flink rest", m, "target:\n", "flink:\n  jobs: [a]\ntarget:\n", "flink.rest: required"},
		{"multiples empty", m, "target:\n", "tests:\n  keepUp:\n    multiples: []\ntarget:\n", "tests.keepUp.multiples: at least one multiple"},
		{"multiples order", m, "target:\n", "tests:\n  keepUp:\n    multiples: [1, 3, 2]\ntarget:\n", "tests.keepUp.multiples: must increase"},
		{"multiples positive", m, "target:\n", "tests:\n  keepUp:\n    multiples: [0, 1]\ntarget:\n", "tests.keepUp.multiples[0]: 0 must be greater than 0"},
		{"observe multiples", o, "    stepMinutes: 5\n", "    stepMinutes: 5\n    multiples: [1, 2]\n", "tests.keepUp.multiples: observe mode can only measure the arriving load ([1])"},
		{"stepMinutes", o, "stepMinutes: 5", "stepMinutes: 0", "tests.keepUp.stepMinutes: 0 is below the minimum of 1"},
		{"warmupMinutes", o, "warmupMinutes: 1", "warmupMinutes: -1", "tests.keepUp.warmupMinutes: -1 is below the minimum of 0"},
		{"refineSteps", o, "warmupMinutes: 1", "warmupMinutes: 1\n    refineSteps: -1", "tests.keepUp.refineSteps: -1 is below the minimum of 0"},
		{"backlogMinutes", o, "    enabled: false\n  noLoss", "    enabled: false\n    backlogMinutes: 0\n  noLoss", "tests.catchUp.backlogMinutes: 0 is below the minimum of 1"},
		{"broker id", o, "  noLoss:\n", "  brokerLoss:\n    broker: -1\n  noLoss:\n", "tests.brokerLoss.broker: -1 is below the minimum of 0"},
		{"p99Ms", o, "p99Ms: 500", "p99Ms: 0", "thresholds.p99Ms: 0 must be greater than 0"},
		{"maxLagGrowth", o, "  p99Ms: 500\n", "  p99Ms: 500\n  maxLagGrowthPerMin: -1\n", "thresholds.maxLagGrowthPerMin: -1 is below the minimum of 0"},
		{"recoverySeconds", o, "  p99Ms: 500\n", "  p99Ms: 500\n  recoverySeconds: 0\n", "thresholds.recoverySeconds: 0 is below the minimum of 1"},
		{"output format", o, "thresholds:\n", "output:\n  formats: [pdf]\nthresholds:\n", `output.formats[0]: "pdf" is not one of`},
		{"output format twice", o, "thresholds:\n", "output:\n  formats: [md, md]\nthresholds:\n", `output.formats[1]: "md" is listed twice`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := load(t, edit(t, c.base, c.old, c.new), benchEnv)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error = %v\nwant it to contain %q", err, c.want)
			}
		})
	}
}

// Each protocol with the blocks it needs loads and is runnable. A relative TLS file is read
// from the config file's directory, and where the file sits doesn't change the cluster hash.
func TestSecurityLoads(t *testing.T) {
	for _, sec := range []string{
		"      protocol: SSL\n",
		"      protocol: SSL\n      tls: {caFile: ca.pem, certFile: c.pem, keyFile: k.pem}\n",
		"      protocol: SASL_PLAINTEXT\n      sasl: {mechanism: SCRAM-SHA-256, username: u, passwordEnv: P}\n",
		"      protocol: SASL_SSL\n      sasl: {mechanism: PLAIN, username: u, passwordEnv: P}\n",
		"      sasl: {mechanism: SCRAM-SHA-512, username: u, passwordEnv: P}\n      tls: {caFile: /etc/understudy/ca.pem}\n",
	} {
		c := mustLoad(t, edit(t, validObserve, "      protocol: PLAINTEXT\n", sec), nil)
		if u := c.Unsupported(); len(u) != 0 {
			t.Errorf("%s: should be runnable, got %q", sec, u)
		}
	}
	body := edit(t, validObserve, "      protocol: PLAINTEXT\n", "      protocol: SSL\n      tls: {caFile: ca.pem}\n")
	dir := t.TempDir()
	write(t, dir, "gen.json", `{"max.interval": "10"}`)
	c, err := Load(write(t, dir, "understudy.yaml", body), nil)
	if err != nil {
		t.Fatal(err)
	}
	cl := c.TargetCluster()
	if got := cl.Path(cl.Security.TLS.CAFile); got != filepath.Join(dir, "ca.pem") {
		t.Errorf("caFile resolves to %q, want %q", got, filepath.Join(dir, "ca.pem"))
	}
	if got := cl.Path("/etc/understudy/ca.pem"); got != "/etc/understudy/ca.pem" {
		t.Errorf("an absolute path changed: %q", got)
	}
	if cl.Security.TLS.CAFile != "ca.pem" || cl.Hash() != mustLoad(t, body, nil).TargetCluster().Hash() {
		t.Errorf("the cluster as written (caFile %q) and its hash must not depend on where the file is", cl.Security.TLS.CAFile)
	}
}

// production is per cluster and fails closed: a cluster that leaves it out is production,
// and only an explicit false turns the prompt off.
func TestProductionIsPerClusterAndDefaultsToTrue(t *testing.T) {
	c := mustLoad(t, edit(t, validMirror, "  other:\n", "    production: false\n  other:\n"), benchEnv)
	if bench, other := *c.Clusters["bench"].Production, *c.Clusters["other"].Production; bench || !other {
		t.Errorf("production: bench (false in the file) = %v, other (left out) = %v", bench, other)
	}
}

// Replaying a topic under its own name is fine when the copy lands on another cluster.
func TestReplayKeepsTheNameAcrossClusters(t *testing.T) {
	body := edit(t, edit(t, validMirror, "  mode: mirror\n", "  mode: mirror\n  cluster: other\n"),
		"replayAs: bench.payments.cdc.v1", "replayAs: payments.cdc.v1")
	c := mustLoad(t, body, benchEnv)
	if c.SourceCluster() != "other" || c.Target.Cluster != "bench" {
		t.Errorf("source %q, target %q", c.SourceCluster(), c.Target.Cluster)
	}
	// Pointing the target at the source cluster turns it into a replay into itself.
	if err := c.WithCluster("other"); err == nil || !strings.Contains(err.Error(), `"payments.cdc.v1" is a source topic on the same cluster`) {
		t.Errorf("WithCluster onto the source cluster: %v", err)
	}
}

// members: 0 turns Understudy's own consumer group off: it loads as 0, not the default.
func TestOwnGroupCanBeTurnedOff(t *testing.T) {
	c := mustLoad(t, edit(t, validMirror, "  allowClusterIds", "  consumers:\n    members: 0\n  allowClusterIds"), benchEnv)
	if c.Target.Consumers.Members == nil || *c.Target.Consumers.Members != 0 {
		t.Errorf("members: 0 did not load as 0: %v", c.Target.Consumers.Members)
	}
}

// Observe mode ignores members, so members: 0 with catch-up on is no reason to refuse.
func TestObserveIgnoresMembersForCatchUp(t *testing.T) {
	body := edit(t, edit(t, validObserve, "  catchUp:\n    enabled: false\n", "  catchUp:\n    enabled: true\n"),
		"  allowClusterIds", "  consumers:\n    members: 0\n  allowClusterIds")
	c := mustLoad(t, body, nil)
	if !*c.Tests.CatchUp.Enabled || *c.Target.Consumers.Members != 0 {
		t.Errorf("want catch-up on and members 0, got %v and %v", *c.Tests.CatchUp.Enabled, *c.Target.Consumers.Members)
	}
	if u := strings.Join(c.Unsupported(), "\n"); strings.Contains(u, "members") {
		t.Errorf("Unsupported() = %q; want nothing about members", u)
	}
}

// Hash is the test identity: "where" never changes it, "what" always does.
func TestHashIsTheTestIdentity(t *testing.T) {
	base := mustLoad(t, validMirror, benchEnv).Hash()
	same := map[string]string{
		"comment and quoting": "# a comment\n" + edit(t, validMirror, "name: payments-month-end", `name: "payments-month-end"`),
		"defaults written out": edit(t, validMirror, "target:\n",
			"tests:\n  keepUp:\n    multiples: [1, 2, 3, 5]\n    stepMinutes: 20\nthresholds:\n  p99Ms: 100\ntarget:\n  timestamps: send\n"),
		"window in another offset": edit(t, validMirror, `from: "2026-10-31T21:00:00Z"`, `from: "2026-10-31T22:00:00+01:00"`),
		"other endpoints":          edit(t, validMirror, "${BENCH_HOST}:9092, ${BENCH_HOST}:9093", "elsewhere:9092"),
		"other target cluster":     edit(t, edit(t, validMirror, "  cluster: bench\n  allowClusterIds", "  cluster: other\n  allowClusterIds"), "  mode: mirror\n", "  mode: mirror\n  cluster: other\n"),
		"other cluster IDs":        edit(t, validMirror, `["MkU3OEVBNTcwNTJENDM2Qk"]`, `["abc", "def"]`),
		"output":                   edit(t, validMirror, "target:\n", "output:\n  dir: elsewhere\n  formats: [md]\ntarget:\n"),
		"observed groups":          edit(t, validMirror, "  allowClusterIds", "  observeGroups: [payments-enricher]\n  allowClusterIds"),
	}
	for name, body := range same {
		if got := mustLoad(t, body, benchEnv).Hash(); got != base {
			t.Errorf("%s changed the hash", name)
		}
	}
	withFlink := func(rest, token string) string {
		return edit(t, validMirror, "target:\n", "flink:\n  rest: "+rest+"\n  jobs: [enrich]\n  tokenEnv: "+token+"\ntarget:\n")
	}
	if a, b := mustLoad(t, withFlink("http://a:8081", "A"), benchEnv).Hash(), mustLoad(t, withFlink("http://b:8081", "B"), benchEnv).Hash(); a != b {
		t.Errorf("flink.rest or flink.tokenEnv changed the hash")
	}
	differ := map[string]string{
		"multiples":       edit(t, validMirror, "target:\n", "tests:\n  keepUp:\n    multiples: [1, 2]\ntarget:\n"),
		"lingerMs":        edit(t, validMirror, "  allowClusterIds", "  producer:\n    lingerMs: 20\n  allowClusterIds"),
		"timestamps":      edit(t, validMirror, "  allowClusterIds", "  timestamps: source\n  allowClusterIds"),
		"window":          edit(t, validMirror, `to: "2026-11-01T01:00:00Z"`, `to: "2026-11-01T02:00:00Z"`),
		"topic":           edit(t, validMirror, "replayAs: bench.payments.cdc.v1", "replayAs: bench.payments.cdc.v2"),
		"threshold":       edit(t, validMirror, "target:\n", "thresholds:\n  p99Ms: 50\ntarget:\n"),
		"name":            edit(t, validMirror, "name: payments-month-end", "name: payments-month-end-2"),
		"flink job":       withFlink("http://a:8081", "A"),
		"members":         edit(t, validMirror, "  allowClusterIds", "  consumers:\n    members: 2\n  allowClusterIds"),
		"commit interval": edit(t, validMirror, "  allowClusterIds", "  consumers:\n    commitIntervalMs: 1000\n  allowClusterIds"),
	}
	for name, body := range differ {
		if got := mustLoad(t, body, benchEnv).Hash(); got == base {
			t.Errorf("a different %s kept the same hash", name)
		}
	}
}

func TestHashFollowsTheGeneratorFileContentNotItsName(t *testing.T) {
	hash := func(name, content string) string {
		dir := t.TempDir()
		write(t, dir, name, content)
		c, err := Load(write(t, dir, "u.yaml", edit(t, validObserve, "config: gen.json", "config: "+name)), nil)
		if err != nil {
			t.Fatal(err)
		}
		return c.Hash()
	}
	base := hash("gen.json", `{"max.interval": "10"}`)
	if hash("renamed.json", `{"max.interval": "10"}`) != base {
		t.Error("renaming the generator file (same content) changed the hash")
	}
	if hash("gen.json", `{"max.interval": "20"}`) == base {
		t.Error("a different generator config kept the same hash")
	}
}

func TestWithCluster(t *testing.T) {
	c := mustLoad(t, validMirror, benchEnv)
	if err := c.WithCluster("nope"); err == nil || !strings.Contains(err.Error(), `"nope" is not a key in clusters [bench other]`) {
		t.Fatalf("WithCluster(nope) = %v", err)
	}
	before := c.Hash()
	if err := c.WithCluster("other"); err != nil {
		t.Fatal(err)
	}
	if c.Target.Cluster != "other" || c.TargetCluster() != c.Clusters["other"] {
		t.Errorf("target cluster = %q", c.Target.Cluster)
	}
	// source.cluster was left out, so the source follows the target.
	if c.SourceCluster() != "other" {
		t.Errorf("SourceCluster() = %q, want other", c.SourceCluster())
	}
	if c.Hash() != before {
		t.Error("switching clusters changed the test identity")
	}
	// One file can name a cluster whose host comes from a variable that isn't set: that
	// only matters when a run uses it.
	unset := edit(t, validMirror, "    bootstrap: other:9092\n", "    bootstrap: ${OTHER_HOST}:9092\n")
	c = mustLoad(t, unset, benchEnv)
	if err := c.WithCluster("other"); err == nil || !strings.Contains(err.Error(), "clusters.other.bootstrap: ${OTHER_HOST} is not set") {
		t.Errorf("switching to a cluster with an unset variable: %v", err)
	}
	if _, err := load(t, edit(t, unset, "  cluster: bench\n  allowClusterIds", "  cluster: other\n  allowClusterIds"), benchEnv); err == nil ||
		!strings.Contains(err.Error(), "${OTHER_HOST} is not set") {
		t.Errorf("an unset variable in the target cluster must fail Load: %v", err)
	}
	// An explicit source.cluster stays where it was.
	c = mustLoad(t, edit(t, validMirror, "  mode: mirror\n", "  mode: mirror\n  cluster: bench\n"), benchEnv)
	if err := c.WithCluster("other"); err != nil {
		t.Fatal(err)
	}
	if c.SourceCluster() != "bench" {
		t.Errorf("explicit source.cluster moved to %q", c.SourceCluster())
	}
}

// Unsupported lists what a schema-valid config asks for that this build can't run.
func TestUnsupported(t *testing.T) {
	if u := mustLoad(t, validObserve, nil).Unsupported(); len(u) != 0 {
		t.Errorf("the M1 observe config should be runnable, got %q", u)
	}
	ex, err := Load("../../examples/understudy.yaml", env(map[string]string{}))
	if err != nil {
		t.Fatalf("the schema's own example must load: %v", err)
	}
	got := strings.Join(ex.Unsupported(), "\n")
	if strings.Contains(got, "source.mode") {
		t.Errorf("mirror mode is built; got %q", got)
	}
	if want := "flink: not built yet"; !strings.Contains(got, want) {
		t.Errorf("Unsupported() is missing %q; got:\n%s", want, got)
	}
	// Every format is built, and the example lists all four.
	if len(ex.Output.Formats) != 4 || strings.Contains(got, "output.formats") {
		t.Errorf("every format is built (the example has %q); got:\n%s", ex.Output.Formats, got)
	}
	// Traffic conditions are built (R18): the example's burst and pause list nothing.
	for _, u := range ex.Unsupported() {
		if strings.HasPrefix(u, "source.conditions") {
			t.Errorf("Unsupported() lists %q: source.conditions is built", u)
		}
	}
	// Broker-loss is built for mirror mode, which the example is, with broker-loss on.
	if !*ex.Tests.BrokerLoss.Enabled || strings.Contains(got, "brokerLoss") {
		t.Errorf("broker-loss is built for mirror mode (example enables it: %v); got %q", *ex.Tests.BrokerLoss.Enabled, got)
	}
	// Catch-up is built for mirror mode, which the example is.
	if strings.Contains(got, "catchUp") {
		t.Errorf("catch-up is built for mirror mode; got %q", got)
	}
	// no-loss is built for mirror mode. Observe mode sends nothing to check, and acks 0
	// returns no offsets to count by.
	if strings.Contains(got, "noLoss") {
		t.Errorf("no-loss is built for mirror mode; got %q", got)
	}
	ex.Target.Producer.Acks = "0"
	if got := strings.Join(ex.Unsupported(), "\n"); !strings.Contains(got, "tests.noLoss: target.producer.acks 0 returns no offsets to count by: leave no-loss out (don't name it, or set enabled: false)") {
		t.Errorf("no-loss with acks 0 should be unsupported; got %q", got)
	}
	obs := edit(t, validObserve, "  noLoss:\n    enabled: false\n", "  noLoss:\n    enabled: true\n")
	if got := strings.Join(mustLoad(t, obs, nil).Unsupported(), "\n"); !strings.Contains(got, "tests.noLoss: observe mode sends nothing to check: leave no-loss out (don't name it, or set enabled: false)") {
		t.Errorf("no-loss in observe mode should be unsupported; got %q", got)
	}
	// Broker-loss in observe mode has no load of Understudy's to measure during the event.
	bl := edit(t, validObserve, "  noLoss:\n    enabled: false\n", "  brokerLoss:\n    enabled: true\n  noLoss:\n    enabled: false\n")
	if got := strings.Join(mustLoad(t, bl, nil).Unsupported(), "\n"); !strings.Contains(got, "tests.brokerLoss: observe mode sends no load of Understudy's to measure during the event: leave broker-loss out (don't name it, or set enabled: false)") {
		t.Errorf("broker-loss in observe mode should be unsupported with the observe text; got %q", got)
	}
	// The example's SASL_SSL with SCRAM-SHA-512 and a CA file is built.
	if strings.Contains(got, "security") {
		t.Errorf("SASL_SSL with SCRAM is built; got %q", got)
	}
	// OAUTHBEARER and GSSAPI need a token or a keytab, and the schema has no field for either.
	for _, mech := range []string{"OAUTHBEARER", "GSSAPI"} {
		body := edit(t, validObserve, "      protocol: PLAINTEXT\n", "      protocol: SASL_SSL\n      sasl: {mechanism: "+mech+"}\n")
		if got := strings.Join(mustLoad(t, body, nil).Unsupported(), "\n"); !strings.Contains(got,
			"clusters.laptop-docker.security.sasl.mechanism: "+mech+" is not built yet (PLAIN and SCRAM are; the schema has no token or keytab fields)") {
			t.Errorf("%s should be unsupported; got %q", mech, got)
		}
	}
	noProm := edit(t, validObserve, "      prometheus: [\"broker:9404\"]\n", "")
	if got := strings.Join(mustLoad(t, noProm, nil).Unsupported(), "\n"); !strings.Contains(got,
		"clusters.laptop-docker.metrics.prometheus: running without broker metrics is not built yet") {
		t.Errorf("a cluster without broker metrics should be unsupported; got %q", got)
	}
	// Mirror with only loop set is runnable.
	loop := edit(t, edit(t, validMirror, "  window:\n", "  conditions:\n    loop: true\n  window:\n"), "target:\n",
		"tests:\n  catchUp:\n    enabled: false\n  noLoss:\n    enabled: false\ntarget:\n")
	if u := mustLoad(t, loop, benchEnv).Unsupported(); len(u) != 0 {
		t.Errorf("mirror with loop should be runnable, got %q", u)
	}
	// loop: false replays the window once per keep-up step (R10): runnable.
	stretch := edit(t, loop, "    loop: true\n", "    loop: false\n")
	if u := mustLoad(t, stretch, benchEnv).Unsupported(); len(u) != 0 {
		t.Errorf("mirror with loop: false should be runnable, got %q", u)
	}
	if c := mustLoad(t, edit(t, loop, "  conditions:\n    loop: true\n", "  conditions: {}\n"), benchEnv); !*c.Source.Conditions.Loop {
		t.Error("loop defaults to true in mirror mode")
	}
	events := edit(t, loop, "    loop: true\n", "    loop: true\n    events:\n      - at: 1m\n        pause: 10s\n")
	if u := mustLoad(t, events, benchEnv).Unsupported(); len(u) != 0 {
		t.Errorf("mirror with events should be runnable, got %q", u)
	}
	all := edit(t, events, "    loop: true\n", "    jitterMs: 20\n    loop: false\n")
	if u := mustLoad(t, all, benchEnv).Unsupported(); len(u) != 0 {
		t.Errorf("mirror with jitter, events and loop: false should be runnable, got %q", u)
	}
	shadow := edit(t, edit(t, validMirror, "  mode: mirror\n", "  mode: shadow\n  cluster: other\n"),
		"  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n", "")
	// Shadow is built (M5 5.2).
	if u := mustLoad(t, shadow, benchEnv).Unsupported(); len(u) != 0 {
		t.Errorf("shadow should be runnable, got %q", u)
	}
	off := edit(t, validObserve, "    stepMinutes: 5\n", "    stepMinutes: 5\n    enabled: false\n")
	// Observe mode sends nothing, so broker-loss can't stand in for keep-up there, and the refusal
	// doesn't say to turn it on.
	if got := mustLoad(t, off, nil).Unsupported(); !slices.Equal(got, []string{
		"tests.keepUp: disabled, and its ladder can be left out only in mirror mode, for broker-loss by itself or with no-loss (no-loss by itself has no traffic to check; catch-up builds its backlog at the ladder's highest passing multiple): name keep-up too, or, with no test named, set enabled: true"}) {
		t.Errorf("disabling keep-up should be unsupported, and say why and what to do; got %q", got)
	}
	// Observe mode has no group of Understudy's to stop.
	obsCatch := edit(t, validObserve, "  catchUp:\n    enabled: false\n", "  catchUp:\n    enabled: true\n")
	if got := strings.Join(mustLoad(t, obsCatch, nil).Unsupported(), "\n"); !strings.Contains(got,
		"tests.catchUp: observe mode has no consumer group of Understudy's to stop: leave catch-up out (don't name it, or set enabled: false)") {
		t.Errorf("catch-up in observe mode should be unsupported; got %q", got)
	}
	src := edit(t, validObserve, "  allowClusterIds", "  timestamps: source\n  allowClusterIds")
	if got := strings.Join(mustLoad(t, src, nil).Unsupported(), "\n"); !strings.Contains(got, "target.timestamps: source is not built yet") {
		t.Errorf("source timestamps should be unsupported; got %q", got)
	}
	jolokia := edit(t, validObserve, "      node:", "      jolokia: [\"http://broker:8778/jolokia\"]\n      node:")
	if got := strings.Join(mustLoad(t, jolokia, nil).Unsupported(), "\n"); !strings.Contains(got, "clusters.laptop-docker.metrics.jolokia: not built yet") {
		t.Errorf("jolokia should be unsupported; got %q", got)
	}
}

// Naming tests turns on those and no others, whatever the file says. Catch-up brings keep-up
// with it, and so does no-loss, unless it is named with broker-loss in mirror mode. The names
// are a set.
func TestWithTests(t *testing.T) {
	files := map[string]string{
		"with the defaults":    "",
		"with three tests off": "tests:\n  keepUp: {enabled: false}\n  catchUp: {enabled: false}\n  noLoss: {enabled: false}\n",
		"with broker-loss on":  "tests:\n  brokerLoss: {enabled: true}\n",
	}
	with := func(body, tests string) *Config {
		return mustLoad(t, edit(t, body, "target:\n", tests+"target:\n"), benchEnv)
	}
	for _, c := range []struct {
		names, on string // on is in the order a run does them
	}{
		{"keep-up", "keep-up"},
		{"catch-up", "keep-up catch-up"},
		{"no-loss", "keep-up no-loss"},
		{"broker-loss", "broker-loss"},
		{"broker-loss keep-up", "keep-up broker-loss"},
		{"no-loss broker-loss broker-loss", "broker-loss no-loss"},
		{"catch-up broker-loss no-loss", "keep-up catch-up broker-loss no-loss"},
		{"keep-up catch-up no-loss broker-loss", "keep-up catch-up broker-loss no-loss"},
	} {
		for file, tests := range files {
			cfg := with(validMirror, tests)
			before, was := *cfg, cfg.Tests.Names() // before shares cfg's flag pointers
			cfg.WithTests(strings.Fields(c.names))
			if got := strings.Join(cfg.Tests.Names(), " "); got != c.on {
				t.Errorf("%s named, a file %s: %q are on, want %q", c.names, file, got, c.on)
			}
			if got := before.Tests.Names(); !slices.Equal(got, was) {
				t.Errorf("%s named, a file %s: a copy of the config from before now has %q on, want %q as before", c.names, file, got, was)
			}
			if got, want := cfg.KeepUpOn(), strings.HasPrefix(c.on, "keep-up"); got != want {
				t.Errorf("%s named, a file %s: KeepUpOn() = %v, want %v", c.names, file, got, want)
			}
		}
	}
	// In shadow mode there is no run without the ladder, so the pair's names bring keep-up.
	shadow := edit(t, edit(t, validMirror, "  mode: mirror\n", "  mode: shadow\n  cluster: other\n"),
		"  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n", "")
	sh := with(shadow, "")
	sh.WithTests([]string{"broker-loss", "no-loss"})
	if got := strings.Join(sh.Tests.Names(), " "); got != "keep-up broker-loss no-loss" {
		t.Errorf("broker-loss no-loss named, a shadow file: %q are on, want keep-up with them", got)
	}
	// The pair by name is the same test as the pair by its flags in a file, so it has that hash.
	pair := with(validMirror, "")
	pair.WithTests([]string{"broker-loss", "no-loss"})
	for file, tests := range map[string]string{
		"the four flags":  "tests:\n  keepUp: {enabled: false}\n  catchUp: {enabled: false}\n  noLoss: {enabled: true}\n  brokerLoss: {enabled: true}\n",
		"no noLoss block": "tests:\n  keepUp: {enabled: false}\n  catchUp: {enabled: false}\n  brokerLoss: {enabled: true}\n",
	} {
		if got, want := pair.Hash(), with(validMirror, tests).Hash(); got != want {
			t.Errorf("the pair by name hashes to %s; a file with %s hashes to %s", got, file, want)
		}
	}
	// A config without the flags, as no loaded file is: keep-up counts as on, and no test is listed.
	if none := (&Config{}); !none.KeepUpOn() || none.Tests.Names() != nil {
		t.Errorf("no flags: KeepUpOn() = %v, Names() = %q; want true and none", none.KeepUpOn(), none.Tests.Names())
	}
}

func TestCheckTestNames(t *testing.T) {
	if err := CheckTestNames([]string{"broker-loss", "keep-up", "catch-up", "no-loss", "keep-up"}); err != nil {
		t.Errorf("the four names, one of them twice: %v", err)
	}
	const want = `unknown test "brokerloss": the tests are keep-up, catch-up, no-loss, broker-loss`
	if err := CheckTestNames([]string{"keep-up", "brokerloss", "x"}); err == nil || err.Error() != want {
		t.Errorf("CheckTestNames = %v, want %s", err, want)
	}
}

// Each flag is part of the test's identity, so a run of named tests has a hash of its own.
func TestHashCoversEachTestFlag(t *testing.T) {
	c := mustLoad(t, validMirror, benchEnv)
	base := c.Hash()
	for name, on := range map[string]*bool{
		"keep-up": c.Tests.KeepUp.Enabled, "catch-up": c.Tests.CatchUp.Enabled,
		"no-loss": c.Tests.NoLoss.Enabled, "broker-loss": c.Tests.BrokerLoss.Enabled,
	} {
		*on = !*on
		if c.Hash() == base {
			t.Errorf("flipping %s kept the hash", name)
		}
		*on = !*on
	}
}

// Rules that depend on which tests are on judge the config a run ends up with, not the file's
// (6.3 D2): catch-up needs the group, whether the file or a name turned it on, and only
// broker-loss, with or without no-loss, in mirror mode, runs without keep-up.
func TestUnsupportedSelections(t *testing.T) {
	mirror := edit(t, validMirror, "  allowClusterIds", "  consumers:\n    members: 0\n  allowClusterIds")
	shadow := edit(t, edit(t, mirror, "  mode: mirror\n", "  mode: shadow\n  cluster: other\n"),
		"  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n", "")
	const members = "tests.catchUp: needs Understudy's own consumer group, which target.consumers.members: 0 turns off: set members to 1 or more, or leave catch-up out (don't name it, or set enabled: false)"
	// The refusal ends with a way out that works in the file's mode.
	const ladder = "tests.keepUp: disabled, and its ladder can be left out only in mirror mode, for broker-loss by itself or with no-loss (no-loss by itself has no traffic to check; catch-up builds its backlog at the ladder's highest passing multiple): "
	const inMirror = ladder + "set enabled: true, or turn catch-up off (it is on by default) and broker-loss on"
	const elsewhere = ladder + "name keep-up too, or, with no test named, set enabled: true"
	const shadowed = "tests.keepUp: disabled, and in shadow mode broker-loss needs its ladder: name keep-up too, or, with no test named, set enabled: true"
	noCatchUp := edit(t, validMirror, "target:\n", "tests:\n  keepUp: {enabled: false}\n  brokerLoss: {enabled: true}\ntarget:\n")
	named := func(names ...string) func(*Config) { return func(c *Config) { c.WithTests(names) } }
	flags := func(keepUp, catchUp, brokerLoss, noLoss bool) func(*Config) {
		return func(c *Config) {
			t := &c.Tests
			t.KeepUp.Enabled, t.CatchUp.Enabled, t.BrokerLoss.Enabled, t.NoLoss.Enabled = &keepUp, &catchUp, &brokerLoss, &noLoss
		}
	}
	for _, c := range []struct {
		name, body string
		pick       func(*Config)
		want       string
	}{
		{"mirror, the file's own flags", mirror, func(*Config) {}, members},
		{"mirror, catch-up named", mirror, named("catch-up"), members},
		{"mirror, keep-up and no-loss named", mirror, named("keep-up", "no-loss"), ""},
		{"shadow, catch-up named", shadow, named("catch-up"), members},
		{"shadow, keep-up and broker-loss named", shadow, named("keep-up", "broker-loss"), ""},
		{"mirror, broker-loss named", validMirror, named("broker-loss"), ""},
		{"mirror, broker-loss alone by its flags", validMirror, flags(false, false, true, false), ""},
		{"mirror with members 0, broker-loss named", mirror, named("broker-loss"), ""},
		{"mirror with members 0, broker-loss alone by its flags", mirror, flags(false, false, true, false), ""},
		{"mirror, broker-loss and no-loss named", validMirror, named("broker-loss", "no-loss"), ""},
		{"mirror, broker-loss and no-loss without keep-up", validMirror, flags(false, false, true, true), ""},
		{"mirror, no-loss by itself without keep-up", validMirror, flags(false, false, false, true), inMirror},
		{"mirror, broker-loss and catch-up without keep-up", mirror, flags(false, true, true, false), inMirror + "\n" + members},
		{"mirror, catch-up with the pair without keep-up", validMirror, flags(false, true, true, true), inMirror},
		{"mirror, a file with broker-loss on, keep-up off and no catchUp block", noCatchUp, func(*Config) {}, inMirror},
		{"mirror, nothing on", mirror, flags(false, false, false, false), inMirror},
		{"shadow, broker-loss named", shadow, named("broker-loss"), shadowed},
		{"shadow, broker-loss and no-loss without keep-up", shadow, flags(false, false, true, true), shadowed},
		{"shadow, broker-loss and no-loss named", shadow, named("broker-loss", "no-loss"), ""},
		{"shadow, catch-up and broker-loss without keep-up", shadow, flags(false, true, true, false), elsewhere + "\n" + members},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := mustLoad(t, c.body, benchEnv)
			c.pick(cfg)
			if got := strings.Join(cfg.Unsupported(), "\n"); got != c.want {
				t.Errorf("Unsupported() = %q, want %q", got, c.want)
			}
		})
	}
}

// Events must fit the keep-up step they shape (U10, Rulings R13, R14, S1, S2, S7). The base is a
// looped 20-minute step replaying a 10-minute window at 1x and 5x. A nil Loop is looped, as Load
// defaults it in mirror mode.
func TestConditionsFit(t *testing.T) {
	pause := func(at, d string) Event { return Event{At: at, Pause: d} }
	burst := func(at, compress, into string) Event {
		return Event{At: at, Burst: &Burst{Compress: compress, Into: into}}
	}
	window := func(d time.Duration) func(*Fit) { return func(f *Fit) { f.Window = d } }
	multiples := func(m ...float64) func(*Fit) { return func(f *Fit) { f.Multiples = m } }
	// Each refusal says what to change (final review M1): a looped step's tail is stepMinutes',
	// loop: false's is one pass's.
	late := func(by string) string {
		return ": its flush or burst would land as the window closes: end it by " + by + " or lengthen tests.keepUp.stepMinutes"
	}
	lateOnce := func(by string) string {
		return ": its flush or burst would land as the window closes: end it by " + by + ", lengthen source.window or lower the highest multiple"
	}
	const scrapes = ", under the two scrape intervals (10s) a window needs: lengthen source.window, lower the highest multiple, or set loop: true"
	const longer = ": a burst compresses traffic from the rest of its step"
	for _, c := range []struct {
		name   string
		once   bool // loop: false
		fit    func(*Fit)
		events []Event
		want   []string // each after "source.conditions."
	}{
		{"into equals compress", false, nil, []Event{burst("1m", "60s", "60s")},
			[]string{"events[0].burst: into (1m0s) must be shorter than compress (1m0s)"}},
		{"into 0", false, nil, []Event{burst("1m", "60s", "0s")}, []string{"events[0].burst.into: must be longer than 0"}},
		{"pause 0", false, nil, []Event{pause("1m", "0s")}, []string{"events[0].pause: must be longer than 0"}},
		{"overlap", false, nil, []Event{pause("5m", "2m"), burst("6m", "60s", "5s")},
			[]string{"events[1]: starts at 6m0s, before events[0] ends at 7m0s: events are listed in order of at and may not overlap"}},
		{"touching", false, nil, []Event{pause("5m", "2m"), burst("7m", "60s", "5s")}, nil},
		{"out of order", false, nil, []Event{pause("10m", "1m"), pause("5m", "1m")},
			[]string{"events[1]: starts at 5m0s, before events[0] ends at 11m0s: events are listed in order of at and may not overlap"}},
		{"at the window's start (S1)", false, nil, []Event{pause("0s", "10s")}, nil},
		{"a pause past the tail guard", false, nil, []Event{pause("17m", "90s")},
			[]string{"events[0]: ends at 18m30s, in the last tenth of the 20m0s window (after 18m0s)" + late("18m0s")}},
		{"a pause ending at the boundary", false, nil, []Event{pause("17m", "60s")}, nil},
		{"a burst past the tail guard", false, nil, []Event{burst("17m59s", "60s", "2s")},
			[]string{"events[0]: ends at 18m1s, in the last tenth of the 20m0s window (after 18m0s)" + late("18m0s")}},
		// RS-T3c, RS-T4a: a burst brings forward the traffic of the rest of its step, so its
		// compress may be no longer than that. Compress is schedule time, a record's recorded
		// offset over the multiple (Schedule.At; U2), and so is the rest of the step: 18m of
		// schedule time is 9m of the recording at 0.5x and 90m at 5x, either way all the step
		// has left. The bound is the same at every multiple.
		{"compress is the rest of its step, at 0.5x", false, multiples(0.5), []Event{burst("2m", "18m", "10s")}, nil},
		{"compress past the rest of its step, at 0.5x", false, multiples(0.5), []Event{burst("2m", "1081s", "10s")},
			[]string{"events[0].burst: compress (18m1s) is longer than the 18m0s left in the 20m0s window after at (2m0s)" + longer}},
		{"compress is the rest of its step, at 5x", false, multiples(5), []Event{burst("2m", "18m", "10s")}, nil},
		{"compress past the rest of its step, at 5x", false, multiples(5), []Event{burst("2m", "1081s", "10s")},
			[]string{"events[0].burst: compress (18m1s) is longer than the 18m0s left in the 20m0s window after at (2m0s)" + longer}},
		// A burst at or past its step's end has nothing left to compress: refused, with no
		// negative time (final review M1), beside the tail's refusal.
		{"a burst at the step's end", false, nil, []Event{burst("20m", "60s", "2s")},
			[]string{"events[0]: ends at 20m2s, in the last tenth of the 20m0s window (after 18m0s)" + late("18m0s"),
				"events[0].burst: starts at 20m0s, at or past the end of the 20m0s window, so it has no traffic left to compress: start it before 20m0s"}},
		{"a burst past the step", false, nil, []Event{burst("21m", "60s", "2s")},
			[]string{"events[0]: ends at 21m2s, in the last tenth of the 20m0s window (after 18m0s)" + late("18m0s"),
				"events[0].burst: starts at 21m0s, at or past the end of the 20m0s window, so it has no traffic left to compress: start it before 20m0s"}},
		// A pause has no compress: one past the step gets only the tail's refusal.
		{"a pause past the step", false, nil, []Event{pause("21m", "1m")},
			[]string{"events[0]: ends at 22m0s, in the last tenth of the 20m0s window (after 18m0s)" + late("18m0s")}},
		{"once: past one pass's tail at 5x", true, nil, []Event{pause("1m45s", "10s")},
			[]string{"events[0]: ends at 1m55s, in the last tenth of the shortest window (one pass at 5x: 2m0s)" + lateOnce("1m48s")}},
		{"once: ending at the boundary", true, nil, []Event{pause("1m38s", "10s")}, nil},
		{"once: a burst shortens the pass", true, nil, []Event{burst("30s", "30s", "10s"), pause("1m25s", "10s")},
			[]string{"events[1]: ends at 1m35s, in the last tenth of the shortest window (one pass at 5x: 1m40s)" + lateOnce("1m30s")}},
		{"once: a pass under two scrapes", true, window(30 * time.Second), nil,
			[]string{"loop: at 5x one pass of the 30s window lasts 6s" + scrapes}},
		{"once: no multiples is 1x", true, func(f *Fit) { f.Window, f.Multiples = 8*time.Second, nil }, nil,
			[]string{"loop: at 1x one pass of the 8s window lasts 8s" + scrapes}},
		// A burst that brings forward more than the 6 s pass uses it up: one refusal, which names
		// the pass before the burst, never a negative length, and no tail guard against nothing.
		{"once: a burst uses up the pass", true, window(30 * time.Second), []Event{burst("1s", "10s", "1s")},
			[]string{"loop: at 5x its bursts bring forward more than one pass of the 30s window, which lasts 6s: shorten their compress, lengthen source.window, lower the highest multiple, or set loop: true"}},
		// Review Focus 4: the schema's pattern allows it, time.Duration can't hold it.
		{"at overflows", false, nil, []Event{pause("9999999999h", "1s")}, []string{`events[0].at: time: invalid duration "9999999999h"`}},
		{"pause overflows", false, nil, []Event{pause("1m", "9999999999h")}, []string{`events[0].pause: time: invalid duration "9999999999h"`}},
		{"into overflows", false, nil, []Event{burst("1m", "60s", "9999999999h")}, []string{`events[0].burst: time: invalid duration "9999999999h"`}},
		// Each field parses, but the end doesn't fit: it would wrap negative, pass the tail
		// guard and hide an overlap.
		{"a pause's end overflows", false, nil, []Event{pause("2562047h", "2562047h")},
			[]string{"events[0].pause: at plus pause ends after the longest time Understudy can hold (2562047h47m16.854775807s): an event must end within its keep-up step"}},
		{"a burst's end overflows", false, nil, []Event{burst("2562047h", "2562047h30m", "2562047h")},
			[]string{"events[0].burst: at plus into ends after the longest time Understudy can hold (2562047h47m16.854775807s): an event must end within its keep-up step"}},
	} {
		f := Fit{Step: 20 * time.Minute, Window: 10 * time.Minute, Multiples: []float64{1, 5}, Scrape: 5 * time.Second}
		if c.fit != nil {
			c.fit(&f)
		}
		cd := &Conditions{Events: c.events}
		if c.once {
			cd.Loop = ptr(false)
		}
		var want []string
		for _, w := range c.want {
			want = append(want, "source.conditions."+w)
		}
		if got := cd.CheckFit(f); !slices.Equal(got, want) {
			t.Errorf("%s: CheckFit =\n  %q\nwant\n  %q", c.name, got, want)
		}
	}
	if got := (*Conditions)(nil).CheckFit(Fit{Step: time.Minute}); got != nil {
		t.Errorf("no conditions: CheckFit = %q, want nil", got)
	}
	// Bursts that bring forward more than one pass holds use it up, so loop: false refuses
	// them; a second huge burst mustn't wrap the pass round to a length that fits (+1h36m).
	used := &Conditions{Loop: ptr(false), Events: []Event{burst("30s", "2562047h", "1s"), burst("1m", "2562047h", "1s")}}
	f := Fit{Step: 20 * time.Minute, Window: 10 * time.Minute, Multiples: []float64{1, 5}, Scrape: 5 * time.Second}
	got := used.CheckFit(f)
	if want := "source.conditions.loop: at 5x its bursts bring forward more than one pass of the 10m0s window, which lasts 2m0s: shorten their compress, lengthen source.window, lower the highest multiple, or set loop: true"; len(got) == 0 || got[0] != want {
		t.Errorf("two bursts past the pass: CheckFit = %q, want the loop refusal first:\n  %q", got, want)
	}
	for _, why := range got { // M1: what a refusal prints is never a negative time
		if i := strings.Index(why, "-"); i >= 0 && i+1 < len(why) && why[i+1] >= '0' && why[i+1] <= '9' {
			t.Errorf("two bursts past the pass: %q prints a negative time", why)
		}
	}
	// loop: false's pass fit is about the measured window, which is one pass long (R10's
	// window_end). The jitter allowance lengthens the window's call (one pass plus jitterMs, so
	// its last records aren't dropped), not the window: jitter neither rescues a pass under two
	// scrapes nor refuses one that holds them. At 5x a 49.75 s window's pass is 9.95 s, a 50 s
	// one's 10 s, and 99 ms of jitter is within a hundredth of either (FM5-1).
	for _, c := range []struct {
		window time.Duration
		want   []string
	}{
		{49750 * time.Millisecond, []string{"source.conditions.loop: at 5x one pass of the 49.75s window lasts 9.95s" + scrapes}},
		{50 * time.Second, nil},
	} {
		jittered := &Conditions{Loop: ptr(false), JitterMs: 99}
		f := Fit{Step: 20 * time.Minute, Window: c.window, Warmup: time.Minute, Multiples: []float64{1, 5}, Scrape: 5 * time.Second}
		if got := jittered.CheckFit(f); !slices.Equal(got, c.want) {
			t.Errorf("a %v window with 99 ms of jitter: CheckFit = %q, want %q", c.window, got, c.want)
		}
	}
}

// Load runs the fit checks against the file's own timing, so validate catches an event that
// can't fit before a run (S5).
func TestLoadChecksConditionsFit(t *testing.T) {
	late := edit(t, validMirror, "  window:\n", "  conditions:\n    events:\n      - at: 25m\n        pause: 3m\n  window:\n")
	_, err := load(t, late, benchEnv)
	if want := "source.conditions.events[0]: ends at 28m0s, in the last tenth of the 20m0s window (after 18m0s)"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("a pause ending after the 20-minute step's last tenth: Load error = %v\nwant it to contain %q", err, want)
	}
	mustLoad(t, edit(t, late, "at: 25m", "at: 15m"), benchEnv)
	_, err = load(t, edit(t, late, "at: 25m", "at: 9999999999h"), benchEnv)
	if want := `source.conditions.events[0].at: time: invalid duration "9999999999h"`; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("an at that overflows a duration: Load error = %v\nwant it to contain %q", err, want)
	}
	// Review Focus 4: each field parses, but at + pause wraps negative (about -1h34m), which
	// would pass the tail guard.
	_, err = load(t, edit(t, late, "      - at: 25m\n        pause: 3m\n", "      - at: 2562047h\n        pause: 2562047h\n"), benchEnv)
	if want := "source.conditions.events[0].pause: at plus pause ends after the longest time Understudy can hold (2562047h47m16.854775807s): an event must end within its keep-up step"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("an event whose end overflows a duration: Load error = %v\nwant it to contain %q", err, want)
	}
	// RS-T4a: validate catches a burst whose compress runs past the rest of its step.
	_, err = load(t, edit(t, late, "      - at: 25m\n        pause: 3m\n", "      - at: 2m\n        burst: { compress: 1081s, into: 10s }\n"), benchEnv)
	if want := "source.conditions.events[0].burst: compress (18m1s) is longer than the 18m0s left in the 20m0s window after at (2m0s): a burst compresses traffic from the rest of its step"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("a burst whose compress runs past its step: Load error = %v\nwant it to contain %q", err, want)
	}
}

// A live tail's step is the step window itself (S3, D8): an event ends when its flush or its
// burst's hold ends, and loop means nothing. Each case runs with Live and without it.
func TestConditionsFitLive(t *testing.T) {
	const pre = "source.conditions."
	for _, c := range []struct {
		name     string
		loop     *bool
		window   time.Duration
		events   []Event
		live     []string
		notLive  []string
		notLoopy string // a substring one of notLive's errors holds
	}{
		{name: "a burst whose hold ends in the last tenth", window: 20 * time.Second,
			events: []Event{{At: "12s", Burst: &Burst{Compress: "7s", Into: "1s"}}},
			live:   []string{pre + "events[0]: ends at 19s, in the last tenth of the 20s window (after 18s): its flush or burst would land as the window closes: end it by 18s or lengthen tests.keepUp.stepMinutes"}},
		{name: "a pause after a burst whose hold is still running", window: 20 * time.Second,
			events: []Event{{At: "2s", Burst: &Burst{Compress: "6s", Into: "1s"}}, {At: "5s", Pause: "1s"}},
			live:   []string{pre + "events[1]: starts at 5s, before events[0] ends at 8s: events are listed in order of at and may not overlap"}},
		{name: "a pause fits either way", window: 20 * time.Second,
			events: []Event{{At: "8s", Pause: "3s"}}},
		{name: "loop false with no window", loop: ptr(false), window: 0,
			events:   []Event{{At: "2s", Pause: "1s"}},
			notLive:  []string{pre + "loop"},
			notLoopy: pre + "loop"},
	} {
		cd := &Conditions{Loop: c.loop, Events: c.events}
		f := Fit{Step: 20 * time.Second, Window: c.window, Multiples: []float64{1, 2}, Scrape: 5 * time.Second}
		f.Live = true
		if got := cd.CheckFit(f); !slices.Equal(got, c.live) {
			t.Errorf("%s, Live: CheckFit =\n  %q\nwant\n  %q", c.name, got, c.live)
		}
		f.Live = false
		got := cd.CheckFit(f)
		if c.notLoopy != "" {
			if !slices.ContainsFunc(got, func(e string) bool { return strings.HasPrefix(e, c.notLoopy) }) {
				t.Errorf("%s, not Live: CheckFit = %q, want a %s error", c.name, got, c.notLoopy)
			}
		} else if len(got) != len(c.notLive) {
			t.Errorf("%s, not Live: CheckFit = %q, want %q", c.name, got, c.notLive)
		}
	}
}

// shadowWithStep is the shadow base of TestLoadRejects, with a one-minute step.
func shadowWithStep(t *testing.T) string {
	t.Helper()
	s := edit(t, edit(t, validMirror, "  mode: mirror\n", "  mode: shadow\n  cluster: other\n"),
		"  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n", "")
	return edit(t, s, "target:\n", "tests:\n  keepUp:\n    stepMinutes: 1\ntarget:\n")
}

// Load checks a shadow file's events against its step, as a live tail runs them (S3).
func TestLoadChecksShadowConditionsFit(t *testing.T) {
	base := shadowWithStep(t)
	burst := func(at string) string {
		return edit(t, base, "  cluster: other\n", "  cluster: other\n  conditions:\n    events:\n      - at: "+at+"\n        burst: { compress: 5s, into: 1s }\n")
	}
	_, err := load(t, burst("50s"), benchEnv)
	if want := "source.conditions.events[0]: ends at 55s, in the last tenth of the 1m0s window (after 54s)"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("a burst whose hold ends at 55s: Load error = %v\nwant it to contain %q", err, want)
	}
	mustLoad(t, burst("40s"), benchEnv)
	// loop defaults to false in shadow mode, and a once pass has no window to fit.
	mustLoad(t, edit(t, base, "  cluster: other\n", "  cluster: other\n  conditions:\n    events:\n      - at: 10s\n        pause: 5s\n"), benchEnv)
}

// Keep-up's steps run source.conditions, but loop means nothing on a live tail (D8).
func TestKeepUpConditions(t *testing.T) {
	conds := "  cluster: other\n  conditions:\n    jitterMs: 20\n    events:\n      - at: 10s\n        pause: 5s\n"
	shadow := mustLoad(t, edit(t, shadowWithStep(t), "  cluster: other\n", conds), benchEnv)
	got := shadow.KeepUpConditions()
	if got == nil || got.Loop != nil || got.JitterMs != 20 || !slices.Equal(got.Events, shadow.Source.Conditions.Events) {
		t.Errorf("shadow KeepUpConditions = %+v, want Loop nil, JitterMs 20 and the same events", got)
	}
	if l := shadow.Source.Conditions.Loop; l == nil || *l {
		t.Errorf("the config's own loop = %v, want it left pointing to false", l)
	}
	mirror := mustLoad(t, edit(t, validMirror, "  window:\n", "  conditions:\n    jitterMs: 20\n  window:\n"), benchEnv)
	if mirror.KeepUpConditions() != mirror.Source.Conditions || mirror.Source.Conditions == nil {
		t.Errorf("mirror KeepUpConditions = %p, want Source.Conditions itself (%p)", mirror.KeepUpConditions(), mirror.Source.Conditions)
	}
	if got := mustLoad(t, validMirror, benchEnv).KeepUpConditions(); got != nil {
		t.Errorf("no conditions: KeepUpConditions = %+v, want nil", got)
	}
}

// Shadow sends copies of live records, so it has mirror's ladder; observe can't raise the rate.
func TestShadowDefaultsToTheMirrorLadder(t *testing.T) {
	base := shadowWithStep(t)
	if got := mustLoad(t, base, benchEnv).Tests.KeepUp.Multiples; !slices.Equal(got, []float64{1, 2, 3, 5}) {
		t.Errorf("shadow multiples default = %v, want [1 2 3 5]", got)
	}
	if got := mustLoad(t, validObserve, nil).Tests.KeepUp.Multiples; !slices.Equal(got, []float64{1}) {
		t.Errorf("observe multiples default = %v, want [1]", got)
	}
	withMultiples := edit(t, base, "    stepMinutes: 1\n", "    stepMinutes: 1\n    multiples: [1, 2.5, 10]\n")
	if got := mustLoad(t, withMultiples, benchEnv).Tests.KeepUp.Multiples; !slices.Equal(got, []float64{1, 2.5, 10}) {
		t.Errorf("shadow multiples [1, 2.5, 10] loaded as %v", got)
	}
}

// rack is a connection field, as bootstrap and security are: Cluster.Hash (which identifies the
// resolved connection settings) covers it, and Config.Hash (the test identity) never does.
func TestClusterRack(t *testing.T) {
	withRack := edit(t, validMirror, "  other:\n    bootstrap: other:9092\n", "  other:\n    bootstrap: other:9092\n    rack: rack-12\n")
	with, without := mustLoad(t, withRack, benchEnv), mustLoad(t, validMirror, benchEnv)
	if got := with.Clusters["other"].Rack; got != "rack-12" {
		t.Errorf("rack: rack-12 loaded as %q", got)
	}
	if got := without.Clusters["other"].Rack; got != "" {
		t.Errorf("no rack loaded as %q", got)
	}
	if with.Clusters["other"].Hash() == without.Clusters["other"].Hash() {
		t.Errorf("Cluster.Hash is equal with and without a rack, but it covers the connection's fields")
	}
	if with.Hash() != without.Hash() {
		t.Errorf("Config.Hash changed with a cluster's rack: the test identity leaves clusters out")
	}
}

// Each event's reading (S8): in recorded time offline (validate), in records with a rate
// (preflight). The multiple scales what an event covers, never its times.
func TestConditionsReadings(t *testing.T) {
	cd := &Conditions{Events: []Event{{At: "30s", Pause: "10s"}, {At: "1m", Burst: &Burst{Compress: "60s", Into: "5s"}}}}
	for _, c := range []struct {
		multiples []float64
		rate      float64
		want      []string
	}{
		{[]float64{1, 5}, 0, []string{
			"events[0]: pause at 30s for 10s of step time: holds 10s of the recorded window at 1x, 50s at 5x",
			"events[1]: burst at 1m0s, 1m0s of step time's traffic into 5s: 1m0s of the recorded window at 1x, 5m0s at 5x",
		}},
		{[]float64{1, 5}, 100, []string{
			"events[0]: pause at 30s for 10s of step time: holds about 1000 records at 1x, 5000 at 5x",
			"events[1]: burst at 1m0s, 1m0s of step time's traffic into 5s: about 6000 records at 1x, 30000 at 5x",
		}},
		{[]float64{1.5}, 0, []string{
			"events[0]: pause at 30s for 10s of step time: holds 15s of the recorded window at 1.5x",
			"events[1]: burst at 1m0s, 1m0s of step time's traffic into 5s: 1m30s of the recorded window at 1.5x",
		}},
	} {
		if got := cd.Readings(c.multiples, c.rate); !slices.Equal(got, c.want) {
			t.Errorf("Readings(%v, %v) =\n  %q\nwant\n  %q", c.multiples, c.rate, got, c.want)
		}
	}
	// A burst's compress is bounded only by its step, and at 5x it covers more of the window than a
	// duration holds: the reading says so instead of a saturated or wrapped time.
	huge := &Conditions{Events: []Event{{At: "1m", Burst: &Burst{Compress: "2562047h", Into: "5s"}}}}
	want := "events[0]: burst at 1m0s, 2562047h0m0s of step time's traffic into 5s: 2562047h0m0s of the recorded window at 1x, over 2562047h47m16.854775807s at 5x"
	if got := huge.Readings([]float64{1, 5}, 0); !slices.Equal(got, []string{want}) {
		t.Errorf("Readings of a burst past a duration's range =\n  %q\nwant\n  %q", got, want)
	}
}

// A run scrapes only the target's broker metrics, so only the target needs them: a source
// cluster that can't serve them (Confluent Cloud, MSK) can still be replayed from.
func TestOnlyTheTargetNeedsBrokerMetrics(t *testing.T) {
	const refused = ".metrics.prometheus: running without broker metrics is not built yet (capacity is judged from them)"
	// In validMirror, bench has broker metrics and other has none.
	fromOther := edit(t, validMirror, "  mode: mirror\n", "  mode: mirror\n  cluster: other\n")
	if u := mustLoad(t, fromOther, benchEnv).Unsupported(); len(u) != 0 {
		t.Errorf("a source without broker metrics, replayed into a target with them, should be runnable; got %q", u)
	}
	// The target still needs them, refused with the same message as before.
	intoOther := edit(t, edit(t, validMirror, "  mode: mirror\n", "  mode: mirror\n  cluster: bench\n"),
		"  cluster: bench\n  allowClusterIds", "  cluster: other\n  allowClusterIds")
	if got := mustLoad(t, intoOther, benchEnv).Unsupported(); !slices.Equal(got, []string{"clusters.other" + refused}) {
		t.Errorf("a target without broker metrics should be refused, and only it; got %q", got)
	}
	// A cluster that is both the source and the target is the target, so it still needs them.
	same := edit(t, edit(t, validMirror, "  mode: mirror\n", "  mode: mirror\n  cluster: bench\n"),
		"      prometheus: [\"${BENCH_HOST}:9404\"]\n", "")
	if got := mustLoad(t, same, benchEnv).Unsupported(); !slices.Equal(got, []string{"clusters.bench" + refused}) {
		t.Errorf("a source that is also the target, without broker metrics, should be refused; got %q", got)
	}
}

// jitterRefusal is CheckFit's refusal of a jitter longer than the warmup (FM5-1): jitterMs ms
// against a warmup that prints as warmup, with what to change.
func jitterRefusal(jitterMs int64, warmup string, minutes, most int64) string {
	return fmt.Sprintf("source.conditions.jitterMs: %d ms is longer than the %s warmup before each step's window: "+
		"a send is up to jitterMs late, so the window's first sends are records from up to jitterMs before it, which a shorter warmup never sends: "+
		"raise tests.keepUp.warmupMinutes to at least %d or lower jitterMs to at most %d", jitterMs, warmup, minutes, most)
}

// FM5-1: a send is up to jitterMs late, and a busy partition's clock carries every record about
// that late, so a step's window holds the jitter's reach of the traffic before it in place of its
// own last stretch, which lands past the step's end. A warmup at least that long puts the window
// in steady state, so CheckFit refuses a longer jitter: looped, live and once. A loop: false
// window is one pass in a call of its own, so nothing after the pass stands in for its last
// sends: there the jitter is also held to a hundredth of the shortest pass, the share of a
// window's scheduled records a step may leave unsent. The base is a 20-minute step over a
// 10-minute window at 1x and 5x: one pass at 5x lasts 2m0s, and a hundredth of it 1.2 s.
func TestConditionsFitJitter(t *testing.T) {
	pass := func(ms int64) string {
		return fmt.Sprintf("source.conditions.jitterMs: %d ms is more than a hundredth of the shortest window (one pass at 5x: 2m0s): "+
			"a pass's last sends, up to jitterMs late, would land after its window, and nothing after the pass stands in for them: "+
			"lower jitterMs to at most 1200, lengthen source.window, lower the highest multiple, or set loop: true", ms)
	}
	for _, c := range []struct {
		name       string
		live, once bool
		warmup     time.Duration
		jitterMs   int
		want       []string
	}{
		{"looped: the jitter is the warmup", false, false, 5 * time.Second, 5000, nil},
		{"looped: 1 ms past the warmup", false, false, 5 * time.Second, 5001, []string{jitterRefusal(5001, "5s", 1, 5000)}},
		{"looped: no warmup", false, false, 0, 1, []string{jitterRefusal(1, "0s", 1, 0)}},
		{"looped: no jitter and no warmup", false, false, 0, 0, nil},
		{"looped: a whole 2 minutes, which needs a 2-minute warmup", false, false, 5 * time.Second, 120000, []string{jitterRefusal(120000, "5s", 2, 5000)}},
		{"live: the jitter is the warmup", true, false, 3 * time.Minute, 180000, nil},
		{"live: 1 ms past the warmup", true, false, 3 * time.Minute, 180001, []string{jitterRefusal(180001, "3m0s", 4, 180000)}},
		{"live: no warmup", true, false, 0, 1, []string{jitterRefusal(1, "0s", 1, 0)}},
		{"live: no jitter and no warmup", true, false, 0, 0, nil},
		// The longest warmup there is, 153722867 minutes, is the most a refusal can ask for.
		{"live: a jitter of the longest warmup", true, false, 3 * time.Minute, 9223372020000, []string{jitterRefusal(9223372020000, "3m0s", 153722867, 180000)}},
		// A shadow file's loop is false after Load, and a live tail has no pass.
		{"live: loop: false has no pass", true, true, 3 * time.Minute, 180000, nil},
		{"once: a hundredth of the pass", false, true, time.Minute, 1200, nil},
		{"once: 1 ms past a hundredth of the pass", false, true, time.Minute, 1201, []string{pass(1201)}},
		{"once: past the pass's hundredth and the warmup", false, true, time.Second, 1201, []string{pass(1201), jitterRefusal(1201, "1s", 1, 1000)}},
		{"once: no warmup", false, true, 0, 1, []string{jitterRefusal(1, "0s", 1, 0)}},
		{"once: no jitter and no warmup", false, true, 0, 0, nil},
	} {
		cd := &Conditions{JitterMs: c.jitterMs}
		if c.once {
			cd.Loop = ptr(false)
		}
		f := Fit{Step: 20 * time.Minute, Window: 10 * time.Minute, Warmup: c.warmup, Multiples: []float64{1, 5}, Scrape: 5 * time.Second, Live: c.live}
		if got := cd.CheckFit(f); !slices.Equal(got, c.want) {
			t.Errorf("%s: CheckFit =\n  %q\nwant\n  %q", c.name, got, c.want)
		}
	}
}

// FM5-1 at Load: validate checks jitterMs against the file's own warmupMinutes, in mirror and in
// shadow, so it refuses a jitter wider than the warmup before a run.
func TestLoadChecksJitterAgainstTheWarmup(t *testing.T) {
	mirror := func(warmup, jitter string) string {
		body := edit(t, validMirror, "  window:\n", "  conditions:\n    jitterMs: "+jitter+"\n  window:\n")
		if warmup == "" {
			return body
		}
		return edit(t, body, "target:\n", "tests:\n  keepUp:\n    warmupMinutes: "+warmup+"\ntarget:\n")
	}
	shadow := func(warmup, jitter string) string {
		body := edit(t, shadowWithStep(t), "  cluster: other\n", "  cluster: other\n  conditions:\n    jitterMs: "+jitter+"\n")
		if warmup == "" {
			return body
		}
		return edit(t, body, "    stepMinutes: 1\n", "    stepMinutes: 1\n    warmupMinutes: "+warmup+"\n")
	}
	for _, m := range []struct {
		mode string
		body func(warmup, jitter string) string
	}{{"mirror", mirror}, {"shadow", shadow}} {
		for _, c := range []struct{ warmup, jitter, want string }{
			{"1", "60000", ""},
			{"1", "60001", jitterRefusal(60001, "1m0s", 2, 60000)},
			{"0", "1", jitterRefusal(1, "0s", 1, 0)},
			{"0", "0", ""},
			// warmupMinutes left out: its default, 3.
			{"", "180000", ""},
			{"", "180001", jitterRefusal(180001, "3m0s", 4, 180000)},
		} {
			_, err := load(t, m.body(c.warmup, c.jitter), benchEnv)
			switch {
			case c.want == "" && err != nil:
				t.Errorf("%s, warmupMinutes %q, jitterMs %s: Load error = %v, want none", m.mode, c.warmup, c.jitter, err)
			case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
				t.Errorf("%s, warmupMinutes %q, jitterMs %s: Load error = %v\nwant it to contain %q", m.mode, c.warmup, c.jitter, err, c.want)
			}
		}
	}
}

// FM5-2: no jitterMs, and no warmup it is compared with, wraps a duration. The falsify review's
// two jitters, one that wrapped negative (no jitter at all) and one that wrapped to 448 µs, are
// refused against the default warmup and against the longest warmup a duration holds, which is
// warmupMinutes' maximum; no warmup can be that long, so the refusal says only to lower the
// jitter. A jitter of that whole warmup loads, and is exactly that long.
func TestJitterAndWarmupNeverWrap(t *testing.T) {
	const most = 153722867 // warmupMinutes' maximum: math.MaxInt64 / time.Minute
	mirror := func(warmup string, jitter int64) string {
		return edit(t, edit(t, validMirror, "  window:\n", fmt.Sprintf("  conditions:\n    jitterMs: %d\n  window:\n", jitter)),
			"target:\n", "tests:\n  keepUp:\n    warmupMinutes: "+warmup+"\ntarget:\n")
	}
	shadow := func(warmup string, jitter int64) string {
		return edit(t, edit(t, shadowWithStep(t), "  cluster: other\n", fmt.Sprintf("  cluster: other\n  conditions:\n    jitterMs: %d\n", jitter)),
			"    stepMinutes: 1\n", "    stepMinutes: 1\n    warmupMinutes: "+warmup+"\n")
	}
	for _, m := range []struct {
		mode string
		body func(warmup string, jitter int64) string
	}{{"mirror", mirror}, {"shadow", shadow}} {
		for _, jitter := range []int64{9223372036855, 18446744073710} {
			for _, w := range []struct {
				minutes, prints string
				ms              int64
			}{{"3", "3m0s", 180000}, {fmt.Sprint(most), "2562047h47m0s", most * 60000}} {
				want := fmt.Sprintf("source.conditions.jitterMs: %d ms is longer than the %s warmup before each step's window: "+
					"a send is up to jitterMs late, so the window's first sends are records from up to jitterMs before it, which a shorter warmup never sends: "+
					"lower jitterMs to at most %d: no warmup is that long (warmupMinutes' maximum is 153722867)", jitter, w.prints, w.ms)
				if _, err := load(t, m.body(w.minutes, jitter), benchEnv); err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("%s, warmupMinutes %s, jitterMs %d: Load error = %v\nwant it to contain %q", m.mode, w.minutes, jitter, err, want)
				}
			}
		}
		const over = "tests.keepUp.warmupMinutes: 153722868 is above the maximum of 153722867 (the longest time Understudy can hold, 2562047h47m16.854775807s)"
		if _, err := load(t, m.body("153722868", 0), benchEnv); err == nil || !strings.Contains(err.Error(), over) {
			t.Errorf("%s, warmupMinutes 153722868: Load error = %v\nwant it to contain %q", m.mode, err, over)
		}
		c, err := load(t, m.body(fmt.Sprint(most), most*60000), benchEnv)
		if err != nil {
			t.Fatalf("%s, the longest warmup and a jitter as long: %v", m.mode, err)
		}
		if got := time.Duration(c.Source.Conditions.JitterMs) * time.Millisecond; got != most*time.Minute || got <= 0 {
			t.Errorf("%s: the longest jitter Load accepts is %v as a duration, want the %v warmup", m.mode, got, most*time.Minute)
		}
	}
}

// FM5-4: every float field refuses NaN and ±Inf at validate. Each range check is false for NaN
// (and +Inf passes those with no upper bound), and Hash's JSON can hold neither, so a config Load
// accepted would panic there. The fields are found by walking Config's YAML fields, so a new one
// without a case here fails the test.
func TestLoadRefusesNonFiniteNumbers(t *testing.T) {
	s := edit(t, edit(t, validMirror, "  mode: mirror\n", "  mode: shadow\n  cluster: other\n"),
		"  window:\n    from: \"2026-10-31T21:00:00Z\"\n    to: \"2026-11-01T01:00:00Z\"\n", "")
	cases := map[string]struct {
		field string // the field the refusal names
		body  func(v string) string
	}{
		"source.quotaPercent": {"source.quotaPercent", func(v string) string {
			return edit(t, s, "  cluster: other\n", "  cluster: other\n  quotaPercent: "+v+"\n")
		}},
		"tests.keepUp.multiples": {"tests.keepUp.multiples[1]", func(v string) string {
			return edit(t, validMirror, "target:\n", "tests:\n  keepUp:\n    multiples: [1, "+v+"]\ntarget:\n")
		}},
		"thresholds.p99Ms": {"thresholds.p99Ms", func(v string) string {
			return edit(t, validMirror, "target:\n", "thresholds:\n  p99Ms: "+v+"\ntarget:\n")
		}},
		"thresholds.maxLagGrowthPerMin": {"thresholds.maxLagGrowthPerMin", func(v string) string {
			return edit(t, validMirror, "target:\n", "thresholds:\n  maxLagGrowthPerMin: "+v+"\ntarget:\n")
		}},
	}
	var floats []string
	var walk func(path string, ty reflect.Type)
	walk = func(path string, ty reflect.Type) {
		switch ty.Kind() {
		case reflect.Float32, reflect.Float64:
			floats = append(floats, path)
		case reflect.Pointer, reflect.Slice:
			walk(path, ty.Elem())
		case reflect.Map:
			walk(path+".*", ty.Elem())
		case reflect.Struct:
			for i := range ty.NumField() {
				if name, _, _ := strings.Cut(ty.Field(i).Tag.Get("yaml"), ","); name != "" && name != "-" {
					walk(strings.TrimPrefix(path+"."+name, "."), ty.Field(i).Type)
				}
			}
		}
	}
	walk("", reflect.TypeOf(Config{}))
	slices.Sort(floats)
	if want := slices.Sorted(maps.Keys(cases)); !slices.Equal(floats, want) {
		t.Fatalf("Config's float fields are %q; this test has cases for %q", floats, want)
	}
	for _, path := range floats {
		for yamlValue, prints := range map[string]string{".nan": "NaN", ".inf": "+Inf", "-.inf": "-Inf"} {
			c, err := load(t, cases[path].body(yamlValue), benchEnv)
			if err == nil {
				func() {
					defer func() {
						if p := recover(); p != nil {
							t.Errorf("%s: %s: Load accepted it, and Hash panicked: %v", path, yamlValue, p)
						}
					}()
					c.Hash()
					t.Errorf("%s: %s: Load accepted it", path, yamlValue)
				}()
				continue
			}
			// One refusal for the field: the range check doesn't judge a number that isn't one.
			if want := cases[path].field + ": " + prints + " is not a finite number"; !strings.Contains(err.Error(), want) || strings.Count(err.Error(), cases[path].field+": ") != 1 {
				t.Errorf("%s: %s: Load error = %v\nwant it to contain %q, the only refusal for %s", path, yamlValue, err, want, cases[path].field)
			}
		}
	}
}

// falsifyShadow is the falsify review's shadow base (cfg/base.yaml at 41a9f0c), whose test hash
// was 539095f3….
const falsifyShadow = `version: 1
name: falsify-shadow
source:
  mode: shadow
  cluster: src
  topics:
    - name: live.topic
      replayAs: understudy-falsify-replay
clusters:
  src:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
    production: false
  tgt:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
    production: false
target:
  cluster: tgt
  allowClusterIds: ["x"]
tests:
  keepUp:
    stepMinutes: 1
    warmupMinutes: 0
`

func TestValidName(t *testing.T) {
	for s, want := range map[string]bool{
		"bench": true, "9-b": true, strings.Repeat("a", 63): true,
		"": false, "Bench": false, "-bench": false, "month end": false, "a.b": false, strings.Repeat("a", 64): false,
	} {
		if got := ValidName(s); got != want {
			t.Errorf("ValidName(%q) = %t, want %t", s, got, want)
		}
	}
}

// FM5-5: conditions that change nothing hash as if left out. The falsify review's five
// spellings: a shadow test with no conditions, with conditions: {loop: false} and with
// {jitterMs: 0}; a mirror test with none and with loop: true, its default. The absent spellings'
// hashes are pinned to the ones 41a9f0c printed before any canonicalising, so none moved, and
// conditions that change a step still change the hash.
func TestHashIgnoresConditionsThatChangeNothing(t *testing.T) {
	const shadowHash = "539095f35ede6f2748f9217068720a608b08e2580c25c67b5c89ab915b6bf373"
	const mirrorHash = "c7e3f1def614a172772c0ed498ae9b75cc071adb07a3a1191b166b1171feb652"
	mirror := edit(t, edit(t, falsifyShadow, "  mode: shadow\n", "  mode: mirror\n"), "      replayAs: understudy-falsify-replay\n",
		"      replayAs: understudy-falsify-replay\n  window: {from: '2026-12-01T00:00:00Z', to: '2026-12-01T00:10:00Z'}\n")
	cond := func(body, conditions string) string {
		return edit(t, body, "clusters:\n", "  conditions: "+conditions+"\nclusters:\n")
	}
	hash := func(body string) string { return mustLoad(t, body, nil).Hash() }
	for _, c := range []struct{ name, body, want string }{
		{"shadow, no conditions", falsifyShadow, shadowHash},
		{"shadow, conditions: {}", cond(falsifyShadow, "{}"), shadowHash},
		{"shadow, jitterMs: 0", cond(falsifyShadow, "{jitterMs: 0}"), shadowHash},
		{"shadow, loop: false", cond(falsifyShadow, "{loop: false}"), shadowHash},
		{"shadow, jitterMs: 0 and loop: false", cond(falsifyShadow, "{jitterMs: 0, loop: false}"), shadowHash},
		{"shadow, quotaPercent: 20 (its default, the falsify review's control)",
			edit(t, falsifyShadow, "  cluster: src\n", "  cluster: src\n  quotaPercent: 20\n"), shadowHash},
		{"mirror, no conditions", mirror, mirrorHash},
		{"mirror, loop: true", cond(mirror, "{loop: true}"), mirrorHash},
		{"mirror, conditions: {}", cond(mirror, "{}"), mirrorHash},
		{"mirror, jitterMs: 0 and loop: true", cond(mirror, "{jitterMs: 0, loop: true}"), mirrorHash},
	} {
		if got := hash(c.body); got != c.want {
			t.Errorf("%s: hash %s, want %s", c.name, got, c.want)
		}
	}
	warm := edit(t, falsifyShadow, "    warmupMinutes: 0\n", "    warmupMinutes: 1\n")
	for _, c := range []struct{ name, body, base string }{
		{"shadow, a pause", cond(falsifyShadow, "{events: [{at: 10s, pause: 5s}]}"), falsifyShadow},
		{"shadow, jitterMs: 5", cond(warm, "{jitterMs: 5}"), warm},
		{"mirror, loop: false", cond(mirror, "{loop: false}"), mirror},
		{"mirror, a pause", cond(mirror, "{events: [{at: 10s, pause: 5s}]}"), mirror},
	} {
		if hash(c.body) == hash(c.base) {
			t.Errorf("%s: hashes as the test without it, but it changes every keep-up step", c.name)
		}
	}
}
