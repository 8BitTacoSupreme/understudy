// Package config loads the two files a run needs: a test (what is measured) and a target
// (where). They are separate so the same test runs unchanged against any cluster, and the
// test's hash proves it did.
package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"
)

// SchemaVersion is the only config schema this build reads.
const SchemaVersion = 1

// Test is what is measured. Nothing in it depends on where the cluster is, so its Hash
// is the same for every target.
type Test struct {
	SchemaVersion   int           `yaml:"schema_version" json:"schema_version"`
	Name            string        `yaml:"name" json:"name"`
	Mode            string        `yaml:"mode" json:"mode"`
	DurationSeconds int           `yaml:"duration_seconds" json:"duration_seconds"`
	WarmupSeconds   int           `yaml:"warmup_seconds" json:"warmup_seconds"`
	TrafficSource   TrafficSource `yaml:"traffic_source" json:"traffic_source"`
	TestModules     TestModules   `yaml:"test_modules" json:"test_modules"`
	Output          Output        `yaml:"output" json:"output"`
}

// TrafficSource describes the external load. In observe mode Understudy never produces it; Kind is a label
// and the generator config is archived and hashed with the run.
type TrafficSource struct {
	Kind         string        `yaml:"kind" json:"kind"`
	TargetTopics []TargetTopic `yaml:"target_topics" json:"target_topics"`
	// GeneratorConfig is a path relative to the test file. Only its content's hash is part
	// of the test identity, so moving or renaming the file doesn't change the test.
	GeneratorConfig       string `yaml:"generator_config" json:"-"`
	GeneratorConfigPath   string `yaml:"-" json:"-"`
	GeneratorConfigSHA256 string `yaml:"-" json:"generator_config_sha256,omitempty"`
}

// TargetTopic is a topic the observer reads, with its E2E latency SLA.
type TargetTopic struct {
	Name            string  `yaml:"name" json:"name"`
	SLAP99LatencyMs float64 `yaml:"sla_p99_latency_ms" json:"sla_p99_latency_ms"`
}

// TestModules toggles the measurements.
type TestModules struct {
	PassiveE2ELatency  PassiveE2E   `yaml:"passive_e2e_latency" json:"passive_e2e_latency"`
	JMXBrokerTelemetry JMXTelemetry `yaml:"jmx_broker_telemetry" json:"jmx_broker_telemetry"`
}

// PassiveE2E configures the passive consumer.
type PassiveE2E struct {
	Enabled      bool    `yaml:"enabled" json:"enabled"`
	CheckNTPSkew bool    `yaml:"check_ntp_skew" json:"check_ntp_skew"`
	MaxNTPSkewMs float64 `yaml:"max_ntp_skew_ms" json:"max_ntp_skew_ms"`
}

// JMXTelemetry configures the broker and node scrapers.
type JMXTelemetry struct {
	Enabled          bool `yaml:"enabled" json:"enabled"`
	ScrapeIntervalMs int  `yaml:"scrape_interval_ms" json:"scrape_interval_ms"`
}

// Output says where results go.
type Output struct {
	Directory string `yaml:"directory" json:"directory"`
}

// Target is where the test runs: endpoints, placement and clock reference.
type Target struct {
	SchemaVersion    int              `yaml:"schema_version" json:"schema_version"`
	Name             string           `yaml:"name" json:"name"`
	EnvironmentTag   string           `yaml:"environment_tag" json:"environment_tag"`
	ClusterEndpoints ClusterEndpoints `yaml:"cluster_endpoints" json:"cluster_endpoints"`
	Placement        Placement        `yaml:"placement" json:"placement"`
	Clock            Clock            `yaml:"clock" json:"clock"`
}

// ClusterEndpoints are the addresses the observer connects to.
type ClusterEndpoints struct {
	BootstrapServers      []string `yaml:"bootstrap_servers" json:"bootstrap_servers"`
	SecurityProtocol      string   `yaml:"security_protocol" json:"security_protocol"`
	JMXEndpoints          []string `yaml:"jmx_endpoints" json:"jmx_endpoints"`
	NodeExporterEndpoints []string `yaml:"node_exporter_endpoints" json:"node_exporter_endpoints"`
}

// Placement is declared, then checked where the run can (ADR-0002, ADR-0003).
type Placement struct {
	// Observer relative to the brokers: same-host (shares compute: same host, LPAR, VM or
	// hypervisor), isolated, or unknown.
	Observer string `yaml:"observer" json:"observer"`
	// Generator relative to the observer and brokers: observer-host (one clock for E2E),
	// broker-host, elsewhere, or unknown.
	Generator string `yaml:"generator" json:"generator"`
}

// Clock is the time reference used to measure the observer's offset.
type Clock struct {
	NTPServer string `yaml:"ntp_server" json:"ntp_server"`
}

var (
	trafficKinds       = []string{"shadowtraffic", "datagen", "cluster_linking", "mirrormaker2", "live", "other"}
	observerPlacements = []string{"same-host", "isolated", "unknown"}
	generatorPlaces    = []string{"observer-host", "broker-host", "elsewhere", "unknown"}
)

// LoadTest reads and validates a test file.
func LoadTest(path string) (*Test, error) {
	t := &Test{}
	if err := decodeStrict(path, t); err != nil {
		return nil, err
	}
	// Defaults for fields the file may leave out.
	if t.TestModules.JMXBrokerTelemetry.ScrapeIntervalMs == 0 {
		t.TestModules.JMXBrokerTelemetry.ScrapeIntervalMs = 5000
	}
	if t.TestModules.PassiveE2ELatency.MaxNTPSkewMs == 0 {
		t.TestModules.PassiveE2ELatency.MaxNTPSkewMs = 2.0
	}
	if t.Output.Directory == "" {
		t.Output.Directory = "results"
	}
	var errs fieldErrors
	if t.SchemaVersion != SchemaVersion {
		errs.add("schema_version", "%d is not supported (this build reads %d)", t.SchemaVersion, SchemaVersion)
	}
	if t.Name == "" {
		errs.add("name", "required")
	}
	switch t.Mode {
	case "observe":
	case "ladder":
		errs.add("mode", "%q is not implemented yet (M1 supports observe)", t.Mode)
	default:
		errs.add("mode", "%q is not one of [observe]", t.Mode)
	}
	if t.DurationSeconds < 10 {
		errs.add("duration_seconds", "%d is below the minimum of 10", t.DurationSeconds)
	}
	if t.WarmupSeconds < 0 {
		errs.add("warmup_seconds", "%d is negative", t.WarmupSeconds)
	}
	ts := &t.TrafficSource
	errs.oneOf("traffic_source.kind", ts.Kind, trafficKinds)
	if len(ts.TargetTopics) == 0 {
		errs.add("traffic_source.target_topics", "at least one topic is required")
	}
	for i, tt := range ts.TargetTopics {
		p := fmt.Sprintf("traffic_source.target_topics[%d]", i)
		if tt.Name == "" {
			errs.add(p+".name", "required")
		}
		if tt.SLAP99LatencyMs <= 0 {
			errs.add(p+".sla_p99_latency_ms", "must be positive")
		}
	}
	if ts.GeneratorConfig != "" {
		ts.GeneratorConfigPath = ts.GeneratorConfig
		if !filepath.IsAbs(ts.GeneratorConfig) {
			ts.GeneratorConfigPath = filepath.Join(filepath.Dir(path), ts.GeneratorConfig)
		}
		b, err := os.ReadFile(ts.GeneratorConfigPath)
		if err != nil {
			errs.add("traffic_source.generator_config", "%v", err)
		} else {
			sum := sha256.Sum256(b)
			ts.GeneratorConfigSHA256 = hex.EncodeToString(sum[:])
		}
	}
	jt := t.TestModules.JMXBrokerTelemetry
	if jt.ScrapeIntervalMs < 1000 {
		errs.add("test_modules.jmx_broker_telemetry.scrape_interval_ms", "%d is below the minimum of 1000", jt.ScrapeIntervalMs)
	} else if jt.ScrapeIntervalMs >= t.DurationSeconds*1000 {
		errs.add("test_modules.jmx_broker_telemetry.scrape_interval_ms",
			"%d must be shorter than duration_seconds (%d s)", jt.ScrapeIntervalMs, t.DurationSeconds)
	}
	if !t.TestModules.PassiveE2ELatency.Enabled && !jt.Enabled {
		errs.add("test_modules", "every module is disabled, so the run would measure nothing")
	}
	if err := errs.err(path); err != nil {
		return nil, err
	}
	return t, nil
}

// Hash is the SHA-256 of the test's canonical JSON. Comments, formatting and the
// generator file's name don't affect it; any value that changes the measurement does.
func (t *Test) Hash() string { return canonicalHash(t) }

// LoadTarget reads and validates a target file. ${VAR} and ${VAR:-default} in endpoint
// and clock fields are expanded with lookup (os.LookupEnv in production).
func LoadTarget(path string, lookup func(string) (string, bool)) (*Target, error) {
	tg := &Target{}
	if err := decodeStrict(path, tg); err != nil {
		return nil, err
	}
	var errs fieldErrors
	ce := &tg.ClusterEndpoints
	expandAll := func(field string, vals []string) {
		for i := range vals {
			v, err := expand(vals[i], lookup)
			if err != nil {
				errs.add(fmt.Sprintf("%s[%d]", field, i), "%v", err)
			}
			vals[i] = v
		}
	}
	expandAll("cluster_endpoints.bootstrap_servers", ce.BootstrapServers)
	expandAll("cluster_endpoints.jmx_endpoints", ce.JMXEndpoints)
	expandAll("cluster_endpoints.node_exporter_endpoints", ce.NodeExporterEndpoints)
	if v, err := expand(tg.Clock.NTPServer, lookup); err != nil {
		errs.add("clock.ntp_server", "%v", err)
	} else {
		tg.Clock.NTPServer = v
	}
	if tg.Clock.NTPServer == "" {
		tg.Clock.NTPServer = "time.cloudflare.com"
	}
	if ce.SecurityProtocol == "" {
		ce.SecurityProtocol = "PLAINTEXT"
	}

	if tg.SchemaVersion != SchemaVersion {
		errs.add("schema_version", "%d is not supported (this build reads %d)", tg.SchemaVersion, SchemaVersion)
	}
	if tg.Name == "" {
		errs.add("name", "required")
	}
	if len(ce.BootstrapServers) == 0 {
		errs.add("cluster_endpoints.bootstrap_servers", "at least one broker is required")
	}
	switch ce.SecurityProtocol {
	case "PLAINTEXT":
	case "SSL", "SASL_SSL", "SASL_PLAINTEXT":
		errs.add("cluster_endpoints.security_protocol", "%q is not implemented yet (M1 supports PLAINTEXT)", ce.SecurityProtocol)
	default:
		errs.add("cluster_endpoints.security_protocol", "%q is not one of [PLAINTEXT SSL SASL_SSL SASL_PLAINTEXT]", ce.SecurityProtocol)
	}
	if len(ce.JMXEndpoints) == 0 {
		errs.add("cluster_endpoints.jmx_endpoints", "at least one endpoint is required (broker metrics are how capacity is judged)")
	}
	normalizeAll := func(field string, vals []string) {
		for i, v := range vals {
			u, err := metricsURL(v)
			if err != nil {
				errs.add(fmt.Sprintf("%s[%d]", field, i), "%v", err)
				continue
			}
			vals[i] = u
		}
	}
	normalizeAll("cluster_endpoints.jmx_endpoints", ce.JMXEndpoints)
	normalizeAll("cluster_endpoints.node_exporter_endpoints", ce.NodeExporterEndpoints)
	errs.oneOf("placement.observer", tg.Placement.Observer, observerPlacements)
	errs.oneOf("placement.generator", tg.Placement.Generator, generatorPlaces)
	if err := errs.err(path); err != nil {
		return nil, err
	}
	return tg, nil
}

// Hash is the SHA-256 of the resolved target's canonical JSON.
func (tg *Target) Hash() string { return canonicalHash(tg) }

// decodeStrict decodes one YAML document into v, rejecting unknown fields.
func decodeStrict(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func canonicalHash(v any) string {
	b, err := json.Marshal(v) // struct field order is fixed, so this is deterministic
	if err != nil {
		panic(err) // only plain data types; cannot fail
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

// expand replaces ${VAR} and ${VAR:-default}. An unset ${VAR} with no default is an error,
// never an empty string, so a missing variable can't turn into an empty endpoint.
func expand(s string, lookup func(string) (string, bool)) (string, error) {
	var missing []string
	out := envRef.ReplaceAllStringFunc(s, func(m string) string {
		g := envRef.FindStringSubmatch(m)
		if v, ok := lookup(g[1]); ok && v != "" {
			return v
		}
		if g[2] != "" {
			return g[3]
		}
		missing = append(missing, "${"+g[1]+"}")
		return m
	})
	if len(missing) > 0 {
		return s, fmt.Errorf("%s is not set", strings.Join(missing, ", "))
	}
	return out, nil
}

// metricsURL turns host:port into http://host:port/metrics and keeps http(s) URLs.
func metricsURL(s string) (string, error) {
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("%q must be host:port or an http(s) URL", s)
		}
		return s, nil
	}
	if !strings.Contains(s, ":") || strings.ContainsAny(s, "/ ") {
		return "", fmt.Errorf("%q must be host:port or an http(s) URL", s)
	}
	return "http://" + s + "/metrics", nil
}

// fieldErrors collects every validation error so one run reports them all.
type fieldErrors []string

func (e *fieldErrors) add(field, format string, a ...any) {
	*e = append(*e, field+": "+fmt.Sprintf(format, a...))
}

func (e *fieldErrors) oneOf(field, v string, allowed []string) {
	if v == "" {
		e.add(field, "required, one of %v", allowed)
		return
	}
	for _, a := range allowed {
		if v == a {
			return
		}
	}
	e.add(field, "%q is not one of %v", v, allowed)
}

func (e fieldErrors) err(path string) error {
	if len(e) == 0 {
		return nil
	}
	return errors.New(path + ":\n  " + strings.Join(e, "\n  "))
}
