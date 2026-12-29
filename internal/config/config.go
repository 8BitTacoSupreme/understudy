// Package config loads understudy.yaml (schema/understudy.schema.json), the one file a
// run needs. It says what to test (source, tests, thresholds) and where (clusters and
// target). Hash covers only the what, so the same test pointed at another cluster keeps
// its hash: that is how "same test, different platform" is proven.
package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Version is the only config format version this build reads.
const Version = 1

// Measurement settings that M1's test file carried but never varied. The schema has no
// place for them, so they are fixed and recorded with every run.
const (
	ScrapeInterval   = 5 * time.Second
	MaxNTPSkewMs     = 2.0
	DefaultNTPServer = "time.cloudflare.com"
)

// Config is understudy.yaml. Field names follow the schema; every optional field that has
// a schema default holds that default after Load, and Hash leaves out source.conditions that
// change no keep-up step, so writing a default out explicitly and leaving it out give the
// same Hash.
type Config struct {
	Version    int                 `yaml:"version" json:"version"`
	Name       string              `yaml:"name" json:"name"`
	Source     Source              `yaml:"source" json:"source"`
	Clusters   map[string]*Cluster `yaml:"clusters" json:"clusters,omitempty"`
	Target     Target              `yaml:"target" json:"target"`
	Flink      *Flink              `yaml:"flink" json:"flink,omitempty"`
	Tests      Tests               `yaml:"tests" json:"tests"`
	Thresholds Thresholds          `yaml:"thresholds" json:"thresholds"`
	Output     Output              `yaml:"output" json:"output"`
}

// Source is where the records come from.
type Source struct {
	Mode string `yaml:"mode" json:"mode"`
	// Cluster as written; empty means target.cluster (mirror and observe). Use
	// Config.SourceCluster for the resolved key.
	Cluster      string      `yaml:"cluster" json:"cluster,omitempty"`
	Topics       []Topic     `yaml:"topics" json:"topics"`
	Window       *Window     `yaml:"window" json:"window,omitempty"`
	QuotaPercent *float64    `yaml:"quotaPercent" json:"quotaPercent,omitempty"`
	Conditions   *Conditions `yaml:"conditions" json:"conditions,omitempty"`
	Generator    *Generator  `yaml:"generator" json:"generator,omitempty"`
}

// Topic is a source topic and, in replay modes, the topic its records are replayed to.
type Topic struct {
	Name     string `yaml:"name" json:"name"`
	ReplayAs string `yaml:"replayAs" json:"replayAs,omitempty"`
}

// Window is the slice of history replayed in mirror mode. After Load, From and To are
// RFC 3339 in UTC, so equivalent spellings hash the same.
type Window struct {
	From string `yaml:"from" json:"from"`
	To   string `yaml:"to" json:"to"`
}

// Conditions shape replay timing, never content.
type Conditions struct {
	JitterMs int     `yaml:"jitterMs" json:"jitterMs"`
	Loop     *bool   `yaml:"loop" json:"loop"`
	Events   []Event `yaml:"events" json:"events,omitempty"`
}

// Event is one timed change to the replay: a burst or a pause.
type Event struct {
	At    string `yaml:"at" json:"at"`
	Burst *Burst `yaml:"burst" json:"burst,omitempty"`
	Pause string `yaml:"pause" json:"pause,omitempty"`
}

// Burst replays Compress worth of traffic within Into.
type Burst struct {
	Compress string `yaml:"compress" json:"compress"`
	Into     string `yaml:"into" json:"into"`
}

// Generator is the external load in observe mode. Only the config file's content is
// part of the test identity, so moving or renaming the file doesn't change the test.
type Generator struct {
	Kind   string `yaml:"kind" json:"kind"`
	Config string `yaml:"config" json:"-"`
	// ConfigPath is Config resolved against the config file's directory.
	ConfigPath   string `yaml:"-" json:"-"`
	ConfigSHA256 string `yaml:"-" json:"configSha256,omitempty"`
}

// Cluster is one named connection. It is never part of the test identity.
type Cluster struct {
	Bootstrap string   `yaml:"bootstrap" json:"bootstrap"`
	Security  Security `yaml:"security" json:"security"`
	Metrics   Metrics  `yaml:"metrics" json:"metrics"`
	// Production: a run that sends load here must be confirmed (the key typed at a prompt,
	// or --confirm-target). Defaults to true: an unmarked cluster is treated as production.
	Production     *bool     `yaml:"production" json:"production"`
	EnvironmentTag string    `yaml:"environmentTag" json:"environmentTag,omitempty"`
	Placement      Placement `yaml:"placement" json:"placement"`
	NTPServer      string    `yaml:"ntpServer" json:"ntpServer"`
	// Rack is the client.rack a shadow tail reading this cluster sends (kgo.Rack), so brokers
	// running RackAwareReplicaSelector serve it from a replica in that rack (goal 7). Only the
	// tail uses it (Ruling D7). Like bootstrap and security it is a connection field, so
	// Cluster.Hash covers it; Config.Hash, the test identity, leaves clusters out.
	Rack string `yaml:"rack" json:"rack,omitempty"`
	// Brokers is Bootstrap split on commas, after ${VAR} expansion.
	Brokers []string `yaml:"-" json:"-"`
	// unresolved holds unset-variable errors. They only fail a run that uses this
	// cluster, so one file can describe a cluster that isn't reachable today.
	unresolved []string
	// dir is the config file's directory. Unexported, so it isn't in the cluster hash.
	dir string
}

// Path resolves a file the cluster names (tls.caFile, certFile, keyFile) against the config
// file's directory, as source.generator.config is. Absolute paths are kept.
func (cl *Cluster) Path(p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(cl.dir, p)
}

// Security is the client security config. Secrets come from env vars, never the file.
type Security struct {
	Protocol string `yaml:"protocol" json:"protocol"`
	SASL     *SASL  `yaml:"sasl" json:"sasl,omitempty"`
	TLS      *TLS   `yaml:"tls" json:"tls,omitempty"`
}

// SASL names the mechanism and where the password is.
type SASL struct {
	Mechanism   string `yaml:"mechanism" json:"mechanism"`
	Username    string `yaml:"username" json:"username,omitempty"`
	PasswordEnv string `yaml:"passwordEnv" json:"passwordEnv,omitempty"`
}

// TLS holds certificate file paths.
type TLS struct {
	CAFile   string `yaml:"caFile" json:"caFile,omitempty"`
	CertFile string `yaml:"certFile" json:"certFile,omitempty"`
	KeyFile  string `yaml:"keyFile" json:"keyFile,omitempty"`
}

// Metrics are the scrape endpoints. Host:port is accepted and becomes
// http://host:port/metrics after Load.
type Metrics struct {
	Prometheus []string `yaml:"prometheus" json:"prometheus,omitempty"`
	Jolokia    []string `yaml:"jolokia" json:"jolokia,omitempty"`
	Node       []string `yaml:"node" json:"node,omitempty"`
}

// Placement is declared, then checked where the run can (ADR-0002, ADR-0003).
type Placement struct {
	Observer  string `yaml:"observer" json:"observer"`
	Generator string `yaml:"generator" json:"generator"`
}

// Target is the cluster that receives load, and how Understudy produces to it.
type Target struct {
	Cluster         string   `yaml:"cluster" json:"cluster,omitempty"`
	AllowClusterIDs []string `yaml:"allowClusterIds" json:"allowClusterIds,omitempty"`
	Producer        Producer `yaml:"producer" json:"producer"`
	Timestamps      string   `yaml:"timestamps" json:"timestamps"`
	// Consumers is Understudy's own consumer group (mirror mode; ignored when observing).
	Consumers Consumers `yaml:"consumers" json:"consumers"`
	// ObserveGroups are read-only: their lag is reported, never judged.
	ObserveGroups []string `yaml:"observeGroups" json:"observeGroups,omitempty"`
}

// OwnGroupPrefix starts the name of every group Understudy creates (understudy-<run_id>),
// so observeGroups may not use it.
const OwnGroupPrefix = "understudy-"

// Consumers configures Understudy's own consumer group. Members 0 turns the group off.
type Consumers struct {
	Members          *int `yaml:"members" json:"members"`
	CommitIntervalMs *int `yaml:"commitIntervalMs" json:"commitIntervalMs"`
}

// Producer mirrors the applications' Java producer settings.
type Producer struct {
	Acks        string `yaml:"acks" json:"acks"`
	Idempotent  *bool  `yaml:"idempotent" json:"idempotent"`
	Compression string `yaml:"compression" json:"compression"`
	LingerMs    *int   `yaml:"lingerMs" json:"lingerMs"`
	BatchBytes  *int   `yaml:"batchBytes" json:"batchBytes"`
}

// Flink is the job set observed during the tests.
type Flink struct {
	REST     string   `yaml:"rest" json:"rest,omitempty"`
	Jobs     []string `yaml:"jobs" json:"jobs"`
	TokenEnv string   `yaml:"tokenEnv" json:"tokenEnv,omitempty"`
}

// Tests configures the four tests. Names on the command line override every Enabled (WithTests).
type Tests struct {
	KeepUp     KeepUp     `yaml:"keepUp" json:"keepUp"`
	CatchUp    CatchUp    `yaml:"catchUp" json:"catchUp"`
	BrokerLoss BrokerLoss `yaml:"brokerLoss" json:"brokerLoss"`
	NoLoss     NoLoss     `yaml:"noLoss" json:"noLoss"`
}

// KeepUp steps through multiples of the source rate.
type KeepUp struct {
	Enabled       *bool     `yaml:"enabled" json:"enabled"`
	Multiples     []float64 `yaml:"multiples" json:"multiples"`
	StepMinutes   *int      `yaml:"stepMinutes" json:"stepMinutes"`
	WarmupMinutes *int      `yaml:"warmupMinutes" json:"warmupMinutes"`
	RefineSteps   *int      `yaml:"refineSteps" json:"refineSteps"`
}

// CatchUp measures how fast a backlog clears.
type CatchUp struct {
	Enabled        *bool `yaml:"enabled" json:"enabled"`
	BacklogMinutes *int  `yaml:"backlogMinutes" json:"backlogMinutes"`
}

// BrokerLoss: the operator restarts one broker; Understudy watches it and measures.
type BrokerLoss struct {
	Enabled *bool `yaml:"enabled" json:"enabled"`
	Broker  *int  `yaml:"broker" json:"broker,omitempty"`
}

// NoLoss checks every record arrived once, in order.
type NoLoss struct {
	Enabled *bool `yaml:"enabled" json:"enabled"`
}

// Thresholds are the pass/fail limits for the verdict.
type Thresholds struct {
	P99Ms              *float64 `yaml:"p99Ms" json:"p99Ms"`
	MaxLagGrowthPerMin *float64 `yaml:"maxLagGrowthPerMin" json:"maxLagGrowthPerMin"`
	RecoverySeconds    *int     `yaml:"recoverySeconds" json:"recoverySeconds"`
}

// Output says where results go and in which formats.
type Output struct {
	Dir     string   `yaml:"dir" json:"dir,omitempty"`
	Formats []string `yaml:"formats" json:"formats,omitempty"`
}

// Enums are the allowed values of every enumerated field, keyed by schema path.
// TestSchemaAndStructHaveTheSameEnums keeps them equal to the schema's.
var Enums = map[string][]string{
	"source.mode":                        {"mirror", "shadow", "observe"},
	"source.generator.kind":              {"shadowtraffic", "datagen", "cluster_linking", "mirrormaker2", "live", "other"},
	"clusters.*.security.protocol":       {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"},
	"clusters.*.security.sasl.mechanism": {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER", "GSSAPI"},
	"clusters.*.placement.observer":      {"same-host", "isolated", "unknown"},
	"clusters.*.placement.generator":     {"observer-host", "broker-host", "elsewhere", "unknown"},
	"target.producer.acks":               {"all", "1", "0"},
	"target.producer.compression":        {"none", "gzip", "snappy", "lz4", "zstd"},
	"target.timestamps":                  {"send", "source"},
	"output.formats[]":                   {"html", "md", "json", "csv"},
}

var (
	// namePattern is the schema's pattern for name; cluster keys follow it too, because
	// both end up in the results folder's name.
	namePattern     = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	durationPattern = regexp.MustCompile(`^[0-9]+(ms|s|m|h)$`)
)

// ValidName reports whether s can be a test's name or a cluster's key.
func ValidName(s string) bool { return namePattern.MatchString(s) }

// Load reads and validates understudy.yaml. ${VAR} and ${VAR:-default} in cluster
// endpoint fields are expanded with lookup (os.LookupEnv in production). Load accepts
// anything the schema allows; Unsupported says what this build can't run yet.
func Load(path string, lookup func(string) (string, bool)) (*Config, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	c := &Config{}
	if err := decodeStrict(path, c); err != nil {
		return nil, err
	}
	c.applyDefaults()
	var errs fieldErrors
	if c.Version != Version {
		errs.add("version", "%d is not supported (this build reads %d)", c.Version, Version)
	}
	if !namePattern.MatchString(c.Name) {
		errs.add("name", "%q must match %s", c.Name, namePattern)
	}
	c.checkSource(&errs, path, lookup)
	c.checkClusters(&errs, path, lookup)
	c.checkTarget(&errs)
	c.checkTests(&errs)
	if f := c.Flink; f != nil {
		if f.REST == "" {
			errs.add("flink.rest", "required")
		}
		if len(f.Jobs) == 0 {
			errs.add("flink.jobs", "at least one job is required")
		}
	}
	th := c.Thresholds
	if errs.finite("thresholds.p99Ms", *th.P99Ms) && *th.P99Ms <= 0 {
		errs.add("thresholds.p99Ms", "%v must be greater than 0", *th.P99Ms)
	}
	if errs.finite("thresholds.maxLagGrowthPerMin", *th.MaxLagGrowthPerMin) && *th.MaxLagGrowthPerMin < 0 {
		errs.add("thresholds.maxLagGrowthPerMin", "%v is below the minimum of 0", *th.MaxLagGrowthPerMin)
	}
	if *th.RecoverySeconds < 1 {
		errs.add("thresholds.recoverySeconds", "%d is below the minimum of 1", *th.RecoverySeconds)
	}
	seen := map[string]bool{}
	for i, f := range c.Output.Formats {
		p := fmt.Sprintf("output.formats[%d]", i)
		errs.oneOf(p, f, Enums["output.formats[]"])
		if seen[f] {
			errs.add(p, "%q is listed twice", f)
		}
		seen[f] = true
	}
	// R13, S5: the events must fit the file's own timing, so validate refuses one that can't
	// before a run; preflight checks again with the run's. Only on an otherwise valid file: the
	// window parsed and the multiples are set.
	if c.Source.Mode == "mirror" && len(errs) == 0 {
		from, _ := time.Parse(time.RFC3339Nano, c.Source.Window.From)
		to, _ := time.Parse(time.RFC3339Nano, c.Source.Window.To)
		k := c.Tests.KeepUp
		errs = append(errs, c.Source.Conditions.CheckFit(Fit{Step: time.Duration(*k.StepMinutes) * time.Minute, Window: to.Sub(from),
			Warmup: time.Duration(*k.WarmupMinutes) * time.Minute, Multiples: k.Multiples, Scrape: ScrapeInterval})...)
	}
	// S3, D8: a live tail has no window, so only the step's own rules apply.
	if c.Source.Mode == "shadow" && len(errs) == 0 {
		k := c.Tests.KeepUp
		step := time.Duration(*k.StepMinutes) * time.Minute
		errs = append(errs, c.Source.Conditions.CheckFit(Fit{Step: step, Window: step, Warmup: time.Duration(*k.WarmupMinutes) * time.Minute,
			Multiples: k.Multiples, Scrape: ScrapeInterval, Live: true})...)
	}
	if err := errs.err(path); err != nil {
		return nil, err
	}
	return c, nil
}

func ptr[T any](v T) *T { return &v }

// orDefault sets *p to v when the file left the field out.
func orDefault[T any](p **T, v T) {
	if *p == nil {
		*p = ptr(v)
	}
}

// applyDefaults fills in every schema default (TestSchemaDefaultsAreTheLoadDefaults).
func (c *Config) applyDefaults() {
	orDefault(&c.Source.QuotaPercent, 20.0)
	if cd := c.Source.Conditions; cd != nil {
		// Mirror: every keep-up step replays the same window, looping it. A live tail
		// (shadow) can't loop.
		orDefault(&cd.Loop, c.Source.Mode == "mirror")
	}
	p := &c.Target.Producer
	if p.Acks == "" {
		p.Acks = "all"
	}
	orDefault(&p.Idempotent, true)
	if p.Compression == "" {
		p.Compression = "zstd"
	}
	orDefault(&p.LingerMs, 5)
	orDefault(&p.BatchBytes, 131072)
	if c.Target.Timestamps == "" {
		c.Target.Timestamps = "send"
	}
	orDefault(&c.Target.Consumers.Members, 1)
	orDefault(&c.Target.Consumers.CommitIntervalMs, 5000)
	k := &c.Tests.KeepUp
	orDefault(&k.Enabled, true)
	if k.Multiples == nil {
		k.Multiples = []float64{1, 2, 3, 5}
		// Without Understudy producing, the arriving load is the only load.
		if c.Source.Mode == "observe" {
			k.Multiples = []float64{1}
		}
	}
	orDefault(&k.StepMinutes, 20)
	orDefault(&k.WarmupMinutes, 3)
	orDefault(&k.RefineSteps, 2)
	orDefault(&c.Tests.CatchUp.Enabled, true)
	orDefault(&c.Tests.CatchUp.BacklogMinutes, 60)
	orDefault(&c.Tests.BrokerLoss.Enabled, false)
	orDefault(&c.Tests.NoLoss.Enabled, true)
	th := &c.Thresholds
	orDefault(&th.P99Ms, 100.0)
	orDefault(&th.MaxLagGrowthPerMin, 0.0)
	orDefault(&th.RecoverySeconds, 120)
	if c.Output.Dir == "" {
		c.Output.Dir = "results"
	}
	for _, cl := range c.Clusters {
		if cl == nil {
			continue // reported by checkClusters
		}
		if cl.Security.Protocol == "" {
			cl.Security.Protocol = "SASL_SSL"
		}
		orDefault(&cl.Production, true)
		if cl.Placement.Observer == "" {
			cl.Placement.Observer = "unknown"
		}
		if cl.Placement.Generator == "" {
			cl.Placement.Generator = "unknown"
		}
		if cl.NTPServer == "" {
			cl.NTPServer = DefaultNTPServer
		}
	}
}

func (c *Config) replays() bool { return c.Source.Mode == "mirror" || c.Source.Mode == "shadow" }

func (c *Config) checkSource(errs *fieldErrors, path string, lookup func(string) (string, bool)) {
	s := &c.Source
	errs.oneOf("source.mode", s.Mode, Enums["source.mode"])
	if len(s.Topics) == 0 {
		errs.add("source.topics", "at least one topic is required")
	}
	seen := map[string]bool{}
	for i, tp := range s.Topics {
		p := fmt.Sprintf("source.topics[%d]", i)
		switch {
		case tp.Name == "":
			errs.add(p+".name", "required")
		case seen[tp.Name]:
			errs.add(p+".name", "%q is listed twice", tp.Name)
		}
		seen[tp.Name] = true
		if c.replays() && tp.ReplayAs == "" {
			errs.add(p+".replayAs", "required in %s mode", s.Mode)
		}
		if !c.replays() && tp.ReplayAs != "" {
			errs.add(p+".replayAs", "only mirror and shadow modes write to another topic")
		}
	}
	c.checkReplayIntoSource(errs)

	switch {
	case s.Mode == "mirror" && s.Window == nil:
		errs.add("source.window", "required in mirror mode")
	case s.Mode != "mirror" && s.Window != nil:
		errs.add("source.window", "only mirror mode replays a window")
	case s.Window != nil:
		// The window may come from variables. It is part of the test, so an unset one is
		// always an error, whichever cluster runs it.
		for field, v := range map[string]*string{"source.window.from": &s.Window.From, "source.window.to": &s.Window.To} {
			x, err := expand(*v, lookup)
			if err != nil {
				errs.add(field, "%v", err)
			}
			*v = x
		}
		from, ferr := time.Parse(time.RFC3339Nano, s.Window.From)
		if ferr != nil {
			errs.add("source.window.from", "%q is not an RFC 3339 date-time", s.Window.From)
		}
		to, terr := time.Parse(time.RFC3339Nano, s.Window.To)
		if terr != nil {
			errs.add("source.window.to", "%q is not an RFC 3339 date-time", s.Window.To)
		}
		if ferr == nil && terr == nil {
			if !from.Before(to) {
				errs.add("source.window", "from must be before to")
			}
			// One spelling per instant, so equivalent windows hash the same.
			s.Window.From, s.Window.To = from.UTC().Format(time.RFC3339Nano), to.UTC().Format(time.RFC3339Nano)
		}
	}

	if q := *s.QuotaPercent; errs.finite("source.quotaPercent", q) && (q < 1 || q > 100) {
		errs.add("source.quotaPercent", "%v is outside 1..100", q)
	}
	if s.Mode == "shadow" && s.Cluster == "" {
		errs.add("source.cluster", "required in shadow mode (the live cluster to tail)")
	}
	if s.Cluster != "" {
		if _, ok := c.Clusters[s.Cluster]; !ok {
			errs.add("source.cluster", "%q is not a key in clusters", s.Cluster)
		}
	}

	if cd := s.Conditions; cd != nil {
		if !c.replays() {
			errs.add("source.conditions", "replay modes only: in observe mode the generator shapes the traffic")
		}
		if cd.JitterMs < 0 {
			errs.add("source.conditions.jitterMs", "%d is below the minimum of 0", cd.JitterMs)
		}
		if *cd.Loop && s.Mode != "mirror" {
			errs.add("source.conditions.loop", "mirror mode only: a live tail can't be looped")
		}
		for i, ev := range cd.Events {
			p := fmt.Sprintf("source.conditions.events[%d]", i)
			checkDuration(errs, p+".at", ev.At)
			if (ev.Burst == nil) == (ev.Pause == "") {
				errs.add(p, "exactly one of burst and pause is required")
			}
			if ev.Burst != nil {
				checkDuration(errs, p+".burst.compress", ev.Burst.Compress)
				checkDuration(errs, p+".burst.into", ev.Burst.Into)
			}
			if ev.Pause != "" {
				checkDuration(errs, p+".pause", ev.Pause)
			}
		}
	}

	if g := s.Generator; g != nil {
		if s.Mode != "observe" {
			errs.add("source.generator", "only observe mode has an external generator; in %s mode Understudy produces", s.Mode)
		}
		errs.oneOf("source.generator.kind", g.Kind, Enums["source.generator.kind"])
		if g.Config != "" {
			g.ConfigPath = g.Config
			if !filepath.IsAbs(g.Config) {
				g.ConfigPath = filepath.Join(filepath.Dir(path), g.Config)
			}
			b, err := os.ReadFile(g.ConfigPath)
			if err != nil {
				errs.add("source.generator.config", "%v", err)
			} else {
				sum := sha256.Sum256(b)
				g.ConfigSHA256 = hex.EncodeToString(sum[:])
			}
		}
	}
}

// checkReplayIntoSource refuses a replay whose output topic is one of its own source
// topics on the same cluster: the replay would read back what it writes.
func (c *Config) checkReplayIntoSource(errs *fieldErrors) {
	if !c.replays() || c.SourceCluster() != c.Target.Cluster {
		return
	}
	sources := map[string]bool{}
	for _, tp := range c.Source.Topics {
		sources[tp.Name] = true
	}
	for i, tp := range c.Source.Topics {
		if tp.ReplayAs != "" && sources[tp.ReplayAs] {
			errs.add(fmt.Sprintf("source.topics[%d].replayAs", i), "%q is a source topic on the same cluster", tp.ReplayAs)
		}
	}
}

func checkDuration(errs *fieldErrors, field, v string) {
	if !durationPattern.MatchString(v) {
		errs.add(field, "%q must look like 90s, 10m or 1h", v)
	}
}

// Span is an event read as durations: At from each keep-up step's window start, in step time
// (S1, R3); a pause's Pause, or a burst's Compress and Into.
type Span struct{ At, Pause, Compress, Into time.Duration }

// Span parses the event's durations. The schema's pattern still lets a duration overflow
// (9999999999h), or each field parse and the event's end overflow (at and pause both
// 2562047h), so the error names the field: at, pause or burst.
func (e Event) Span() (Span, error) {
	var s Span
	var err error
	if s.At, err = time.ParseDuration(e.At); err != nil {
		return s, fmt.Errorf("at: %w", err)
	}
	field, length := "pause", "pause"
	if e.Burst == nil {
		if s.Pause, err = time.ParseDuration(e.Pause); err != nil {
			return s, fmt.Errorf("pause: %w", err)
		}
	} else {
		field, length = "burst", "into"
		if s.Compress, err = time.ParseDuration(e.Burst.Compress); err == nil {
			s.Into, err = time.ParseDuration(e.Burst.Into)
		}
		if err != nil {
			return s, fmt.Errorf("burst: %w", err)
		}
	}
	// A wrapped end is negative: it would pass the tail guard and hide an overlap.
	if s.End() < s.At {
		return s, fmt.Errorf("%s: at plus %s ends after the longest time Understudy can hold (%v): an event must end within its keep-up step",
			field, length, time.Duration(math.MaxInt64))
	}
	return s, nil
}

// End is when the event ends in step time: a pause's flush, or the end of a burst's sending.
func (s Span) End() time.Duration { return s.At + s.Pause + s.Into }

// LiveEnd is when an event ends on a live tail (D8): a pause at its flush, a burst when its
// hold ends, since its release ends there too.
func (s Span) LiveEnd() time.Duration { return s.At + s.Pause + s.Compress }

// KeepUpConditions is source.conditions as keep-up's steps run them. In shadow it is a copy
// with Loop left out (nil): loop means nothing on a live tail (D8). Otherwise it is
// Source.Conditions itself. Nil stays nil.
func (c *Config) KeepUpConditions() *Conditions {
	cd := c.Source.Conditions
	if cd == nil || c.Source.Mode != "shadow" {
		return cd
	}
	cp := *cd
	cp.Loop = nil
	return &cp
}

// MaxWarmupMinutes is the longest warmup a time.Duration holds (FM5-2).
const MaxWarmupMinutes = math.MaxInt64 / int64(time.Minute)

// Fit is what source.conditions must fit: the file's own timing at Load, and the run's at
// preflight, whose answer wins (Rulings R13, S5).
type Fit struct {
	Step      time.Duration // the measured window (stepMinutes, or the run's Timing.Step)
	Window    time.Duration // source.window's length, in recorded time
	Warmup    time.Duration // before each step's window (warmupMinutes, or the run's Timing.Warmup)
	Multiples []float64
	Scrape    time.Duration // ScrapeInterval: a window needs two scrapes
	Live      bool          // shadow: the step-window rules only, a burst ending at at + compress (S3, D8)
}

// end is when sp ends for this fit: its hold's end on a live tail, its sending's end otherwise.
func (f Fit) end(sp Span) time.Duration {
	if f.Live {
		return sp.LiveEnd()
	}
	return sp.End()
}

// CheckFit gives "field: message" (fieldErrors' form) for each refusal, in event order. A nil
// cd gives nil, a nil Loop is looped (Load defaults it), and no Multiples is [1].
func (cd *Conditions) CheckFit(f Fit) []string {
	if cd == nil {
		return nil
	}
	var errs fieldErrors
	spans := make([]Span, len(cd.Events))
	for i, e := range cd.Events {
		sp, err := e.Span()
		if err != nil {
			errs = append(errs, fmt.Sprintf("source.conditions.events[%d].%v", i, err))
			return errs
		}
		spans[i] = sp
	}
	for i, e := range cd.Events {
		p, sp := fmt.Sprintf("source.conditions.events[%d]", i), spans[i]
		switch {
		case e.Burst == nil && sp.Pause <= 0:
			errs.add(p+".pause", "must be longer than 0")
		case e.Burst != nil && sp.Into <= 0:
			errs.add(p+".burst.into", "must be longer than 0")
		case e.Burst != nil && sp.Into >= sp.Compress:
			errs.add(p+".burst", "into (%v) must be shorter than compress (%v)", sp.Into, sp.Compress)
		}
	}
	// S7: one error names both rules, since a pair out of order also overlaps.
	for i := 1; i < len(spans); i++ {
		if end := f.end(spans[i-1]); spans[i].At < end {
			errs.add(fmt.Sprintf("source.conditions.events[%d]", i), "starts at %v, before events[%d] ends at %v: events are listed in order of at and may not overlap",
				spans[i].At, i-1, end)
		}
	}
	// R14's tail guard: an event ends by nine tenths of its window. Looped, the window is the
	// step. Once (S2), it is one pass at the highest multiple, whose pass is the shortest: refine
	// multiples lie below it. Each refusal says what to change (final review M1).
	window, which, change := f.Step, fmt.Sprintf("the %v window (after %v)", f.Step, f.Step*9/10), " or lengthen tests.keepUp.stepMinutes"
	if !f.Live && cd.Loop != nil && !*cd.Loop {
		top := 1.0
		if len(f.Multiples) > 0 {
			top = slices.Max(f.Multiples)
		}
		full := time.Duration(float64(f.Window) / top)
		pass := full
		for _, sp := range spans {
			pass -= sp.Compress - sp.Into
			if pass < 0 {
				break // used up, so refused below; another huge burst could wrap it positive
			}
		}
		const fix = "lengthen source.window, lower the highest multiple, or set loop: true"
		if pass < 2*f.Scrape {
			if pass >= 0 {
				errs.add("source.conditions.loop", "at %vx one pass of the %v window lasts %v, under the two scrape intervals (%v) a window needs: %s",
					top, f.Window, pass, 2*f.Scrape, fix)
			} else {
				// Never a negative length: bursts that bring forward more than the pass leave no
				// window, so no tail guard runs against one either.
				errs.add("source.conditions.loop", "at %vx its bursts bring forward more than one pass of the %v window, which lasts %v: shorten their compress, %s",
					top, f.Window, full, fix)
			}
		}
		// FM5-1: the window is one pass in a call of its own, so the sends jitter carries past
		// its end are not made up by anything after it, and the step's warmup, a call before
		// it, can't fill its start. That costs the window up to jitterMs of the pass, so the
		// jitter is held to a hundredth of the shortest pass: the share of a window's scheduled
		// records the judge already lets go unsent (keptSchedule).
		if most := (pass / 100).Milliseconds(); pass >= 0 && int64(cd.JitterMs) > most {
			errs.add("source.conditions.jitterMs", "%d ms is more than a hundredth of the shortest window (one pass at %vx: %v): "+
				"a pass's last sends, up to jitterMs late, would land after its window, and nothing after the pass stands in for them: lower jitterMs to at most %d, %s",
				cd.JitterMs, top, pass, most, fix)
		}
		window, which, change = pass, fmt.Sprintf("the shortest window (one pass at %vx: %v)", top, pass), ", lengthen source.window or lower the highest multiple"
	}
	for i, sp := range spans {
		if end := f.end(sp); window >= 0 && end > window*9/10 {
			errs.add(fmt.Sprintf("source.conditions.events[%d]", i), "ends at %v, in the last tenth of %s: its flush or burst would land as the window closes: end it by %v%s",
				end, which, window*9/10, change)
		}
		// Rulings RS-T3c, RS-T4a: a burst brings forward the traffic of the rest of its step, so
		// a compress longer than that is refused: a huge one would have a looped step plan
		// billions of passes. Compress and the step are both schedule time at the step's
		// multiple, so the bound holds at every multiple.
		if cd.Events[i].Burst != nil && sp.Compress > f.Step-sp.At {
			if left := f.Step - sp.At; left > 0 {
				errs.add(fmt.Sprintf("source.conditions.events[%d].burst", i), "compress (%v) is longer than the %v left in the %v window after at (%v): a burst compresses traffic from the rest of its step",
					sp.Compress, left, f.Step, sp.At)
			} else {
				// Never a negative length (final review M1): at or past the step's end, there is
				// no rest of the step to compress.
				errs.add(fmt.Sprintf("source.conditions.events[%d].burst", i), "starts at %v, at or past the end of the %v window, so it has no traffic left to compress: start it before %v",
					sp.At, f.Step, f.Step)
			}
		}
	}
	// FM5-1, FM5-7: a send is up to jitterMs late, and a busy partition's clock carries each of
	// its records about that late, so a looped or shadow window's first sends are the traffic of
	// the jitterMs before it. A warmup at least that long sends them, and they stand in for the
	// window's last stretch, which lands past its end, so the window counts a window shifted by
	// up to jitterMs: a step's worth on a steady source, and off by about jitterMs / f.Step
	// times any change in the rate between those two stretches. The comparison is in
	// milliseconds, so no jitterMs wraps a duration here, and no jitter it lets through is
	// longer than a warmup, which checkTests holds to a duration (FM5-2).
	if j, most := int64(cd.JitterMs), f.Warmup.Milliseconds(); j > most {
		const why = "%d ms is longer than the %v warmup before each step's window: a send is up to jitterMs late, " +
			"so the window's first sends are records from up to jitterMs before it, which a shorter warmup never sends: "
		if n := (j-1)/60000 + 1; n <= MaxWarmupMinutes {
			errs.add("source.conditions.jitterMs", why+"raise tests.keepUp.warmupMinutes to at least %d or lower jitterMs to at most %d",
				j, f.Warmup, n, most)
		} else {
			errs.add("source.conditions.jitterMs", why+"lower jitterMs to at most %d: no warmup is that long (warmupMinutes' maximum is %d)",
				j, f.Warmup, most, MaxWarmupMinutes)
		}
	}
	return errs
}

// Readings is one line per event (S8): in recorded time when recsPerSec is 0 (validate), in
// records otherwise (preflight). An event's times are step time, so the multiple scales what
// it covers: a 10 s pause at 5x holds 50 s of the recorded window.
func (cd *Conditions) Readings(multiples []float64, recsPerSec float64) []string {
	covers := func(d time.Duration) string {
		parts := make([]string, len(multiples))
		for j, m := range multiples {
			records := recsPerSec * d.Seconds() * m
			// A burst's compress is bounded only by its step: past a duration's range, say so
			// rather than print a saturated or wrapped time.
			recorded := fmt.Sprintf("over %v", time.Duration(math.MaxInt64))
			if x := float64(d) * m; x < math.MaxInt64 {
				recorded = time.Duration(x).String()
			}
			switch {
			case recsPerSec > 0 && j == 0:
				parts[j] = fmt.Sprintf("about %.0f records at %vx", records, m)
			case recsPerSec > 0:
				parts[j] = fmt.Sprintf("%.0f at %vx", records, m)
			case j == 0:
				parts[j] = fmt.Sprintf("%v of the recorded window at %vx", recorded, m)
			default:
				parts[j] = fmt.Sprintf("%v at %vx", recorded, m)
			}
		}
		return strings.Join(parts, ", ")
	}
	var lines []string
	for i, e := range cd.Events {
		sp, _ := e.Span() // Load refuses an event whose durations don't parse
		if e.Burst == nil {
			lines = append(lines, fmt.Sprintf("events[%d]: pause at %v for %v of step time: holds %s", i, sp.At, sp.Pause, covers(sp.Pause)))
		} else {
			lines = append(lines, fmt.Sprintf("events[%d]: burst at %v, %v of step time's traffic into %v: %s", i, sp.At, sp.Compress, sp.Into, covers(sp.Compress)))
		}
	}
	return lines
}

func (c *Config) checkClusters(errs *fieldErrors, path string, lookup func(string) (string, bool)) {
	if len(c.Clusters) == 0 {
		errs.add("clusters", "at least one cluster is required")
	}
	for _, name := range c.clusterNames() {
		p := "clusters." + name
		if !namePattern.MatchString(name) {
			errs.add("clusters", "key %q must match %s", name, namePattern)
		}
		cl := c.Clusters[name]
		if cl == nil {
			errs.add(p, "empty: bootstrap is required")
			continue
		}
		cl.dir = filepath.Dir(path)
		unset := func(field string, err error) { cl.unresolved = append(cl.unresolved, field+": "+err.Error()) }
		if b, err := expand(cl.Bootstrap, lookup); err != nil {
			unset(p+".bootstrap", err)
		} else {
			cl.Bootstrap, cl.Brokers = b, nil
			for _, h := range strings.Split(b, ",") {
				if h = strings.TrimSpace(h); h != "" {
					cl.Brokers = append(cl.Brokers, h)
				}
			}
			if len(cl.Brokers) == 0 {
				errs.add(p+".bootstrap", "at least one host:port is required")
			}
		}
		checkSecurity(errs, p+".security", cl.Security)
		endpoints := func(field string, vals []string, normalize bool) {
			for i := range vals {
				f := fmt.Sprintf("%s[%d]", field, i)
				v, err := expand(vals[i], lookup)
				if err != nil {
					unset(f, err)
					continue
				}
				if normalize {
					if v, err = MetricsURL(v); err != nil {
						errs.add(f, "%v", err)
						continue
					}
				}
				vals[i] = v
			}
		}
		endpoints(p+".metrics.prometheus", cl.Metrics.Prometheus, true)
		endpoints(p+".metrics.node", cl.Metrics.Node, true)
		endpoints(p+".metrics.jolokia", cl.Metrics.Jolokia, false)
		errs.oneOf(p+".placement.observer", cl.Placement.Observer, Enums["clusters.*.placement.observer"])
		errs.oneOf(p+".placement.generator", cl.Placement.Generator, Enums["clusters.*.placement.generator"])
		if v, err := expand(cl.NTPServer, lookup); err != nil {
			unset(p+".ntpServer", err)
		} else {
			cl.NTPServer = v
		}
	}
	for _, name := range c.clustersInUse() {
		if cl := c.Clusters[name]; cl != nil {
			*errs = append(*errs, cl.unresolved...)
		}
	}
}

// checkSecurity checks that the protocol and its blocks agree. Whether the password
// variable is set and the TLS files are readable is checked when a run connects.
func checkSecurity(errs *fieldErrors, p string, s Security) {
	errs.oneOf(p+".protocol", s.Protocol, Enums["clusters.*.security.protocol"])
	usesSASL := s.Protocol == "SASL_PLAINTEXT" || s.Protocol == "SASL_SSL"
	usesTLS := s.Protocol == "SSL" || s.Protocol == "SASL_SSL"
	switch {
	case usesSASL && s.SASL == nil:
		def := ""
		if s.Protocol == "SASL_SSL" {
			def = " (the default)"
		}
		errs.add(p+".sasl", "required with protocol %s%s; a cluster without SASL sets protocol PLAINTEXT or SSL", s.Protocol, def)
	case !usesSASL && s.SASL != nil:
		errs.add(p+".sasl", "set, but protocol %s doesn't use SASL (SASL_PLAINTEXT and SASL_SSL do)", s.Protocol)
	}
	if sa := s.SASL; sa != nil {
		errs.oneOf(p+".sasl.mechanism", sa.Mechanism, Enums["clusters.*.security.sasl.mechanism"])
		// PLAIN and SCRAM log in with a user and a password. The others are refused by
		// Unsupported.
		if sa.Mechanism == "PLAIN" || strings.HasPrefix(sa.Mechanism, "SCRAM-") {
			if sa.Username == "" {
				errs.add(p+".sasl.username", "required with %s", sa.Mechanism)
			}
			if sa.PasswordEnv == "" {
				errs.add(p+".sasl.passwordEnv", "required with %s: the env var that holds the password", sa.Mechanism)
			}
		}
	}
	if t := s.TLS; t != nil {
		if !usesTLS {
			errs.add(p+".tls", "set, but protocol %s doesn't use TLS (SSL and SASL_SSL do)", s.Protocol)
		}
		if (t.CertFile == "") != (t.KeyFile == "") {
			errs.add(p+".tls", "certFile and keyFile go together (a client certificate, for mTLS): set both or neither")
		}
	}
}

// clustersInUse are the target cluster and, when it differs, the source cluster.
func (c *Config) clustersInUse() []string {
	names := []string{c.Target.Cluster}
	if s := c.SourceCluster(); s != c.Target.Cluster {
		names = append(names, s)
	}
	return names
}

func (c *Config) checkTarget(errs *fieldErrors) {
	t := &c.Target
	if t.Cluster == "" {
		errs.add("target.cluster", "required")
	} else if _, ok := c.Clusters[t.Cluster]; !ok {
		errs.add("target.cluster", "%q is not a key in clusters", t.Cluster)
	}
	if len(t.AllowClusterIDs) == 0 {
		errs.add("target.allowClusterIds", "at least one cluster ID is required (the production guard)")
	}
	for i, id := range t.AllowClusterIDs {
		if strings.TrimSpace(id) == "" {
			errs.add(fmt.Sprintf("target.allowClusterIds[%d]", i), "empty")
		}
	}
	pr := t.Producer
	errs.oneOf("target.producer.acks", pr.Acks, Enums["target.producer.acks"])
	errs.oneOf("target.producer.compression", pr.Compression, Enums["target.producer.compression"])
	if *pr.Idempotent && pr.Acks != "all" && slices.Contains(Enums["target.producer.acks"], pr.Acks) {
		errs.add("target.producer.idempotent", "needs acks: all (Kafka refuses idempotence otherwise); set idempotent: false to use acks %s", pr.Acks)
	}
	if *pr.LingerMs < 0 {
		errs.add("target.producer.lingerMs", "%d is below the minimum of 0", *pr.LingerMs)
	}
	if *pr.BatchBytes < 1024 {
		errs.add("target.producer.batchBytes", "%d is below the minimum of 1024", *pr.BatchBytes)
	}
	errs.oneOf("target.timestamps", t.Timestamps, Enums["target.timestamps"])
	if *t.Consumers.Members < 0 {
		errs.add("target.consumers.members", "%d is below the minimum of 0", *t.Consumers.Members)
	}
	if *t.Consumers.CommitIntervalMs < 100 {
		errs.add("target.consumers.commitIntervalMs", "%d is below the minimum of 100", *t.Consumers.CommitIntervalMs)
	}
	seen := map[string]bool{}
	for i, g := range t.ObserveGroups {
		p := fmt.Sprintf("target.observeGroups[%d]", i)
		switch {
		case g == "":
			errs.add(p, "empty")
		case seen[g]:
			errs.add(p, "%q is listed twice", g)
		case strings.HasPrefix(g, OwnGroupPrefix):
			errs.add(p, "%q starts with %q, the prefix of Understudy's own groups", g, OwnGroupPrefix)
		}
		seen[g] = true
	}
}

func (c *Config) checkTests(errs *fieldErrors) {
	k := c.Tests.KeepUp
	if len(k.Multiples) == 0 {
		errs.add("tests.keepUp.multiples", "at least one multiple is required")
	}
	increasing := true
	for i, m := range k.Multiples {
		if p := fmt.Sprintf("tests.keepUp.multiples[%d]", i); errs.finite(p, m) && m <= 0 {
			errs.add(p, "%v must be greater than 0", m)
		}
		if i > 0 && m <= k.Multiples[i-1] {
			increasing = false
		}
	}
	if !increasing {
		errs.add("tests.keepUp.multiples", "must increase from step to step, got %v", k.Multiples)
	}
	switch c.Source.Mode {
	case "observe":
		if !slices.Equal(k.Multiples, []float64{1}) {
			errs.add("tests.keepUp.multiples", "observe mode can only measure the arriving load ([1]), got %v", k.Multiples)
		}
	}
	if *k.StepMinutes < 1 {
		errs.add("tests.keepUp.stepMinutes", "%d is below the minimum of 1", *k.StepMinutes)
	}
	if *k.WarmupMinutes < 0 {
		errs.add("tests.keepUp.warmupMinutes", "%d is below the minimum of 0", *k.WarmupMinutes)
	}
	// FM5-2: the warmup is a duration, and jitterMs is checked against it (CheckFit), so neither
	// can wrap.
	if int64(*k.WarmupMinutes) > MaxWarmupMinutes {
		errs.add("tests.keepUp.warmupMinutes", "%d is above the maximum of %d (the longest time Understudy can hold, %v)",
			*k.WarmupMinutes, MaxWarmupMinutes, time.Duration(math.MaxInt64))
	}
	if *k.RefineSteps < 0 {
		errs.add("tests.keepUp.refineSteps", "%d is below the minimum of 0", *k.RefineSteps)
	}
	if b := *c.Tests.CatchUp.BacklogMinutes; b < 1 {
		errs.add("tests.catchUp.backlogMinutes", "%d is below the minimum of 1", b)
	}
	if b := c.Tests.BrokerLoss.Broker; b != nil && *b < 0 {
		errs.add("tests.brokerLoss.broker", "%d is below the minimum of 0", *b)
	}
}

func (c *Config) clusterNames() []string {
	names := make([]string, 0, len(c.Clusters))
	for k := range c.Clusters {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}

// TargetCluster is the cluster that receives load (or, in observe mode, is measured).
func (c *Config) TargetCluster() *Cluster { return c.Clusters[c.Target.Cluster] }

// SourceCluster is the key of the cluster the source topics are read from: source.cluster,
// or target.cluster when that is left out.
func (c *Config) SourceCluster() string {
	if c.Source.Cluster != "" {
		return c.Source.Cluster
	}
	return c.Target.Cluster
}

// WithCluster points the test at another cluster in clusters (understudy run --cluster).
// The test identity doesn't change. A source left to default follows the target.
func (c *Config) WithCluster(name string) error {
	if _, ok := c.Clusters[name]; !ok {
		return fmt.Errorf("--cluster: %q is not a key in clusters %v", name, c.clusterNames())
	}
	c.Target.Cluster = name
	var errs fieldErrors
	for _, n := range c.clustersInUse() {
		if cl := c.Clusters[n]; cl != nil {
			errs = append(errs, cl.unresolved...)
		}
	}
	c.checkReplayIntoSource(&errs)
	if len(errs) > 0 {
		return fmt.Errorf("--cluster %s: %s", name, strings.Join(errs, "; "))
	}
	return nil
}

// TestNames are the tests understudy run takes by name.
var TestNames = []string{"keep-up", "catch-up", "no-loss", "broker-loss"}

// CheckTestNames refuses the first of names that isn't a test's.
func CheckTestNames(names []string) error {
	for _, n := range names {
		if !slices.Contains(TestNames, n) {
			return fmt.Errorf("unknown test %q: the tests are %s", n, strings.Join(TestNames, ", "))
		}
	}
	return nil
}

// WithTests turns on the named tests and the rest off, whatever the file says. Catch-up turns
// keep-up on: it needs its ladder. So does no-loss, except with broker-loss in mirror mode, whose
// 1x step gives it traffic to check. The flags are part of the test identity, so it changes with
// them. names have passed CheckTestNames.
func (c *Config) WithTests(names []string) {
	on := func(name string) *bool { b := slices.Contains(names, name); return &b }
	t := &c.Tests
	t.KeepUp.Enabled, t.CatchUp.Enabled, t.NoLoss.Enabled, t.BrokerLoss.Enabled = on("keep-up"), on("catch-up"), on("no-loss"), on("broker-loss")
	if *t.CatchUp.Enabled || *t.NoLoss.Enabled && !(*t.BrokerLoss.Enabled && c.Source.Mode == "mirror") {
		*t.KeepUp.Enabled = true
	}
}

// Names are the tests that are on, in the order a run does them. A flag that is absent (nil)
// isn't listed.
func (t Tests) Names() []string {
	var names []string
	for _, x := range []struct {
		name string
		on   *bool
	}{{"keep-up", t.KeepUp.Enabled}, {"catch-up", t.CatchUp.Enabled}, {"broker-loss", t.BrokerLoss.Enabled}, {"no-loss", t.NoLoss.Enabled}} {
		if x.on != nil && *x.on {
			names = append(names, x.name)
		}
	}
	return names
}

// KeepUpOn says whether keep-up runs. A config without the flag (nil) counts as on.
func (c *Config) KeepUpOn() bool { return c.Tests.KeepUp.Enabled == nil || *c.Tests.KeepUp.Enabled }

// Unsupported lists what the config asks for that this build can't run yet. Load accepts
// anything the schema allows, so the schema's own example loads; run and preflight refuse
// a config with anything listed here. Rules that depend on which tests are on belong here,
// not in Load, because WithTests changes that after it.
func (c *Config) Unsupported() []string {
	var u []string
	add := func(format string, a ...any) { u = append(u, fmt.Sprintf(format, a...)) }
	if c.Flink != nil {
		add("flink: not built yet")
	}
	if !*c.Tests.KeepUp.Enabled {
		noLadder := *c.Tests.BrokerLoss.Enabled && !*c.Tests.CatchUp.Enabled // no-loss or not
		wayOut := "name keep-up too, or, with no test named, set enabled: true"
		switch {
		case noLadder && c.Source.Mode == "mirror": // broker-loss checks the cluster at 1x itself
		case noLadder && c.Source.Mode == "shadow":
			add("tests.keepUp: disabled, and in shadow mode broker-loss needs its ladder: %s", wayOut)
		default:
			if c.Source.Mode == "mirror" { // only a file's flags get here: WithTests turns keep-up on
				wayOut = "set enabled: true, or turn catch-up off (it is on by default) and broker-loss on"
			}
			add("tests.keepUp: disabled, and its ladder can be left out only in mirror mode, for broker-loss by itself or with no-loss (no-loss by itself has no traffic to check; catch-up builds its backlog at the ladder's highest passing multiple): %s", wayOut)
		}
	}
	if c.replays() && *c.Tests.CatchUp.Enabled && *c.Target.Consumers.Members == 0 {
		add("tests.catchUp: needs Understudy's own consumer group, which target.consumers.members: 0 turns off: set members to 1 or more, or leave catch-up out (don't name it, or set enabled: false)")
	}
	if *c.Tests.CatchUp.Enabled && c.Source.Mode == "observe" {
		add("tests.catchUp: observe mode has no consumer group of Understudy's to stop: leave catch-up out (don't name it, or set enabled: false)")
	}
	if *c.Tests.BrokerLoss.Enabled && c.Source.Mode == "observe" {
		add("tests.brokerLoss: observe mode sends no load of Understudy's to measure during the event: leave broker-loss out (don't name it, or set enabled: false)")
	}
	switch {
	case !*c.Tests.NoLoss.Enabled:
	case c.Source.Mode == "observe":
		add("tests.noLoss: observe mode sends nothing to check: leave no-loss out (don't name it, or set enabled: false)")
	case c.Target.Producer.Acks == "0":
		add("tests.noLoss: target.producer.acks 0 returns no offsets to count by: leave no-loss out (don't name it, or set enabled: false)")
	}
	if c.Target.Timestamps == "source" {
		add("target.timestamps: source is not built yet")
	}
	for _, name := range c.clustersInUse() {
		cl, p := c.Clusters[name], "clusters."+name
		if cl == nil {
			continue
		}
		if sa := cl.Security.SASL; sa != nil && (sa.Mechanism == "OAUTHBEARER" || sa.Mechanism == "GSSAPI") {
			add("%s.security.sasl.mechanism: %s is not built yet (PLAIN and SCRAM are; the schema has no token or keytab fields)", p, sa.Mechanism)
		}
		// Only the target's broker metrics are scraped, so a source that can't serve them
		// (Confluent Cloud, MSK) is fine. A source that is also the target still needs them.
		if name == c.Target.Cluster && len(cl.Metrics.Prometheus) == 0 {
			add("%s.metrics.prometheus: running without broker metrics is not built yet (capacity is judged from them)", p)
		}
		if len(cl.Metrics.Jolokia) > 0 {
			add("%s.metrics.jolokia: not built yet", p)
		}
	}
	if slices.Contains(c.Output.Formats, "html") {
		add("output.formats: html is not built yet (md, json and csv are)")
	}
	return u
}

// Hash is the test identity: the SHA-256 of the canonical JSON of everything except
// where the test runs. Left out: clusters, source.cluster, target.cluster,
// target.allowClusterIds, target.observeGroups (they only watch), flink.rest,
// flink.tokenEnv and output. source.conditions with no jitter, no events and the mode's own
// loop change no step, so they hash as left out (FM5-5).
func (c *Config) Hash() string {
	id := *c
	if cd := c.Source.Conditions; cd != nil && cd.JitterMs == 0 && len(cd.Events) == 0 && *cd.Loop == (c.Source.Mode == "mirror") { // Load sets Loop
		id.Source.Conditions = nil
	}
	id.Clusters = nil
	id.Source.Cluster = ""
	id.Target.Cluster = ""
	id.Target.AllowClusterIDs = nil
	id.Target.ObserveGroups = nil
	if c.Flink != nil {
		f := *c.Flink
		f.REST, f.TokenEnv = "", ""
		id.Flink = &f
	}
	id.Output = Output{}
	return canonicalHash(&id)
}

// Hash identifies the resolved connection settings (after ${VAR} expansion).
func (cl *Cluster) Hash() string { return canonicalHash(cl) }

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
	b, err := json.Marshal(v) // struct field order is fixed and map keys are sorted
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

// MetricsURL turns host:port into http://host:port/metrics and keeps http(s) URLs.
func MetricsURL(s string) (string, error) {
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

// finite refuses NaN and ±Inf (FM5-4), which every range check lets through one way or another
// and Hash's JSON can't hold, and reports whether v is a number the range checks can judge.
func (e *fieldErrors) finite(field string, v float64) bool {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		e.add(field, "%v is not a finite number", v)
		return false
	}
	return true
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
