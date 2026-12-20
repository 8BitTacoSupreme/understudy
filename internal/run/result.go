package run

import (
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/clock"
	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/fingerprint"
	"github.com/8BitTacoSupreme/understudy/internal/hostload"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// ResultSchemaVersion is the version of run.json. 2: one understudy.yaml (config,
// cluster) replaces M1's test and target files. 3: a step's send delay and time to ack
// (send.delay, send.ack) are distributions of every send and ack in its window, with p90;
// they were the worst one-second p99 and max. E2E has p90 too. 4: no_loss.
// 5: a step's host (steps[].host: load1, understudy_cores, cpus) and send.throttled_ms,
// a {v, ok, why} value in ms, not ok under acks=0. 6: consumer (mirror mode: Understudy's
// own consumer group, {group, members, commit_interval_ms}, group "" when off), each
// sampled group's committed lag in the time series (source group:<name>, lag_records),
// steps[].consumer (the own group's lag growth, last sample, allowance, throttle and
// rebalances in the window), and observed_groups per step (mirror) or for the window
// (observe). 7: catch_up (mirror mode: catch-up's status, verdict, phases, backlog and
// drain).
const ResultSchemaVersion = 7

// Result is everything a run produced. It is written as run.json, and every other output
// file is derived from it.
type Result struct {
	SchemaVersion int    `json:"schema_version"`
	RunID         string `json:"run_id"`
	// Status: complete, aborted (signal; window is partial or absent), or failed.
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`

	Tool       Tool           `json:"tool"`
	Config     *config.Config `json:"config"`
	ConfigPath string         `json:"config_path"`
	// TestHash is the test identity (config.Config.Hash): equal hashes mean the same test,
	// whatever cluster it ran against.
	TestHash string `json:"test_hash"`
	// Cluster is the key of the cluster the run used; ClusterHash identifies its resolved
	// connection settings.
	Cluster     string `json:"cluster"`
	ClusterHash string `json:"cluster_hash"`

	Started     time.Time `json:"started"`
	WindowStart time.Time `json:"window_start"`
	WindowEnd   time.Time `json:"window_end"`
	Finished    time.Time `json:"finished"`

	Preflight Preflight         `json:"preflight"`
	E2E       E2E               `json:"e2e"`
	Brokers   []EndpointBroker  `json:"brokers"`
	Nodes     []EndpointNode    `json:"nodes"`
	Reconcile Reconciliation    `json:"reconciliation"`
	Tunings   []kadmin.Tuning   `json:"tunings"`
	Series    []Point           `json:"timeseries"`
	Notes     []string          `json:"notes"`
	Generator map[string]string `json:"generator_config,omitempty"`
	// Mirror mode: the keep-up ladder and what the replay read and wrote. In mirror mode the
	// run-level window fields above (E2E window, Brokers, Nodes, Reconcile) stay empty; each
	// step has its own.
	KeepUp  *KeepUp     `json:"keep_up,omitempty"`
	CatchUp *CatchUp    `json:"catch_up,omitempty"`
	NoLoss  *NoLoss     `json:"no_loss,omitempty"`
	Replay  *ReplayInfo `json:"replay,omitempty"`
	// Consumer is Understudy's own consumer group (mirror mode).
	Consumer *ConsumerInfo `json:"consumer,omitempty"`
	// ObservedGroups are the groups in target.observeGroups over the window phase (observe
	// mode; mirror mode reports them per step), reported, never judged.
	ObservedGroups []ObservedGroup `json:"observed_groups,omitempty"`
}

// ObservedGroup is one group in target.observeGroups over a window: its committed lag's
// growth in records per minute and its last lag sample.
type ObservedGroup struct {
	Group           string       `json:"group"`
	LagGrowthPerMin window.Value `json:"lag_growth_per_min"`
	LagLast         window.Value `json:"lag_last"`
}

// ConsumerInfo is Understudy's own consumer group as the run set it up. Group is "" when
// it is off (target.consumers.members: 0).
type ConsumerInfo struct {
	Group            string `json:"group"`
	Members          int    `json:"members"`
	CommitIntervalMs int    `json:"commit_interval_ms"`
}

// Verdicts is the README's verdict block: one line per test that ran, in the order
// keep-up, catch-up, broker-loss, no-loss. Observe mode judges nothing, so it has none.
func (r *Result) Verdicts() []string {
	var v []string
	if r.KeepUp != nil {
		v = append(v, r.KeepUp.Verdict)
	}
	if r.CatchUp != nil {
		v = append(v, r.CatchUp.Verdict)
	}
	if r.NoLoss != nil {
		v = append(v, r.NoLoss.Verdict)
	}
	return v
}

// Tool identifies the binary.
type Tool struct {
	Version string `json:"version"`
	Go      string `json:"go"`
	GOOS    string `json:"goos"`
	GOARCH  string `json:"goarch"`
}

// Check is one preflight result.
type Check struct {
	Name   string `json:"name"`
	Status string `json:"status"` // pass | warn | fail
	Detail string `json:"detail"`
}

// Preflight is what was checked before the clock started.
type Preflight struct {
	Checks     []Check               `json:"checks"`
	Cluster    *kadmin.Cluster       `json:"cluster"`
	RTTFloorMs map[int32]float64     `json:"rtt_floor_ms"`
	NTP        clock.NTP             `json:"ntp"`
	Observer   fingerprint.Observer  `json:"observer"`
	Isolation  fingerprint.Isolation `json:"isolation"`
	JMXBroker  map[string]string     `json:"jmx_endpoint_broker"` // endpoint -> broker id
	Clock      clock.E2E             `json:"clock_preflight"`
	// BrokerMetrics lists, per jmx endpoint, which broker series were found and which
	// were missing (their panels are empty; a missing metric never fails the run).
	BrokerMetrics []MetricCoverage `json:"broker_metrics"`
}

// MetricCoverage is one jmx endpoint's found and missing broker series.
type MetricCoverage struct {
	Endpoint string   `json:"endpoint"`
	Found    []string `json:"found"`
	Missing  []string `json:"missing"`
}

// E2E is the passive consumer's window, with what its clock allows it to claim.
type E2E struct {
	Window consume.Summary `json:"window"`
	Clock  clock.E2E       `json:"clock"`
	// MinRTTFloorMs is the smallest broker RTT floor, used by the in-band check.
	MinRTTFloorMs float64 `json:"min_rtt_floor_ms"`
	// Seconds is the number of whole observer seconds summarized, and RecordsPerSec is
	// Window.Records over exactly those seconds.
	Seconds       int64        `json:"seconds"`
	RecordsPerSec window.Value `json:"records_per_sec"`
}

// Gap is a failed scrape.
type Gap struct {
	At  time.Time `json:"at"`
	Err string    `json:"err"`
}

// Coverage is how many window scrapes of an endpoint succeeded.
type Coverage struct {
	Attempted int   `json:"attempted"`
	OK        int   `json:"ok"`
	Gaps      []Gap `json:"gaps,omitempty"`
}

// EndpointBroker is one jmx_exporter endpoint's window.
type EndpointBroker struct {
	Endpoint string        `json:"endpoint"`
	Coverage Coverage      `json:"coverage"`
	Window   window.Broker `json:"window"`
}

// EndpointNode is one node_exporter endpoint's window.
type EndpointNode struct {
	Endpoint string      `json:"endpoint"`
	Coverage Coverage    `json:"coverage"`
	Window   window.Node `json:"window"`
}

// Reconciliation cross-checks the observer against the brokers: bytes the observer read
// from the target topics against the brokers' BytesInPerSec for them. Independent
// sources: one is the consumer's own byte count, the other the broker's JMX meter.
type Reconciliation struct {
	ObserverBytesPerSec window.Value `json:"observer_bytes_per_sec"`
	BrokerBytesPerSec   window.Value `json:"broker_bytes_per_sec"`
	DiffPct             window.Value `json:"diff_pct"`
	// OK: within ±2% (plan, Verification 3).
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// Point is one long-format time series value.
type Point struct {
	Unix   float64 `json:"unix"`
	Phase  string  `json:"phase"`  // warmup | window
	Source string  `json:"source"` // observer | broker:<id> | node:<name>
	Metric string  `json:"metric"`
	Value  float64 `json:"value"`
}

// tick is one round of scrapes, one snapshot per endpoint in endpoint order.
type tick struct {
	At    time.Time
	Phase string
	Snaps []*scrape.Snapshot
	Lag   map[string]lagSample // committed lag of each sampled group, by group name; nil when none are sampled
	Host  hostload.Sample      // this process's CPU and the host's load when the tick's scrapes began
}
