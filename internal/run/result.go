package run

import (
	"fmt"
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
// drain). 8: broker_loss (mirror mode: broker-loss's status, verdict, the event's times,
// recovery, latency and sends). 9: steps[].group_e2e (mirror mode: Understudy's own group's
// E2E in each keep-up step's window, beside the observer's, with missed: records acked during
// the step and not fetched by the group by the step's end; reported, never judged). 10:
// keep_up.seed (the jitter seed, when source.conditions.jitterMs > 0) and steps[].events (each
// source.conditions event as it ran in that keep-up step: kind, start, end, and the records it
// held or sent). 11: replay.mode (mirror or shadow); in shadow, replay.rack, replay.quota_percent
// and replay.arrival_per_sec (preflight's 10 s sample of the source topics' arrival rate), with
// replay.window_offsets and replay.window_records left out (mirror only); and steps[].tail
// (shadow: the tail's lag behind the source at the window's start and end, the records that
// arrived in it, the seconds any partition was paused at its memory share or by its fetch cap,
// and the throttle time the source's brokers returned to it). 12: observer (the observer
// consumer's settings as the run used them, client.id included), generator_file
// (source.generator.config as the file wrote it), replay.reader's client.id, replay.producer's
// retries and consumer.max_held (the group join's cap, when the group is on): every fact the
// outputs state is in run.json, so understudy report rebuilds them from it. 13: rerun_of (a
// rerun's: the run_id of the run it repeats and the SHA-256 of that run's run.json) and
// replay.source_topic_ids (mirror: each source topic's ID at preflight, which understudy rerun
// checks before it reads the recorded offsets again). 14: replay.too_large (the whole run's) and
// steps[].send.too_large (a window's): the records that target.producer.batchBytes can't hold,
// which are never sent, and the batchBytes that the largest needs; steps[].volume (a step's
// records and their bytes by how far they got, its busiest second's bytes and its record sizes);
// and steps[].send.behind_ms, behind_topic and one_size (how far behind its schedule a partition
// was at the window's end, the source topic it was on, and whether all records had one size). One
// number covers them all: a part that a build doesn't write yet is absent, and so not measured.
const ResultSchemaVersion = 14

// RerunOf is the run a rerun repeats (understudy rerun, schema 13): its run_id and the
// SHA-256 of its run.json's bytes as the rerun read them.
type RerunOf struct {
	RunID         string `json:"run_id"`
	RunJSONSHA256 string `json:"run_json_sha256"`
}

// Result is everything a run produced. It is written as run.json, and every other output
// file is derived from it.
type Result struct {
	SchemaVersion int    `json:"schema_version"`
	RunID         string `json:"run_id"`
	// Status: complete, aborted (signal; window is partial or absent), or failed.
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
	// RerunOf is the run this one repeats; nil, and omitted, on a run.
	RerunOf *RerunOf `json:"rerun_of,omitempty"`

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

	Preflight Preflight        `json:"preflight"`
	E2E       E2E              `json:"e2e"`
	Brokers   []EndpointBroker `json:"brokers"`
	Nodes     []EndpointNode   `json:"nodes"`
	Reconcile Reconciliation   `json:"reconciliation"`
	Tunings   []kadmin.Tuning  `json:"tunings"`
	// Observer is the observer consumer's settings as the run used them: consume.Settings at
	// run time, client.id included, and in a replay the limit of a fetch. Every mode and status
	// writes it; tunings.csv reads it.
	Observer  map[string]string `json:"observer"`
	Series    []Point           `json:"timeseries"`
	Notes     []string          `json:"notes"`
	Generator map[string]string `json:"generator_config,omitempty"`
	// GeneratorFile is source.generator.config exactly as the config file wrote it (observe
	// mode). Generator.Config stays json:"-": the path isn't part of the test hash.
	GeneratorFile string `json:"generator_file,omitempty"`
	// Mirror mode: the keep-up ladder and what the replay read and wrote. In mirror mode the
	// run-level window fields above (E2E window, Brokers, Nodes, Reconcile) stay empty; each
	// step has its own. Without a ladder, broker-loss fills them, and ObservedGroups, with its
	// baseline minute.
	KeepUp  *KeepUp  `json:"keep_up,omitempty"`
	CatchUp *CatchUp `json:"catch_up,omitempty"`
	// BrokerLoss is the broker-loss test (mirror mode, after catch-up, or with no ladder before it).
	BrokerLoss *BrokerLoss `json:"broker_loss,omitempty"`
	NoLoss     *NoLoss     `json:"no_loss,omitempty"`
	Replay     *ReplayInfo `json:"replay,omitempty"`
	// Consumer is Understudy's own consumer group (mirror mode).
	Consumer *ConsumerInfo `json:"consumer,omitempty"`
	// ObservedGroups are the groups in target.observeGroups over the window phase (observe mode)
	// or, without a ladder, broker-loss's baseline minute (a ladder reports them per step),
	// reported, never judged.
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
	// MaxHeld is the cap on what the group's join holds (replay.MaxGroupHeld) when the group
	// is on; 0, and omitted, when it is off.
	MaxHeld int `json:"max_held,omitempty"`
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
	if r.BrokerLoss != nil {
		v = append(v, r.BrokerLoss.Verdict)
	}
	if r.NoLoss != nil {
		v = append(v, r.NoLoss.Verdict)
	}
	return v
}

// BrokerLoss is the broker-loss test's result: an operator restarts one broker, Understudy
// times the leave to full ISR on the replayAs topics and judges latency and failed sends over
// the event. Status: pass | degraded | fail | inconclusive | not run.
type BrokerLoss struct {
	Status  string   `json:"status"`
	Verdict string   `json:"verdict"`
	Reasons []string `json:"reasons,omitempty"`

	// Broker is tests.brokerLoss.broker (null: any); LeftBroker is the broker that left (null
	// when none did).
	Broker      *int32 `json:"broker"`
	LeftBroker  *int32 `json:"left_broker"`
	ConfirmedBy string `json:"confirmed_by"` // prompt | flag

	BaselineStarted time.Time `json:"baseline_started,omitzero"`
	ConfirmedAt     time.Time `json:"confirmed_at,omitzero"`
	// IsrDroppedAt is the first poll the broker was out of every ISR it replicates, when that
	// came before the broker list dropped it; null if none.
	IsrDroppedAt *time.Time `json:"isr_dropped_at"`
	DetectedAt   time.Time  `json:"detected_at,omitzero"`
	// LeftAt is the clock start: IsrDroppedAt when set, else DetectedAt.
	LeftAt      time.Time `json:"left_at,omitzero"`
	ReturnedAt  time.Time `json:"returned_at,omitzero"`
	IsrFullAt   time.Time `json:"isr_full_at,omitzero"`
	TailStarted time.Time `json:"tail_started,omitzero"`
	EndedAt     time.Time `json:"ended_at,omitzero"`

	RecoverySeconds          *float64 `json:"recovery_seconds"` // IsrFullAt - LeftAt; null if not reached
	OutSeconds               *float64 `json:"out_seconds"`      // ReturnedAt - DetectedAt; null if not reached
	LimitSeconds             float64  `json:"limit_seconds"`
	RecoveryThresholdSeconds float64  `json:"recovery_threshold_seconds"`

	BaselineP99Ms        window.Value `json:"baseline_p99_ms"`
	PeakP99Ms            window.Value `json:"peak_p99_ms"`
	P99ThresholdMs       float64      `json:"p99_threshold_ms"`
	SecondsOverP99       int          `json:"seconds_over_p99"`
	LongestNoReadSeconds int          `json:"longest_no_read_seconds"`

	Sends BrokerLossSends `json:"sends"`

	PartitionsShort int `json:"partitions_short"` // replayAs partitions without a full ISR at the end
	// UrpPeak is the highest per-tick sum over brokers of the scraped UnderReplicatedPartitions
	// in the event; null when no tick has it.
	UrpPeak               *float64 `json:"urp_peak"`
	PollIntervalMs        int      `json:"poll_interval_ms"`
	PollErrors            int      `json:"poll_errors"`
	LongestPollGapSeconds float64  `json:"longest_poll_gap_seconds"`
	OtherBrokersLeft      []int32  `json:"other_brokers_left"`

	Host window.HostWindow `json:"host"`
}

// BrokerLossSends is the event window's sends. Behind is whether Understudy itself fell
// behind its schedule, and BehindWhy says why.
type BrokerLossSends struct {
	Scheduled  int64  `json:"scheduled"`
	Sent       int64  `json:"sent"`
	Acked      int64  `json:"acked"`
	Failed     int64  `json:"failed"`
	FirstError string `json:"first_error,omitempty"`
	Behind     bool   `json:"behind"`
	BehindWhy  string `json:"behind_why,omitempty"`
}

// noLossBrokerNote is the note no-loss carries when broker-loss left a watched broker that
// never came back: "" otherwise.
func noLossBrokerNote(bl *BrokerLoss) string {
	if bl == nil || bl.LeftBroker == nil || !bl.ReturnedAt.IsZero() {
		return ""
	}
	return fmt.Sprintf("No-loss ran after broker-loss with broker %d still out of the cluster: a record it held that is unread at the deadline is inconclusive, not lost.", *bl.LeftBroker)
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
