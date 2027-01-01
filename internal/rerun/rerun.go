// Package rerun repeats a mirror run's recorded window (understudy rerun <dir>, M6 6.2): it
// reads the results folder's run.json, refuses what can't be repeated exactly, and overlays
// the recorded test on the current config for run.Execute.
package rerun

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// reader is how rerun reads a results folder: schema 13, the first with the topic IDs, or 14 (D2).
var reader = report.Reader{Cmd: "rerun", Verb: "rerun", Schemas: []int{13, 14},
	Older: "which first records the source topic IDs a rerun checks"}

// Plan is a rerun ready for run.Execute: the original's run.json and the config that repeats it.
type Plan struct {
	Of         *run.Result    // the original's run.json, as read
	SHA256     string         // hex SHA-256 of the original run.json's bytes
	Config     *config.Config // the recorded test on the current config, pointed at the target
	ConfigPath string         // the current config file (-c)
}

// Prepare reads dir/run.json and refuses a run that can't be repeated exactly (D2, D3). It
// then loads the current config at configPath, overlays the recorded test, pins the source
// to the recorded one, and points the result at cluster, or at the recorded cluster when
// cluster is "" (D4, R10).
func Prepare(dir, configPath, cluster string, lookup func(string) (string, bool)) (*Plan, error) {
	dir = report.Follow(dir)
	r, err := reader.Load(dir)
	if err != nil {
		return nil, err
	}
	p := filepath.Join(dir, "run.json")

	// The file alone, before any connection (R5).
	if r.Config == nil {
		return nil, fmt.Errorf("%s: has no config: it was likely edited by hand", p)
	}
	switch m := r.Config.Source.Mode; {
	case m == "observe":
		return nil, fmt.Errorf("%s: an observe run's load came from outside Understudy; there is nothing to repeat", p)
	case m == "shadow":
		return nil, fmt.Errorf("%s: a shadow run read a live tail; it has no recorded window", p)
	case m != "mirror":
		return nil, fmt.Errorf("%s: source.mode is %q, and a rerun repeats a mirror run: it was likely edited by hand", p, m)
	}
	rp := r.Replay
	if rp == nil || len(rp.WindowOffsets) == 0 {
		return nil, fmt.Errorf("%s: has no recorded window (replay.window_offsets): the run stopped in preflight before reading it", p)
	}
	// No run records these, and one that ends before it starts would be skipped without a word.
	for _, tp := range slices.Sorted(maps.Keys(rp.WindowOffsets)) {
		for _, n := range slices.Sorted(maps.Keys(rp.WindowOffsets[tp])) {
			if rg := rp.WindowOffsets[tp][n]; rg.Start < 0 || rg.End < rg.Start {
				return nil, fmt.Errorf("%s: window_offsets hold offsets [%d, %d) for %s[%d]: it was likely edited by hand", p, rg.Start, rg.End, tp, n)
			}
		}
	}
	if rp.WindowRecords != rp.WindowOffsets.Offsets() {
		return nil, fmt.Errorf("%s: window_records is %d, but window_offsets hold %d: it was likely edited by hand", p, rp.WindowRecords, rp.WindowOffsets.Offsets())
	}
	// A missing ID would reach preflight as "", and be refused there as a topic created again.
	for _, tp := range r.Config.Source.Topics {
		if rp.SourceTopicIDs[tp.Name] == "" {
			return nil, fmt.Errorf("%s: has no source topic ID for %s (replay.source_topic_ids): it was likely edited by hand", p, tp.Name)
		}
	}
	// Preflight draws a new seed for 0 (R9).
	if cd := r.Config.KeepUpConditions(); r.Config.KeepUpOn() && cd != nil && cd.JitterMs > 0 {
		if k := r.KeepUp; k == nil || k.Seed == nil || *k.Seed == 0 {
			return nil, fmt.Errorf("%s: source.conditions.jitterMs is %d, but the run stopped before keep-up recorded its seed (keep_up.seed): its jitter can't be repeated", p, cd.JitterMs)
		}
	}
	// The engine's rerun notes print a hash's first 12 characters.
	for _, h := range []struct{ field, v string }{{"test_hash", r.TestHash}, {"cluster_hash", r.ClusterHash}} {
		if len(h.v) != 64 || strings.Trim(h.v, "0123456789abcdef") != "" {
			return nil, fmt.Errorf("%s: %s is %q, not a SHA-256 in lowercase hex: it was likely edited by hand", p, h.field, h.v)
		}
	}

	cur, err := config.Load(configPath, lookup)
	if err != nil {
		return nil, err
	}
	keys := slices.Sorted(maps.Keys(cur.Clusters))
	src := rp.SourceCluster
	if _, ok := cur.Clusters[src]; !ok {
		return nil, fmt.Errorf("%s: the recorded source cluster %q is not a key in clusters %v: a rerun reads the recorded window from the cluster that holds it", configPath, src, keys)
	}
	target := cmp.Or(cluster, r.Cluster)
	if _, ok := cur.Clusters[target]; !ok {
		if cluster != "" {
			return nil, fmt.Errorf("%s: --cluster: %q is not a key in clusters %v", configPath, target, keys)
		}
		return nil, fmt.Errorf("%s: the recorded cluster %q is not a key in clusters %v: give --cluster", configPath, target, keys)
	}
	ov := overlay(r.Config, cur, src, target)
	switch h, err := safeHash(ov); {
	case err != nil:
		return nil, fmt.Errorf("%s: %w", p, err)
	case h != r.TestHash:
		return nil, fmt.Errorf("%s: the recorded test hashes to %s with this build; the folder says %s", p, h, r.TestHash)
	}
	// The pinned source is now in use: WithCluster checks its variables and replay-into-source (B5).
	if err := ov.WithCluster(target); err != nil {
		return nil, fmt.Errorf("%s: %w", configPath, err)
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	return &Plan{Of: r, SHA256: hex.EncodeToString(sum[:]), Config: ov, ConfigPath: configPath}, nil
}

// Options is o with the plan's config, the recorded seed and timing, and the recorded window
// as Rerun (D6, R8, R9). o's other fields are kept: the caller's version, output, prompt,
// confirmations, and Timing.Baseline and LeaveWait.
func (p *Plan) Options(o run.Options) run.Options {
	r := p.Of
	o.Config, o.ConfigPath = p.Config, p.ConfigPath
	o.Seed = 0
	if k := r.KeepUp; k != nil {
		if k.Seed != nil {
			o.Seed = *k.Seed
		}
		o.Timing.Warmup, o.Timing.Step = seconds(k.WarmupSeconds), seconds(k.StepSeconds)
	}
	o.Rerun = &run.Rerun{Of: run.RerunOf{RunID: r.RunID, RunJSONSHA256: p.SHA256}, Cluster: r.Cluster, ClusterHash: r.ClusterHash, Replay: r.Replay, RecordsOnly: recordsOnly(r)}
	return o
}

// recordsOnly is whether r was judged by counts of records only: it is older than schema 14, or a
// keep-up step of it has no volume, as under a schema 14 build from before the byte rules.
func recordsOnly(r *run.Result) bool {
	return r.SchemaVersion < 14 || r.KeepUp != nil && slices.ContainsFunc(r.KeepUp.Steps, func(s run.Step) bool { return s.Volume == nil })
}

// overlay is the rerun's config (Approach 1): rec's test, with every field Config.Hash
// leaves out taken from cur, source.cluster pinned to src and target.cluster set to tgt.
// TestOverlayTakesEachFieldFromOneSide pins the split field by field.
func overlay(rec, cur *config.Config, src, tgt string) *config.Config {
	ov := *rec
	ov.Clusters = cur.Clusters
	ov.Target.AllowClusterIDs = cur.Target.AllowClusterIDs
	ov.Target.ObserveGroups = cur.Target.ObserveGroups
	ov.Output = cur.Output
	if rec.Flink != nil {
		f := *rec.Flink
		var cf config.Flink // cur's, or none
		if cur.Flink != nil {
			cf = *cur.Flink
		}
		f.REST, f.TokenEnv = cf.REST, cf.TokenEnv
		ov.Flink = &f
	}
	// Config and ConfigPath are json:"-", so never recorded. Mirror has no generator.
	if rg, cg := rec.Source.Generator, cur.Source.Generator; rg != nil && cg != nil {
		g := *rg
		g.Config, g.ConfigPath = cg.Config, cg.ConfigPath
		ov.Source.Generator = &g
	}
	ov.Source.Cluster = src
	ov.Target.Cluster = tgt
	return &ov
}

// safeHash is c.Hash() under a recover: a hand-edited config can panic it (B12).
func safeHash(c *config.Config) (h string, err error) {
	defer func() {
		if v := recover(); v != nil {
			h, err = "", fmt.Errorf("its config can't be hashed (%v): it was likely edited by hand", v)
		}
	}()
	return c.Hash(), nil
}

// seconds is a recorded number of seconds as a Duration, rounded to the nanosecond (R8).
func seconds(s float64) time.Duration {
	return time.Duration(math.Round(s * 1e9))
}
