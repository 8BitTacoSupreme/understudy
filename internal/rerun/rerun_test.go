package rerun

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// recordedYAML is the original run's config: a mirror test of orders with jitter and a
// pause, on cluster lab, with a second cluster lab2 to rerun against.
const recordedYAML = `version: 1
name: rr
source:
  mode: mirror
  topics:
    - name: orders
      replayAs: orders-replay
  window:
    from: "2026-12-26T10:00:00Z"
    to: "2026-12-26T10:00:10Z"
  conditions:
    jitterMs: 20
    events:
      - at: 8s
        pause: 3s
clusters:
  lab:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
    production: false
    placement:
      observer: same-host
  lab2:
    bootstrap: localhost:19092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
    production: false
    placement:
      observer: same-host
target:
  cluster: lab
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
tests:
  keepUp:
    multiples: [1, 2]
    stepMinutes: 1
    warmupMinutes: 1
  catchUp:
    enabled: false
`

// labBlock is recordedYAML's cluster lab, for a current file without it.
const labBlock = `  lab:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
    production: false
    placement:
      observer: same-host
`

const labID = "MkU3OEVBNTcwNTJENDM2Qk"

func ptr[T any](v T) *T { return &v }

// current writes body as understudy.yaml in a fresh folder and returns its path.
func current(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// recordedWith is recordedYAML with each old, new pair of edits replaced. Each old must occur
// exactly once, so an edit that matches nothing fails the test rather than test nothing.
func recordedWith(t *testing.T, edits ...string) string {
	t.Helper()
	if len(edits)%2 != 0 {
		t.Fatalf("recordedWith takes old, new pairs; got %d strings", len(edits))
	}
	s := recordedYAML
	for i := 0; i < len(edits); i += 2 {
		if n := strings.Count(s, edits[i]); n != 1 {
			t.Fatalf("recordedYAML holds %q %d times, want once", edits[i], n)
		}
		s = strings.Replace(s, edits[i], edits[i+1], 1)
	}
	return s
}

// recorded is the original run's run.json: a mirror run of recordedYAML on lab, confirmed by
// flag, with Task 3's window (130 records) and a recorded seed.
func recorded(t *testing.T) *run.Result {
	t.Helper()
	path := current(t, recordedYAML)
	cfg, err := config.Load(path, nil)
	if err != nil {
		t.Fatalf("Load must accept recordedYAML: %v", err)
	}
	return &run.Result{
		SchemaVersion: run.ResultSchemaVersion, RunID: "20261226T100500Z-rr-lab", Status: "complete",
		Config: cfg, ConfigPath: path, TestHash: cfg.Hash(), Cluster: "lab", ClusterHash: cfg.TargetCluster().Hash(),
		Replay: &run.ReplayInfo{
			Mode: "mirror", SourceCluster: "lab", SourceClusterID: labID, TargetClusterID: labID, SameCluster: true,
			Production: true, ConfirmedBy: "flag",
			Routes:         []replay.Route{{Source: "orders", Target: "orders-replay", SourcePartitions: 3, TargetPartitions: 3, KeepPartition: true}},
			WindowOffsets:  replay.Ranges{"orders": {0: {Start: 100, End: 200}, 1: {Start: 40, End: 40}, 2: {Start: 0, End: 30}}},
			WindowRecords:  130,
			SourceTopicIDs: map[string]string{"orders": "q7Lb3kKZTq2bWlvqVYcWYQ=="},
		},
		KeepUp: &run.KeepUp{WarmupSeconds: 5, StepSeconds: 20, Seed: ptr(uint64(424242))},
	}
}

// folder writes r as run.json in a fresh folder, as run's writer does, and returns the folder.
func folder(t *testing.T, r *run.Result) string {
	t.Helper()
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "run.json"), append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// prepare is Prepare with lookup nil and a panic reported as a failure, so a guard taken out
// fails on an assertion rather than crash the test binary.
func prepare(t *testing.T, dir, cfg, cluster string) (p *Plan, err error) {
	t.Helper()
	defer func() {
		if v := recover(); v != nil {
			t.Fatalf("Prepare(%s, %s, %q) panicked: %v", dir, cfg, cluster, v)
		}
	}()
	return Prepare(dir, cfg, cluster, nil)
}

// fileSHA256 is the hex SHA-256 of the file at p.
func fileSHA256(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// fill sets every exported leaf v holds from tag, so two fills with different tags differ at
// every leaf: strings fmt.Sprint(tag), numbers tag, bools tag == 1; pointers are allocated,
// slices get one element and maps one entry keyed fmt.Sprint(tag), each filled.
func fill(v reflect.Value, tag int) {
	switch v.Kind() {
	case reflect.String:
		v.SetString(fmt.Sprint(tag))
	case reflect.Int:
		v.SetInt(int64(tag))
	case reflect.Float64:
		v.SetFloat(float64(tag))
	case reflect.Bool:
		v.SetBool(tag == 1)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), tag)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(v.Index(0), tag)
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		e := reflect.New(v.Type().Elem()).Elem()
		fill(e, tag)
		v.SetMapIndex(reflect.ValueOf(fmt.Sprint(tag)).Convert(v.Type().Key()), e)
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				fill(v.Field(i), tag)
			}
		}
	default:
		panic(fmt.Sprintf("fill has no rule for %s: give it one", v.Type()))
	}
}

// leaves are the paths, by field name, of t's exported fields: it walks into structs and
// pointers to structs, and every other field is a leaf.
func leaves(t reflect.Type) [][]string {
	var out [][]string
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		ft := f.Type
		if ft.Kind() == reflect.Pointer && ft.Elem().Kind() == reflect.Struct {
			ft = ft.Elem()
		}
		if ft.Kind() != reflect.Struct {
			out = append(out, []string{f.Name})
			continue
		}
		for _, p := range leaves(ft) {
			out = append(out, append([]string{f.Name}, p...))
		}
	}
	return out
}

// Every field Config.Hash covers comes from the record and every field it leaves out from the
// current config, except the two cluster keys, which the rerun sets (R12). Covered is decided
// by Hash itself, so a field added to Config, or a change to what Hash leaves out, fails here
// until overlay makes a choice for it.
func TestOverlayTakesEachFieldFromOneSide(t *testing.T) {
	filled := func(tag int) *config.Config {
		c := &config.Config{}
		fill(reflect.ValueOf(c).Elem(), tag)
		return c
	}
	// at is the field at path p, through pointers; invalid when a pointer on the way is nil.
	at := func(c *config.Config, p []string) reflect.Value {
		v := reflect.ValueOf(c).Elem()
		for _, name := range p {
			if v.Kind() == reflect.Pointer {
				if v.IsNil() {
					return reflect.Value{}
				}
				v = v.Elem()
			}
			v = v.FieldByName(name)
		}
		return v
	}

	paths := leaves(reflect.TypeOf(config.Config{}))
	t.Logf("%d leaves", len(paths))
	if len(paths) < 45 {
		t.Fatalf("leaves found %d fields, want at least 45: the walk skipped a subtree", len(paths))
	}
	base := filled(1).Hash()
	covered := map[string]bool{}
	var uncovered []string
	for _, p := range paths {
		alt := filled(1)
		at(alt, p).Set(at(filled(3), p))
		name := strings.Join(p, ".")
		covered[name] = alt.Hash() != base
		if !covered[name] {
			uncovered = append(uncovered, name)
		}
	}
	slices.Sort(uncovered)
	wantUncovered := []string{
		"Clusters", "Flink.REST", "Flink.TokenEnv", "Output.Dir", "Output.Formats",
		"Source.Cluster", "Source.Generator.Config", "Source.Generator.ConfigPath",
		"Target.AllowClusterIDs", "Target.Cluster", "Target.ObserveGroups",
	}
	if !slices.Equal(uncovered, wantUncovered) {
		t.Errorf("Hash leaves out %v\nwant          %v", uncovered, wantUncovered)
	}

	rec, cur := filled(1), filled(2)
	ov := overlay(rec, cur, "src-key", "tgt-key")
	if ov == nil {
		t.Fatal("overlay returned nil")
	}
	for _, p := range paths {
		name := strings.Join(p, ".")
		var want any
		switch {
		case name == "Source.Cluster":
			want = "src-key"
		case name == "Target.Cluster":
			want = "tgt-key"
		case covered[name]:
			want = at(filled(1), p).Interface()
		default:
			want = at(filled(2), p).Interface()
		}
		got := at(ov, p)
		if !got.IsValid() {
			t.Errorf("%s: not set (a nil pointer on its path); want %#v", name, want)
			continue
		}
		if !reflect.DeepEqual(got.Interface(), want) {
			t.Errorf("%s = %#v, want %#v", name, got.Interface(), want)
		}
	}
	// It reads both sides and writes through neither.
	if !reflect.DeepEqual(rec, filled(1)) {
		t.Error("overlay changed the record's config")
	}
	if !reflect.DeepEqual(cur, filled(2)) {
		t.Error("overlay changed the current config")
	}
}

// A current file with other clusters, safety lists and output, and its own test changed,
// still reruns the recorded test: the overlay hashes to the recorded test_hash, and takes
// everything Hash leaves out from the current file.
func TestPrepareHashesToTheRecordedTest(t *testing.T) {
	r := recorded(t)
	out := filepath.Join(t.TempDir(), "out")
	cur := current(t, recordedWith(t,
		"name: rr\n", "name: something-else\n",
		"  mode: mirror\n", "  mode: mirror\n  cluster: lab2\n",
		"bootstrap: localhost:9092\n", "bootstrap: other-host:9092\n",
		"target:\n", "  other:\n    bootstrap: other-host:29092\n    security:\n      protocol: PLAINTEXT\ntarget:\n",
		`allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]`+"\n", `allowClusterIds: ["other-id"]`+"\n  observeGroups: [orders-app]\n",
		"multiples: [1, 2]\n", "multiples: [1]\n",
		"  catchUp:\n    enabled: false\n", "  catchUp:\n    enabled: false\noutput:\n  dir: \""+out+"\"\n",
	))
	p, err := prepare(t, folder(t, r), cur, "")
	if err != nil || p == nil {
		t.Fatalf("Prepare = %v, %v; want a plan", p, err)
	}
	c := p.Config
	if got := c.Hash(); got != r.TestHash {
		t.Errorf("Hash() = %s, want the recorded %s", got, r.TestHash)
	}
	if c.Name != "rr" || !slices.Equal(c.Tests.KeepUp.Multiples, []float64{1, 2}) {
		t.Errorf("name %q, multiples %v; want the recorded rr, [1 2]", c.Name, c.Tests.KeepUp.Multiples)
	}
	if c.Target.Cluster != "lab" || c.SourceCluster() != "lab" {
		t.Errorf("target %q, source %q; want lab, lab", c.Target.Cluster, c.SourceCluster())
	}
	if c.Clusters["other"] == nil || c.Clusters["lab"] == nil || c.Clusters["lab"].Bootstrap != "other-host:9092" {
		t.Errorf("clusters %v; want the current file's, with other, and lab at other-host:9092", c.Clusters)
	}
	if !slices.Equal(c.Target.AllowClusterIDs, []string{"other-id"}) || !slices.Equal(c.Target.ObserveGroups, []string{"orders-app"}) || c.Output.Dir != out {
		t.Errorf("allowClusterIds %v, observeGroups %v, output.dir %q; want [other-id], [orders-app], %q",
			c.Target.AllowClusterIDs, c.Target.ObserveGroups, c.Output.Dir, out)
	}
	if p.ConfigPath != cur {
		t.Errorf("ConfigPath = %q, want %q", p.ConfigPath, cur)
	}
}

// Under --cluster the target moves and the source stays the recorded one (D4). The pinned
// source is a cluster in use, so WithCluster checks its variables, which the current file's
// own load didn't, since that file doesn't use it (B5).
func TestPreparePinsTheSourceUnderCluster(t *testing.T) {
	t.Run("--cluster lab2", func(t *testing.T) {
		r := recorded(t)
		p, err := prepare(t, folder(t, r), current(t, recordedYAML), "lab2")
		if err != nil || p == nil {
			t.Fatalf("Prepare = %v, %v; want a plan", p, err)
		}
		if p.Config.Target.Cluster != "lab2" || p.Config.SourceCluster() != "lab" {
			t.Errorf("target %q, source %q; want lab2, lab", p.Config.Target.Cluster, p.Config.SourceCluster())
		}
		if got := p.Config.Hash(); got != r.TestHash {
			t.Errorf("Hash() = %s, want the recorded %s", got, r.TestHash)
		}
	})
	t.Run("an unset variable on the pinned source", func(t *testing.T) {
		cur := current(t, recordedWith(t,
			"bootstrap: localhost:9092\n", "bootstrap: ${UNDERSTUDY_TEST_UNSET_9}:9092\n",
			"  cluster: lab\n", "  cluster: lab2\n",
		))
		if _, err := config.Load(cur, nil); err != nil {
			t.Fatalf("Load must accept a file that doesn't use lab: %v", err)
		}
		p, err := prepare(t, folder(t, recorded(t)), cur, "lab2")
		want := cur + ": --cluster lab2: clusters.lab.bootstrap: ${UNDERSTUDY_TEST_UNSET_9} is not set"
		if p != nil || err == nil || err.Error() != want {
			t.Errorf("Prepare = %v, %v; want the refusal %q", p, err, want)
		}
	})
}

// Every refusal, with its exact message, in R10's order: the folder, the record, the
// clusters, then the test. Each returns no plan.
func TestPrepareRefuses(t *testing.T) {
	// from is a folder holding the recorded run.json with edit applied, and recordedYAML.
	from := func(edit func(r *run.Result)) func(t *testing.T) (string, string, string) {
		return func(t *testing.T) (string, string, string) {
			r := recorded(t)
			edit(r)
			return folder(t, r), current(t, recordedYAML), ""
		}
	}
	hash := recorded(t).TestHash
	ch := recorded(t)
	ch.Config.Tests.KeepUp.Multiples = []float64{1, 2, 3}
	changed := ch.Config.Hash()
	const jitter = "{p}: source.conditions.jitterMs is 20, but the run stopped before keep-up recorded its seed (keep_up.seed): its jitter can't be repeated"
	const noWindow = "{p}: has no recorded window (replay.window_offsets): the run stopped in preflight before reading it"
	capitals := strings.Repeat("A", 64)

	cases := []struct {
		name   string
		setup  func(t *testing.T) (dir, cfg, cluster string)
		want   string // {dir}, {p} (dir/run.json) and {cfg} stand for the setup's paths
		prefix bool   // want is the message's start
	}{
		// The folder (Task 1's messages).
		{"no folder", func(t *testing.T) (string, string, string) {
			return filepath.Join(t.TempDir(), "gone"), current(t, recordedYAML), ""
		}, "{dir}: no such folder", false},
		{"a file for the folder", func(t *testing.T) (string, string, string) {
			return filepath.Join(folder(t, recorded(t)), "run.json"), current(t, recordedYAML), ""
		}, "{dir}: is a file, not a results folder: give rerun the folder that holds run.json", false},
		{"schema 12", from(func(r *run.Result) { r.SchemaVersion = 12 }),
			"{p}: schema_version 12 predates schema 13, which first records the source topic IDs a rerun checks", false},
		{"schema 11", from(func(r *run.Result) { r.SchemaVersion = 11 }),
			"{p}: schema_version 11 predates schema 13, which first records the source topic IDs a rerun checks", false},
		{"newer", from(func(r *run.Result) { r.SchemaVersion = 15 }),
			"{p}: schema_version 15 was written by a newer Understudy: this build reruns schemas 13 and 14 only", false},

		// The record.
		{"no config", from(func(r *run.Result) { r.Config = nil }), "{p}: has no config: it was likely edited by hand", false},
		{"observe", from(func(r *run.Result) { r.Config.Source.Mode = "observe" }),
			"{p}: an observe run's load came from outside Understudy; there is nothing to repeat", false},
		{"shadow", from(func(r *run.Result) { r.Config.Source.Mode = "shadow" }),
			"{p}: a shadow run read a live tail; it has no recorded window", false},
		{"another mode", from(func(r *run.Result) { r.Config.Source.Mode = "Mirror" }),
			`{p}: source.mode is "Mirror", and a rerun repeats a mirror run: it was likely edited by hand`, false},
		{"no window", from(func(r *run.Result) { r.Replay = nil }), noWindow, false},
		{"empty window", from(func(r *run.Result) { r.Replay.WindowOffsets = replay.Ranges{} }), noWindow, false},
		{"window_records off", from(func(r *run.Result) { r.Replay.WindowRecords = 131 }),
			"{p}: window_records is 131, but window_offsets hold 130: it was likely edited by hand", false},
		// Both keep the ranges' sum at window_records, 130, so only the range itself is wrong.
		{"a range that starts below 0", from(func(r *run.Result) {
			r.Replay.WindowOffsets["orders"][2] = replay.Range{Start: -30, End: 0}
		}), "{p}: window_offsets hold offsets [-30, 0) for orders[2]: it was likely edited by hand", false},
		{"a range that ends before it starts", from(func(r *run.Result) {
			r.Replay.WindowOffsets["orders"][1] = replay.Range{Start: 40, End: 10}
			r.Replay.WindowOffsets["orders"][2] = replay.Range{Start: 0, End: 60}
		}), "{p}: window_offsets hold offsets [40, 10) for orders[1]: it was likely edited by hand", false},
		{"no topic ID", from(func(r *run.Result) { r.Replay.SourceTopicIDs = nil }),
			"{p}: has no source topic ID for orders (replay.source_topic_ids): it was likely edited by hand", false},
		{"jitter, no keep_up", from(func(r *run.Result) { r.KeepUp = nil }), jitter, false},
		{"jitter, no seed", from(func(r *run.Result) { r.KeepUp.Seed = nil }), jitter, false},
		{"jitter, seed 0", from(func(r *run.Result) { r.KeepUp.Seed = ptr(uint64(0)) }), jitter, false},
		{"a short test_hash", from(func(r *run.Result) { r.TestHash = "abc123" }),
			`{p}: test_hash is "abc123", not a SHA-256 in lowercase hex: it was likely edited by hand`, false},
		{"cluster_hash in capitals", from(func(r *run.Result) { r.ClusterHash = capitals }),
			`{p}: cluster_hash is "` + capitals + `", not a SHA-256 in lowercase hex: it was likely edited by hand`, false},

		// The current file, which must load whole: its own window too, which a rerun doesn't use.
		{"a current file that doesn't load", func(t *testing.T) (string, string, string) {
			return folder(t, recorded(t)), current(t, recordedWith(t, "2026-12-26T10:00:10Z", "${UNDERSTUDY_TEST_UNSET_9}")), ""
		}, "{cfg}:\n  source.window.to: ${UNDERSTUDY_TEST_UNSET_9} is not set\n" +
			`  source.window.to: "${UNDERSTUDY_TEST_UNSET_9}" is not an RFC 3339 date-time`, false},

		// The clusters.
		{"unknown --cluster", func(t *testing.T) (string, string, string) {
			return folder(t, recorded(t)), current(t, recordedYAML), "nope"
		}, `{cfg}: --cluster: "nope" is not a key in clusters [lab lab2]`, false},
		{"recorded source missing", func(t *testing.T) (string, string, string) {
			return folder(t, recorded(t)), current(t, recordedWith(t, labBlock, "", "  cluster: lab\n", "  cluster: lab2\n")), "lab2"
		}, `{cfg}: the recorded source cluster "lab" is not a key in clusters [lab2]: a rerun reads the recorded window from the cluster that holds it`, false},
		{"recorded target missing", func(t *testing.T) (string, string, string) {
			r := recorded(t)
			r.Cluster, r.Config.Target.Cluster = "lab2", "lab2"
			r.Replay.SourceCluster, r.Config.Source.Cluster = "lab", "lab"
			return folder(t, r), current(t, recordedWith(t, "  lab2:\n", "  other:\n")), ""
		}, `{cfg}: the recorded cluster "lab2" is not a key in clusters [lab other]: give --cluster`, false},

		// The test.
		{"changed test", from(func(r *run.Result) { r.Config.Tests.KeepUp.Multiples = []float64{1, 2, 3} }),
			"{p}: the recorded test hashes to {changed} with this build; the folder says {hash}", false},
		// No jitter, no events and a nil loop: Hash dereferences the loop only then, and the seed
		// check passes with no jitter.
		{"panics in Hash", from(func(r *run.Result) { r.Config.Source.Conditions = &config.Conditions{} }),
			"{p}: its config can't be hashed (", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir, cfg, cluster := c.setup(t)
			want := strings.NewReplacer("{dir}", dir, "{p}", filepath.Join(dir, "run.json"), "{cfg}", cfg,
				"{hash}", hash, "{changed}", changed).Replace(c.want)
			p, err := prepare(t, dir, cfg, cluster)
			if p != nil {
				t.Errorf("Prepare returned a plan with its refusal")
			}
			got := "<nil>"
			if err != nil {
				got = err.Error()
			}
			if ok := got == want || c.prefix && strings.HasPrefix(got, want); !ok {
				t.Errorf("Prepare =\n  %q\nwant\n  %q", got, want)
			}
		})
	}
}

// The original was judged by counts of records only when it is older than schema 14, or has a
// keep-up step without volume (schema 14 of a build before the byte rules).
func TestOptionsSayWhenTheOriginalWasJudgedByRecordsOnly(t *testing.T) {
	bytes := run.Step{Volume: &replay.Volume{}}
	for _, c := range []struct {
		name   string
		schema int
		keepUp bool // false: the run had no ladder
		steps  []run.Step
		want   bool
	}{
		{"schema 13 with a ladder", 13, true, []run.Step{{}, {}}, true},
		{"schema 13 without a ladder", 13, false, nil, true},
		{"schema 14 with a step without volume", 14, true, []run.Step{bytes, {}}, true},
		{"schema 14 whose steps all have it", 14, true, []run.Step{bytes, bytes}, false},
		{"schema 14 without a ladder", 14, false, nil, false},
	} {
		r := recorded(t)
		r.SchemaVersion = c.schema
		if c.keepUp {
			r.KeepUp.Steps = c.steps
		} else {
			r.KeepUp = nil
		}
		if got := (&Plan{Of: r}).Options(run.Options{}).Rerun.RecordsOnly; got != c.want {
			t.Errorf("%s: RecordsOnly = %t, want %t", c.name, got, c.want)
		}
	}
}

// A folder of schema 13 holds all that a rerun repeats and checks, as one of this build's does.
func TestPrepareAcceptsSchemas13And14(t *testing.T) {
	for _, version := range []int{13, 14} {
		r := recorded(t)
		r.SchemaVersion = version
		if p, err := prepare(t, folder(t, r), current(t, recordedYAML), ""); err != nil || p == nil {
			t.Errorf("schema %d: Prepare = %v, %v; want a plan", version, p, err)
		}
	}
}

// An aborted run, or one that failed after preflight, recorded its window and test, so it
// can be rerun. With no jitter, no recorded seed is needed, and one that stopped before
// keep-up keeps the caller's timing and seeds nothing (R8, R9).
func TestPrepareAcceptsAbortedAndFailedRuns(t *testing.T) {
	t.Run("aborted", func(t *testing.T) {
		r := recorded(t)
		r.Status = "aborted"
		if p, err := prepare(t, folder(t, r), current(t, recordedYAML), ""); err != nil || p == nil {
			t.Errorf("Prepare = %v, %v; want a plan", p, err)
		}
	})
	t.Run("failed before keep-up", func(t *testing.T) {
		r := recorded(t)
		r.Status, r.KeepUp = "failed", nil
		r.Config.Source.Conditions.JitterMs = 0
		r.TestHash = r.Config.Hash()
		p, err := prepare(t, folder(t, r), current(t, recordedYAML), "")
		if err != nil || p == nil {
			t.Fatalf("Prepare = %v, %v; want a plan", p, err)
		}
		o := p.Options(run.Options{Timing: run.Timing{Warmup: time.Minute, Step: 2 * time.Minute}, Seed: 99})
		if want := (run.Timing{Warmup: time.Minute, Step: 2 * time.Minute}); o.Timing != want || o.Seed != 0 {
			t.Errorf("Timing %+v, Seed %d; want the caller's %+v and no seed", o.Timing, o.Seed, want)
		}
	})
	// No keep-up ran, so there is no seed to ask for: conditions shape its steps only.
	t.Run("broker-loss alone, with jitter in the file", func(t *testing.T) {
		r := recorded(t)
		r.KeepUp = nil
		r.Config.WithTests([]string{"broker-loss"})
		r.TestHash = r.Config.Hash()
		p, err := prepare(t, folder(t, r), current(t, recordedYAML), "")
		if err != nil || p == nil {
			t.Fatalf("Prepare = %v, %v; want a plan", p, err)
		}
		o := p.Options(run.Options{})
		if got := o.Config.Tests.Names(); !slices.Equal(got, []string{"broker-loss"}) || o.ConfirmBrokerLoss {
			t.Errorf("tests %q, ConfirmBrokerLoss %v; want broker-loss alone, unconfirmed", got, o.ConfirmBrokerLoss)
		}
	})
	t.Run("broker-loss and no-loss without keep-up, with jitter in the file", func(t *testing.T) {
		pair := []string{"broker-loss", "no-loss"}
		r := recorded(t)
		r.KeepUp = nil
		r.Config.WithTests(pair)
		r.TestHash = r.Config.Hash()
		p, err := prepare(t, folder(t, r), current(t, recordedYAML), "")
		if err != nil || p == nil {
			t.Fatalf("Prepare = %v, %v; want a plan", p, err)
		}
		o := p.Options(run.Options{})
		if got := o.Config.Tests.Names(); !slices.Equal(got, pair) || o.Config.Hash() != r.TestHash {
			t.Errorf("tests %q, hash %s; want %q and the recorded %s", got, o.Config.Hash(), pair, r.TestHash)
		}
	})
	// A pair recorded with keep-up on, as before it could run without one, keeps its ladder.
	t.Run("broker-loss and no-loss with keep-up", func(t *testing.T) {
		names := []string{"keep-up", "broker-loss", "no-loss"}
		r := recorded(t)
		r.Config.WithTests(names)
		r.TestHash = r.Config.Hash()
		p, err := prepare(t, folder(t, r), current(t, recordedYAML), "")
		if err != nil || p == nil {
			t.Fatalf("Prepare = %v, %v; want a plan", p, err)
		}
		o := p.Options(run.Options{})
		if got := o.Config.Tests.Names(); !slices.Equal(got, names) || o.Seed != 424242 {
			t.Errorf("tests %q, seed %d; want %q and the recorded 424242", got, o.Seed, names)
		}
	})
	t.Run("failed before keep-up, no conditions", func(t *testing.T) {
		r := recorded(t)
		r.Status, r.KeepUp, r.Config.Source.Conditions = "failed", nil, nil
		r.TestHash = r.Config.Hash()
		if p, err := prepare(t, folder(t, r), current(t, recordedYAML), ""); err != nil || p == nil {
			t.Errorf("Prepare = %v, %v; want a plan", p, err)
		}
	})
}

// A run that ends while a rerun of results/latest is prepared moves the link. The ID and the hash are
// those of one run: the one whose test is repeated.
func TestPrepareThroughAMovingLink(t *testing.T) {
	older, newer := recorded(t), recorded(t)
	newer.RunID = "20261226T110000Z-newer"
	dir, next := folder(t, older), folder(t, newer)
	latest := filepath.Join(t.TempDir(), "latest")
	if err := os.Symlink(dir, latest); err != nil {
		t.Fatal(err)
	}
	moved := 0
	p, err := Prepare(latest, current(t, recordedWith(t, "bootstrap: localhost:9092\n", "bootstrap: ${BROKER}\n")), "", func(string) (string, bool) {
		if moved++; moved == 1 {
			if err := cmp.Or(os.Remove(latest), os.Symlink(next, latest)); err != nil {
				t.Error(err)
			}
		}
		return "localhost:9092", true
	})
	if err != nil {
		t.Fatal(err)
	}
	if to, err := os.Readlink(latest); err != nil || to != next {
		t.Fatalf("setup: latest points at %q (%v) after %d lookups, want the newer run", to, err, moved)
	}
	if want := fileSHA256(t, filepath.Join(dir, "run.json")); p.Of.RunID != older.RunID || p.SHA256 != want {
		t.Errorf("the plan is of run %s with the hash %.12s, want %s with its own, %.12s", p.Of.RunID, p.SHA256, older.RunID, want)
	}
}

// Clusters, and the folder their files resolve against, come from the current file
// wherever it is, not from the record (Review Focus 2).
func TestPrepareTakesClustersFromTheCurrentConfig(t *testing.T) {
	cur := current(t, recordedWith(t,
		"bootstrap: localhost:9092\n    security:\n      protocol: PLAINTEXT\n",
		"bootstrap: localhost:9092\n    security:\n      protocol: SSL\n      tls:\n        caFile: ca.pem\n",
	))
	d := filepath.Dir(cur)
	p, err := prepare(t, folder(t, recorded(t)), cur, "")
	if err != nil || p == nil {
		t.Fatalf("Prepare = %v, %v; want a plan", p, err)
	}
	if got, want := p.Config.TargetCluster().Path("ca.pem"), filepath.Join(d, "ca.pem"); got != want {
		t.Errorf("Path(ca.pem) = %q, want %q", got, want)
	}
	if want := filepath.Join(d, "understudy.yaml"); p.ConfigPath != want {
		t.Errorf("ConfigPath = %q, want %q", p.ConfigPath, want)
	}
}

// Options carries the plan's config, the recorded seed over the caller's, the recorded
// timing over the caller's warmup and step, and the window as Rerun; the rest is the
// caller's (D6, R8, R9).
func TestOptionsCarryTheRecordedSeedTimingAndWindow(t *testing.T) {
	r := recorded(t)
	dir, cur := folder(t, r), current(t, recordedYAML)
	p, err := prepare(t, dir, cur, "")
	if err != nil || p == nil {
		t.Fatalf("Prepare = %v, %v; want a plan", p, err)
	}
	o := p.Options(run.Options{Version: "v", Timing: run.Timing{Warmup: time.Minute, Step: 2 * time.Minute, Baseline: 7 * time.Second}, Seed: 99})
	if o.Config != p.Config || o.ConfigPath != cur || o.Version != "v" {
		t.Errorf("Config %p (plan's %p), ConfigPath %q, Version %q; want the plan's, %q, v", o.Config, p.Config, o.ConfigPath, o.Version, cur)
	}
	if o.Seed != 424242 {
		t.Errorf("Seed = %d, want the recorded 424242", o.Seed)
	}
	if want := (run.Timing{Warmup: 5 * time.Second, Step: 20 * time.Second, Baseline: 7 * time.Second}); o.Timing != want {
		t.Errorf("Timing = %+v, want %+v", o.Timing, want)
	}
	if o.Rerun == nil {
		t.Fatal("Rerun = nil")
	}
	if want := (run.RerunOf{RunID: "20261226T100500Z-rr-lab", RunJSONSHA256: fileSHA256(t, filepath.Join(dir, "run.json"))}); o.Rerun.Of != want {
		t.Errorf("Rerun.Of = %+v, want %+v", o.Rerun.Of, want)
	}
	if o.Rerun.Cluster != "lab" || o.Rerun.ClusterHash != r.ClusterHash {
		t.Errorf("Rerun cluster %q, hash %q; want lab, %q", o.Rerun.Cluster, o.Rerun.ClusterHash, r.ClusterHash)
	}
	if !reflect.DeepEqual(o.Rerun.Replay, r.Replay) {
		t.Errorf("Rerun.Replay = %+v\nwant           %+v", o.Rerun.Replay, r.Replay)
	}

	// A recorded second that isn't a whole number of nanoseconds in binary: 1.001 s is
	// 1000999999.9999999 ns as a float, so only the rounding gives 1001 ms.
	for s, want := range map[float64]time.Duration{1.5: 1500 * time.Millisecond, 1.001: 1001 * time.Millisecond} {
		r := recorded(t)
		r.KeepUp.WarmupSeconds = s
		p, err := prepare(t, folder(t, r), cur, "")
		if err != nil || p == nil {
			t.Fatalf("Prepare = %v, %v; want a plan", p, err)
		}
		if got := p.Options(run.Options{}).Timing.Warmup; got != want {
			t.Errorf("warmup_seconds %v: Timing.Warmup = %v (%d ns), want exactly %v", s, got, int64(got), want)
		}
	}
}

// Nothing recorded confirms anything (D8): the original's production target, confirmed by
// flag, gives the rerun no confirmation, and the caller's own passes through.
func TestOptionsCarryNoConfirmation(t *testing.T) {
	p, err := prepare(t, folder(t, recorded(t)), current(t, recordedYAML), "")
	if err != nil || p == nil {
		t.Fatalf("Prepare = %v, %v; want a plan", p, err)
	}
	if o := p.Options(run.Options{}); o.ConfirmTarget != "" || o.ConfirmBrokerLoss || o.Prompt != nil {
		t.Errorf("ConfirmTarget %q, ConfirmBrokerLoss %v, Prompt %v; want none", o.ConfirmTarget, o.ConfirmBrokerLoss, o.Prompt)
	}
	if o := p.Options(run.Options{ConfirmTarget: "lab"}); o.ConfirmTarget != "lab" {
		t.Errorf("ConfirmTarget = %q, want the caller's lab", o.ConfirmTarget)
	}
}

// A rerun of a rerun names the folder it was given, not the first original (Review Focus 5).
func TestOptionsNameTheFolderGiven(t *testing.T) {
	r := recorded(t)
	r.RerunOf = &run.RerunOf{RunID: "first", RunJSONSHA256: "x"}
	dir := folder(t, r)
	p, err := prepare(t, dir, current(t, recordedYAML), "")
	if err != nil || p == nil {
		t.Fatalf("Prepare = %v, %v; want a plan", p, err)
	}
	o := p.Options(run.Options{})
	if o.Rerun == nil {
		t.Fatal("Rerun = nil")
	}
	if want := (run.RerunOf{RunID: "20261226T100500Z-rr-lab", RunJSONSHA256: fileSHA256(t, filepath.Join(dir, "run.json"))}); o.Rerun.Of != want {
		t.Errorf("Rerun.Of = %+v, want %+v", o.Rerun.Of, want)
	}
}
