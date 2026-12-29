//go:build integration

package rerun

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// The lab known answers: a rerun repeats the recorded window's offsets, seed and events (G1),
// moves to another cluster key while its source stays (G2), and is refused, with nothing
// sent, when the source no longer holds the window (G3).

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/beevik/ntp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

const (
	seedRate    = 200 // records per second in the window
	seedSeconds = 10
	// zeroTopicID is what a broker without topic IDs reports (R4).
	zeroTopicID = "AAAAAAAAAAAAAAAAAAAAAA=="
)

func noNTP(string) (*ntp.Response, error) { return nil, errors.New("ntp disabled in test") }

// labMirror seeds a 3-partition source with seedRate records/s of 100-byte random values for
// seedSeconds, an hour ago, and writes a mirror config named name on cluster lab that replays
// it into a 3-partition replayAs topic: conditions is the YAML under source.conditions (""
// loops with nothing else), multiples the ladder. The topics are deleted in t.Cleanup.
func labMirror(t *testing.T, name, conditions, multiples string) (cfgPath, body, src, dst string, adm *kadm.Client) {
	t.Helper()
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(boot, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the cleanup below
	adm = kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst = "understudy-it-rerun-src-"+suffix, "understudy-it-rerun-dst-"+suffix
	// Before the create, which can fail with one topic made: the other is then unknown here.
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		res, err := adm.DeleteTopics(cctx, src, dst)
		if err != nil {
			t.Errorf("cleanup: deleting topics %s, %s: %v", src, dst, err)
		}
		for _, d := range res.Sorted() {
			if d.Err != nil && !errors.Is(d.Err, kerr.UnknownTopicOrPartition) {
				t.Errorf("cleanup: deleting topic %s: %v", d.Topic, d.Err)
			}
		}
	})
	if res, err := adm.CreateTopics(ctx, 3, 1, nil, src, dst); err != nil || res.Error() != nil {
		t.Fatalf("create topics: %v %v", err, res.Error())
	}
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i := range seedSeconds * seedRate {
		v := make([]byte, 100)
		_, _ = rand.Read(v)
		cl.Produce(ctx, &kgo.Record{Topic: src, Partition: int32(i % 3), Key: []byte(strconv.Itoa(i)), Value: v,
			Timestamp: from.Add(time.Duration(i) * time.Second / seedRate)}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("seed: %v", err)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	body = fmt.Sprintf(`version: 1
name: %s
source:
  mode: mirror
  topics:
    - name: %s
      replayAs: %s
  window:
    from: "%s"
    to: "%s"
  conditions:
%sclusters:
  lab:
    bootstrap: %s
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
      node: ["localhost:9100"]
    production: false
    placement:
      observer: same-host
target:
  cluster: lab
  allowClusterIds: ["%s"]
  consumers:
    members: 0
tests:
  keepUp:
    multiples: %s
    refineSteps: 0
    stepMinutes: 1
    warmupMinutes: 1
  catchUp:
    enabled: false
  noLoss:
    enabled: false
thresholds:
  p99Ms: 200
`, name, src, dst, from.Format(time.RFC3339), from.Add(seedSeconds*time.Second).Format(time.RFC3339),
		cmp.Or(conditions, "    loop: true\n"), boot, labID, multiples)
	return current(t, body), body, src, dst, adm
}

// execute runs what opts makes of the live tests' own options, and returns the terminal's text too.
func execute(t *testing.T, opts func(run.Options) run.Options) (*run.Result, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var out strings.Builder
	r, err := run.Execute(ctx, opts(run.Options{Version: "test", Out: &out, NTPQuery: noNTP}))
	t.Logf("run output:\n%s", out.String())
	if r == nil {
		t.Fatalf("no result: %v", err)
	}
	return r, out.String(), err
}

// original runs the config at cfgPath with seconds for minutes, requires it complete, and
// writes its results folder.
func original(t *testing.T, cfgPath string) (*run.Result, string) {
	t.Helper()
	cfg, err := config.Load(cfgPath, os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	r, _, err := execute(t, func(o run.Options) run.Options {
		o.Config, o.ConfigPath = cfg, cfgPath
		o.Timing = run.Timing{Warmup: 5 * time.Second, Step: 20 * time.Second}
		return o
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" {
		t.Fatalf("the original's status is %q (%s), want complete", r.Status, r.Reason)
	}
	dir := filepath.Join(t.TempDir(), r.RunID)
	if _, err := report.Write(dir, r); err != nil {
		t.Fatal(err)
	}
	return r, dir
}

// addToWindow produces one more record to src, stamped inside r's window, and returns how many
// records the window's timestamps now resolve to.
func addToWindow(t *testing.T, adm *kadm.Client, r *run.Result, src string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	from, err := time.Parse(time.RFC3339, r.Config.Source.Window.From)
	if err != nil {
		t.Fatal(err)
	}
	to, err := time.Parse(time.RFC3339, r.Config.Source.Window.To)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP"), ",")...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: src, Value: []byte("late"), Timestamp: from.Add(to.Sub(from) / 2)}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	now, _, err := replay.WindowOffsets(ctx, adm, []string{src}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	return now.Offsets()
}

// endSum is the sum of topic's end offsets: every record ever sent to it.
func endSum(t *testing.T, adm *kadm.Client, topic string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	ends.Each(func(o kadm.ListedOffset) { n += o.Offset })
	return n
}

// editFolder copies dir and passes the copy's run.json through edit. Numbers stay as written
// (json.Number), so only what edit changes differs.
func editFolder(t *testing.T, dir string, edit func(map[string]any)) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), filepath.Base(dir))
	if err := os.CopyFS(out, os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(out, "run.json")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatal(err)
	}
	edit(m)
	if b, err = json.MarshalIndent(m, "", "  "); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	return out
}

// files is every file under dir, by path, as its bytes.
func files(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		out[p] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// rerunChecks are the details of r's preflight checks named rerun with status.
func rerunChecks(r *run.Result, status string) []string {
	var out []string
	for _, c := range r.Preflight.Checks {
		if c.Name == "rerun" && c.Status == status {
			out = append(out, c.Detail)
		}
	}
	return out
}

// stepAt is r's keep-up step at multiple m, or nil.
func stepAt(r *run.Result, m float64) *run.Step {
	for i, s := range r.KeepUp.Steps {
		if s.Multiple == m {
			return &r.KeepUp.Steps[i]
		}
	}
	return nil
}

// Known answer (G1, B1): a run with jitter and a pause, rerun from its folder, replays the same
// offsets with the same seed and timing, although the source has since gained a record in the
// window, and its pause holds the same records at every multiple both reached. The step totals
// agree to 2 s of the rate: they are counted by wall-clock second. The original's folder is
// not touched.
func TestLiveRerunRepeatsTheRecordedWindow(t *testing.T) {
	cfgPath, _, src, _, adm := labMirror(t, "it-rerun", "    jitterMs: 20\n    events:\n      - at: 8s\n        pause: 3s\n", "[1, 2]")
	orig, dir := original(t, cfgPath)
	if orig.KeepUp.Seed == nil || *orig.KeepUp.Seed == 0 {
		t.Fatal("the original recorded no seed, or 0: want the one preflight drew")
	}
	if s := stepAt(orig, 1); s == nil || len(s.Events) != 1 || s.Events[0].Kind != "pause" || s.Events[0].Records <= 0 {
		t.Fatalf("the original's 1x step is %+v, want one with a single pause that held records", s)
	}
	before := files(t, dir)
	if len(before) < 2 {
		t.Fatalf("the original's folder holds %d files, want run.json and what is derived from it", len(before))
	}
	// From here the window's timestamps resolve to one record more than was recorded, so an
	// equal window below shows that the recorded offsets were used.
	if n := addToWindow(t, adm, orig, src); n != seedSeconds*seedRate+1 {
		t.Fatalf("with one record added, the window's timestamps resolve to %d records, want %d", n, seedSeconds*seedRate+1)
	}

	p, err := Prepare(dir, cfgPath, "", os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	r, _, err := execute(t, p.Options) // no Timing: the recorded one must be used
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}

	if r.TestHash != orig.TestHash || r.Cluster != "lab" || orig.Cluster != "lab" {
		t.Errorf("test_hash %s on cluster %s; want the original's %s on lab (its own was %s)", r.TestHash, r.Cluster, orig.TestHash, orig.Cluster)
	}
	if !reflect.DeepEqual(r.Replay.Routes, orig.Replay.Routes) {
		t.Errorf("routes %+v, want the original's %+v", r.Replay.Routes, orig.Replay.Routes)
	}
	if !reflect.DeepEqual(r.Replay.WindowOffsets, orig.Replay.WindowOffsets) || r.Replay.WindowRecords != orig.Replay.WindowRecords {
		t.Errorf("window %v (%d records), want the original's %v (%d)", r.Replay.WindowOffsets, r.Replay.WindowRecords,
			orig.Replay.WindowOffsets, orig.Replay.WindowRecords)
	}
	if orig.Replay.WindowRecords != seedSeconds*seedRate {
		t.Errorf("the original's window holds %d records, want the %d seeded", orig.Replay.WindowRecords, seedSeconds*seedRate)
	}
	ids := r.Replay.SourceTopicIDs
	if id := ids[src]; len(ids) != 1 || id == "" || id == zeroTopicID || !reflect.DeepEqual(ids, orig.Replay.SourceTopicIDs) {
		t.Errorf("source topic IDs %v, want the original's %v: a real ID for %s alone", ids, orig.Replay.SourceTopicIDs, src)
	}
	if r.KeepUp.Seed == nil {
		t.Fatalf("the rerun recorded no seed, want the original's %d", *orig.KeepUp.Seed)
	}
	if *r.KeepUp.Seed != *orig.KeepUp.Seed {
		t.Errorf("seed %d, want the original's %d", *r.KeepUp.Seed, *orig.KeepUp.Seed)
	}
	if r.KeepUp.WarmupSeconds != 5 || r.KeepUp.StepSeconds != 20 {
		t.Errorf("warmup %g s and steps of %g s, want the recorded 5 and 20", r.KeepUp.WarmupSeconds, r.KeepUp.StepSeconds)
	}
	want := run.RerunOf{RunID: orig.RunID, RunJSONSHA256: fileSHA256(t, filepath.Join(dir, "run.json"))}
	if r.RerunOf == nil || *r.RerunOf != want {
		t.Errorf("rerun_of %+v, want %+v", r.RerunOf, want)
	}
	holds := fmt.Sprintf("the source still holds run %s's window: 2000 records at its recorded offsets", orig.RunID)
	if got := rerunChecks(r, "pass"); len(got) != 1 || !strings.Contains(got[0], holds) {
		t.Errorf("rerun pass checks %q, want one saying %q", got, holds)
	}
	if got := rerunChecks(r, "warn"); len(got) != 0 {
		t.Errorf("rerun warnings %q, want none: nothing changed", got)
	}

	if stepAt(r, 1) == nil {
		t.Errorf("the rerun ran no 1x step: %+v", r.KeepUp.Steps)
	}
	abs := func(n int64) int64 { return max(n, -n) }
	var facts []string
	for _, m := range []float64{1, 2} {
		a, b := stepAt(orig, m), stepAt(r, m)
		if a == nil || b == nil {
			facts = append(facts, fmt.Sprintf("%gx ran in one run only (original %v, rerun %v)", m, a != nil, b != nil))
			continue
		}
		var held, again []string
		for _, e := range a.Events {
			held = append(held, fmt.Sprintf("%s %d", e.Kind, e.Records))
		}
		for _, e := range b.Events {
			again = append(again, fmt.Sprintf("%s %d", e.Kind, e.Records))
		}
		if !slices.Equal(held, again) {
			t.Errorf("%gx: events held %v, the original's %v", m, again, held)
		}
		band := int64(2 * float64(orig.Replay.WindowRecords) / seedSeconds * m)
		ds, dt := b.Send.Scheduled-a.Send.Scheduled, b.Send.Sent-a.Send.Sent
		if abs(ds) > band || abs(dt) > band {
			t.Errorf("%gx: scheduled %d and sent %d, the original's %d and %d: want each within %d", m, b.Send.Scheduled, b.Send.Sent,
				a.Send.Scheduled, a.Send.Sent, band)
		}
		facts = append(facts, fmt.Sprintf("%gx events %v and %v, scheduled %+d and sent %+d (band %d)", m, held, again, ds, dt, band))
	}

	if after := files(t, dir); !reflect.DeepEqual(before, after) {
		t.Errorf("the original's folder changed: %d files before, %d after", len(before), len(after))
	}
	again := filepath.Join(t.TempDir(), r.RunID)
	if _, err := report.Write(again, r); err != nil {
		t.Fatal(err)
	}
	md, err := os.ReadFile(filepath.Join(again, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	if line := fmt.Sprintf("Rerun of `%s`.", orig.RunID); !strings.Contains(string(md), line) {
		t.Errorf("report.md has no line %q", line)
	}
	t.Logf("rerun: original %s and rerun %s: windows %v and %v, topic IDs %s and %s, seeds %d and %d; %s", orig.RunID, r.RunID,
		orig.Replay.WindowOffsets[src], r.Replay.WindowOffsets[src], orig.Replay.SourceTopicIDs[src], ids[src],
		*orig.KeepUp.Seed, *r.KeepUp.Seed, strings.Join(facts, "; "))
}

// Known answer (G2, B4): --cluster moves the target to another key while the source stays the
// recorded one. Both keys reach the lab's one broker, so the notes say the read load did not
// move. Without the source's key in the current file, the rerun is refused.
func TestLiveRerunOnAnotherClusterKey(t *testing.T) {
	cfgPath, body, _, _, _ := labMirror(t, "it-rerun-key", "", "[1]")
	orig, dir := original(t, cfgPath)
	// swap is s with old, which it must hold exactly once, replaced.
	swap := func(s, old, new string) string {
		if n := strings.Count(s, old); n != 1 {
			t.Fatalf("the config holds %q %d times, want once", old, n)
		}
		return strings.Replace(s, old, new, 1)
	}
	cfg2 := current(t, swap(body, "clusters:\n", fmt.Sprintf(`clusters:
  lab2:
    bootstrap: %s
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
      node: ["localhost:9100"]
    production: false
    environmentTag: lab2
    placement:
      observer: same-host
`, os.Getenv("UNDERSTUDY_IT_BOOTSTRAP"))))
	p, err := Prepare(dir, cfg2, "lab2", os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	r, out, err := execute(t, p.Options)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "complete" {
		t.Fatalf("status %q (%s), want complete", r.Status, r.Reason)
	}
	if r.Cluster != "lab2" || !strings.HasSuffix(r.RunID, "-lab2") || r.Replay.SourceCluster != "lab" {
		t.Errorf("run %s on cluster %s, read from %s; want one on lab2, read from lab", r.RunID, r.Cluster, r.Replay.SourceCluster)
	}
	if r.TestHash != orig.TestHash {
		t.Errorf("test_hash %s, want the original's %s", r.TestHash, orig.TestHash)
	}
	if r.ClusterHash == orig.ClusterHash {
		t.Errorf("cluster_hash %s is the original's, want lab2's own", r.ClusterHash)
	}
	want := []string{
		fmt.Sprintf("the original read and wrote lab; this rerun reads lab and writes lab2; both keys reach cluster %s, so the reads are still load on the target", orig.Replay.TargetClusterID),
		fmt.Sprintf("the target's connection settings differ from the original's: cluster lab2 hashes to %s, the original's cluster lab to %s", r.ClusterHash[:12], orig.ClusterHash[:12]),
	}
	if got := rerunChecks(r, "warn"); !slices.Equal(got, want) {
		t.Errorf("rerun warnings %q\nwant %q", got, want)
	}
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("the run's output has no %q", w)
		}
	}

	cfg3 := current(t, swap(swap(body, "  lab:\n", "  lab2:\n"), "  cluster: lab\n", "  cluster: lab2\n"))
	refusal := cfg3 + `: the recorded source cluster "lab" is not a key in clusters [lab2]: a rerun reads the recorded window from the cluster that holds it`
	_, err = Prepare(dir, cfg3, "lab2", os.LookupEnv)
	if err == nil || err.Error() != refusal {
		t.Errorf("without the source's key, Prepare says %v\nwant %s", err, refusal)
	}
	t.Logf("rerun: original %s and rerun %s: read from %s, sent to %s, cluster hashes %s and %s; warnings %q; without key lab: %v",
		orig.RunID, r.RunID, r.Replay.SourceCluster, r.Cluster, orig.ClusterHash[:12], r.ClusterHash[:12], rerunChecks(r, "warn"), err)
}

// Known answer (G3): a source that no longer holds the recorded window is refused in
// preflight, naming what changed, before anything is sent. Each case edits a copy of the
// folder, so to the recorded window the lab's own topic looks trimmed, moved or recreated.
func TestLiveRerunRefusesWhatTheSourceNoLongerHolds(t *testing.T) {
	cfgPath, _, src, dst, adm := labMirror(t, "it-rerun-refused", "", "[1]")
	orig, dir := original(t, cfgPath)
	if endSum(t, adm, dst) == 0 {
		t.Fatalf("%s is empty after the original run: its end offsets can't show that nothing was sent", dst)
	}
	const past, anotherID = 1_000_000, "q7Lb3kKZTq2bWlvqVYcWYQ=="
	first := orig.Replay.WindowOffsets[src][0]
	replayOf := func(m map[string]any) map[string]any { return m["replay"].(map[string]any) }
	var facts []string
	for _, tc := range []struct {
		name string
		edit func(map[string]any)
		want string
	}{
		{"offsets past the log end", func(m map[string]any) {
			for _, ps := range replayOf(m)["window_offsets"].(map[string]any) {
				for _, v := range ps.(map[string]any) {
					rg := v.(map[string]any)
					// Both ends, so window_records still matches; Prepare refuses the folder otherwise.
					for _, k := range []string{"start", "end"} {
						n, _ := rg[k].(json.Number).Int64()
						rg[k] = n + past
					}
				}
			}
		}, fmt.Sprintf("%s[0]: the recorded window is offsets [%d, %d), but the partition now holds [", src, first.Start+past, first.End+past)},
		{"another source cluster", func(m map[string]any) { replayOf(m)["source_cluster_id"] = "not-the-lab" },
			"the recorded window belongs to cluster not-the-lab; source lab is cluster " + orig.Replay.SourceClusterID},
		{"a recreated topic", func(m map[string]any) {
			replayOf(m)["source_topic_ids"].(map[string]any)[src] = anotherID
		}, fmt.Sprintf("source topic %s has topic ID %s; the recorded window's has %s", src, orig.Replay.SourceTopicIDs[src], anotherID)},
		{"a source that had no topic IDs", func(m map[string]any) {
			replayOf(m)["source_topic_ids"].(map[string]any)[src] = zeroTopicID
		}, fmt.Sprintf("source topic %s has topic ID %s; the original's source had no topic IDs (Kafka before 2.8)", src, orig.Replay.SourceTopicIDs[src])},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := endSum(t, adm, dst)
			p, err := Prepare(editFolder(t, dir, tc.edit), cfgPath, "", os.LookupEnv)
			if err != nil {
				t.Fatalf("Prepare refused the edited folder, so preflight never saw it: %v", err)
			}
			r, _, err := execute(t, p.Options)
			if !errors.Is(err, run.ErrPreflight) || r.Status != "failed" || r.KeepUp != nil {
				t.Errorf("status %q, keep-up %v, error %v; want failed in preflight with no keep-up", r.Status, r.KeepUp != nil, err)
			}
			if !strings.Contains(r.Reason, tc.want) {
				t.Errorf("reason %q, want it to contain %q", r.Reason, tc.want)
			}
			after := endSum(t, adm, dst)
			if after != before {
				t.Errorf("%s's end offsets sum to %d, %d before: %d records were sent", dst, after, before, after-before)
			}
			facts = append(facts, fmt.Sprintf("%s: rerun %s %s, end offsets %d then %d", tc.name, r.RunID, r.Status, before, after))
		})
	}
	t.Logf("rerun: original %s; %s", orig.RunID, strings.Join(facts, "; "))
}
