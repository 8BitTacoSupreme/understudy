package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	zrun "github.com/8BitTacoSupreme/understudy/internal/run"
)

// resultsFolder writes a finished observe run into a new folder, as run does.
func resultsFolder(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "r1")
	r := &zrun.Result{SchemaVersion: zrun.ResultSchemaVersion, RunID: "r1", Status: "complete", Cluster: "g",
		Config:   &config.Config{Name: "t", Source: config.Source{Mode: "observe"}},
		Observer: map[string]string{"client.id": "understudy-observer"}}
	if _, err := report.Write(dir, r); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestReportUsageErrors(t *testing.T) {
	dir := resultsFolder(t)
	t.Chdir(t.TempDir()) // no argument must not mean the working directory
	for _, c := range []struct {
		args []string
		says string
	}{
		{[]string{"report"}, "understudy report: want one results folder, got 0 arguments\n"},
		{[]string{"report", "a", "b"}, "understudy report: want one results folder, got 2 arguments\n"},
		{[]string{"report", "--bogus", dir}, "-bogus"},
	} {
		var out, errOut bytes.Buffer
		code := run(c.args, &out, &errOut)
		if code != 2 || out.Len() != 0 || !strings.Contains(errOut.String(), c.says) ||
			!strings.Contains(errOut.String(), "usage: understudy report <dir>\n") {
			t.Errorf("run(%q) exit %d, stdout %q, stderr %q; want 2, nothing, %q and the usage line",
				c.args, code, out.String(), errOut.String(), c.says)
		}
	}
}

func TestReportRebuildsAFolder(t *testing.T) {
	dir := resultsFolder(t)
	if err := os.Remove(filepath.Join(dir, "steps.csv")); err != nil {
		t.Fatal(err)
	}
	md, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "report.md"), append(md, 'x'), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	code := run([]string{"report", dir}, &out, &errOut)
	want := "rebuilt " + dir + " from run.json (schema 14, complete)\n" +
		"  summary.csv     same\n" +
		"  steps.csv       written\n" +
		"  timeseries.csv  same\n" +
		"  hardware.csv    same\n" +
		"  tunings.csv     same\n" +
		"  report.md       updated\n" +
		"  report.html     same\n"
	if code != 0 || errOut.Len() != 0 || out.String() != want {
		t.Errorf("report: exit %d, stderr %q, stdout\n%s\nwant\n%s", code, errOut.String(), out.String(), want)
	}

	out.Reset()
	code = run([]string{"report", dir + "/"}, &out, &errOut)
	if head, _, _ := strings.Cut(out.String(), "\n"); code != 0 || head != "rebuilt "+dir+" from run.json (schema 14, complete)" {
		t.Errorf("report <dir>/: exit %d, header %q, want the folder's clean path", code, head)
	}
}

// The folder behind results/latest is rebuilt, and the link stays a link.
func TestReportThroughLatest(t *testing.T) {
	dir := resultsFolder(t)
	latest := filepath.Join(filepath.Dir(dir), "latest")
	if err := os.Symlink("r1", latest); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "report.html"), []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	code := run([]string{"report", latest}, &out, &errOut)
	if head, _, _ := strings.Cut(out.String(), "\n"); code != 0 || head != "rebuilt "+latest+" from run.json (schema 14, complete)" {
		t.Errorf("report latest: exit %d, header %q, stderr %q; want 0 and the path as typed", code, head, errOut.String())
	}
	if b, err := os.ReadFile(filepath.Join(dir, "report.html")); err != nil || !strings.HasPrefix(string(b), "<!DOCTYPE html>") {
		t.Errorf("the page behind the link is %.40q (%v), want it rebuilt", b, err)
	}
	if to, err := os.Readlink(latest); err != nil || to != "r1" {
		t.Errorf("latest points at %q now (%v), want r1", to, err)
	}
}

func TestReportRefusesAndWritesNothing(t *testing.T) {
	old, err := os.ReadFile("../../internal/report/testdata/schema-11/run.json")
	if err != nil {
		t.Fatal(err)
	}
	const predates = "schema_version 11 predates schema 12, which first holds every fact the outputs state; this build doesn't rebuild it, and its own outputs are still in the folder"
	for _, c := range []struct {
		name    string
		runJSON string // "" writes none
		want    func(dir string) string
	}{
		{"no folder", "", func(dir string) string { return dir + ": no such folder" }},
		{"no run.json", "", func(dir string) string {
			return dir + "/run.json: not found: report rebuilds a results folder from the run.json in it"
		}},
		{"older", `{"schema_version": 11}`, func(dir string) string { return dir + "/run.json: " + predates }},
		{"newer", `{"schema_version": 15}`, func(dir string) string {
			return dir + "/run.json: schema_version 15 was written by a newer Understudy: this build rebuilds schemas 12, 13 and 14 only"
		}},
		{"unknown field", `{"schema_version": 12, "zzz": 1}`, func(dir string) string {
			return dir + `/run.json: json: unknown field "zzz": this build can't decode it faithfully, so it doesn't rebuild it`
		}},
		{"a real schema 11", string(old), func(dir string) string { return dir + "/run.json: " + predates }},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "r1")
			if c.name != "no folder" {
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if c.runJSON != "" {
				if err := os.WriteFile(filepath.Join(dir, "run.json"), []byte(c.runJSON), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			var out, errOut bytes.Buffer
			code := run([]string{"report", dir}, &out, &errOut)
			want := "understudy report: " + c.want(dir) + "\n"
			if code != 1 || out.Len() != 0 || errOut.String() != want {
				t.Errorf("exit %d, stdout %q, stderr %q; want 1, nothing, %q", code, out.String(), errOut.String(), want)
			}
			for _, name := range report.Derived() {
				if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s after a refusal: %v, want none", name, err)
				}
			}
		})
	}

	for _, c := range []struct {
		name  string
		block func(dir, p string) error
	}{
		// The read follows the link to not-exist; the write then finds no parent folder.
		{"a write fails", func(dir, p string) error { return os.Symlink(filepath.Join(dir, "missing", "tunings.csv"), p) }},
		{"a read fails", func(_, p string) error { return os.Mkdir(p, 0o755) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := resultsFolder(t)
			p := filepath.Join(dir, "tunings.csv")
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
			if err := c.block(dir, p); err != nil {
				t.Fatal(err)
			}
			var out, errOut bytes.Buffer
			code := run([]string{"report", dir}, &out, &errOut)
			if code != 1 || out.Len() != 0 || !strings.HasPrefix(errOut.String(), "understudy report: "+p+": ") {
				t.Errorf("exit %d, stdout %q, stderr %q; want 1, nothing, a line naming %s", code, out.String(), errOut.String(), p)
			}
		})
	}
}

func TestHelpListsReport(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"help"}, &out, &errOut)
	line := "  report    <dir>                        rebuild the report from a results folder\n"
	if code != 0 || !strings.Contains(out.String(), line) {
		t.Errorf("help: exit %d, no line %q in\n%s", code, line, out.String())
	}
}

// rerunFolder writes what a mirror run leaves behind, 130 records on cluster lab, and returns
// the results folder and the understudy.yaml it ran from. Its output.dir is out, beside the
// yaml, and its clusters are lab and lab2. edit changes the recorded run before it is written.
func rerunFolder(t *testing.T, edit ...func(*zrun.Result)) (dir, cfgPath string) {
	t.Helper()
	tmp := t.TempDir()
	cluster := func(key, bootstrap string) string {
		return "  " + key + ":\n    bootstrap: " + bootstrap + "\n    security:\n      protocol: PLAINTEXT\n" +
			"    metrics:\n      prometheus: [\"localhost:9404\"]\n    production: false\n    placement:\n      observer: same-host\n"
	}
	body := "version: 1\nname: rr\nsource:\n  mode: mirror\n  topics:\n    - name: orders\n      replayAs: orders-replay\n" +
		"  window:\n    from: \"2026-12-26T10:00:00Z\"\n    to: \"2026-12-26T10:00:10Z\"\n" +
		"clusters:\n" + cluster("lab", "localhost:9092") + cluster("lab2", "localhost:19092") +
		"target:\n  cluster: lab\n  allowClusterIds: [\"MkU3OEVBNTcwNTJENDM2Qk\"]\n" +
		"output:\n  dir: " + filepath.Join(tmp, "out") + "\n"
	cfgPath = filepath.Join(tmp, "understudy.yaml")
	if err := os.WriteFile(cfgPath, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cfgPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	const id = "MkU3OEVBNTcwNTJENDM2Qk"
	r := &zrun.Result{
		SchemaVersion: zrun.ResultSchemaVersion, RunID: "20261226T100500Z-rr-lab", Status: "complete",
		Config: cfg, ConfigPath: cfgPath, TestHash: cfg.Hash(), Cluster: "lab", ClusterHash: cfg.TargetCluster().Hash(),
		Replay: &zrun.ReplayInfo{
			Mode: "mirror", SourceCluster: "lab", SourceClusterID: id, TargetClusterID: id, SameCluster: true,
			Routes:         []replay.Route{{Source: "orders", Target: "orders-replay", SourcePartitions: 3, TargetPartitions: 3, KeepPartition: true}},
			WindowOffsets:  replay.Ranges{"orders": {0: {Start: 100, End: 200}, 1: {Start: 40, End: 40}, 2: {Start: 0, End: 30}}},
			WindowRecords:  130,
			SourceTopicIDs: map[string]string{"orders": "q7Lb3kKZTq2bWlvqVYcWYQ=="},
		},
		KeepUp: &zrun.KeepUp{WarmupSeconds: 5, StepSeconds: 20},
	}
	for _, f := range edit {
		f(r)
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	dir = filepath.Join(tmp, "r1")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string][]byte{"run.json": append(b, '\n'), "report.md": []byte("original\n")} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir, cfgPath
}

// seen replaces execute with one that keeps the options and stops the run there.
func seen(t *testing.T) (got *zrun.Options, calls *int) {
	t.Helper()
	got, calls = new(zrun.Options), new(int)
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		*got = o
		*calls++
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	return got, calls
}

const rerunUsage = "usage: understudy rerun <dir> [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]\n"

func TestRerunUsageErrors(t *testing.T) {
	dir, cfg := rerunFolder(t)
	_, calls := seen(t)
	for _, c := range []struct {
		args  []string
		says  string
		usage bool
	}{
		{[]string{"rerun"}, "understudy rerun: want one results folder, got 0 arguments\n", true},
		{[]string{"rerun", "a", "b"}, "understudy rerun: want one results folder, got 2 arguments\n", true},
		{[]string{"rerun", "a", "--cluster", "k", "b"}, "understudy rerun: want one results folder, got 2 arguments\n", true},
		{[]string{"rerun", "--bogus", dir}, "-bogus", true},
		{[]string{"rerun", dir, "--cluster"}, "flag needs an argument", true},
		{[]string{"rerun", dir, "-c", cfg, "--confirm", "keep-up"}, "understudy rerun: --confirm takes only broker-loss\n", false},
		// --confirm is checked before the folder is read.
		{[]string{"rerun", "no-such-folder", "-c", cfg, "--confirm", "keep-up"}, "understudy rerun: --confirm takes only broker-loss\n", false},
	} {
		var out, errOut bytes.Buffer
		code := run(c.args, &out, &errOut)
		if code != 2 || out.Len() != 0 || !strings.Contains(errOut.String(), c.says) ||
			c.usage && !strings.Contains(errOut.String(), rerunUsage) {
			t.Errorf("run(%q) exit %d, stdout %q, stderr %q; want 2, nothing and %q (usage line: %v)",
				c.args, code, out.String(), errOut.String(), c.says, c.usage)
		}
	}
	if *calls != 0 {
		t.Errorf("execute was called %d times, want none", *calls)
	}
}

// rerun -h says where the test and the clusters come from and describes each flag, as run -h
// does; a wrong number of folders gets the usage line alone.
func TestRerunHelpExplainsItsFlags(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"rerun", "-h"}, &out, &errOut)
	want := rerunUsage + `The test comes from <dir>/run.json, the clusters from the config file (-c).
  -c string
    	config file (default "understudy.yaml")
  -cluster string
    	key of clusters to run against, instead of the cluster the original ran against
  -config string
    	config file (same as -c) (default "understudy.yaml")
  -confirm string
    	broker-loss: confirms the broker-loss event ahead, without the prompt
  -confirm-target string
    	the target cluster's key: confirms a production target without the prompt
`
	if code != 2 || out.Len() != 0 || errOut.String() != want {
		t.Errorf("rerun -h: exit %d, stdout %q, stderr\n%s\nwant 2, nothing and\n%s", code, out.String(), errOut.String(), want)
	}
	errOut.Reset()
	code = run([]string{"rerun"}, &out, &errOut)
	if want := "understudy rerun: want one results folder, got 0 arguments\n" + rerunUsage; code != 2 || errOut.String() != want {
		t.Errorf("rerun: exit %d, stderr %q; want 2 and %q", code, errOut.String(), want)
	}
	errOut.Reset()
	run([]string{"run", "-h"}, &out, &errOut)
	if want := "key of clusters to run against, instead of target.cluster\n"; !strings.Contains(errOut.String(), want) {
		t.Errorf("run -h: stderr %q; want --cluster's own text, %q", errOut.String(), want)
	}
}

func TestRerunTakesItsFolderBeforeOrAfterItsFlags(t *testing.T) {
	dir, cfg := rerunFolder(t)
	for _, c := range []struct {
		args   []string
		target string
	}{
		{[]string{"rerun", dir, "-c", cfg, "--cluster", "lab2"}, "lab2"},
		{[]string{"rerun", "-c", cfg, "--cluster", "lab2", dir}, "lab2"},
		{[]string{"rerun", "-c", cfg, dir + "/", "--cluster=lab2"}, "lab2"},
		{[]string{"rerun", dir, "-c", cfg}, "lab"},
	} {
		got, calls := seen(t)
		var out, errOut bytes.Buffer
		code := run(c.args, &out, &errOut)
		if code != 1 || *calls != 1 {
			t.Errorf("run(%q): exit %d, execute called %d times, stderr %q; want it to reach execute", c.args, code, *calls, errOut.String())
			continue
		}
		if got.Config.Target.Cluster != c.target || got.Config.SourceCluster() != "lab" || got.ConfigPath != cfg {
			t.Errorf("run(%q): target %q, source %q, config path %q; want %q, lab, %q",
				c.args, got.Config.Target.Cluster, got.Config.SourceCluster(), got.ConfigPath, c.target, cfg)
		}
		if got.Rerun == nil || got.Rerun.Of.RunID != "20261226T100500Z-rr-lab" {
			t.Errorf("run(%q): Options.Rerun %+v, want the folder's run", c.args, got.Rerun)
		}
		if head, _, _ := strings.Cut(out.String(), "\n"); !strings.Contains(head, "("+dir+")") {
			t.Errorf("run(%q): first line %q, want it to name the folder as %s", c.args, head, dir)
		}
	}
}

// What the plan sets reaches the engine as it is: the recorded seed, timing and window.
func TestRerunExecutesWithTheRecordedSeedTimingAndWindow(t *testing.T) {
	seed := uint64(424242)
	dir, cfg := rerunFolder(t, func(r *zrun.Result) { r.KeepUp.Seed = &seed })
	got, _ := seen(t)
	var out, errOut bytes.Buffer
	run([]string{"rerun", dir, "-c", cfg}, &out, &errOut)
	if got.Seed != seed || got.Timing.Warmup != 5*time.Second || got.Timing.Step != 20*time.Second {
		t.Errorf("Seed %d, Timing %+v; want %d, 5s warmup and 20s steps (stderr %q)", got.Seed, got.Timing, seed, errOut.String())
	}
	if got.Rerun == nil || got.Rerun.Replay == nil || got.Rerun.Replay.WindowRecords != 130 || got.Rerun.Cluster != "lab" {
		t.Errorf("Options.Rerun %+v, want lab's 130 records", got.Rerun)
	}
	if got.Version != versionString() || got.Out != &out || (got.Prompt == nil) != (zrun.Terminal(os.Stdin) == nil) || got.ConfirmTarget != "" || got.ConfirmBrokerLoss {
		t.Errorf("Version %q, Out %v, Prompt %v, ConfirmTarget %q, ConfirmBrokerLoss %v; want this build's, stdout, the terminal and no confirmation",
			got.Version, got.Out, got.Prompt, got.ConfirmTarget, got.ConfirmBrokerLoss)
	}
}

// The current file's ${VAR}s come from the environment, as run's do, and --config is -c.
func TestRerunReadsTheEnvironment(t *testing.T) {
	dir, cfg := rerunFolder(t)
	b, err := os.ReadFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const old = "localhost:19092"
	if n := strings.Count(string(b), old); n != 1 {
		t.Fatalf("the config holds %q %d times, want once", old, n)
	}
	if err := os.WriteFile(cfg, []byte(strings.Replace(string(b), old, "${UNDERSTUDY_TEST_HOST}:19092", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("UNDERSTUDY_TEST_HOST", "example.test")
	got, calls := seen(t)
	var out, errOut bytes.Buffer
	run([]string{"rerun", dir, "--config", cfg, "--cluster", "lab2"}, &out, &errOut)
	if *calls != 1 {
		t.Fatalf("execute was called %d times, stderr %q; want the rerun to reach it", *calls, errOut.String())
	}
	if b := got.Config.TargetCluster().Brokers; len(b) != 1 || b[0] != "example.test:19092" {
		t.Errorf("brokers %v, want [example.test:19092]", b)
	}
}

// run's config file reaches the engine: run.json's config_path and report.md's Reproduce line name it.
func TestRunPassesItsConfigPath(t *testing.T) {
	_, cfg := rerunFolder(t)
	got, _ := seen(t)
	var out, errOut bytes.Buffer
	run([]string{"run", "-c", cfg}, &out, &errOut)
	if got.ConfigPath != cfg {
		t.Errorf("ConfigPath %q, want %q (stderr %q)", got.ConfigPath, cfg, errOut.String())
	}
}

func TestRerunRefusesBeforeExecuting(t *testing.T) {
	dir, cfg := rerunFolder(t)
	observe := resultsFolder(t)
	old := filepath.Join(t.TempDir(), "old")
	b, err := os.ReadFile(filepath.Join(dir, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	const now = `"schema_version": 14,`
	if n := strings.Count(string(b), now); n != 1 {
		t.Fatalf("run.json holds %q %d times, want once", now, n)
	}
	if err := os.Mkdir(old, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(old, "run.json"), []byte(strings.Replace(string(b), now, `"schema_version": 12,`, 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	_, calls := seen(t)
	for _, c := range []struct{ dir, says string }{
		{observe, "understudy rerun: " + observe + "/run.json: an observe run's load came from outside Understudy; there is nothing to repeat\n"},
		{old, "predates schema 13, which first records the source topic IDs a rerun checks"},
	} {
		var out, errOut bytes.Buffer
		code := run([]string{"rerun", c.dir, "-c", cfg}, &out, &errOut)
		if code != 1 || out.Len() != 0 || !strings.HasPrefix(errOut.String(), "understudy rerun: ") || !strings.Contains(errOut.String(), c.says) {
			t.Errorf("rerun %s: exit %d, stdout %q, stderr %q; want 1, nothing and %q", c.dir, code, out.String(), errOut.String(), c.says)
		}
	}
	if *calls != 0 {
		t.Errorf("execute was called %d times, want none", *calls)
	}
}

// folderFiles is each file in dir with its bytes.
func folderFiles(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		files[e.Name()] = string(b)
	}
	return files
}

func TestRerunWritesANewFolderAndLeavesTheOriginal(t *testing.T) {
	dir, cfg := rerunFolder(t)
	before := folderFiles(t, dir)
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		r := &zrun.Result{SchemaVersion: zrun.ResultSchemaVersion, RunID: "20261226T120000Z-rr-lab2", Status: "complete",
			Config: o.Config, Observer: map[string]string{"client.id": "understudy-observer"}}
		if o.Rerun != nil {
			r.RerunOf = &o.Rerun.Of
		}
		return r, nil
	}
	t.Cleanup(func() { execute = zrun.Execute })
	var out, errOut bytes.Buffer
	code := run([]string{"rerun", dir, "-c", cfg, "--cluster", "lab2"}, &out, &errOut)
	newDir := filepath.Join(filepath.Dir(cfg), "out", "20261226T120000Z-rr-lab2")
	first := "rerun of 20261226T100500Z-rr-lab (" + dir + "): 130 records at their recorded offsets, read from cluster lab and sent to cluster lab2"
	if head, _, _ := strings.Cut(out.String(), "\n"); code != 0 || head != first {
		t.Errorf("exit %d, first line %q, stderr %q; want 0 and %q", code, head, errOut.String(), first)
	}
	if done := "complete: results in " + newDir + "/ (8 files)"; !strings.Contains(out.String(), done) {
		t.Errorf("stdout %q, want %q", out.String(), done)
	}
	if _, err := os.Stat(filepath.Join(newDir, "run.json")); err != nil {
		t.Errorf("the rerun's run.json: %v", err)
	}
	if after := folderFiles(t, dir); !maps.Equal(after, before) {
		t.Errorf("the original folder changed: %d files before, %d after", len(before), len(after))
	}
}

func TestRerunPassesItsConfirmations(t *testing.T) {
	dir, cfg := rerunFolder(t)
	for _, args := range [][]string{
		{"rerun", dir, "-c", cfg, "--confirm-target=lab", "--confirm", "broker-loss"},
		{"rerun", "--confirm-target=lab", "--confirm", "broker-loss", "-c", cfg, dir},
	} {
		got, _ := seen(t)
		var out, errOut bytes.Buffer
		code := run(args, &out, &errOut)
		if code != 1 || got.ConfirmTarget != "lab" || !got.ConfirmBrokerLoss || got.Rerun == nil {
			t.Errorf("run(%q): exit %d, ConfirmTarget %q, ConfirmBrokerLoss %v, Rerun %+v, stderr %q; want lab, true and the folder's run",
				args, code, got.ConfirmTarget, got.ConfirmBrokerLoss, got.Rerun, errOut.String())
		}
	}
}

// A rerun ends with run's exit codes: 3 when a signal aborted it, 1 when preflight refused it,
// as when the source no longer holds the window.
func TestRerunExitCodes(t *testing.T) {
	dir, cfg := rerunFolder(t)
	t.Cleanup(func() { execute = zrun.Execute })
	refusal := fmt.Errorf("%w: the source no longer holds the window", zrun.ErrPreflight)
	for _, c := range []struct {
		status string
		err    error
		code   int
		says   string // on stderr
	}{
		{"aborted", nil, 3, ""},
		{"failed", refusal, 1, refusal.Error() + "\n"},
	} {
		execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
			return &zrun.Result{SchemaVersion: zrun.ResultSchemaVersion, RunID: "r-" + c.status, Status: c.status, Config: o.Config}, c.err
		}
		var out, errOut bytes.Buffer
		code := run([]string{"rerun", dir, "-c", cfg}, &out, &errOut)
		if code != c.code || errOut.String() != c.says || !strings.Contains(out.String(), "\n"+c.status+": results in ") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want %d, the results folder and %q", c.status, code, out.String(), errOut.String(), c.code, c.says)
		}
	}
}

// Ctrl-C cancels the context the run gets, so it stops sending load and writes what it has.
func TestRerunSignalReachesTheRun(t *testing.T) {
	dir, cfg := rerunFolder(t)
	// This test hears the signal too, so if rerun doesn't, the test fails rather than be killed.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt)
	defer signal.Stop(sigs)
	ended := false
	execute = func(ctx context.Context, _ zrun.Options) (*zrun.Result, error) {
		if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
			t.Error(err)
		}
		select {
		case <-ctx.Done():
			ended = true
		case <-time.After(3 * time.Second):
		}
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	var out, errOut bytes.Buffer
	run([]string{"rerun", dir, "-c", cfg}, &out, &errOut)
	if !ended {
		t.Errorf("SIGINT didn't end the run's context within 3 s (stderr %q)", errOut.String())
	}
}

func TestHelpListsRerun(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"help"}, &out, &errOut)
	lines := "  rerun     <dir> [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]\n" +
		"                                         repeat a run's recorded window, here or on another cluster\n"
	if code != 0 || !strings.Contains(out.String(), lines) {
		t.Errorf("help: exit %d, no lines %q in\n%s", code, lines, out.String())
	}
}

// init's own flags and argument, and that it reads stdin, the environment and -c. internal/wizard tests
// the rest.
func TestInitCommand(t *testing.T) {
	t.Chdir(t.TempDir())
	const mine = "version: 1\n"
	if err := os.WriteFile("understudy.yaml", []byte(mine), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("UNDERSTUDY_TEST_PASSWORD", "s3cret-9f")
	t.Cleanup(func() { stdin = os.Stdin })
	const login = "SASL_PLAINTEXT\nPLAIN\nunderstudy\n"
	for _, c := range []struct {
		name, input string
		args        []string
		code        int
		asks        bool // something on stdout
		says        string
	}{
		{"an argument", "", []string{"x"}, 2, false, "understudy init: unexpected argument \"x\"\n"},
		{"an argument after a flag", "", []string{"-c", "new.yaml", "x"}, 2, false, "understudy init: unexpected argument \"x\"\n"},
		{"help", "", []string{"-h"}, 2, false, "-config string"},
		{"a flag of the others'", "", []string{"--cluster", "bench"}, 2, false, "flag provided but not defined: -cluster\n"},
		{"the file is there", "", nil, 1, false, "understudy init: understudy.yaml exists, and init doesn't overwrite a file: move it, or name another with -c\nnothing written\n"},
		{"a bad answer", "bad\n", []string{"-c", "new.yaml"}, 1, true, "understudy init: the bootstrap servers: must be host:port, comma-separated\nnothing written\n"},
		{"--config", "bad\n", []string{"--config", "new.yaml"}, 1, true, "understudy init: the bootstrap servers: must be host:port, comma-separated\nnothing written\n"},
		{"a variable that isn't set", "127.0.0.1:1\n" + login + "UNDERSTUDY_TEST_UNSET\n", []string{"-c", "new.yaml"}, 1, true,
			"understudy init: the password variable: that variable isn't set: export it and start again\nnothing written\n"},
		{"a variable that is set", "127.0.0.1:1\n" + login + "UNDERSTUDY_TEST_PASSWORD\n", []string{"-c", "new.yaml"}, 1, true,
			"understudy init: 127.0.0.1:1: unable to dial: "},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if _, err := w.WriteString(c.input); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			stdin = r
			var out, errOut bytes.Buffer
			code := run(append([]string{"init"}, c.args...), &out, &errOut)
			if code != c.code || (out.Len() > 0) != c.asks || !strings.Contains(errOut.String(), c.says) {
				t.Errorf("exit %d, stdout %q, stderr %q; want %d, questions %t and %q", code, out.String(), errOut.String(), c.code, c.asks, c.says)
			}
			if b, err := os.ReadFile("understudy.yaml"); err != nil || string(b) != mine {
				t.Errorf("understudy.yaml holds %q, %v; want it as it was", b, err)
			}
			if _, err := os.Stat("new.yaml"); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("new.yaml: %v, want none", err)
			}
		})
	}
}

// On a terminal a bad answer is asked again. TestInitCommand has the same answer through a pipe, which ends init.
func TestInitOnATerminal(t *testing.T) {
	t.Chdir(t.TempDir())
	keyboard, terminal := openTerminal(t)
	t.Cleanup(func() { stdin = os.Stdin })
	stdin = terminal
	if _, err := keyboard.WriteString("bad\n\x04"); err != nil { // Ctrl-D ends the input
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	code := run([]string{"init"}, &out, &errOut)
	want := "must be host:port, comma-separated\nunderstudy init: the bootstrap servers: the input ended here\nnothing written\n"
	if code != 1 || errOut.String() != want {
		t.Errorf("exit %d, stderr %q; want 1 and %q", code, errOut.String(), want)
	}
}

func TestHelpListsInit(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"help"}, &out, &errOut)
	line := "\ncommands:\n  init      [-c FILE]                    ask about your cluster and topics, find the peak, and write the file\n"
	if code != 0 || !strings.Contains(out.String(), line) {
		t.Errorf("help: exit %d, no line %q in\n%s", code, line, out.String())
	}
}

func TestVersionNamesTargetPlatform(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"version"}, &out, &errOut); code != 0 {
		t.Fatalf("version exit = %d, want 0 (stderr %q)", code, errOut.String())
	}
	got := out.String()
	// The report must say which architecture produced it: the whole point of the tool
	// is comparing s390x with x86, so a result without GOARCH is untraceable.
	want := runtime.GOOS + "/" + runtime.GOARCH
	if !strings.Contains(got, want) {
		t.Fatalf("version output %q does not name the platform %q", got, want)
	}
	if !strings.Contains(got, runtime.Version()) {
		t.Fatalf("version output %q does not name the Go version %q", got, runtime.Version())
	}
}

func TestUsageErrors(t *testing.T) {
	for _, args := range [][]string{{"run", "--bogus"}, {"run", "brokerloss"}, {"validate", "-c"}, {"preflight", "--test", "x.yaml"},
		// Only run sends load, so only run takes --confirm-target.
		{"run", "--confirm-target"}, {"preflight", "--confirm-target=lab"}, {"validate", "--confirm-target", "lab"}} {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 {
			t.Errorf("run(%q) exit = %d, want 2 (usage); stderr %q", args, code, errOut.String())
		}
	}
}

// Each command reads understudy.yaml from the working directory when -c is left out. A
// missing file is a config error (1), which also shows the command exists: an unknown
// command is a usage error (2).
func TestCommandsDefaultToUnderstudyYAML(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, cmd := range []string{"run", "preflight", "validate"} {
		var out, errOut bytes.Buffer
		if code := run([]string{cmd}, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "open understudy.yaml") {
			t.Errorf("%s without -c: exit %d, stderr %q", cmd, code, errOut.String())
		}
	}
}

// run passes --confirm-target to the engine, which checks it against the target (see
// internal/run TestConfirm).
func TestRunPassesConfirmTarget(t *testing.T) {
	var got zrun.Options
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		got = o
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml", "--confirm-target=laptop-docker"}, &out, &errOut)
	if code != 1 || got.ConfirmTarget != "laptop-docker" || !strings.Contains(errOut.String(), "stopped by the test") {
		t.Errorf("run --confirm-target=laptop-docker: exit %d, Options.ConfirmTarget %q, stderr %q", code, got.ConfirmTarget, errOut.String())
	}
}

func TestRunPassesConfirmBrokerLoss(t *testing.T) {
	var got zrun.Options
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		got = o
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m4-brokerloss.yaml", "--confirm", "broker-loss"}, &out, &errOut)
	if code != 1 || !got.ConfirmBrokerLoss || !strings.Contains(errOut.String(), "stopped by the test") {
		t.Errorf("run --confirm broker-loss: exit %d, Options.ConfirmBrokerLoss %v, stderr %q", code, got.ConfirmBrokerLoss, errOut.String())
	}
}

func TestRunConfirmTakesOnlyBrokerLoss(t *testing.T) {
	called := false
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		called = true
		return nil, errors.New("stopped by the test")
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml", "--confirm", "keep-up"}, &out, &errOut)
	if code != 2 || called || !strings.Contains(errOut.String(), "understudy run: --confirm takes only broker-loss") {
		t.Errorf("run --confirm keep-up: exit %d, executed %v, stderr %q", code, called, errOut.String())
	}
}

// --confirm's value is checked before the config file is read: this one doesn't exist, and
// reading it first would exit 1 for the file.
func TestRunChecksConfirmBeforeItReadsTheFile(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"run", "--confirm", "keep-up", "-c", filepath.Join(t.TempDir(), "gone.yaml")}, &out, &errOut)
	if want := "understudy run: --confirm takes only broker-loss\n"; code != 2 || out.Len() != 0 || errOut.String() != want {
		t.Errorf("run --confirm keep-up on a missing file: exit %d, stdout %q, stderr %q; want 2, nothing and %q", code, out.String(), errOut.String(), want)
	}
}

// A run ends with its verdict on the terminal, not only in the results folder.
func TestRunPrintsTheVerdicts(t *testing.T) {
	const verdict = "✅ Sustains at least 5x the recorded window's rate: every step passed. p99 7.1 ms at 5x."
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		o.Config.Output.Dir = t.TempDir()
		return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config, KeepUp: &zrun.KeepUp{Verdict: verdict}}, nil
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut)
	if code != 0 || !strings.Contains(out.String(), "\n"+verdict+"\n") {
		t.Errorf("run: exit %d, stdout %q, stderr %q; want the verdict on a line of its own", code, out.String(), errOut.String())
	}
}

// A no-loss failure exits 1, so a script can't miss lost records; the run itself still
// completed, and a keep-up failure alone exits 0.
func TestRunExitsOneWhenNoLossFails(t *testing.T) {
	for _, c := range []struct {
		status string
		code   int
	}{{"fail", 1}, {"pass", 0}, {"inconclusive", 0}} {
		execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
			o.Config.Output.Dir = t.TempDir()
			return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config, NoLoss: &zrun.NoLoss{Status: c.status, Verdict: "v"}}, nil
		}
		t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
		t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
		var out, errOut bytes.Buffer
		if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != c.code {
			t.Errorf("no-loss %s: exit %d, want %d (stderr %q)", c.status, code, c.code, errOut.String())
		}
	}
	t.Cleanup(func() { execute = zrun.Execute })
}

// A catch-up failure is a capacity verdict, as a keep-up failure is: it exits 0. Only
// no-loss exits 1.
func TestRunExitsZeroWhenCatchUpFails(t *testing.T) {
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		o.Config.Output.Dir = t.TempDir()
		return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config,
			CatchUp: &zrun.CatchUp{Status: "fail", Verdict: "❌ Catch-up: 1,000 records still behind after 3 min; lag had stopped falling."},
			NoLoss:  &zrun.NoLoss{Status: "pass", Verdict: "v"}}, nil
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != 0 {
		t.Errorf("catch-up fail, no-loss pass: exit %d, want 0 (stderr %q)", code, errOut.String())
	}
}

// A broker-loss failure is a recovery verdict, as catch-up's is: it exits 0. Only no-loss
// exits 1. A pin: this already holds, so its proof is the mutation row that makes exit 1
// depend on broker-loss (cli.tsv).
func TestRunExitsZeroWhenBrokerLossFails(t *testing.T) {
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		o.Config.Output.Dir = t.TempDir()
		return &zrun.Result{RunID: "r1", Status: "complete", Config: o.Config,
			BrokerLoss: &zrun.BrokerLoss{Status: "fail", Verdict: "❌ Broker loss: broker 12 never returned within 240 s."},
			NoLoss:     &zrun.NoLoss{Status: "pass", Verdict: "v"}}, nil
	}
	t.Cleanup(func() { execute = zrun.Execute })
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != 0 {
		t.Errorf("broker-loss fail, no-loss pass: exit %d, want 0 (stderr %q)", code, errOut.String())
	}
}

// labWindow sets the two variables lab/m2-keepup.yaml reads its window from.
func labWindow(t *testing.T) {
	t.Helper()
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
}

// How a run ends sets its exit code and what stderr says; the results folder is written
// either way. A run that failed after preflight (its session, or observe's lag sampler,
// didn't open) returns no error, so only its status can say it measured nothing. Without a ladder
// the question is what a broker loss does: broker-loss that didn't run left it open, and so did
// no-loss, when it was on and didn't pass. With a ladder there is a result either way.
func TestRunExitCodes(t *testing.T) {
	brokerLoss := func(status string) *zrun.BrokerLoss { return &zrun.BrokerLoss{Status: status, Verdict: "v"} }
	pair := func(brokerLossStatus, noLossStatus string) zrun.Result {
		return zrun.Result{Status: "complete", BrokerLoss: brokerLoss(brokerLossStatus), NoLoss: &zrun.NoLoss{Status: noLossStatus, Verdict: "v"}}
	}
	ladder := pair("pass", "inconclusive")
	ladder.KeepUp = &zrun.KeepUp{Verdict: "k"}
	for _, c := range []struct {
		name string
		r    zrun.Result
		code int
		says string
	}{
		{"failed", zrun.Result{Status: "failed", Reason: "end offsets of [t]: refused", KeepUp: &zrun.KeepUp{}}, 1,
			"understudy: the run failed: end offsets of [t]: refused\n"},
		{"failed with no keep-up", zrun.Result{Status: "failed", Reason: "lag sampler: refused"}, 1,
			"understudy: the run failed: lag sampler: refused\n"},
		{"broker-loss alone, not run", zrun.Result{Status: "complete", BrokerLoss: brokerLoss("not run")}, 1, ""},
		{"broker-loss alone, failed", zrun.Result{Status: "complete", BrokerLoss: brokerLoss("fail")}, 0, ""},
		{"broker-loss after a ladder, not run", zrun.Result{Status: "complete", KeepUp: &zrun.KeepUp{Verdict: "k"}, BrokerLoss: brokerLoss("not run")}, 0, ""},
		{"broker-loss alone, not run for a signal", zrun.Result{Status: "aborted", BrokerLoss: brokerLoss("not run")}, 3, ""},
		{"no ladder, not run, no-loss inconclusive", pair("not run", "inconclusive"), 1, ""},
		{"no ladder, pass, no-loss inconclusive", pair("pass", "inconclusive"), 1, ""},
		{"no ladder, pass, no-loss fail", pair("pass", "fail"), 1, ""},
		{"no ladder, pass, no-loss pass", pair("pass", "pass"), 0, ""},
		{"no ladder, fail, no-loss pass", pair("fail", "pass"), 0, ""},
		{"after a ladder, no-loss inconclusive", ladder, 0, ""},
		{"observe mode", zrun.Result{Status: "complete"}, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
				o.Config.Output.Dir = dir
				r := c.r
				r.RunID, r.Config = "r1", o.Config
				return &r, nil
			}
			t.Cleanup(func() { execute = zrun.Execute })
			labWindow(t)
			var out, errOut bytes.Buffer
			if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != c.code || errOut.String() != c.says {
				t.Errorf("exit %d, stderr %q; want %d, stderr %q", code, errOut.String(), c.code, c.says)
			}
			if _, err := os.Stat(filepath.Join(dir, "r1", "run.json")); err != nil {
				t.Errorf("run.json was not written: %v", err)
			}
		})
	}
}

// executes replaces execute with one that ends as r and err say, with its results under out. With formats
// it writes only those.
func executes(t *testing.T, out string, r zrun.Result, err error, formats ...string) {
	t.Helper()
	execute = func(_ context.Context, o zrun.Options) (*zrun.Result, error) {
		o.Config.Output.Dir = out
		if len(formats) > 0 {
			o.Config.Output.Formats = formats
		}
		r := r
		r.SchemaVersion, r.Config = zrun.ResultSchemaVersion, o.Config
		return &r, err
	}
	t.Cleanup(func() { execute = zrun.Execute })
}

// D9: when only the page fails, the run ends as it would have, and then says so. A run that would have
// exited 0 exits 1.
func TestRunWhenThePageFails(t *testing.T) {
	labWindow(t)
	noLoss := func(status string) *zrun.NoLoss { return &zrun.NoLoss{Status: status, Verdict: "no-loss: " + status} }
	for _, c := range []struct {
		name string
		r    zrun.Result
		code int
	}{
		{"complete", zrun.Result{RunID: "r1", Status: "complete", NoLoss: noLoss("pass")}, 1},
		{"stopped", zrun.Result{RunID: "r1", Status: "aborted", NoLoss: noLoss("inconclusive")}, 3},
		{"no-loss failed", zrun.Result{RunID: "r1", Status: "complete", NoLoss: noLoss("fail")}, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			html := filepath.Join(dir, "r1", "report.html")
			if err := os.MkdirAll(html, 0o755); err != nil {
				t.Fatal(err)
			}
			executes(t, dir, c.r, nil)
			var out, errOut bytes.Buffer
			if code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut); code != c.code {
				t.Errorf("exit %d, want %d", code, c.code)
			}
			for _, want := range []string{"\n" + c.r.Status + ": results in " + dir + "/r1/ (7 files)\n", "\n" + c.r.NoLoss.Verdict + "\n"} {
				if !strings.Contains(out.String(), want) {
					t.Errorf("stdout %q lacks %q", out.String(), want)
				}
			}
			if want := "understudy: writing results: " + html + ": can't make the page ("; !strings.HasPrefix(errOut.String(), want) {
				t.Errorf("stderr %q, want it to start %q", errOut.String(), want)
			}
			if to, err := os.Readlink(filepath.Join(dir, "latest")); err != nil || to != "r1" {
				t.Errorf("latest points at %q (%v), want r1", to, err)
			}
		})
	}
}

// When any other results file can't be written, the run stops there: exit 1, no results line, and latest
// isn't moved to a folder that lacks files.
func TestRunWhenAnotherFileFails(t *testing.T) {
	labWindow(t)
	dir := t.TempDir()
	bad := filepath.Join(dir, "r1", "timeseries.csv")
	if err := os.MkdirAll(bad, 0o755); err != nil {
		t.Fatal(err)
	}
	executes(t, dir, zrun.Result{RunID: "r1", Status: "complete"}, nil)
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut)
	if want := "understudy: writing results: " + bad + ": is a directory\n"; code != 1 || out.String() != "" || errOut.String() != want {
		t.Errorf("exit %d, stdout %q, stderr %q; want 1, nothing and %q", code, out.String(), errOut.String(), want)
	}
	if to, err := os.Readlink(filepath.Join(dir, "latest")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("latest points at %q (%v), want no latest", to, err)
	}
}

func TestRunCountsItsFiles(t *testing.T) {
	labWindow(t)
	for format, want := range map[string]string{"json": "(1 file)", "html": "(2 files)"} {
		dir := t.TempDir()
		executes(t, dir, zrun.Result{RunID: "r1", Status: "complete"}, nil, format)
		var out, errOut bytes.Buffer
		code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut)
		if line := "\ncomplete: results in " + dir + "/r1/ " + want + "\n"; code != 0 || !strings.Contains(out.String(), line) {
			t.Errorf("formats [%s]: exit %d, stdout %q, stderr %q; want 0 and %q", format, code, out.String(), errOut.String(), line)
		}
	}
}

// D10: latest points at the newest run, whatever became of it. What a user has there stays, and costs the
// run a line on stderr.
func TestRunMovesLatest(t *testing.T) {
	labWindow(t)
	dir := t.TempDir()
	latest := filepath.Join(dir, "latest")
	refusal := fmt.Errorf("%w: no broker answers", zrun.ErrPreflight)
	rerunOf, cfg := rerunFolder(t)
	for _, c := range []struct {
		args []string
		r    zrun.Result
		err  error
		code int
		says string // on stderr
	}{
		{[]string{"run", "-c", "../../lab/m2-keepup.yaml"}, zrun.Result{RunID: "r1", Status: "complete"}, nil, 0, ""},
		{[]string{"run", "-c", "../../lab/m2-keepup.yaml"}, zrun.Result{RunID: "r2", Status: "failed"}, refusal, 1, refusal.Error() + "\n"},
		{[]string{"rerun", rerunOf, "-c", cfg}, zrun.Result{RunID: "r3", Status: "complete"}, nil, 0, ""},
	} {
		executes(t, dir, c.r, c.err)
		var out, errOut bytes.Buffer
		if code := run(c.args, &out, &errOut); code != c.code || errOut.String() != c.says {
			t.Errorf("%s, %s: exit %d, stderr %q; want %d and %q", c.args[0], c.r.RunID, code, errOut.String(), c.code, c.says)
		}
		if to, err := os.Readlink(latest); err != nil || to != c.r.RunID {
			t.Errorf("%s: latest points at %q (%v), want %s", c.args[0], to, err, c.r.RunID)
		}
	}

	dir = t.TempDir()
	latest = filepath.Join(dir, "latest")
	if err := os.WriteFile(latest, []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}
	executes(t, dir, zrun.Result{RunID: "r1", Status: "complete"}, nil)
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-c", "../../lab/m2-keepup.yaml"}, &out, &errOut)
	if want := "understudy: " + latest + " not updated: it exists and isn't a link\n"; code != 0 || errOut.String() != want {
		t.Errorf("with a file called latest: exit %d, stderr %q; want 0 and %q", code, errOut.String(), want)
	}
	if b, err := os.ReadFile(latest); err != nil || string(b) != "mine" {
		t.Errorf("the file called latest holds %q now (%v)", b, err)
	}
}

const runUsage = "usage: understudy run [test…] [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]\n"

// run takes test names before, between and after its flags (D1). The tests named are the only
// ones on, whatever the file enables; with none named, the file's flags stand (D2).
func TestRunTakesTestNames(t *testing.T) {
	labWindow(t)
	const file = "../../lab/m2-keepup.yaml" // keep-up and no-loss are on in it
	for _, c := range []struct{ args, named, on string }{
		{"-c " + file, "", "keep-up no-loss"},
		{"broker-loss -c " + file, "broker-loss", "broker-loss"},
		{"-c " + file + " broker-loss", "broker-loss", "broker-loss"},
		{"no-loss -c " + file + " broker-loss --cluster laptop-docker keep-up", "no-loss broker-loss keep-up", "keep-up broker-loss no-loss"},
		// Without a ladder, with and without the confirmation.
		{"broker-loss no-loss -c " + file, "broker-loss no-loss", "broker-loss no-loss"},
		{"broker-loss no-loss --confirm broker-loss -c " + file, "broker-loss no-loss", "broker-loss no-loss"},
		{"catch-up catch-up --config=" + file, "catch-up catch-up", "keep-up catch-up"},
		// --confirm takes the word after it, so this names broker-loss once.
		{"--confirm broker-loss broker-loss -c " + file, "broker-loss", "broker-loss"},
		{"-c " + file + " -- keep-up", "keep-up", "keep-up"},
	} {
		got, calls := seen(t)
		var out, errOut bytes.Buffer
		run(append([]string{"run"}, strings.Fields(c.args)...), &out, &errOut)
		if *calls != 1 {
			t.Errorf("run %s: execute called %d times, stderr %q; want it to reach execute once", c.args, *calls, errOut.String())
			continue
		}
		named, on := strings.Join(got.Tests, " "), strings.Join(got.Config.Tests.Names(), " ")
		if named != c.named || on != c.on || got.ConfigPath != file {
			t.Errorf("run %s: named %q, on %q, config path %q; want %q, %q, %q", c.args, named, on, got.ConfigPath, c.named, c.on, file)
		}
	}
}

// run's --cluster picks the target: dropped, the load would go to the cluster the file names.
func TestRunPassesItsCluster(t *testing.T) {
	_, cfg := rerunFolder(t)
	got, calls := seen(t)
	var out, errOut bytes.Buffer
	run([]string{"run", "keep-up", "-c", cfg, "--cluster", "lab2"}, &out, &errOut)
	if *calls != 1 || got.Config.Target.Cluster != "lab2" {
		t.Errorf("run keep-up --cluster lab2: execute called %d times, options %+v, stderr %q; want target lab2", *calls, *got, errOut.String())
	}
}

// An unknown test is a usage error, found before the config file is read: this one doesn't
// exist. preflight and validate take no test names.
func TestRunRefusesAnUnknownTest(t *testing.T) {
	_, calls := seen(t)
	for _, c := range []struct {
		args []string
		says string
	}{
		{[]string{"run", "keep-up", "-c", filepath.Join(t.TempDir(), "gone.yaml"), "brokerloss"},
			`understudy run: unknown test "brokerloss": the tests are keep-up, catch-up, no-loss, broker-loss` + "\n" + runUsage},
		{[]string{"preflight", "keep-up"}, `understudy preflight: unexpected argument "keep-up" (tests are named on understudy run)` + "\n"},
		{[]string{"validate", "keep-up"}, `understudy validate: unexpected argument "keep-up" (tests are named on understudy run)` + "\n"},
	} {
		var out, errOut bytes.Buffer
		if code := run(c.args, &out, &errOut); code != 2 || out.Len() != 0 || errOut.String() != c.says {
			t.Errorf("run(%q): exit %d, stdout %q, stderr %q; want 2, nothing and %q", c.args, code, out.String(), errOut.String(), c.says)
		}
	}
	if *calls != 0 {
		t.Errorf("execute was called %d times, want none", *calls)
	}
}

func TestRunHelpSaysWhatNamingATestDoes(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"run", "-h"}, &out, &errOut)
	want := runUsage + "Naming tests (keep-up, catch-up, no-loss, broker-loss) runs only those, whatever the file enables. Catch-up and no-loss bring keep-up with them. The exception, in mirror mode, is broker-loss and no-loss named together, without catch-up: no-loss then checks only broker-loss's 1× traffic. Name keep-up too to get the ladder.\n" +
		"  -c string\n"
	if code != 2 || out.Len() != 0 || !strings.HasPrefix(errOut.String(), want) || !strings.Contains(errOut.String(), "\n  -confirm string\n") {
		t.Errorf("run -h: exit %d, stdout %q, stderr\n%s\nwant 2, nothing, -confirm, and it to start with\n%s", code, out.String(), errOut.String(), want)
	}
	out.Reset()
	run([]string{"help"}, &out, &errOut)
	if line := "\n  run       [test…] [-c FILE] "; !strings.Contains(out.String(), line) {
		t.Errorf("help: no %q in\n%s", line, out.String())
	}
}

// --confirm broker-loss on a run that won't do broker-loss is refused (D5). Ignored, it would
// cost hours of ladder with no broker-loss after it. The advice fits both runs below: a name
// wins over the file, so enabling broker-loss there helps only a run that names no test.
func TestRunRefusesConfirmWithoutBrokerLoss(t *testing.T) {
	labWindow(t)
	const want = "understudy run: --confirm broker-loss, but this run won't do broker-loss: name broker-loss too, or, with no test named, enable it in the file\n"
	for _, args := range []string{
		"-c ../../lab/m2-keepup.yaml",             // off in the file
		"keep-up -c ../../lab/m4-brokerloss.yaml", // on in the file, but not named
	} {
		_, calls := seen(t)
		var out, errOut bytes.Buffer
		code := run(append([]string{"run", "--confirm", "broker-loss"}, strings.Fields(args)...), &out, &errOut)
		if code != 2 || out.Len() != 0 || errOut.String() != want || *calls != 0 {
			t.Errorf("run --confirm broker-loss %s: exit %d, stdout %q, stderr %q, execute called %d times; want 2, nothing, %q and none",
				args, code, out.String(), errOut.String(), *calls, want)
		}
	}
}

// validate prints one line for the test and one for the cluster, each with its hash.
func validateLines(t *testing.T, args ...string) (test, cluster string) {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := run(append([]string{"validate"}, args...), &out, &errOut); code != 0 {
		t.Fatalf("validate %q: exit %d, stderr %q", args, code, errOut.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "test     ") || !strings.HasPrefix(lines[1], "cluster  ") {
		t.Fatalf("validate output = %q", out.String())
	}
	return strings.Fields(lines[0])[1], strings.Fields(lines[1])[1]
}

// The lab file runs on the laptop or the Linode with the same test hash: that is how
// "same test, different platform" is proven. Only the cluster hash differs.
func TestSameTestOnBothLabClusters(t *testing.T) {
	t.Setenv("UNDERSTUDY_LINODE_HOST", "203.0.113.7")
	laptopTest, laptopCluster := validateLines(t, "-c", "../../lab/m1-datagen.yaml")
	linodeTest, linodeCluster := validateLines(t, "-c", "../../lab/m1-datagen.yaml", "--cluster", "linode")
	if len(laptopTest) != 64 || laptopTest != linodeTest {
		t.Errorf("test hash laptop %q, linode %q: must be equal", laptopTest, linodeTest)
	}
	if laptopCluster == linodeCluster {
		t.Errorf("both clusters hash to %q", laptopCluster)
	}
	if fiveX, _ := validateLines(t, "-c", "../../lab/m1-datagen-5x.yaml"); fiveX == laptopTest {
		t.Error("the 5x test has the same hash as the 1x test")
	}
}

// validate prints each event's reading (S8), so that `at` and the event's length being step
// time, after the multiple, shows before a run. validate reads no records, so the reading is
// in recorded time. The exit code isn't asserted: it follows what Unsupported lists.
func TestValidatePrintsEachEventInStepTime(t *testing.T) {
	b, err := os.ReadFile("../../lab/m2-keepup.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const loop = "    loop: true\n"
	if n := strings.Count(string(b), loop); n != 1 {
		t.Fatalf("fixture edit: %q occurs %d times in lab/m2-keepup.yaml, need exactly 1", loop, n)
	}
	body := strings.Replace(string(b), loop, loop+"    events:\n      - at: 30s\n        pause: 10s\n", 1)
	path := filepath.Join(t.TempDir(), "m2-keepup-pause.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("UNDERSTUDY_WINDOW_FROM", "2026-12-05T10:00:00Z")
	t.Setenv("UNDERSTUDY_WINDOW_TO", "2026-12-05T10:03:00Z")
	var out, errOut bytes.Buffer
	code := run([]string{"validate", "-c", path}, &out, &errOut)
	const want = "event    events[0]: pause at 30s for 10s of step time: holds 10s of the recorded window at 1x, 20s at 2x, 30s at 3x, 50s at 5x"
	if !strings.Contains(out.String(), "\n"+want+"\n") {
		t.Errorf("validate (exit %d): stdout\n%s\nwant the line\n%s\nstderr %q", code, out.String(), want, errOut.String())
	}
}

// With keep-up off there is no ladder, and validate prints nothing about the events at each
// multiple. It names the tests in the ladder's place only for a file that runs without one:
// broker-loss, with or without no-loss, in mirror mode. With no test named, run refuses any other
// with keep-up off, and validate says only that it is off. Catch-up and no-loss are on when the
// file leaves them out.
func TestValidateSaysWhatRunsWithoutALadder(t *testing.T) {
	labWindow(t)
	b, err := os.ReadFile("../../lab/m2-keepup.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const (
		ladder       = "keep-up [1 2 3 5] × 5 min after 1 min warmup"
		noCatchUp    = "  catchUp:\n    enabled: false\n"
		noNoLoss     = "  noLoss:\n    enabled: false\n"
		brokerLoss   = "  brokerLoss:\n    enabled: true\n"
		window       = "  window:\n    from: \"${UNDERSTUDY_WINDOW_FROM}\"\n    to: \"${UNDERSTUDY_WINDOW_TO}\"\n"
		loopComment  = "    # A 3-minute window can't fill 6-minute steps at 5x without looping.\n"
		mirrorSource = window + "  conditions:\n" + loopComment + "    loop: true\n"
		event        = "    events:\n      - at: 30s\n        pause: 10s\n"
	)
	for _, c := range []struct {
		name, mode, keepUp, others string
		plan                       string
		events, code               int
	}{
		{"broker-loss by itself", "mirror", "false", noCatchUp + noNoLoss + brokerLoss, "broker-loss at 1×, after 1 min warmup", 0, 0},
		{"keep-up and broker-loss", "mirror", "true", noCatchUp + noNoLoss + brokerLoss, ladder, 1, 0},
		{"every test off", "mirror", "false", noCatchUp + noNoLoss, "keep-up off", 0, 1},
		{"keep-up off, catch-up left out", "mirror", "false", noNoLoss + brokerLoss, "keep-up off", 0, 1},
		{"the pair, no-loss left out", "mirror", "false", noCatchUp + brokerLoss, "broker-loss and no-loss at 1×, after 1 min warmup", 0, 0},
		{"the pair", "mirror", "false", noCatchUp + "  noLoss:\n    enabled: true\n" + brokerLoss, "broker-loss and no-loss at 1×, after 1 min warmup", 0, 0},
		{"no-loss by itself", "mirror", "false", noCatchUp, "keep-up off", 0, 1},
		{"the pair in shadow mode", "shadow", "false", noCatchUp + brokerLoss, "keep-up off", 0, 1},
		{"broker-loss alone in shadow mode", "shadow", "false", noCatchUp + noNoLoss + brokerLoss, "keep-up off", 0, 1},
		{"broker-loss alone in observe mode", "observe", "false", noCatchUp + noNoLoss + brokerLoss, "keep-up off", 0, 1},
	} {
		source, replayAs, multiples := mirrorSource+event, "      replayAs: understudy.m2.replay\n", "[1, 2, 3, 5]"
		switch c.mode {
		case "shadow": // it tails live records, so it takes no window
			source = "  conditions:\n" + event
		case "observe": // it replays nothing, so it takes no window, conditions, replayAs or ladder
			source, replayAs, multiples = "", "", "[1]"
		}
		body := string(b)
		for _, r := range [][2]string{
			{"  mode: mirror\n", "  mode: " + c.mode + "\n"},
			{"      replayAs: understudy.m2.replay\n", replayAs},
			{"[1, 2, 3, 5]", multiples},
			{mirrorSource, source},
			{"  keepUp:\n", "  keepUp:\n    enabled: " + c.keepUp + "\n"},
			{noCatchUp + "  noLoss:\n    enabled: true\n", c.others},
		} {
			if n := strings.Count(body, r[0]); n != 1 {
				t.Fatalf("fixture edit: %q occurs %d times in lab/m2-keepup.yaml, need exactly 1", r[0], n)
			}
			body = strings.Replace(body, r[0], r[1], 1)
		}
		path := filepath.Join(t.TempDir(), "alone.yaml")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		var out, errOut bytes.Buffer
		code := run([]string{"validate", "-c", path}, &out, &errOut)
		test, rest, _ := strings.Cut(out.String(), "\n")
		if want := "  m2-keepup (" + c.mode + ", topics [understudy.m1.datagen], " + c.plan + ")"; code != c.code || !strings.HasSuffix(test, want) {
			t.Errorf("%s: validate exits %d, stderr %q, and its test line is\n%s\nwant %d, and it to end\n%s",
				c.name, code, errOut.String(), test, c.code, want)
		}
		if n := strings.Count(rest, "\nevent "); n != c.events {
			t.Errorf("%s: validate prints %d event lines, want %d:\n%s", c.name, n, c.events, out.String())
		}
	}
}

// validate reads no records, and shadow's events hold what arrives live, so a reading in
// recorded time would be wrong: validate prints none, and preflight prints them in records.
func TestValidateShadowPrintsNoRecordedTimeReading(t *testing.T) {
	const body = `version: 1
name: shadow-validate
source:
  mode: shadow
  cluster: lab
  topics:
    - name: payments
      replayAs: bench.payments
  conditions:
    events:
      - at: 30s
        pause: 10s
clusters:
  lab:
    bootstrap: localhost:9092
    security:
      protocol: PLAINTEXT
    metrics:
      prometheus: ["localhost:9404"]
target:
  cluster: lab
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
`
	path := filepath.Join(t.TempDir(), "shadow.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run([]string{"validate", "-c", path}, &out, &errOut); code != 0 {
		t.Fatalf("validate: exit %d, stderr %q", code, errOut.String())
	}
	if !strings.HasPrefix(out.String(), "test     ") {
		t.Fatalf("validate printed no hashes: %q", out.String())
	}
	for _, s := range []string{"event ", "recorded window"} {
		if strings.Contains(out.String(), s) {
			t.Errorf("validate of a shadow config says %q:\n%s", s, out.String())
		}
	}
}

func TestValidateRefusesWhatThisBuildCantRun(t *testing.T) {
	// The Linode cluster without its host variable is a config error, not a crash.
	t.Setenv("UNDERSTUDY_LINODE_HOST", "")
	var out, errOut bytes.Buffer
	code := run([]string{"validate", "-c", "../../lab/m1-datagen.yaml", "--cluster", "linode"}, &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "${UNDERSTUDY_LINODE_HOST} is not set") {
		t.Errorf("validate linode without host: exit %d, stderr %q", code, errOut.String())
	}
	// The schema's example is valid, but asks for things not built yet.
	out.Reset()
	errOut.Reset()
	code = run([]string{"validate", "-c", "../../examples/understudy.yaml"}, &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "is valid, but this build can't run it") || !strings.Contains(errOut.String(), "flink: not built yet") {
		t.Errorf("validate example: exit %d, stderr %q", code, errOut.String())
	}
	if !strings.HasPrefix(out.String(), "test     ") {
		t.Errorf("validate still prints the hashes of a valid file: %q", out.String())
	}
}

func TestUnknownCommandIsUsageError(t *testing.T) {
	cases := [][]string{nil, {"bogus"}, {"run-everything"}}
	for _, args := range cases {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 {
			t.Errorf("run(%q) exit = %d, want 2", args, code)
		}
		if out.Len() != 0 {
			t.Errorf("run(%q) wrote %q to stdout; usage errors belong on stderr", args, out.String())
		}
	}
}
