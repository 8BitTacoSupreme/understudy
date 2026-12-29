// Command understudy observes a Confluent Platform cluster under external load and scores
// its capacity, headroom and per-core efficiency, so x86 and IBM Z (s390x) runs can be
// compared on the same terms.
//
// Subcommands are added phase by phase (see docs/spec and the README). Any other
// subcommand is a usage error, never a silent no-op.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	"github.com/8BitTacoSupreme/understudy/internal/rerun"
	zrun "github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/wizard"
)

// version is set at release time with -ldflags "-X main.version=<tag>".
// Development builds leave it as "dev" and rely on the VCS stamp from the build info.
var version = "dev"

// execute is zrun.Execute; tests replace it to see the options run and rerun pass.
var execute = zrun.Execute

// stdin is where init reads its answers; tests replace it.
var stdin = os.Stdin

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run dispatches a subcommand and returns the process exit code.
// 0 = success, 1 = failed (bad config, preflight, a failed run, a no-loss fail, without a keep-up
// ladder also a broker-loss that wasn't run or a no-loss that didn't pass, results that couldn't all be
// written, a refused or failed report or rerun, an init that wrote no file or left something to do),
// 2 = usage error, 3 = aborted by a signal (a partial report was still written).
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "version", "--version", "-v":
		fmt.Fprintln(stdout, versionString())
		return 0
	case "help", "--help", "-h":
		usage(stdout)
		return 0
	case "init":
		return initCmd(args[1:], stdout, stderr)
	case "validate":
		return validate(args[1:], stdout, stderr)
	case "run":
		return runCmd(args[1:], stdout, stderr)
	case "preflight":
		return preflightCmd(args[1:], stdout, stderr)
	case "report":
		return reportCmd(args[1:], stdout, stderr)
	case "rerun":
		return rerunCmd(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "understudy: unknown command %q\n\n", args[0])
		usage(stderr)
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: understudy <command> [flags]

commands:
  init      [-c FILE]                    ask about your cluster and topics, find the peak, and write the file
  run       [test…] [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]
                                         run the tests the file enables, or only the ones named (keep-up,
                                         catch-up, no-loss, broker-loss), and write results/<run_id>/
  preflight [-c FILE] [--cluster NAME]   run only the checks, incl. found/missing broker metrics
  validate  [-c FILE] [--cluster NAME]   check the file; print the test hash, and anything this build can't run
  report    <dir>                        rebuild the report from a results folder
  rerun     <dir> [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]
                                         repeat a run's recorded window, here or on another cluster
  version   print version, VCS revision, Go version and target platform

-c defaults to understudy.yaml. --cluster runs the same test against another key of the
file's clusters; the test hash doesn't change.

A run that sends load to a cluster marked production (clusters.<key>.production, true
unless set to false) stops and asks you to type the cluster's key. --confirm-target NAME
gives it ahead, for runs without a terminal; a NAME that isn't the target refuses the run.
`)
}

// newFlags is the flag set run, preflight, validate and rerun parse: -c (--config) into path,
// --cluster into cluster, then own's flags.
func newFlags(name string, stderr io.Writer, path, cluster *string, own ...func(*flag.FlagSet)) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(path, "c", "understudy.yaml", "config file")
	fs.StringVar(path, "config", "understudy.yaml", "config file (same as -c)")
	fs.StringVar(cluster, "cluster", "", "key of clusters to run against, instead of target.cluster")
	for _, f := range own {
		f(fs)
	}
	return fs
}

// confirmFlags registers run's and rerun's --confirm-target and --confirm.
func confirmFlags(confirmTarget, confirmTest *string) func(*flag.FlagSet) {
	return func(fs *flag.FlagSet) {
		fs.StringVar(confirmTarget, "confirm-target", "", "the target cluster's key: confirms a production target without the prompt")
		fs.StringVar(confirmTest, "confirm", "", "broker-loss: confirms the broker-loss event ahead, without the prompt")
	}
}

// checkConfirm is run's and rerun's check of --confirm: on a value it doesn't take, it says
// so and returns false.
func checkConfirm(name, confirmTest string, stderr io.Writer) bool {
	if confirmTest != "" && confirmTest != "broker-loss" {
		fmt.Fprintf(stderr, "understudy %s: --confirm takes only broker-loss\n", name)
		return false
	}
	return true
}

// positionals parses args with fs and returns the arguments that aren't flags, which may come
// before, between or after them. run, rerun and init share it.
func positionals(fs *flag.FlagSet, args []string) ([]string, error) {
	// Parse stops at the first argument that isn't a flag: take it and go on.
	var got []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		if fs.NArg() == 0 {
			return got, nil
		}
		got = append(got, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

// loadConfig parses preflight's and validate's flags, loads the file and points it at the
// cluster. On failure cfg is nil and code is the exit code: 2 for a usage error, 1 for a
// config error.
func loadConfig(name string, args []string, stderr io.Writer) (cfg *config.Config, path string, code int) {
	var cluster string
	fs := newFlags(name, stderr, &path, &cluster)
	if err := fs.Parse(args); err != nil {
		return nil, "", 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "understudy %s: unexpected argument %q (tests are named on understudy run)\n", name, fs.Arg(0))
		return nil, "", 2
	}
	if cfg = readConfig(path, cluster, stderr); cfg == nil {
		return nil, "", 1
	}
	return cfg, path, 0
}

// readConfig loads the file and points it at cluster, unless that is "". On an error it says so
// and returns nil.
func readConfig(path, cluster string, stderr io.Writer) *config.Config {
	cfg, err := config.Load(path, os.LookupEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return nil
	}
	if cluster != "" {
		if err := cfg.WithCluster(cluster); err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", path, err)
			return nil
		}
	}
	return cfg
}

// initCmd is `understudy init`. It has -c and --config only: --cluster picks one of a file's clusters,
// and there is no file yet.
func initCmd(args []string, stdout, stderr io.Writer) int {
	var path string
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&path, "c", "understudy.yaml", "the file to write")
	fs.StringVar(&path, "config", "understudy.yaml", "the file to write (same as -c)")
	rest, err := positionals(fs, args)
	if err != nil {
		return 2
	}
	if len(rest) > 0 {
		fmt.Fprintf(stderr, "understudy init: unexpected argument %q\n", rest[0])
		return 2
	}
	return wizard.Run(context.Background(), wizard.Options{Path: path, In: stdin, Terminal: zrun.IsTerminal(stdin),
		Out: stdout, Err: stderr, Getenv: os.Getenv, Now: time.Now})
}

func validate(args []string, stdout, stderr io.Writer) int {
	cfg, path, code := loadConfig("validate", args, stderr)
	if cfg == nil {
		return code
	}
	var topics []string
	for _, t := range cfg.Source.Topics {
		topics = append(topics, t.Name)
	}
	ts, ku, cl := cfg.Tests, cfg.Tests.KeepUp, cfg.TargetCluster()
	plan := "keep-up off" // and nothing to run: with no test named, run refuses the file (Unsupported)
	switch {
	case cfg.KeepUpOn():
		plan = fmt.Sprintf("keep-up %v × %d min after %d min warmup", ku.Multiples, *ku.StepMinutes, *ku.WarmupMinutes)
	case cfg.Source.Mode == "mirror" && *ts.BrokerLoss.Enabled && !*ts.CatchUp.Enabled:
		plan = fmt.Sprintf("%s at 1×, after %d min warmup", strings.Join(ts.Names(), " and "), *ku.WarmupMinutes)
	}
	fmt.Fprintf(stdout, "test     %s  %s (%s, topics %v, %s)\n", cfg.Hash(), cfg.Name, cfg.Source.Mode, topics, plan)
	fmt.Fprintf(stdout, "cluster  %s  %s (bootstrap %v, prometheus %v, node %v, observer %s, generator %s)\n",
		cl.Hash(), cfg.Target.Cluster, cl.Brokers, cl.Metrics.Prometheus, cl.Metrics.Node, cl.Placement.Observer, cl.Placement.Generator)
	// S8: each event in step time. validate reads no records, so in recorded time: mirror only,
	// as shadow's reading in recorded time would be wrong (preflight prints it in records). With
	// keep-up off there is no ladder, so no multiples to read them at.
	if cd := cfg.Source.Conditions; cfg.KeepUpOn() && cd != nil && cfg.Source.Mode == "mirror" {
		for _, line := range cd.Readings(ku.Multiples, 0) {
			fmt.Fprintf(stdout, "event    %s\n", line)
		}
	}
	if u := cfg.Unsupported(); len(u) > 0 {
		fmt.Fprintf(stderr, "%s is valid, but this build can't run it:\n  %s\n", path, strings.Join(u, "\n  "))
		return 1
	}
	return 0
}

// preflightCmd runs the checks a run starts with, lists the broker metrics found and
// missing at each jmx endpoint, and stops: nothing is consumed, measured or written.
func preflightCmd(args []string, stdout, stderr io.Writer) int {
	cfg, path, code := loadConfig("preflight", args, stderr)
	if cfg == nil {
		return code
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r, err := zrun.Execute(ctx, zrun.Options{Config: cfg, ConfigPath: path,
		Version: versionString(), Out: stdout, PreflightOnly: true})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	for _, c := range r.Preflight.BrokerMetrics {
		fmt.Fprintf(stdout, "\nbroker metrics at %s: %d found, %d missing\n", c.Endpoint, len(c.Found), len(c.Missing))
		for _, f := range c.Found {
			fmt.Fprintf(stdout, "  found    %s\n", f)
		}
		for _, m := range c.Missing {
			fmt.Fprintf(stdout, "  MISSING  %s (panel will be empty)\n", m)
		}
	}
	fmt.Fprintln(stdout, "\npreflight passed; nothing was measured")
	return 0
}

// runCmd is `understudy run [test…]`: the tests named, before or after the flags, or the ones
// the file enables when none is. Everything it can refuse without the file, it refuses first.
func runCmd(args []string, stdout, stderr io.Writer) int {
	const line = "usage: understudy run [test…] [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]"
	var path, cluster, confirmTarget, confirmTest string
	fs := newFlags("run", stderr, &path, &cluster, confirmFlags(&confirmTarget, &confirmTest))
	fs.Usage = func() {
		fmt.Fprintf(stderr, "%s\nNaming tests (%s) runs only those, whatever the file enables. Catch-up and no-loss bring keep-up with them. The exception, in mirror mode, is broker-loss and no-loss named together, without catch-up: no-loss then checks only broker-loss's 1× traffic. Name keep-up too to get the ladder.\n",
			line, strings.Join(config.TestNames, ", "))
		fs.PrintDefaults()
	}
	names, err := positionals(fs, args)
	if err != nil {
		return 2
	}
	if err := config.CheckTestNames(names); err != nil {
		fmt.Fprintf(stderr, "understudy run: %v\n%s\n", err, line)
		return 2
	}
	if !checkConfirm("run", confirmTest, stderr) {
		return 2
	}
	cfg := readConfig(path, cluster, stderr)
	if cfg == nil {
		return 1
	}
	if len(names) > 0 {
		cfg.WithTests(names)
	}
	if confirmTest != "" && !*cfg.Tests.BrokerLoss.Enabled {
		fmt.Fprintln(stderr, "understudy run: --confirm broker-loss, but this run won't do broker-loss: name broker-loss too, or, with no test named, enable it in the file")
		return 2
	}
	return launch(zrun.Options{Config: cfg, ConfigPath: path, Tests: names}, confirmTarget, confirmTest, stdout, stderr)
}

// launch is run's and rerun's last part. It executes o with this build's version, stdout,
// the terminal and the confirmations, writes the results folder under o's output.dir,
// prints the verdicts, points latest at the folder, and returns run's exit code.
func launch(o zrun.Options, confirmTarget, confirmTest string, stdout, stderr io.Writer) int {
	o.Version, o.Out = versionString(), stdout
	o.ConfirmBrokerLoss = confirmTest == "broker-loss"
	o.ConfirmTarget, o.Prompt = confirmTarget, zrun.Terminal(os.Stdin)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r, err := execute(ctx, o)
	if r == nil { // this build can't run the config
		fmt.Fprintln(stderr, err)
		return 1
	}
	dir := filepath.Join(r.Config.Output.Dir, r.RunID)
	wrote, werr := report.Write(dir, r)
	var pageErr *report.PageError // the other files are there, so the run ends as it would have, and then says so
	if werr != nil && !errors.As(werr, &pageErr) {
		fmt.Fprintf(stderr, "understudy: writing results: %v\n", werr)
		return 1
	}
	files := "files"
	if len(wrote) == 1 {
		files = "file"
	}
	fmt.Fprintf(stdout, "\n%s: results in %s/ (%d %s)\n", r.Status, dir, len(wrote), files)
	if v := r.Verdicts(); len(v) > 0 {
		fmt.Fprintf(stdout, "\n%s\n", strings.Join(v, "\n"))
	}
	if lerr := report.Latest(r.Config.Output.Dir, r.RunID); lerr != nil { // some network drives have no links
		fmt.Fprintf(stderr, "understudy: %s not updated: %v\n", filepath.Join(r.Config.Output.Dir, "latest"), lerr)
	}
	if pageErr != nil {
		fmt.Fprintf(stderr, "understudy: writing results: %v\n", pageErr)
	}
	code := exitCode(r, err, stderr)
	if code == 0 && pageErr != nil {
		code = 1
	}
	return code
}

// exitCode is the exit code of a run that ended with r and err. It says on stderr why a run failed.
func exitCode(r *zrun.Result, err error, stderr io.Writer) int {
	switch {
	case errors.Is(err, zrun.ErrPreflight):
		fmt.Fprintln(stderr, err)
		return 1
	case err != nil:
		fmt.Fprintln(stderr, err)
		return 1
	case r.Status == "aborted":
		return 3
	case r.Status == "failed": // after preflight: the session, or observe's lag sampler, didn't open
		fmt.Fprintf(stderr, "understudy: the run failed: %s\n", r.Reason)
		return 1
	case r.NoLoss != nil && r.NoLoss.Status == "fail":
		return 1 // records were lost, duplicated or reordered
	case r.KeepUp == nil && r.BrokerLoss != nil && (r.BrokerLoss.Status == "not run" || r.NoLoss != nil && r.NoLoss.Status != "pass"):
		return 1 // without a ladder the question was what a broker loss does, and it is still open
	}
	return 0
}

// reportCmd is `understudy report <dir>`: it rebuilds dir's derived files from its run.json.
// 0 rebuilt, 1 refused or a write failed, 2 a usage error.
func reportCmd(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprintln(stderr, "usage: understudy report <dir>") }
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintf(stderr, "understudy report: want one results folder, got %d arguments\n", fs.NArg())
		fs.Usage()
		return 2
	}
	dir := fs.Arg(0)
	r, states, err := report.Rebuild(dir)
	if err != nil {
		fmt.Fprintf(stderr, "understudy report: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "rebuilt %s from run.json (schema %d, %s)\n", filepath.Clean(dir), r.SchemaVersion, r.Status)
	for _, s := range states {
		fmt.Fprintf(stdout, "  %-16s%s\n", s.Name, s.State)
	}
	return 0
}

// rerunCmd is `understudy rerun <dir>` (D1): run's flags, before or after the one folder.
func rerunCmd(args []string, stdout, stderr io.Writer) int {
	const line = "usage: understudy rerun <dir> [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]"
	var path, cluster, confirmTarget, confirmTest string
	fs := newFlags("rerun", stderr, &path, &cluster, confirmFlags(&confirmTarget, &confirmTest))
	fs.Lookup("cluster").Usage = "key of clusters to run against, instead of the cluster the original ran against"
	fs.Usage = func() {
		fmt.Fprintf(stderr, "%s\nThe test comes from <dir>/run.json, the clusters from the config file (-c).\n", line)
		fs.PrintDefaults()
	}
	dirs, err := positionals(fs, args)
	if err != nil {
		return 2
	}
	if len(dirs) != 1 {
		fmt.Fprintf(stderr, "understudy rerun: want one results folder, got %d arguments\n%s\n", len(dirs), line)
		return 2
	}
	if !checkConfirm("rerun", confirmTest, stderr) {
		return 2
	}
	p, err := rerun.Prepare(dirs[0], path, cluster, os.LookupEnv)
	if err != nil {
		fmt.Fprintf(stderr, "understudy rerun: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "rerun of %s (%s): %d records at their recorded offsets, read from cluster %s and sent to cluster %s\n",
		p.Of.RunID, filepath.Clean(dirs[0]), p.Of.Replay.WindowRecords, p.Config.SourceCluster(), p.Config.Target.Cluster)
	return launch(p.Options(zrun.Options{}), confirmTarget, confirmTest, stdout, stderr)
}

// versionString identifies the exact build that produced a result. Every run report
// carries it, so a result can be traced to the code that measured it.
func versionString() string {
	revision, modified := "unknown", ""
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				revision = s.Value
			case "vcs.modified":
				if s.Value == "true" {
					modified = "+dirty"
				}
			}
		}
	}
	return fmt.Sprintf("understudy %s (rev %s%s, %s, %s/%s)",
		version, revision, modified, runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
