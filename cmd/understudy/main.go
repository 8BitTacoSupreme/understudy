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

	"golang.org/x/sys/unix"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	zrun "github.com/8BitTacoSupreme/understudy/internal/run"
)

// version is set at release time with -ldflags "-X main.version=<tag>".
// Development builds leave it as "dev" and rely on the VCS stamp from the build info.
var version = "dev"

// execute is zrun.Execute; tests replace it to see the options run passes.
var execute = zrun.Execute

// terminal is f when the prompts can ask on it: it is a terminal (it answers a termios read,
// as isatty asks) and this process is in its foreground process group (tcgetpgrp == getpgrp).
// Anything else is nil: a file, a pipe or /dev/null (a script, CI, a systemd unit), and a
// terminal this process runs in the background of (`understudy run … &`, or `nohup … &`, which
// on macOS leaves the terminal on stdin), where reading it would stop the whole run with
// SIGTTIN at the broker-loss prompt. Without a terminal a production target needs
// --confirm-target and broker-loss --confirm broker-loss, or preflight refuses the run before
// anything is sent (PF36).
func terminal(f *os.File) io.Reader {
	fd := int(f.Fd())
	_, termiosErr := unix.IoctlGetTermios(fd, ioctlReadTermios)
	fg, fgErr := foregroundGroup(fd)
	if inForeground(termiosErr, fg, fgErr, unix.Getpgrp()) {
		return f
	}
	return nil
}

// inForeground is terminal's rule: the termios read succeeded, and the terminal's foreground
// group fg was read (it fails on a terminal that isn't this process's controlling terminal)
// and is this process's group, pgrp.
func inForeground(termiosErr error, fg int, fgErr error, pgrp int) bool {
	return termiosErr == nil && fgErr == nil && fg == pgrp
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run dispatches a subcommand and returns the process exit code.
// 0 = success, 1 = failed (bad config, preflight), 2 = usage error, 3 = aborted by a
// signal (a partial report was still written).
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
	case "validate":
		return validate(args[1:], stdout, stderr)
	case "run":
		return runCmd(args[1:], stdout, stderr)
	case "preflight":
		return preflightCmd(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "understudy: unknown command %q\n\n", args[0])
		usage(stderr)
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: understudy <command> [flags]

commands:
  run       [-c FILE] [--cluster NAME] [--confirm-target NAME] [--confirm broker-loss]
                                         run the test and write results/<run_id>/
  preflight [-c FILE] [--cluster NAME]   run only the checks, incl. found/missing broker metrics
  validate  [-c FILE] [--cluster NAME]   check the file; print the test hash, and anything this build can't run
  version   print version, VCS revision, Go version and target platform

-c defaults to understudy.yaml. --cluster runs the same test against another key of the
file's clusters; the test hash doesn't change.

A run that sends load to a cluster marked production (clusters.<key>.production, true
unless set to false) stops and asks you to type the cluster's key. --confirm-target NAME
gives it ahead, for runs without a terminal; a NAME that isn't the target refuses the run.
`)
}

// loadConfig parses -c, --cluster and the command's own flags, loads the file and points it
// at the cluster. On failure cfg is nil and code is the exit code: 2 for a usage error, 1
// for a config error.
func loadConfig(name string, args []string, stderr io.Writer, own ...func(*flag.FlagSet)) (cfg *config.Config, path string, code int) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&path, "c", "understudy.yaml", "config file")
	fs.StringVar(&path, "config", "understudy.yaml", "config file (same as -c)")
	cluster := fs.String("cluster", "", "key of clusters to run against, instead of target.cluster")
	for _, f := range own {
		f(fs)
	}
	if err := fs.Parse(args); err != nil {
		return nil, "", 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "understudy %s: unexpected argument %q (naming tests to run is not built yet)\n", name, fs.Arg(0))
		return nil, "", 2
	}
	cfg, err := config.Load(path, os.LookupEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return nil, "", 1
	}
	if *cluster != "" {
		if err := cfg.WithCluster(*cluster); err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", path, err)
			return nil, "", 1
		}
	}
	return cfg, path, 0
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
	ku, cl := cfg.Tests.KeepUp, cfg.TargetCluster()
	fmt.Fprintf(stdout, "test     %s  %s (%s, topics %v, keep-up %v × %d min after %d min warmup)\n",
		cfg.Hash(), cfg.Name, cfg.Source.Mode, topics, ku.Multiples, *ku.StepMinutes, *ku.WarmupMinutes)
	fmt.Fprintf(stdout, "cluster  %s  %s (bootstrap %v, prometheus %v, node %v, observer %s, generator %s)\n",
		cl.Hash(), cfg.Target.Cluster, cl.Brokers, cl.Metrics.Prometheus, cl.Metrics.Node, cl.Placement.Observer, cl.Placement.Generator)
	// S8: each event in step time. validate reads no records, so in recorded time.
	if cd := cfg.Source.Conditions; cd != nil {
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

func runCmd(args []string, stdout, stderr io.Writer) int {
	var confirmTarget, confirmTest string
	cfg, path, code := loadConfig("run", args, stderr, func(fs *flag.FlagSet) {
		fs.StringVar(&confirmTarget, "confirm-target", "", "the target cluster's key: confirms a production target without the prompt")
		fs.StringVar(&confirmTest, "confirm", "", "broker-loss: confirms the broker-loss event ahead, without the prompt")
	})
	if cfg == nil {
		return code
	}
	if confirmTest != "" && confirmTest != "broker-loss" {
		fmt.Fprintln(stderr, "understudy run: --confirm takes only broker-loss")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r, err := execute(ctx, zrun.Options{Config: cfg, ConfigPath: path, Version: versionString(), Out: stdout, ConfirmBrokerLoss: confirmTest == "broker-loss",
		ConfirmTarget: confirmTarget, Prompt: terminal(os.Stdin)})
	if r == nil { // this build can't run the config
		fmt.Fprintln(stderr, err)
		return 1
	}
	dir := filepath.Join(r.Config.Output.Dir, r.RunID)
	if werr := report.Write(dir, r); werr != nil {
		fmt.Fprintf(stderr, "understudy: writing results: %v\n", werr)
		return 1
	}
	fmt.Fprintf(stdout, "\n%s: results in %s/ (%d files)\n", r.Status, dir, len(report.Files))
	if v := r.Verdicts(); len(v) > 0 {
		fmt.Fprintf(stdout, "\n%s\n", strings.Join(v, "\n"))
	}
	switch {
	case errors.Is(err, zrun.ErrPreflight):
		fmt.Fprintln(stderr, err)
		return 1
	case err != nil:
		fmt.Fprintln(stderr, err)
		return 1
	case r.Status == "aborted":
		return 3
	case r.NoLoss != nil && r.NoLoss.Status == "fail":
		return 1 // records were lost, duplicated or reordered
	}
	return 0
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
