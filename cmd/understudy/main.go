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
	"syscall"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	zrun "github.com/8BitTacoSupreme/understudy/internal/run"
)

// version is set at release time with -ldflags "-X main.version=<tag>".
// Development builds leave it as "dev" and rely on the VCS stamp from the build info.
var version = "dev"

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
  run       --test FILE --target FILE   observe the cluster and write results/<run_id>/
  preflight --test FILE --target FILE   run only the checks, incl. found/missing broker metrics
  validate  --test FILE --target FILE   check both files and print their hashes
  version   print version, VCS revision, Go version and target platform
`)
}

func testTargetFlags(name string, args []string, stderr io.Writer) (string, string, bool) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	test := fs.String("test", "", "test file: what is measured (tests/*.yaml)")
	target := fs.String("target", "", "target file: where (targets/*.yaml)")
	if err := fs.Parse(args); err != nil {
		return "", "", false
	}
	if *test == "" || *target == "" || fs.NArg() != 0 {
		fmt.Fprintf(stderr, "understudy %s: --test and --target are both required\n", name)
		return "", "", false
	}
	return *test, *target, true
}

func validate(args []string, stdout, stderr io.Writer) int {
	testPath, targetPath, ok := testTargetFlags("validate", args, stderr)
	if !ok {
		return 2
	}
	t, err := config.LoadTest(testPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	g, err := config.LoadTarget(targetPath, os.LookupEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "test   %s  %s (%s, %ds window after %ds warmup, topics %v)\n",
		t.Hash(), t.Name, t.Mode, t.DurationSeconds, t.WarmupSeconds, t.TrafficSource.TargetTopics)
	fmt.Fprintf(stdout, "target %s  %s (bootstrap %v, jmx %v, node %v, observer %s, generator %s)\n",
		g.Hash(), g.Name, g.ClusterEndpoints.BootstrapServers, g.ClusterEndpoints.JMXEndpoints,
		g.ClusterEndpoints.NodeExporterEndpoints, g.Placement.Observer, g.Placement.Generator)
	return 0
}

// preflightCmd runs the checks a run starts with, lists the broker metrics found and
// missing at each jmx endpoint, and stops: nothing is consumed, measured or written.
func preflightCmd(args []string, stdout, stderr io.Writer) int {
	testPath, targetPath, ok := testTargetFlags("preflight", args, stderr)
	if !ok {
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r, err := zrun.Execute(ctx, zrun.Options{TestPath: testPath, TargetPath: targetPath,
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
	testPath, targetPath, ok := testTargetFlags("run", args, stderr)
	if !ok {
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r, err := zrun.Execute(ctx, zrun.Options{TestPath: testPath, TargetPath: targetPath, Version: versionString(), Out: stdout})
	if r == nil { // the configs did not load
		fmt.Fprintln(stderr, err)
		return 1
	}
	dir := filepath.Join(r.Test.Output.Directory, r.RunID)
	if werr := report.Write(dir, r); werr != nil {
		fmt.Fprintf(stderr, "understudy: writing results: %v\n", werr)
		return 1
	}
	fmt.Fprintf(stdout, "\n%s: results in %s/ (%d files)\n", r.Status, dir, len(report.Files))
	switch {
	case errors.Is(err, zrun.ErrPreflight):
		fmt.Fprintln(stderr, err)
		return 1
	case err != nil:
		fmt.Fprintln(stderr, err)
		return 1
	case r.Status == "aborted":
		return 3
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
