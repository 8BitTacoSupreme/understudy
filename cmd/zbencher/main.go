// Command zbencher observes a Confluent Platform cluster under external load and scores
// its capacity, headroom and per-core efficiency, so x86 and IBM Z (s390x) runs can be
// compared on the same terms.
//
// Subcommands are added phase by phase (see docs/spec and the README). Today only
// `version` exists; any other subcommand is a usage error, never a silent no-op.
package main

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
)

// version is set at release time with -ldflags "-X main.version=<tag>".
// Development builds leave it as "dev" and rely on the VCS stamp from the build info.
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run dispatches a subcommand and returns the process exit code.
// 0 = success, 2 = usage error.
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
	default:
		fmt.Fprintf(stderr, "zbencher: unknown command %q\n\n", args[0])
		usage(stderr)
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: zbencher <command> [flags]

commands:
  version   print version, VCS revision, Go version and target platform
`)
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
	return fmt.Sprintf("zbencher %s (rev %s%s, %s, %s/%s)",
		version, revision, modified, runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
