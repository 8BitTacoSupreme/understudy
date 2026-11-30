package main

import (
	"bytes"
	"runtime"
	"strings"
	"testing"
)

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

func TestRunAndValidateNeedBothFiles(t *testing.T) {
	for _, args := range [][]string{{"run"}, {"run", "--test", "x.yaml"}, {"validate", "--target", "y.yaml"}, {"run", "--bogus"}, {"preflight"}} {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 {
			t.Errorf("run(%q) exit = %d, want 2 (usage)", args, code)
		}
	}
}

func TestPreflightIsACommand(t *testing.T) {
	// Both an unknown command and a command missing its flags exit 2, so check that
	// `preflight` reached its own flag parsing.
	var out, errOut bytes.Buffer
	if code := run([]string{"preflight"}, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "understudy preflight: --test and --target are both required") {
		t.Errorf("preflight without flags: exit %d, stderr %q", code, errOut.String())
	}
}

func TestValidatePrintsHashesOfTheRepoFiles(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"validate", "--test", "../../tests/m1-datagen.yaml", "--target", "../../targets/local.yaml"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("validate exit = %d, stderr %q", code, errOut.String())
	}
	if !strings.HasPrefix(out.String(), "test   ") || !strings.Contains(out.String(), "target ") {
		t.Errorf("validate output = %q", out.String())
	}
	// The Linode target without its host variable is a config error (1), not a crash.
	t.Setenv("UNDERSTUDY_LINODE_HOST", "")
	out.Reset()
	errOut.Reset()
	code = run([]string{"validate", "--test", "../../tests/m1-datagen.yaml", "--target", "../../targets/linode.yaml"}, &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "${UNDERSTUDY_LINODE_HOST} is not set") {
		t.Errorf("validate linode without host: exit %d, stderr %q", code, errOut.String())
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
