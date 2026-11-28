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
