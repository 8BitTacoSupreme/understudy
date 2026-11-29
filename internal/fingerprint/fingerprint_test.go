package fingerprint

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/window"
)

func TestBootTime(t *testing.T) {
	stat := "cpu  1 2 3\nintr 5\nbtime 1795896398\nprocesses 9\n"
	if got := BootTime(stat); got != 1795896398 {
		t.Errorf("BootTime = %d", got)
	}
	if got := BootTime("cpu 1\n"); got != 0 {
		t.Errorf("missing btime = %d, want 0 (unknown)", got)
	}
}

func TestSysinfoKeepsMachineIdentity(t *testing.T) {
	// Shape of /proc/sysinfo on an LPAR (fields from the s390-tools documentation layout).
	text := "Manufacturer:         IBM\nType:                 9175\nModel:                ME1\nSequence Code:        00000000000ABCDE\n" +
		"LPAR Number:          21\nLPAR Name:            LNXZB01\nLPAR CPUs Total:      8\nLPAR CPUs Dedicated:  8\n" +
		"VM00 Name:            GUEST\nType:                 should-not-override\n"
	p := filepath.Join(t.TempDir(), "sysinfo")
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got := Sysinfo(f)
	if got["Type"] != "9175" || got["LPAR Name"] != "LNXZB01" || got["Sequence Code"] != "00000000000ABCDE" {
		t.Errorf("sysinfo = %v", got)
	}
	if _, ok := got["VM00 Name"]; ok {
		t.Error("kept a field that isn't an identity key")
	}
}

func node(name string, boot float64) window.Node {
	return window.Node{Nodename: name, BootTime: window.Value{V: boot, OK: boot != 0}}
}

func TestAssessIsolation(t *testing.T) {
	obs := Observer{Hostname: "docker-desktop", BootTime: 1795896398}
	cases := []struct {
		name, declared string
		nodes          []window.Node
		tag, detail    string
	}{
		{"same hostname", "isolated", []window.Node{node("docker-desktop", 1)}, "contended", "hostname"},
		{"same kernel", "isolated", []window.Node{node("broker-vm", 1795896398)}, "contended", "boot time"},
		{"declared shared", "same-host", []window.Node{node("other", 5)}, "contended", "declared"},
		{"nothing to compare", "isolated", nil, "declared-not-verified", "no node_exporter"},
		{"separate", "isolated", []window.Node{node("linode-1", 5)}, "isolated", "hypervisor sharing is not checked"},
		// An unknown boot time on both sides must not count as a match.
		{"unknown boot times", "isolated", []window.Node{node("linode-1", 0)}, "isolated", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := obs
			if c.name == "unknown boot times" {
				o.BootTime = 0
			}
			got := AssessIsolation(c.declared, o, c.nodes)
			if got.Tag != c.tag || !strings.Contains(got.Detail, c.detail) {
				t.Errorf("got %+v, want tag %s with %q", got, c.tag, c.detail)
			}
		})
	}
}

func TestSelfDescribesThisProcess(t *testing.T) {
	o := Self("test")
	if o.Hostname == "" || o.GOOS == "" || o.NumCPU < 1 || o.Version != "test" {
		t.Errorf("Self = %+v", o)
	}
}
