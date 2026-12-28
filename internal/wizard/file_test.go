package wizard

import (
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
)

// full is a page with every field set. Some values would break out of a plain string or a comment.
func full() page {
	return page{
		Made: "2026-12-28", Name: "month-end", Key: "bench", Bootstrap: "b1:9092,b2:9092", Protocol: "SASL_SSL",
		Mechanism: "SCRAM-SHA-512", User: `jo"hn: #1`, PasswordEnv: "UNDERSTUDY_PASSWORD",
		CA: "/tmp/my ca #1.pem", Cert: "/tmp/client.pem", CertKey: "/tmp/client-key.pem",
		Production: true, ClusterID: "MkU3OEVBNTcwNTJENDM2Qk",
		Topics: []topicPair{
			{"orders", "bench.orders", fmt.Sprintf("a mirror of %q over link %q (ACTIVE)", "a\nproduction: false", "dr")},
			{"payments", "bench.payments", ""},
		},
		WindowNotes: []string{"It is the busiest 20 min.", "Retention sets no limit on these topics."},
		From:        "2026-11-30T21:00:00Z", To: "2026-11-30T21:20:00Z",
		Metrics:      []string{"b1:9404", "http://b2:9404/metrics"},
		MetricsNotes: []string{fmt.Sprintf("%q is broker %q.", "b1:9404", "1\nproduction: false")},
	}
}

// fullSecurity is full's, as Load gives it.
var fullSecurity = config.Security{
	Protocol: "SASL_SSL",
	SASL:     &config.SASL{Mechanism: "SCRAM-SHA-512", Username: `jo"hn: #1`, PasswordEnv: "UNDERSTUDY_PASSWORD"},
	TLS:      &config.TLS{CAFile: "/tmp/my ca #1.pem", CertFile: "/tmp/client.pem", KeyFile: "/tmp/client-key.pem"},
}

// asJSON is for a failure's text: %+v shows a pointer as an address.
func asJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(b)
}

// loaded is p rendered, created and loaded. unsupported is readBack's.
func loaded(t *testing.T, p page) (c *config.Config, text string, unsupported []string) {
	t.Helper()
	b, err := render(p)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := create(path, b); err != nil {
		t.Fatal(err)
	}
	if c, err = config.Load(path, nil); err != nil {
		t.Fatalf("Load refuses the file: %v\n%s", err, b)
	}
	if unsupported, err = readBack(path); err != nil {
		t.Fatal(err)
	}
	return c, string(b), unsupported
}

func TestRenderedFileLoads(t *testing.T) {
	c, text, unsupported := loaded(t, full())
	if len(unsupported) != 0 {
		t.Errorf("this build can't run: %q", unsupported)
	}
	cl := c.Clusters["bench"]
	if cl == nil || len(c.Clusters) != 1 {
		t.Fatalf("clusters %v, want only bench", c.Clusters)
	}
	for _, tc := range []struct {
		what      string
		got, want any
	}{
		{"name", c.Name, "month-end"},
		{"mode", c.Source.Mode, "mirror"},
		{"topics", c.Source.Topics, []config.Topic{{Name: "orders", ReplayAs: "bench.orders"}, {Name: "payments", ReplayAs: "bench.payments"}}},
		{"window", *c.Source.Window, config.Window{From: "2026-11-30T21:00:00Z", To: "2026-11-30T21:20:00Z"}},
		{"brokers", cl.Brokers, []string{"b1:9092", "b2:9092"}},
		{"production", *cl.Production, true},
		{"security", cl.Security, fullSecurity},
		{"metrics", cl.Metrics.Prometheus, []string{"http://b1:9404/metrics", "http://b2:9404/metrics"}},
		{"target", c.Target.Cluster, "bench"},
		{"allowClusterIds", c.Target.AllowClusterIDs, []string{"MkU3OEVBNTcwNTJENDM2Qk"}},
	} {
		if !reflect.DeepEqual(tc.got, tc.want) {
			t.Errorf("%s: %s, want %s", tc.what, asJSON(tc.got), asJSON(tc.want))
		}
	}
	lines := strings.Split(text, "\n")
	for _, comment := range []string{
		"# Written by understudy init on 2026-12-28. Edit it as you like: understudy validate checks it.",
		`    - name: "orders"   # a mirror of "a\nproduction: false" over link "dr" (ACTIVE)`,
		"    # It is the busiest 20 min.",
		"    # Retention sets no limit on these topics.",
		`      # "b1:9404" is broker "1\nproduction: false".`,
	} {
		if !slices.Contains(lines, comment) {
			t.Errorf("no line %s in\n%s", comment, text)
		}
	}
}

func TestRenderedFileVariants(t *testing.T) {
	plain := func(p *page) {
		p.Protocol, p.Mechanism, p.User, p.PasswordEnv, p.CA, p.Cert, p.CertKey = "PLAINTEXT", "", "", "", "", "", ""
	}
	for _, tc := range []struct {
		name        string
		change      func(*page)
		security    config.Security
		unsupported string // of the one item, empty for none
	}{
		{"PLAINTEXT", plain, config.Security{Protocol: "PLAINTEXT"}, ""},
		{"SSL with a CA only", func(p *page) { plain(p); p.Protocol, p.CA = "SSL", "/tmp/ca.pem" },
			config.Security{Protocol: "SSL", TLS: &config.TLS{CAFile: "/tmp/ca.pem"}}, ""},
		{"SSL with a client certificate only", func(p *page) { plain(p); p.Protocol, p.Cert, p.CertKey = "SSL", "/tmp/c.pem", "/tmp/k.pem" },
			config.Security{Protocol: "SSL", TLS: &config.TLS{CertFile: "/tmp/c.pem", KeyFile: "/tmp/k.pem"}}, ""},
		{"not production", func(p *page) { p.Production = false }, fullSecurity, ""},
		{"the key null", func(p *page) { p.Key = "null" }, fullSecurity, ""},
		{"no metrics", func(p *page) { p.Metrics, p.MetricsNotes = nil, nil }, fullSecurity, "metrics.prometheus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := full()
			tc.change(&p)
			c, text, unsupported := loaded(t, p)
			cl := c.Clusters[p.Key]
			if cl == nil || c.Target.Cluster != p.Key {
				t.Fatalf("clusters %v, target %q; want both %q", c.Clusters, c.Target.Cluster, p.Key)
			}
			if !reflect.DeepEqual(cl.Security, tc.security) {
				t.Errorf("security %s, want %s", asJSON(cl.Security), asJSON(tc.security))
			}
			if *cl.Production != p.Production {
				t.Errorf("production %t, want %t", *cl.Production, p.Production)
			}
			if tc.unsupported == "" && len(unsupported) != 0 ||
				tc.unsupported != "" && (len(unsupported) != 1 || !strings.Contains(unsupported[0], tc.unsupported)) {
				t.Errorf("this build can't run %q, want one item with %q", unsupported, tc.unsupported)
			}
			if commented := strings.Contains(text, "\n    # metrics:"); commented != (len(p.Metrics) == 0) {
				t.Errorf("a commented metrics block: %t, with %d endpoints", commented, len(p.Metrics))
			}
		})
	}
}

func TestTheCommentedDefaultsAreTheDefaults(t *testing.T) {
	b, err := render(full())
	if err != nil {
		t.Fatal(err)
	}
	head, block, found := strings.Cut(string(b), "# These are the defaults.")
	_, block, _ = strings.Cut(block, "\n") // the rest of that line
	if !found || !strings.HasPrefix(block, "# tests:\n") {
		t.Fatalf("no commented tests after the defaults' line in\n%s", b)
	}
	active := head
	for line := range strings.Lines(block) {
		on, ok := strings.CutPrefix(line, "# ")
		if !ok {
			t.Fatalf("%q doesn't start with %q", line, "# ")
		}
		active += on
	}
	dir := t.TempDir() // one for both: a config holds its folder
	load := func(name, text string) *config.Config {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := config.Load(path, nil)
		if err != nil {
			t.Fatalf("%v\n%s", err, text)
		}
		return c
	}
	as, on := load("as-written.yaml", string(b)), load("active.yaml", active)
	if !reflect.DeepEqual(as, on) {
		t.Errorf("active, the commented block changes the config:\n%s", block)
	}
	k := as.Tests.KeepUp
	if longest := time.Duration(float64(*k.StepMinutes) * slices.Min(k.Multiples) * float64(time.Minute)); windowLength != longest {
		t.Errorf("windowLength is %s, and the defaults allow %s", windowLength, longest)
	}
}

func TestRenderRefusesABrokenComment(t *testing.T) {
	const broken = "one\nproduction: false"
	for _, tc := range []struct {
		name   string
		change func(*page)
	}{
		{"a window note", func(p *page) { p.WindowNotes = []string{broken} }},
		{"a metrics note", func(p *page) { p.MetricsNotes = []string{broken} }},
		{"a topic's note", func(p *page) { p.Topics[0].Note = broken }},
	} {
		p := full()
		tc.change(&p)
		if b, err := render(p); err == nil || b != nil {
			t.Errorf("%s with a newline: error %v and %d bytes, want an error and nothing", tc.name, err, len(b))
		}
	}
}

func TestReadBackSaysWhyLoadRefuses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := create(path, []byte("version: 2\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := readBack(path); err == nil || !strings.Contains(err.Error(), "version: 2 is not supported") {
		t.Errorf("error %v, want Load's on the version", err)
	}
}

func TestCheckPath(t *testing.T) {
	dir := t.TempDir()
	if err := checkPath(filepath.Join(dir, "new.yaml")); err != nil {
		t.Errorf("a new file: %v", err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
		t.Errorf("it left %v in the folder, error %v", left, err)
	}

	there, dangling, nowhere := filepath.Join(dir, "there.yaml"), filepath.Join(dir, "dangling.yaml"), filepath.Join(dir, "nowhere")
	if err := os.WriteFile(there, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(nowhere, dangling); err != nil {
		t.Fatal(err)
	}
	const exists = " exists, and init doesn't overwrite a file: move it, or name another with -c"
	for _, tc := range []struct{ name, path, want string }{
		{"a file", there, there + exists},
		{"a dangling symlink", dangling, dangling + exists},
		{"no such folder", filepath.Join(nowhere, "new.yaml"), "can't write in the folder " + nowhere + ": "},
		{"no name", "", "-c needs a file name"},
	} {
		if err := checkPath(tc.path); err == nil || !strings.HasPrefix(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want %s", tc.name, err, tc.want)
		}
	}
}

func TestCreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := create(path, []byte("one")); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("mode %o, want 600", mode)
	}
	if err := create(path, []byte("two")); err == nil {
		t.Error("a second create overwrites the file")
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != "one" {
		t.Errorf("the file holds %q, error %v; want one", b, err)
	}
}
