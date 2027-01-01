package report

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/clock"
	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// node is an element of a page or, without a Name, a piece of text in one.
type node struct {
	Name string
	Attr map[string]string
	Kids []*node
	Text string
}

// parsePage reads a page as strict XML and returns its html element. A page that isn't well-formed
// ends the test.
func parsePage(t *testing.T, b []byte) *node {
	t.Helper()
	top := &node{}
	open := []*node{top}
	for d := xml.NewDecoder(bytes.NewReader(b)); ; {
		tok, err := d.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("the page isn't well-formed: %v", err)
		}
		in := open[len(open)-1]
		switch tok := tok.(type) {
		case xml.StartElement:
			n := &node{Name: tok.Name.Local, Attr: map[string]string{}}
			for _, a := range tok.Attr {
				if _, twice := n.Attr[a.Name.Local]; twice {
					t.Errorf("a %s has the attribute %s twice", n.Name, a.Name.Local)
				}
				n.Attr[a.Name.Local] = a.Value
			}
			in.Kids = append(in.Kids, n)
			open = append(open, n)
		case xml.EndElement:
			open = open[:len(open)-1]
		case xml.CharData:
			in.Kids = append(in.Kids, &node{Text: string(tok)})
		case xml.Directive:
			if string(tok) != "DOCTYPE html" || len(top.Kids) > 0 {
				t.Errorf("the page has a <!%s>", tok)
			}
		default:
			t.Errorf("the page has a %T", tok)
		}
	}
	roots := slices.DeleteFunc(top.Kids, func(n *node) bool { return n.Name == "" && strings.TrimSpace(n.Text) == "" })
	if len(roots) != 1 || roots[0].Name != "html" {
		t.Fatalf("the page has %d roots, want one html element", len(roots))
	}
	return roots[0]
}

// text is all the text in n. A nil node has none, so a test of a part that isn't there fails on what
// it expects of it.
func (n *node) text() string {
	if n == nil {
		return ""
	}
	if n.Name == "" {
		return n.Text
	}
	var b strings.Builder
	for _, k := range n.Kids {
		b.WriteString(k.text())
	}
	return b.String()
}

// walk calls f for n and every element in it, in the page's order.
func (n *node) walk(f func(*node)) {
	if n == nil || n.Name == "" {
		return
	}
	f(n)
	for _, k := range n.Kids {
		k.walk(f)
	}
}

// id is the element with that ID, nil when there is none.
func (n *node) id(id string) *node {
	var found *node
	n.walk(func(e *node) {
		if found == nil && e.Attr["id"] == id {
			found = e
		}
	})
	return found
}

// all is every element in n with that name, n itself too.
func (n *node) all(name string) []*node {
	var out []*node
	n.walk(func(e *node) {
		if e.Name == name {
			out = append(out, e)
		}
	})
	return out
}

// classed is every element in n with that class.
func (n *node) classed(class string) []*node {
	var out []*node
	n.walk(func(e *node) {
		if slices.Contains(strings.Fields(e.Attr["class"]), class) {
			out = append(out, e)
		}
	})
	return out
}

// texts is the text of each of nodes.
func texts(nodes []*node) []string {
	var out []string
	for _, n := range nodes {
		out = append(out, n.text())
	}
	return out
}

// attrs is the attribute name of each of nodes.
func attrs(nodes []*node, name string) []string {
	var out []string
	for _, n := range nodes {
		out = append(out, n.Attr[name])
	}
	return out
}

// cellsOf is a table's rows, the head first, as text.
func cellsOf(table *node) [][]string {
	var out [][]string
	for _, tr := range table.all("tr") {
		out = append(out, texts(append(tr.all("th"), tr.all("td")...)))
	}
	return out
}

// tableWith is the table in n whose first headings are head, nil when there is none.
func tableWith(n *node, head ...string) *node {
	for _, tb := range n.all("table") {
		if rows := cellsOf(tb); len(rows) > 0 && len(rows[0]) >= len(head) && slices.Equal(rows[0][:len(head)], head) {
			return tb
		}
	}
	return nil
}

// column is a table's column under that heading, without it.
func column(table *node, head string) []string {
	rows := cellsOf(table)
	if len(rows) == 0 {
		return nil
	}
	i := slices.Index(rows[0], head)
	var out []string
	for _, row := range rows[1:] {
		if i >= 0 && i < len(row) {
			out = append(out, row[i])
		}
	}
	return out
}

// pageOf is r's page, with the files that render makes in it.
func pageOf(t *testing.T, r *run.Result) *node {
	t.Helper()
	b, err := page(r, render(r))
	if err != nil {
		t.Fatal(err)
	}
	return parsePage(t, b)
}

// download is the file of that name inside a page.
func download(t *testing.T, html []byte, name string) []byte {
	t.Helper()
	for _, a := range parsePage(t, html).id("files").all("a") {
		if a.Attr["download"] == name {
			_, data, _ := strings.Cut(a.Attr["href"], ";base64,")
			b, err := base64.StdEncoding.DecodeString(data)
			if err != nil {
				t.Fatalf("%s in the page: %v", name, err)
			}
			return b
		}
	}
	t.Fatalf("the page has no download %s", name)
	return nil
}

// One whole page, byte for byte. make test-s390x and make test-darwin-amd64 compare it on other machines.
func TestGoldenPage(t *testing.T) {
	const fx = "mirror, every test, with a time series"
	r := fixture(t, fx)
	got, err := page(r, render(r))
	if err != nil {
		t.Fatal(err)
	}
	name := slug(fx) + ".html"
	goldenOut(t, name, got)
	stored := filepath.Join("testdata", "page", name)
	if want, err := os.ReadFile(stored); err != nil || !bytes.Equal(got, want) {
		t.Errorf("the page differs from %s (%v), at %.600s\nIf it is to look different now, run this test with UNDERSTUDY_GOLDEN_OUT=<a folder outside the repo>, copy %s from there to %s, and commit it with the change that made it differ.",
			stored, err, firstDiff(want, got), name, filepath.Dir(stored))
	}
}

// failedPreflight is a run that never started: one check failed, one warned and two passed.
func failedPreflight() *run.Result {
	on, off := true, false
	cfg := keepUpSample().Config
	cfg.Tests.KeepUp.Enabled, cfg.Tests.KeepUp.Multiples = &on, []float64{1, 2, 5}
	cfg.Tests.CatchUp.Enabled, cfg.Tests.BrokerLoss.Enabled, cfg.Tests.NoLoss.Enabled = &on, &off, &on
	return &run.Result{RunID: "p", Status: "failed", Reason: "endpoints not answering: [http://b2/metrics]",
		Config: cfg, ConfigPath: "lab/u.yaml", TestHash: "0123456789abcdef", Cluster: "g", ClusterHash: "fedcba9876543210",
		Tool: run.Tool{Version: "understudy dev (rev x, go1.26.0, linux/arm64)"}, Observer: maps.Clone(consume.Settings),
		Started: t0, Finished: t0.Add(2 * time.Second),
		Preflight: run.Preflight{Checks: []run.Check{
			{Name: "kafka", Status: "pass", Detail: "cluster c1, brokers [1 2], controller 1"},
			{Name: "topic users.replay", Status: "pass", Detail: "3 partitions, RF 2, leaders [1 2 1]"},
			{Name: "jmx http://b2/metrics", Status: "fail", Detail: "connection refused"},
			{Name: "ntp", Status: "warn", Detail: "no answer from the time server"},
		}}}
}

type pageFixture struct {
	name string
	r    *run.Result
}

// pageFixtures is every golden fixture, failedPreflight, and what no golden fixture has: a step that
// passed under known limits, observed groups after a ladder, checks, and why a catch-up and a broker loss
// didn't pass.
func pageFixtures() []pageFixture {
	var out []pageFixture
	for _, fx := range goldenFixtures() {
		out = append(out, pageFixture(fx))
	}
	groups := func(growth float64) []run.ObservedGroup {
		return []run.ObservedGroup{{Group: "orders", LagGrowthPerMin: ok(growth), LagLast: ok(340)}}
	}
	full := limitsSample()
	full.Config.Target.ObserveGroups = []string{"orders"}
	full.KeepUp.Steps[0].ObservedGroups, full.KeepUp.Steps[1].ObservedGroups = groups(12), groups(-7)
	full.CatchUp = catchUpSample()
	full.CatchUp.ObservedGroups = groups(-90)
	full.CatchUp.Reasons = []string{"why the catch-up failed"}
	full.BrokerLoss = brokerLossSample()
	full.BrokerLoss.Reasons = []string{"why the broker loss was degraded"}
	full.Preflight.Checks = failedPreflight().Preflight.Checks[:2]
	return append(out, pageFixture{"failed preflight", failedPreflight()}, pageFixture{"mirror, limits and groups", full})
}

// What the page may be made of. Anything else is a mistake, or text from a run that became markup.
var (
	pageElements = strings.Fields("html head meta title style body main header section nav h1 h2 h3 p ul ol li a strong code div span table thead tbody tr th td details summary figure figcaption svg rect path circle text bdi")
	pageAttrs    = strings.Fields("lang charset http-equiv content name class id href download tabindex role aria-label aria-hidden viewBox d x y cx cy r width height colspan")
	pageIDs      = strings.Fields("verdict rely keep-up measured over-time catch-up broker-loss no-loss groups brokers preflight settings gaps about files")
)

func TestPageIsStrict(t *testing.T) {
	bare := regexp.MustCompile(`^[-+0-9.,%/:xZ ]*[0-9][-+0-9.,%/:xZ ]*$`)
	numbers := 0
	for _, fx := range pageFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			root := pageOf(t, fx.r)
			ids := map[string]bool{}
			root.walk(func(n *node) {
				if !slices.Contains(pageElements, n.Name) {
					t.Errorf("the page has a <%s>", n.Name)
				}
				for a, v := range n.Attr {
					if a == "style" || strings.HasPrefix(a, "on") || !slices.Contains(pageAttrs, a) {
						t.Errorf("a %s has the attribute %s=%q", n.Name, a, v)
					}
				}
				if id, ok := n.Attr["id"]; ok {
					if ids[id] || !slices.Contains(pageIDs, id) {
						t.Errorf("the ID %q is there twice, or isn't a section's", id)
					}
					ids[id] = true
				}
				// Task 3 checks that no element of the class num breaks over two lines.
				if n.Name == "td" && bare.MatchString(n.text()) {
					numbers++
					if !slices.Contains(strings.Fields(n.Attr["class"]), "num") {
						t.Errorf("the cell %q holds a number and hasn't the class num", n.text())
					}
				}
			})
			for _, a := range root.all("a") {
				if href := a.Attr["href"]; !strings.HasPrefix(href, "data:text/") && !(strings.HasPrefix(href, "#") && ids[href[1:]]) {
					t.Errorf("a link goes to %.80q: want a data: file, or a section of the page", href)
				}
			}

			// The links after the verdict name every section that follows, in order and as it names itself.
			var sections, links []string
			for _, s := range root.all("section") {
				if id := s.Attr["id"]; id != "verdict" && len(s.all("h2")) > 0 {
					sections = append(sections, "#"+id+" "+s.all("h2")[0].text())
				}
			}
			for _, nav := range root.all("nav") {
				for _, a := range nav.all("a") {
					links = append(links, a.Attr["href"]+" "+a.text())
				}
			}
			if len(sections) == 0 || !slices.Equal(links, sections) {
				t.Errorf("the links are %q, the sections %q", links, sections)
			}

			// The policy comes right after the charset, and allows this style sheet and nothing else.
			var head []*node
			for _, n := range root.all("head") {
				head = slices.DeleteFunc(slices.Clone(n.Kids), func(k *node) bool { return k.Name == "" })
			}
			styles := root.all("style")
			if len(head) < 2 || len(styles) != 1 || styles[0].text() == "" {
				t.Fatalf("the head has %d elements and the page %d style sheets", len(head), len(styles))
			}
			sum := sha256.Sum256([]byte(styles[0].text()))
			policy := "default-src 'none'; style-src 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'; base-uri 'none'; form-action 'none'"
			if got := head[0].Attr["charset"]; got != "utf-8" {
				t.Errorf("the head starts with a %s, charset %q; want the charset utf-8", head[0].Name, got)
			}
			if got := head[1].Attr; got["http-equiv"] != "Content-Security-Policy" || got["content"] != policy {
				t.Errorf("after the charset comes %q, want the policy %q", got, policy)
			}
		})
	}
	if numbers == 0 {
		t.Error("no cell with a number was checked")
	}

	src := string(readFile(t, "page.go"))
	safe := regexp.MustCompile(`template\.(CSS|HTML|HTMLAttr|JS|JSStr|Srcset|URL)\(`).FindAllString(src, -1)
	if slices.Sort(safe); !slices.Equal(safe, []string{"template.CSS(", "template.HTMLAttr("}) {
		t.Errorf("page.go turns values into a safe type with %q, want one template.CSS( and one template.HTMLAttr(", safe)
	}
}

func TestPageDownloads(t *testing.T) {
	names := []string{"report.md", "summary.csv", "steps.csv", "timeseries.csv", "hardware.csv", "tunings.csv"}
	// links is the page's downloads by file name, each with the text of its list item.
	links := func(t *testing.T, r *run.Result, files map[string][]byte) (*node, map[string]*node, map[string]string) {
		t.Helper()
		b, err := page(r, files)
		if err != nil {
			t.Fatal(err)
		}
		sec := parsePage(t, b).id("files")
		as, items := map[string]*node{}, map[string]string{}
		for _, li := range sec.all("li") {
			for _, a := range li.all("a") {
				as[a.Attr["download"]], items[a.Attr["download"]] = a, li.text()
			}
		}
		return sec, as, items
	}
	check := func(t *testing.T, a *node, name string, want []byte) {
		t.Helper()
		if a == nil {
			t.Errorf("%s: no link", name)
			return
		}
		kind := "csv"
		if name == "report.md" {
			kind = "markdown"
		}
		data, ok := strings.CutPrefix(a.Attr["href"], "data:text/"+kind+";charset=utf-8;base64,")
		got, err := base64.StdEncoding.DecodeString(data)
		if !ok || err != nil || !bytes.Equal(got, want) || a.text() != name {
			t.Errorf("%s: the link %q has %d bytes (%v), want the file's %d: %.60q", name, a.text(), len(got), err, len(want), a.Attr["href"])
		}
	}

	// Every byte there is, so that base64's + and / are in the links.
	made := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(i * 7)
		}
		return b
	}
	sizes := map[string]struct {
		n    int
		want string
	}{"report.md": {640, "640 B"}, "summary.csv": {12_345, "12 kB"}, "steps.csv": {3_200_000, "3.2 MB"},
		"timeseries.csv": {9_960, "10 kB"}, "hardware.csv": {999_600, "1.0 MB"}, "tunings.csv": {1000, "1.0 kB"}}
	files := map[string][]byte{}
	for name, s := range sizes {
		files[name] = made(s.n)
	}
	sec, as, items := links(t, sample(), files)
	if len(as) != len(names) || len(sec.all("a")) != len(names) {
		t.Errorf("the page has %d links under Files, want %d", len(sec.all("a")), len(names))
	}
	for _, name := range names {
		check(t, as[name], name, files[name])
		if got, want := items[name], name+" "+sizes[name].want; got != want {
			t.Errorf("%s reads %q, want %q", name, got, want)
		}
	}
	for _, want := range []string{
		"These files are inside this page: they work without the results folder. run.json isn't: it stays in the folder, and understudy report and rerun need it.",
		"The Markdown and CSV files are in the HTML page.", // on paper
	} {
		if !slices.Contains(texts(sec.all("p")), want) {
			t.Errorf("Files lacks %q", want)
		}
	}

	// report.md is the largest of the six here: at the limit it is in the page, over it a text is.
	old := maxEmbed
	t.Cleanup(func() { maxEmbed = old })
	if maxEmbed != 32*1024*1024 {
		t.Errorf("maxEmbed = %d, want 32 MiB", maxEmbed)
	}
	r := fixture(t, "mirror, every test")
	files = render(r)
	for _, name := range names[1:] {
		if len(files[name]) >= len(files["report.md"]) {
			t.Fatalf("setup: %s isn't smaller than report.md", name)
		}
	}
	maxEmbed = len(files["report.md"])
	if _, as, _ = links(t, r, files); len(as) != len(names) {
		t.Errorf("a file as large as the limit: %d links, want %d", len(as), len(names))
	}
	check(t, as["report.md"], "report.md", files["report.md"])
	maxEmbed--
	sec, as, _ = links(t, r, files)
	if len(as) != len(names)-1 || as["report.md"] != nil {
		t.Errorf("report.md one byte over the limit: links to %q, want the other five", slices.Sorted(maps.Keys(as)))
	}
	for _, name := range names[1:] {
		check(t, as[name], name, files[name])
	}
	want := regexp.MustCompile(`^report\.md is \d\.\d kB, too large for this page\. It is in the results folder\. If it isn't, understudy report <folder> writes it\.$`)
	if !slices.ContainsFunc(texts(sec.all("li")), want.MatchString) {
		t.Errorf("no item under Files matches %s: %q", want, texts(sec.all("li")))
	}
}

// unmarked is a verdict as the page shows it: without the mark that report.md puts in front.
func unmarked(verdict string) string {
	for _, m := range []string{"✅ ", "❌ ", "⚠️ "} {
		verdict = strings.TrimPrefix(verdict, m)
	}
	return verdict
}

// sharedText is one text of a shared function: the function's name, and the field or column it is in.
type sharedText struct{ of, field, text string }

// sharedTexts is every text in v, by reflection, so that a field somebody adds is compared too.
func sharedTexts(of, field string, v reflect.Value) []sharedText {
	var out []sharedText
	if tb, ok := v.Interface().(table); ok {
		if len(tb.Rows) == 0 {
			return nil
		}
		for _, row := range append([][]string{tb.Head}, tb.Rows...) {
			for i, c := range row {
				name := tb.Head[i]
				if len(tb.Head) == 2 { // a measure and its value: the measure names it
					name = row[0]
				}
				out = append(out, sharedText{of, name, c})
			}
		}
		return slices.DeleteFunc(out, func(s sharedText) bool { return s.text == "" })
	}
	switch v.Kind() {
	case reflect.String:
		if v.String() != "" {
			out = append(out, sharedText{of, field, v.String()})
		}
	case reflect.Slice:
		for i := range v.Len() {
			out = append(out, sharedTexts(of, field, v.Index(i))...)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			name := v.Type().Field(i).Name
			if field != "" {
				name = field + "." + name
			}
			// The shared structs' fields are exported, and so is all that they hold.
			out = append(out, sharedTexts(of, name, v.Field(i))...)
		}
	case reflect.Bool: // aboutRun.Dirty: TestPageStates has its sentence
	default:
		panic("sharedTexts can't read a " + v.Kind().String())
	}
	return out
}

// holding is how many elements of n hold text and nothing else. One inside another counts once.
func holding(n *node, text string) int {
	if n == nil || n.Name == "" {
		return 0
	}
	if n.text() == text {
		return 1
	}
	c := 0
	for _, k := range n.Kids {
		c += holding(k, text)
	}
	return c
}

// The page can't say anything else than report.md: every text that the shared functions return is on
// it, each in its section and as often as they return it.
func TestPageNoDrift(t *testing.T) {
	ran := func(tb table) bool { return len(tb.Rows) > 0 }
	shared := []struct {
		name, section string
		of            func(*run.Result) any
	}{
		{"stepRows", "keep-up", func(r *run.Result) any { return stepRows(r) }},
		{"replayProse", "keep-up", func(r *run.Result) any { return replayProse(r) }},
		{"groupE2EProse", "keep-up", func(r *run.Result) any { return groupE2EProse(r) }},
		{"sizesTable", "keep-up", func(r *run.Result) any { return sizesTable(r) }},
		{"sizesProse", "keep-up", func(r *run.Result) any { return sizesProse(r) }},
		{"conditionsTable", "keep-up", func(r *run.Result) any { return conditionsTable(r) }},
		{"conditionsProse", "keep-up", func(r *run.Result) any { return conditionsProse(r) }},
		{"headlineTable", "measured", func(r *run.Result) any { return headlineTable(r) }},
		{"catchUpTable", "catch-up", func(r *run.Result) any { return catchUpTable(r) }},
		{"catchUpProse", "catch-up", func(r *run.Result) any {
			if ran(catchUpTable(r)) {
				return append([]string{catchUpProse}, r.CatchUp.Reasons...)
			}
			return ""
		}},
		{"timelineTable", "broker-loss", func(r *run.Result) any { return timelineTable(r) }},
		{"brokerLossTable", "broker-loss", func(r *run.Result) any { return brokerLossTable(r) }},
		{"brokerLossProse", "broker-loss", func(r *run.Result) any {
			if ran(brokerLossTable(r)) {
				return append([]string{brokerLossProse(r)}, r.BrokerLoss.Reasons...)
			}
			return ""
		}},
		{"groupsTable", "groups", func(r *run.Result) any { return groupsTable(r) }},
		{"brokersTable", "brokers", func(r *run.Result) any { return brokersTable(r) }},
		{"nodesTable", "brokers", func(r *run.Result) any { return nodesTable(r) }},
		{"poolsProse", "brokers", func(r *run.Result) any { return poolsProse(r) }},
		{"preflightTable", "preflight", func(r *run.Result) any { return preflightTable(r) }},
		{"tuningsProse", "settings", func(r *run.Result) any { return fmt.Sprintf(tuningsProse, "tunings.csv") }},
		{"tuningsTable", "settings", func(r *run.Result) any { return tuningsTable(r) }},
		{"hardwareTable", "settings", func(r *run.Result) any { return hardwareTable(r) }},
		{"gapsProse", "gaps", func(r *run.Result) any { return gapsProse(r) }},
		{"gapRows", "gaps", func(r *run.Result) any { return gapRows(r) }},
		{"Notes", "gaps", func(r *run.Result) any { return r.Notes }},
		{"about", "about", func(r *run.Result) any { return about(r) }},
		{"consumerProse", "about", func(r *run.Result) any { return consumerProse(r) }},
		{"Verdicts", "verdict", func(r *run.Result) any {
			out := r.Verdicts()
			for i := range out {
				out[i] = unmarked(out[i])
			}
			return out
		}},
	}
	// Where the page says it otherwise, by function and field: as is what it says, nil for nothing.
	type exception struct {
		why  string
		as   func(string) string
		used int
	}
	const byRate, byWord = "an open table names a step by its rate", "a status is a sign and a word"
	exceptions := map[string]*exception{
		"groupsTable Step": {why: byRate}, "brokersTable Step": {why: byRate}, "nodesTable Step": {why: byRate}, "gapRows Step": {why: byRate},
		"stepRows Status": {why: byWord, as: stateWord}, "preflightTable Status": {why: byWord, as: stateWord},
		"catchUpTable Status": {why: byWord, as: stateWord}, "brokerLossTable Status": {why: byWord, as: stateWord},
	}

	compared, seen := 0, map[string]bool{}
	for _, fx := range pageFixtures() {
		body := pageOf(t, fx.r)
		type place struct{ section, text string }
		want, from := map[place]int{}, map[place]string{}
		for _, s := range shared {
			for _, x := range sharedTexts(s.name, "", reflect.ValueOf(s.of(fx.r))) {
				seen[s.name] = true
				e := exceptions[x.of+" "+x.field]
				switch heading := x.text == x.field; {
				case e == nil, heading && e.as != nil: // it stands as it is
				case heading:
					continue
				default:
					if holding(body.id(s.section), x.text) == 0 {
						e.used++
					}
					if e.as == nil {
						continue
					}
					x.text = e.as(x.text)
				}
				p := place{s.section, x.text}
				want[p]++
				from[p] = x.of + " " + x.field
			}
		}
		for p, n := range want {
			compared += n
			if got := holding(body.id(p.section), p.text); got < n {
				t.Errorf("%s: %q (%s) stands %d times in the section %s, want at least %d", fx.name, p.text, from[p], got, p.section, n)
			}
		}
		// A preflight that failed gives its check's name and detail in place of the reason.
		if fx.r.Reason != "" && fx.name != "failed preflight" {
			compared++
			if holding(body, fx.r.Reason) == 0 {
				t.Errorf("%s: the page lacks the reason %q", fx.name, fx.r.Reason)
			}
		}
	}
	t.Logf("compared %d texts", compared)
	if compared < 100 {
		t.Errorf("compared %d texts, want at least 100", compared)
	}
	for _, s := range shared {
		if !seen[s.name] {
			t.Errorf("%s returned no text for any fixture", s.name)
		}
	}
	for name, e := range exceptions {
		if e.used == 0 {
			t.Errorf("the exception for %s (%s) no longer applies: take it out", name, e.why)
		}
	}
}

func TestPageVerdicts(t *testing.T) {
	const ended, notPart = "The run ended before this test.", "Not part of this run."
	questions := []string{"Does the cluster keep up with your traffic, and with more?", "After an outage, how fast can consumers catch up?",
		"What do clients notice when a broker restarts?", "Did every record arrive, once and in order?"}
	tests := []string{"Keep-up", "Catch-up", "Broker loss", "No loss"}
	on, off := true, false
	// keepUp is a run whose keep-up has that verdict, after steps or without a finished one.
	keepUp := func(verdict string, steps bool) func(*run.Result) {
		return func(r *run.Result) {
			r.KeepUp.Verdict = verdict
			if !steps {
				r.KeepUp.Steps = nil
			}
		}
	}
	for _, c := range []struct {
		name           string
		edit           func(*run.Result)
		row            int
		word, sentence string
	}{
		{"keep-up passed", keepUp("✅ Sustains 2x.", true), 0, "Pass", "Sustains 2x."},
		{"keep-up failed", func(r *run.Result) { keepUp("❌ Doesn't sustain 1x.", true)(r); r.KeepUp.CapacityLow = 0 }, 0, "Fail", "Doesn't sustain 1x."},
		{"keep-up inconclusive", keepUp("⚠️ Inconclusive at 1x.", true), 0, "Inconclusive", "Inconclusive at 1x."},
		{"keep-up without a finished step", keepUp("⚠️ No keep-up step ran.", false), 0, "Not run", "No keep-up step ran."},
		{"an empty sentence, enabled", func(r *run.Result) { keepUp("", false)(r); r.Config.Tests.KeepUp.Enabled = &on }, 0, "Not run", ended},
		{"no known mark", keepUp("Sustains ✅ 2x.", true), 0, "", "Sustains ✅ 2x."},
		{"catch-up not run", func(r *run.Result) {
			r.CatchUp = &run.CatchUp{Status: "not run", Verdict: "⚠️ Catch-up: not run: no step passed."}
		}, 1, "Not run", "Catch-up: not run: no step passed."},
		{"broker loss degraded", func(r *run.Result) { r.BrokerLoss = brokerLossSample() }, 2, "Degraded", "Broker loss: degraded. Recovered in 32 s."},
		{"broker loss with an unknown status", func(r *run.Result) {
			r.BrokerLoss = &run.BrokerLoss{Status: "odd", Verdict: "Broker loss: odd."}
		}, 2, "", "Broker loss: odd."},
		{"no loss passed", func(r *run.Result) { r.NoLoss = &run.NoLoss{Status: "pass", Verdict: "✅ No records lost."} }, 3, "Pass", "No records lost."},
		{"enabled, no result", func(r *run.Result) { r.Config.Tests.CatchUp.Enabled = &on }, 1, "Not run", ended},
		{"broker loss enabled, no loss off, no result", func(r *run.Result) {
			r.Config.Tests.BrokerLoss.Enabled, r.Config.Tests.NoLoss.Enabled = &on, &off
		}, 2, "Not run", ended},
		{"off, no result", func(r *run.Result) { r.Config.Tests.NoLoss.Enabled = &off }, 3, "Off", notPart},
		{"keep-up off", func(r *run.Result) { r.KeepUp, r.Config.Tests.KeepUp.Enabled = nil, &off }, 0, "Off", notPart},
		{"off, and a result all the same", func(r *run.Result) {
			r.CatchUp, r.Config.Tests.CatchUp.Enabled = catchUpSample(), &off
		}, 1, "Pass", "Catch-up: drained a 20 min backlog in 2 min."},
		{"no flag, no result", func(*run.Result) {}, 2, "Not recorded", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := keepUpSample()
			c.edit(r)
			rows := verdictRows(r)
			if len(rows) != 4 {
				t.Fatalf("%d rows, want 4: %q", len(rows), rows)
			}
			want := verdictRow{tests[c.row], c.word, c.sentence, questions[c.row]}
			if rows[c.row] != want {
				t.Errorf("the row is %q, want %q", rows[c.row], want)
			}

			// On the page: the four in order, each with its sign when it has a word, and its question.
			var heads []string
			shown := pageOf(t, r).id("verdict").classed("row")
			for i, n := range shown {
				heads = append(heads, texts(n.all("h2"))...)
				if i >= 4 {
					break
				}
				words := append(texts(n.classed("state")), "") // the ladder's come after its own
				if words[0] != rows[i].Word && !(rows[i].Word == "" && i == 0) {
					t.Errorf("%s: the page's word is %q, want %q", tests[i], words[0], rows[i].Word)
				}
				if got := texts(n.all("p")); !slices.Contains(got, rows[i].Question) || rows[i].Sentence != "" && !slices.Contains(got, rows[i].Sentence) {
					t.Errorf("%s: the page says %q, want %q and %q", tests[i], got, rows[i].Sentence, rows[i].Question)
				}
			}
			if !slices.Equal(heads, tests) {
				t.Errorf("the page's rows are %q, want %q", heads, tests)
			}
		})
	}

	// Pass doesn't answer the first question when the highest rate that passed is below the traffic itself.
	for _, c := range []struct {
		name             string
		passed, failed   float64
		sentence, asking string
	}{
		{"0.5x passed, 1x failed", 0.5, 1, "Sustains 0.5x the recorded window's rate and fails at 1x.", "How much of your traffic does the cluster keep up with?"},
		{"0.5x passed, 1x inconclusive", 0.5, 0, "Sustains 0.5x the recorded window's rate; 1x was inconclusive (a reason).", "How much of your traffic does the cluster keep up with?"},
		{"only 0.5x asked for, and passed", 0.5, 0, "Sustains at least 0.5x the recorded window's rate: every step passed.", "How much of your traffic does the cluster keep up with?"},
		{"1x passed, 2x failed", 1, 2, "Sustains 1x the recorded window's rate and fails at 2x.", questions[0]},
	} {
		r := keepUpSample()
		r.KeepUp.Verdict, r.KeepUp.CapacityLow, r.KeepUp.CapacityHigh = "✅ "+c.sentence, c.passed, c.failed
		if got, want := verdictRows(r)[0], (verdictRow{"Keep-up", "Pass", c.sentence, c.asking}); got != want {
			t.Errorf("%s: the row is %q, want %q", c.name, got, want)
		}
	}

	// A sentence without a known mark has no sign. The ladder below it has its own.
	r := keepUpSample()
	keepUp("Sustains 2x.", true)(r)
	if row := pageOf(t, r).id("verdict").classed("row"); len(row) == 0 || len(row[0].classed("state")) != len(row[0].classed("ladder")[0].classed("state")) {
		t.Error("a keep-up sentence without a known mark has a sign, or no row")
	}

	const observe = "This run measured traffic that something else produced. It gives no verdict."
	if rows := verdictRows(sample()); rows != nil {
		t.Errorf("observe mode has the rows %q", rows)
	}
	for _, fx := range pageFixtures() {
		root := pageOf(t, fx.r)
		for _, mark := range []string{"✅", "❌", "⚠"} {
			if strings.Contains(root.text(), mark) {
				t.Errorf("%s: the page's text has the mark %s", fx.name, mark)
			}
		}
		sec := root.id("verdict")
		if fx.r.Config.Source.Mode == "observe" {
			if len(sec.classed("row")) != 0 || strings.TrimSpace(sec.text()) != observe {
				t.Errorf("%s: the verdict section says %q, want only %q", fx.name, sec.text(), observe)
			}
		} else if n := len(sec.classed("row")); n != 4 || strings.Contains(sec.text(), observe) {
			t.Errorf("%s: the verdict section has %d rows, want 4, and no word of observe mode", fx.name, n)
		}
	}
	for status, want := range map[string]string{"pass": "Pass", "fail": "Fail", "degraded": "Degraded", "inconclusive": "Inconclusive",
		"not run": "Not run", "off": "Off", "warn": "Warning", "odd": "", "": ""} {
		if got := stateWord(status); got != want {
			t.Errorf("stateWord(%q) = %q, want %q", status, got, want)
		}
	}
}

// east is a zone that is never UTC. A page that prints a local time shows it here.
var east = time.FixedZone("EAST", 5*3600+1800)

// ladderSample is a mirror run asked for 0.5x, 1x, 2x and 5x: 1x ran first and failed, 0.5x passed,
// and the refinement at 0.75x was inconclusive.
func ladderSample() *run.Result {
	r := keepUpSample()
	r.Config.Tests.KeepUp.Multiples = []float64{0.5, 1, 2, 5}
	step := r.KeepUp.Steps[0]
	r.KeepUp.Steps = nil
	for i, s := range []struct {
		multiple float64
		refine   bool
		status   string
		acked    int64
	}{{1, false, "fail", 40000}, {0.5, false, "pass", 31337}, {0.75, true, "inconclusive", 9}} {
		step.Index, step.Multiple, step.Refine, step.Send.Acked = i, s.multiple, s.refine, s.acked
		step.Verdict = run.StepVerdict{Status: s.status}
		if s.status != "pass" {
			step.Verdict.Reasons = []string{"a reason", "another"}
		}
		r.KeepUp.Steps = append(r.KeepUp.Steps, step)
	}
	return r
}

func TestPageLadder(t *testing.T) {
	inZone(t, east)
	// rungs is each rate of the ladder: its texts, and the width and class of its bar.
	rungs := func(r *run.Result) (says []string, bars []string) {
		for _, ol := range pageOf(t, r).id("verdict").classed("ladder") {
			for _, li := range ol.all("li") {
				var parts []string
				for _, k := range li.Kids {
					if s := k.text(); s != "" {
						parts = append(parts, s)
					}
				}
				says = append(says, strings.Join(parts, "|"))
				for _, b := range li.all("rect") {
					bars = append(bars, strings.TrimSpace(b.Attr["width"]+" "+b.Attr["class"]))
				}
			}
		}
		return says, bars
	}
	r := ladderSample()
	says, bars := rungs(r)
	if want := []string{"0.5x|Pass|1,567 records/s", "0.75x|Inconclusive|0.45 records/s", "1x|Fail|2,000 records/s", "2x|Not run", "5x|Not run"}; !slices.Equal(says, want) {
		t.Errorf("the ladder is %q, want %q", says, want)
	}
	// A bar is the rate's share of the highest rate asked for, and only an outline when it never ran.
	if want := []string{"10.00%", "15.00%", "20.00%", "40.00% outline", "100.00% outline"}; !slices.Equal(bars, want) {
		t.Errorf("the ladder's bars are %q, want %q", bars, want)
	}
	// A bar never gets too short to see its colour: 1x of 1000x would be 0.4 px long.
	wide := ladderSample()
	wide.Config.Tests.KeepUp.Multiples, wide.KeepUp.Steps = []float64{1, 50, 500, 1000}, wide.KeepUp.Steps[:1]
	if _, bars := rungs(wide); !slices.Equal(bars, []string{"0.50%", "5.00% outline", "50.00% outline", "100.00% outline"}) {
		t.Errorf("up to 1000x the ladder's bars are %q, want the first 0.50%% long", bars)
	}
	// Stopped before it came to 0.5x: that rate has its place below 1x all the same.
	stopped := ladderSample()
	stopped.KeepUp.Steps = stopped.KeepUp.Steps[:1]
	if says, _ := rungs(stopped); !slices.Equal(says, []string{"0.5x|Not run", "1x|Fail|2,000 records/s", "2x|Not run", "5x|Not run"}) {
		t.Errorf("stopped after 1x, the ladder is %q", says)
	}
	steps := tableWith(pageOf(t, r).id("keep-up"), "Multiple", "Result")
	if got, want := column(steps, "Multiple"), []string{"0.5x", "0.75x (refine)", "1x"}; !slices.Equal(got, want) {
		t.Errorf("the steps' table has the rates %q, want %q", got, want)
	}
	if got, want := column(steps, "Records per second"), []string{"1,567", "0.45", "2,000"}; !slices.Equal(got, want) {
		t.Errorf("the steps' table has the records per second %q, want %q", got, want)
	}

	// A slow step isn't one that did nothing, and its rate is a number as people write it.
	for _, c := range []struct {
		acked   int64
		seconds int
		want    string
	}{{0, 20, "0"}, {1, 40000, "0.000025"}, {1, 60, "0.017"}, {60, 60, "1"}, {188, 20, "9.4"}, {599, 60, "10"}, {208, 20, "10"}, {3000, 2, "1,500"}} {
		var s rung
		s.Send.Acked, s.WindowStart, s.WindowEnd = c.acked, t0, t0.Add(time.Duration(c.seconds)*time.Second)
		if got := s.perSecond(); got != c.want || !isNumber(got) {
			t.Errorf("%d records in %d s are %s a second, want the number %s", c.acked, c.seconds, got, c.want)
		}
	}

	// A step that run.json gives no window, and no end-to-end latency: neither is a 0.
	r = ladderSample()
	r.KeepUp.Steps[0].WindowEnd, r.KeepUp.Steps[0].E2E.E2E = r.KeepUp.Steps[0].WindowStart, consume.Latency{}
	if says, _ := rungs(r); len(says) != 5 || says[2] != "1x|Fail|n/a records/s" {
		t.Errorf("1x has no window, and the ladder is %q", says)
	}
	steps = tableWith(pageOf(t, r).id("keep-up"), "Multiple", "Result")
	if got, want := column(steps, "End-to-end p99 ms"), []string{"7.50", "7.50", "n/a"}; !slices.Equal(got, want) {
		t.Errorf("the steps' table has the p99 %q, want %q", got, want)
	}

	r = ladderSample()
	r.Config.Tests.KeepUp.Multiples = nil
	if says, bars = rungs(r); len(says) != 3 || !strings.HasPrefix(says[2], "1x|Fail") || bars[2] != "100.00%" {
		t.Errorf("without rates in the config the ladder is %q with the bars %q, want the three that ran", says, bars)
	}
	if says, _ = rungs(failedPreflight()); len(says) != 0 {
		t.Errorf("a run that never came to keep-up has the ladder %q", says)
	}

	// The line under the ladder.
	win := func(from, to string) *config.Window { return &config.Window{From: from, To: to} }
	for _, c := range []struct {
		name string
		edit func(*run.Result)
		want string // "" when there is none
	}{
		{"mirror", func(r *run.Result) { r.Config.Source.Window = win("2026-12-28T06:59:34Z", "2026-12-28T07:02:34Z") },
			"1x is the recorded traffic: 128,425 records in 3 min, from 2026-12-28 06:59:34 to 07:02:34 UTC."},
		{"mirror, over midnight", func(r *run.Result) { r.Config.Source.Window = win("2026-12-28T23:59:30Z", "2026-12-29T00:01:00Z") },
			"1x is the recorded traffic: 128,425 records in 1 min 30 s, from 2026-12-28 23:59:30 to 2026-12-29 00:01:00 UTC."},
		{"mirror, no window in run.json", func(*run.Result) {}, ""},
		{"mirror, a window that isn't a time", func(r *run.Result) { r.Config.Source.Window = win("yesterday", "2026-12-29T00:01:00Z") }, ""},
		{"mirror, no replay in run.json", func(r *run.Result) {
			r.Config.Source.Window, r.Replay = win("2026-12-28T06:59:34Z", "2026-12-28T07:02:34Z"), nil
		}, ""},
		{"shadow", func(r *run.Result) {
			sh := shadowSample()
			r.Config.Source.Mode, r.Replay = "shadow", sh.Replay
		}, "1x is the live traffic as it arrived. 2x sends each record twice."},
	} {
		r := ladderSample()
		r.Replay.WindowRecords = 128425
		c.edit(r)
		var got []string
		for _, s := range texts(pageOf(t, r).id("verdict").all("p")) {
			if strings.HasPrefix(s, "1x is ") {
				got = append(got, s)
			}
		}
		if strings.Join(got, "\n") != c.want {
			t.Errorf("%s: under the ladder stands %q, want %q", c.name, got, c.want)
		}
	}
}

// limitsSample is a mirror run whose steps passed at 1x, 5x and 7.5x, a refinement, and failed at 10x.
func limitsSample() *run.Result {
	r := keepUpSample()
	p99, growth := 100.0, 0.0
	r.Config.Thresholds.P99Ms, r.Config.Thresholds.MaxLagGrowthPerMin = &p99, &growth
	r.Config.Tests.KeepUp.Multiples = []float64{1, 5, 10}
	r.Consumer = &run.ConsumerInfo{Group: "understudy-r1", Members: 1, CommitIntervalMs: 5000}
	base, failed := r.KeepUp.Steps[0], r.KeepUp.Steps[1]
	at := func(i int, multiple float64) run.Step {
		s := base
		s.Index, s.Multiple = i, multiple
		s.Send.Scheduled, s.Send.Acked, s.E2E.E2E.P99 = 1066667, 1066667, 7.234
		idle := func(id string, x float64) run.EndpointBroker {
			return run.EndpointBroker{Window: window.Broker{ID: id, RequestHandlerIdle: ok(x), UnderReplicatedMax: ok(0), ISRShrinks: ok(0)}}
		}
		s.Brokers = []run.EndpointBroker{idle("1", 0.995), idle("2", 0.988)}
		s.Consumer = &run.StepConsumer{LagGrowthPerMin: ok(1), LagLast: ok(17000), LagAllowance: 17780, ThrottledMs: ok(0)}
		return s
	}
	failed.Index, failed.Multiple = 2, 10
	r.KeepUp.Steps = []run.Step{at(0, 1), at(1, 5), failed}
	return r
}

func TestPageLimits(t *testing.T) {
	const own = "The step also passed the checks on Understudy itself: 99% of the records sent on time, with a p99 delay of at most 1000 ms, and 99% of the acknowledged records read back."
	const more = "A few records were acknowledged in this time that were due just before it."
	const sizes = "The largest record that came later or never is left out of these bytes. How bytes are judged is in the notes; more on sizes is under Record sizes."
	limits := func(r *run.Result) *node { return tableWith(pageOf(t, r).id("keep-up"), "Check", "Measured", "Limit") }
	rows := func(r *run.Result) []string {
		var out []string
		for _, row := range cellsOf(limits(r)) {
			out = append(out, strings.Join(row[:3], "|"))
		}
		return out
	}
	want := []string{"Check|Measured|Limit",
		"End-to-end latency, p99|7.23 ms|at most 100 ms",
		"Request handlers idle, lowest broker|98.8%|at least 20%",
		"Records acknowledged, of those due|1066667 of 1066667|at least 99%",
		"Under-replicated partitions, highest broker|0|none",
		"ISR shrinks, highest broker|0|none",
		"Produce errors|0|none",
		"Consumer lag growth a minute, and lag at the end|+1 (17000)|0, or a lag that one commit interval explains (17780)"}
	if got := rows(limitsSample()); !slices.Equal(got, want) {
		t.Errorf("the limits are %q\nwant %q", got, want)
	}
	// The class is what page.css goes by on a phone, where nothing of this table may be out of sight.
	if got := pageOf(t, limitsSample()).id("keep-up").classed("limits"); len(got) != 1 || got[0].Name != "table" {
		t.Errorf("%d elements have the class limits, want the table", len(got))
	}
	says := func(r *run.Result) string {
		sec := pageOf(t, r).id("keep-up")
		return strings.Join(append(texts(sec.all("h3")), texts(sec.all("p"))...), "\n")
	}
	for _, s := range []string{"How far from the limits at 5x", "5x is the highest rate that passed.", own + " Its consumer group didn't rebalance."} {
		if !slices.Contains(strings.Split(says(limitsSample()), "\n"), s) {
			t.Errorf("the keep-up section lacks %q", s)
		}
	}

	// The bars: the share of the limit that is used. They are exact, however short: the ladder's aren't.
	bars := func(r *run.Result) string {
		var out []string
		for _, tr := range limits(r).all("tr") {
			out = append(out, attrs(tr.classed("used"), "width")...)
		}
		return strings.Join(out, " ")
	}
	r := limitsSample()
	r.KeepUp.Steps[1].E2E.E2E.P99 = 25
	r.KeepUp.Steps[1].Brokers[1].Window.RequestHandlerIdle = ok(0.6)
	if got := bars(r); got != "25.00% 50.00%" {
		t.Errorf("the bars are %s, want 25.00%% 50.00%%: a quarter of the latency limit, and half of the 80%% that may be busy", got)
	}
	r.KeepUp.Steps[1].E2E.E2E.P99 = 0.1
	if got := bars(r); got != "0.10% 50.00%" {
		t.Errorf("0.1 ms of 100 ms: the bars are %s, want 0.10%% 50.00%%", got)
	}

	// The bytes that came late have a row after the records, with the number that Record sizes has and the
	// limit that they were judged by. Of 1,000,000 records with 100 MB so many didn't arrive in time, and the
	// largest one, of 50 kB, is left out of the bytes.
	volume := func(records, bytes int64) *replay.Volume {
		made := func(times int64) replay.Count {
			return replay.Count{Records: 1_000_000 - times*records, Bytes: 100_000_000 - times*bytes - 50_000, LeftOut: 50_000}
		}
		return &replay.Volume{Sent: replay.Count{Records: 1_000_000, Bytes: 100_000_000}, InTime: made(1), WithinP99: made(2)}
	}
	for _, c := range []struct {
		name   string
		p99Ms  float64
		volume *replay.Volume
		row    string
		bar    string
	}{
		{"within the limit, and a larger share of the records", 100, volume(5_000, 420_000), "Bytes later than 1 s or never|0.42%|at most 1%", "42.00%"},
		{"at the limit", 100, volume(12_300, 1_000_000), "Bytes later than 1 s or never|1.00%|at most 1%", "100.00%"},
		{"over the limit", 100, volume(12_300, 1_100_000), "Bytes later than 1 s or never|1.10%|at most 1%, or the records' share (1.23%)", ""},
		{"a p99Ms of 2 s", 2000, volume(5_000, 420_000), "Bytes later than 2 s or never|0.42%|at most 1%", "42.00%"},
		{"no second was settled", 100, &replay.Volume{}, "Bytes later than 1 s or never|n/a|at most 1%", ""},
	} {
		r := limitsSample()
		r.Config.Thresholds.P99Ms, r.KeepUp.Steps[1].Volume = &c.p99Ms, c.volume
		if got := rows(r); len(got) != len(want)+1 || got[4] != c.row || !strings.HasPrefix(got[3], "Records acknowledged") {
			t.Errorf("%s: the limits are\n%q, want one more row than usual, and after the records %q", c.name, got, c.row)
			continue
		}
		if got := strings.Join(attrs(limits(r).all("tr")[4].classed("used"), "width"), " "); got != c.bar {
			t.Errorf("%s: the bar is %q, want %q", c.name, got, c.bar)
		}
		later := strings.TrimPrefix(strings.Split(c.row, "|")[0], "Bytes l")
		inTable := column(tableWith(pageOf(t, r).id("keep-up"), "Multiple", "Size, typical / largest"), "L"+later+", records / bytes")
		if measured := strings.Split(c.row, "|")[1]; len(inTable) != 1 || inTable[0] != measured && !strings.HasSuffix(inTable[0], " / "+measured) {
			t.Errorf("%s: the limits have %s, and the table of sizes %q", c.name, measured, inTable)
		}
	}

	for _, c := range []struct {
		name string
		edit func(*run.Result)
		gone string // the row that isn't there
		has  []string
		not  []string
	}{
		{"a refinement passed higher", func(r *run.Result) {
			s := r.KeepUp.Steps[1]
			s.Index, s.Multiple, s.Refine = 3, 7.5, true
			r.KeepUp.Steps = append(r.KeepUp.Steps, s)
		}, "", []string{"How far from the limits at 7.5x", "7.5x is the highest rate that passed."}, []string{more}},
		{"the group was off", func(r *run.Result) {
			off := window.Value{Why: "the own consumer group is off (target.consumers.members: 0)"}
			r.KeepUp.Steps[1].Consumer = &run.StepConsumer{LagGrowthPerMin: off, LagLast: off, ThrottledMs: off}
		}, "Consumer lag", []string{own}, []string{"rebalance."}},
		{"no consumer in run.json", func(r *run.Result) { r.KeepUp.Steps[1].Consumer = nil }, "Consumer lag", []string{own}, []string{"rebalance."}},
		{"no lag limit in run.json", func(r *run.Result) { r.Config.Thresholds.MaxLagGrowthPerMin = nil }, "Consumer lag", nil, nil},
		{"no p99 limit in run.json", func(r *run.Result) { r.Config.Thresholds.P99Ms = nil }, "End-to-end latency", nil, nil},
		{"node metrics", func(r *run.Result) {
			r.KeepUp.Steps[1].Nodes = []run.EndpointNode{{Window: window.Node{Nodename: "n1", CPUSteal: ok(0.01)}}}
		}, "", []string{own + " No host lost more than 5% of its CPU time to other machines. Its consumer group didn't rebalance."}, nil},
		{"more acknowledged than due", func(r *run.Result) { r.KeepUp.Steps[1].Send.Acked++ }, "", []string{more}, nil},
		{"less acknowledged than due", func(r *run.Result) { r.KeepUp.Steps[1].Send.Acked-- }, "", nil, []string{more}},
		{"its bytes were counted", func(r *run.Result) { r.KeepUp.Steps[1].Volume = &replay.Volume{} }, "", []string{own + " Its consumer group didn't rebalance.", sizes}, nil},
		{"only the other steps' bytes were counted", func(r *run.Result) {
			r.KeepUp.Steps[0].Volume, r.KeepUp.Steps[2].Volume = &replay.Volume{}, &replay.Volume{}
		}, "", nil, []string{sizes}},
	} {
		r := limitsSample()
		c.edit(r)
		got, n := rows(r), len(want)
		if c.gone != "" {
			n--
		}
		if r.KeepUp.Steps[1].Volume != nil { // the row of its bytes
			n++
		}
		if len(got) != n || c.gone != "" && slices.ContainsFunc(got, func(row string) bool { return strings.HasPrefix(row, c.gone) }) {
			t.Errorf("%s: the limits are %q, want %d rows and none that starts with %q", c.name, got, n, c.gone)
		}
		text := says(r)
		for _, s := range c.has {
			if !slices.Contains(strings.Split(text, "\n"), s) {
				t.Errorf("%s: the section lacks %q:\n%s", c.name, s, text)
			}
		}
		for _, s := range c.not {
			if strings.Contains(text, s) {
				t.Errorf("%s: the section says %q", c.name, s)
			}
		}
	}

	r = limitsSample()
	for i := range r.KeepUp.Steps {
		r.KeepUp.Steps[i].Verdict = run.StepVerdict{Status: "fail", Reasons: []string{"x"}}
	}
	if limits(r) != nil || strings.Contains(says(r), "highest rate") || strings.Contains(says(r), "limits") {
		t.Errorf("no step passed, and the page has the limits: %s", says(r))
	}
}

// A column of Record sizes stands at the right when it holds numbers, and "under 0.001" is one. "under 1 s"
// stands among the names of topics: that column is at the left, whatever a run has in it.
func TestSizesTableOnThePage(t *testing.T) {
	quiet, busy := specSizes()
	quiet.Send.BytesPerSec, quiet.Volume.BusiestSecond, busy.Send.BytesPerSec = 400, 900, 1_300_000
	onTime := busy
	onTime.Send.BehindMs, onTime.Send.BehindTopic = 0, ""
	for _, c := range []struct {
		name    string
		steps   []run.Step
		rates   []string
		behind  []string
		atRight []bool
	}{
		{"a step of 400 bytes a second and one of 1,300,000", []run.Step{quiet, busy}, []string{"under 0.001 / under 0.001", "1.3 / 2.5"},
			[]string{"under 1 s", "15.2 s on payments-docs"}, []bool{false, false, true, true, true, false}},
		{"every sender on time", []run.Step{quiet, onTime}, []string{"under 0.001 / under 0.001", "1.3 / 2.5"},
			[]string{"under 1 s", "under 1 s"}, []bool{false, false, true, true, true, false}},
	} {
		r := limitsSample()
		r.KeepUp.Steps = c.steps
		tb := tableWith(pageOf(t, r).id("keep-up"), "Multiple", "Size, typical / largest")
		if got := column(tb, "MB/s, mean / busiest second"); !slices.Equal(got, c.rates) {
			t.Errorf("%s: the rates are %q, want %q", c.name, got, c.rates)
		}
		if got := column(tb, "Behind at the end"); !slices.Equal(got, c.behind) {
			t.Errorf("%s: behind at the end are %q, want %q", c.name, got, c.behind)
		}
		for _, tr := range tb.all("tr") {
			cells := append(tr.all("th"), tr.all("td")...)
			if len(cells) != len(c.atRight) {
				t.Fatalf("%s: a row has %d cells, want %d", c.name, len(cells), len(c.atRight))
			}
			for i, cell := range cells {
				if right := slices.Contains(strings.Fields(cell.Attr["class"]), "right"); right != c.atRight[i] {
					t.Errorf("%s: the cell %q stands at the right: %v", c.name, cell.text(), right)
				}
			}
		}
	}
}

// TestPageNoDrift finds a text wherever it stands in its section. Here each value stands under its own
// heading or beside its own label, and each state has its own sign and colour. The values differ in at
// least one row of each table, so that two of them can't change places unseen.
func TestPagePairs(t *testing.T) {
	// rows is tb's rows, the head first. With starts, it is the head and the rows that start with it.
	rows := func(tb *node, starts string) (out []string) {
		for i, row := range cellsOf(tb) {
			if s := strings.Join(row, "|"); i == 0 || strings.HasPrefix(s, starts) {
				out = append(out, s)
			}
		}
		return out
	}
	same := func(name string, got []string, want ...string) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("%s:\n%q, want\n%q", name, got, want)
		}
	}
	folded := func(sec *node, label string) *node {
		for _, d := range sec.all("details") {
			if d.all("summary")[0].text() == label {
				return d
			}
		}
		return nil
	}

	r := keepUpSample()
	step := &r.KeepUp.Steps[1]
	step.GroupE2E = run.GroupE2E{Members: 1, E2E: consume.Latency{OK: true, N: 5900, P50: 301, P90: 601, P99: 901, Max: 1501}, Missed: 3}
	step.Consumer = &run.StepConsumer{LagGrowthPerMin: ok(5), LagLast: ok(70), ThrottledMs: ok(9000)}
	step.Host, step.Send.ThrottledMs = window.HostWindow{Load1: ok(8.1), Cores: ok(2.6), CPUs: 10}, ok(1300)
	sec := pageOf(t, r).id("keep-up")
	same("steps", rows(tableWith(sec, "Multiple", "Result"), ""),
		"Multiple|Result|Records per second|Acknowledged|Sent|Due|End-to-end p99 ms|Request handlers idle",
		"1x|Pass|200|4000|4000|4000|7.50|95.0%",
		"2x|Fail|295|5900|6000|8000|900.00|10.0%")
	same("latency", rows(folded(sec, "Latency in detail"), "2x|"),
		"Multiple|Step|Latency|p50 ms|p90 ms|p99 ms|max ms",
		"2x|1|Send delay|900.0|1500.0|1800.0|2500.0",
		"2x|1|Time to ack|700.0|1200.0|1500.0|2400.0",
		"2x|1|End-to-end|300.00|600.00|900.00|1500.00",
		"2x|1|Group end-to-end; 3 missed|301.00|601.00|901.00|1501.00",
		"2x|1|Produce request, mean of the slowest broker|9.000 ms")
	same("Understudy's own load", rows(folded(sec, "Understudy's own load"), ""),
		"Multiple|Step|Bytes sent per second|Host load|Understudy's cores|Throttled s",
		"1x|0|200000|12.3|3.1|4.2",
		"2x|1|300000|8.1|2.6|1.3")
	same("Understudy's consumer", rows(folded(sec, "Understudy's consumer"), "2x|"),
		"Multiple|Step|Lag growth a minute, and lag at the end|Throttled s",
		"2x|1|+5 (70)|9.0")

	// A step is named by its rate here too, not by its number.
	same("the conditions", rows(tableWith(pageOf(t, fixture(t, "mirror conditions, looped, with events")).id("keep-up"), "Multiple", "Event"), "2x|"),
		"Multiple|Event|From|To|Records",
		"2x|pause 3s, then flush|12:01:03.000Z|12:01:06.000Z|1200",
		"2x|burst 4s into 1s|12:01:09.500Z|12:01:10.500Z|400")

	// The table of record sizes is open, between a step's reasons and the conditions, and by rate: 5x ran
	// before 3.5x.
	sec = pageOf(t, timedSample()).id("keep-up")
	same("record sizes", rows(tableWith(sec, "Multiple", "Size, typical / largest"), ""),
		"Multiple|Size, typical / largest|MB/s, mean / busiest second|Later than 100 ms or never, records / bytes|Later than 1 s or never, records / bytes|Behind at the end",
		"1x|50 B / 1.3 kB|0.084 / 0.16|0.20% / 0.13%|0.20% / 0.13%|under 1 s",
		"2x|50 B / 1.3 kB|0.17 / 0.32|0.20% / 0.16%|0.20% / 0.16%|under 1 s",
		"3.5x|50 B / 1.3 kB|0.29 / 0.56|0.20% / 0.18%|0.20% / 0.18%|under 1 s",
		"5x|50 B / 1.3 kB|0.42 / 0.82|62.00% / 61.99%|38.00% / 37.99%|4.2 s on users")
	same("the headings around it", texts(sec.all("h3")), "How far from the limits at 3.5x", "Steps", "Why 5x failed", "Record sizes", "Conditions")
	if folded(sec, "Record sizes") != nil {
		t.Error("the table of record sizes is folded")
	}

	// The brokers stand by rate, though 1x ran before 0.5x.
	same("the brokers' order", column(tableWith(pageOf(t, ladderSample()).id("brokers"), "Multiple", "Broker"), "Multiple"), "0.5x", "0.75x", "1x")

	r = limitsSample()
	r.KeepUp.Steps[1].Send.Acked--
	same("the limits", rows(tableWith(pageOf(t, r).id("keep-up"), "Check", "Measured"), "Records acknowledged"),
		"Check|Measured|Limit|Share of the limit used",
		"Records acknowledged, of those due|1066666 of 1066667|at least 99%|")

	r = quietSample()
	r.NoLoss = &run.NoLoss{Status: "fail", Verdict: "❌ x", Acked: 1, Read: 2, Lost: 3, Unread: 4, Expired: 5, Foreign: 6, OutOfOrder: 7, FailedSends: 8, PastStepEnd: 9}
	r.Preflight.Checks = []run.Check{{Name: "ntp", Status: "skipped", Detail: "why"}, {Name: "jmx", Status: "fail", Detail: "refused"}}
	root := pageOf(t, r)
	same("no loss", rows(root.id("no-loss"), ""),
		"Acknowledged|1", "Read back|2", "Lost|3", "Not read back by the end|4", "Deleted by retention before the read|5",
		"Duplicate, or another writer's|6", "Out of order|7", "Failed sends|8", "Unsent when a step ended|9")
	same("preflight, a status that this build doesn't know", rows(root.id("preflight"), ""),
		"Check|Status|Detail", "ntp|skipped|why", "jmx|Fail|refused")

	r = quietObserve()
	r.Preflight.Isolation.Tag = "isolated"
	r.Consumer = &run.ConsumerInfo{Group: "understudy-r1", Members: 1, CommitIntervalMs: 5000}
	same("about", rows(pageOf(t, r).id("about"), ""),
		"Run ID|r1", "Test|t", "Config file|lab/u.yaml", "Test hash|0123456789ab", "Cluster|g", "Cluster hash|fedcba987654", "Tag|tag",
		"Traffic|datagen", "Generator config sha256|abcdef012345", "Window|2026-11-29 21:00:00Z → 21:00:40Z (warmup 0 min)", "Length|40 s",
		"Isolation|isolated", "E2E clock|single-clock", "Understudy's consumer group|understudy-r1, 1 member, commits every 5000 ms",
		"Tool|understudy dev (rev x, go1.26.0, linux/arm64)")

	// Each word's sign, and the class that colours it and its bar.
	type look struct{ class, path string }
	check, cross := look{"pass", "M4 10.5l4 4 8-9"}, look{"fail", "M5 5l10 10M15 5L5 15"}
	mark, dash := look{"warn", "M10 4v8M10 15.2v.6"}, look{"none", "M5 10h10"}
	looks := map[string]look{"Pass": check, "Fail": cross, "Degraded": mark, "Inconclusive": mark, "Warning": mark,
		"Not run": dash, "Off": dash, "Not recorded": dash}
	seen := map[string]bool{}
	for _, fx := range append(pageFixtures(), pageFixture{"ladder", ladderSample()}) {
		root := pageOf(t, fx.r)
		for _, s := range root.classed("state") {
			word := s.text()
			seen[word] = true
			got := look{path: strings.Join(attrs(s.all("path"), "d"), "|")}
			got.class, _ = strings.CutPrefix(s.Attr["class"], "state ")
			if want, known := looks[word]; !known || got != want {
				t.Errorf("%s: the state %q has the look %q, want %q", fx.name, word, got, want)
			}
		}
		for _, ol := range root.classed("ladder") {
			for _, li := range ol.all("li") {
				if word := texts(li.classed("state"))[0]; li.Attr["class"] != looks[word].class {
					t.Errorf("%s: the bar of a rate that is %q has the class %q", fx.name, word, li.Attr["class"])
				}
			}
		}
		// Catch-up and broker loss start with their status, which has a sign like every other.
		for _, id := range []string{"catch-up", "broker-loss"} {
			if sec := root.id(id); sec != nil && len(sec.classed("state")) != 1 {
				t.Errorf("%s: the section %s has %d signs, want its status's", fx.name, id, len(sec.classed("state")))
			}
		}
	}
	if len(seen) != len(looks) {
		t.Errorf("the fixtures have the states %q, want all of %q", slices.Sorted(maps.Keys(seen)), slices.Sorted(maps.Keys(looks)))
	}
}

func TestPageHeader(t *testing.T) {
	inZone(t, east)
	at := func(s string) time.Time {
		x, err := time.Parse("2006-01-02 15:04", s)
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	between := func(from, to string) func(*run.Result) {
		return func(r *run.Result) { r.Started, r.Finished = at(from), at(to) }
	}
	for _, c := range []struct {
		name      string
		edit      func(*run.Result)
		line, tab string
	}{
		{"within a day", between("2026-12-22 07:12", "2026-12-22 07:25"),
			"Tested on g (tag), 22 December 2026, 07:12 to 07:25 UTC.", "t on g, 22 December 07:12: Understudy report"},
		{"over midnight", between("2026-12-29 22:59", "2026-12-30 00:33"),
			"Tested on g (tag), 29 December 2026, 22:59, to 30 December, 00:33 UTC.", "t on g, 29 December 22:59: Understudy report"},
		{"the same time a month later", between("2026-11-29 22:59", "2026-12-29 23:33"),
			"Tested on g (tag), 29 November 2026, 22:59, to 29 December, 23:33 UTC.", "t on g, 29 November 22:59: Understudy report"},
		{"over New Year", between("2026-12-31 22:59", "2027-01-01 00:33"),
			"Tested on g (tag), 31 December 2026, 22:59, to 1 January 2027, 00:33 UTC.", "t on g, 31 December 22:59: Understudy report"},
		{"no tag", func(r *run.Result) {
			between("2026-12-22 07:12", "2026-12-22 07:25")(r)
			r.Config.Clusters["g"].EnvironmentTag = ""
		}, "Tested on g, 22 December 2026, 07:12 to 07:25 UTC.", "t on g, 22 December 07:12: Understudy report"},
		{"no start time", func(*run.Result) {}, "Tested on g (tag).", "t on g: Understudy report"},
		{"no end time", func(r *run.Result) { r.Started = at("2026-12-22 07:12") }, "Tested on g (tag), 22 December 2026, 07:12 UTC.", "t on g, 22 December 07:12: Understudy report"},
		{"a rerun", func(r *run.Result) {
			between("2026-12-22 07:12", "2026-12-22 07:25")(r)
			r.RerunOf = &run.RerunOf{RunID: "20261221T101500Z-t-g"}
		}, "Tested on g (tag), 22 December 2026, 07:12 to 07:25 UTC. Rerun of 20261221T101500Z-t-g.", "t on g, 22 December 07:12: Understudy report"},
		{"a rerun that failed", func(r *run.Result) {
			r.Status, r.Reason, r.RerunOf = "failed", "a reason", &run.RerunOf{RunID: "20261221T101500Z-t-g"}
		}, "Tested on g (tag). Rerun of 20261221T101500Z-t-g.", "t on g: Understudy report"},
	} {
		r := sample()
		c.edit(r)
		root := pageOf(t, r)
		var h1, line string
		for _, h := range root.all("header") {
			h1, line = strings.Join(texts(h.all("h1")), "|"), strings.Join(texts(h.all("p")), "|")
		}
		if h1 != "t" || line != c.line {
			t.Errorf("%s: the header is %q, %q; want t, %q", c.name, h1, line, c.line)
		}
		if got := strings.Join(texts(root.all("title")), "|"); got != c.tab {
			t.Errorf("%s: the tab says %q, want %q", c.name, got, c.tab)
		}
	}
}

// quietSample is a mirror run that nothing has to be said about before somebody relies on it.
func quietSample() *run.Result {
	r := keepUpSample()
	r.Replay.SameCluster = false
	r.KeepUp.Steps[1].Brokers[0].Coverage = run.Coverage{Attempted: 5, OK: 5}
	r.Preflight.Isolation.Tag = "isolated"
	return r
}

// quietObserve is the same in observe mode.
func quietObserve() *run.Result {
	r := sample()
	r.Brokers[1].Coverage = run.Coverage{Attempted: 9, OK: 9}
	r.E2E.Clock = clock.E2E{Status: "single-clock", Gateable: true, Detail: "one clock"}
	return r
}

func TestPageStates(t *testing.T) {
	checks := func(statuses ...string) []run.Check {
		var out []run.Check
		for i, s := range statuses {
			out = append(out, run.Check{Name: fmt.Sprintf("check %d", i), Status: s, Detail: fmt.Sprintf("detail %d", i)})
		}
		return out
	}
	gaps := func(n int) run.Coverage {
		c := run.Coverage{Attempted: 9, OK: 9 - n}
		for i := range n {
			c.Gaps = append(c.Gaps, run.Gap{At: t0.Add(time.Duration(i) * 5 * time.Second), Err: "timeout"})
		}
		return c
	}
	on, off := true, false

	t.Run("the banner", func(t *testing.T) {
		// asked is a stopped run that was asked for those rates; its steps are 1x and 2x.
		asked := func(statuses [2]string, rates ...float64) *run.Result {
			r := quietSample()
			r.Status, r.Reason = "aborted", "stopped by signal"
			r.Config.Tests.KeepUp.Multiples = rates
			for i := range r.KeepUp.Steps {
				r.KeepUp.Steps[i].Verdict.Status = statuses[i]
			}
			return r
		}
		for _, c := range []struct {
			name string
			r    func() *run.Result
			want []string
		}{
			{"complete", quietSample, nil},
			{"stopped, every rate asked for ran", func() *run.Result { return asked([2]string{"pass", "pass"}, 1, 2) },
				[]string{"This run stopped early.", "stopped by signal"}},
			{"stopped, two rates never ran", func() *run.Result { return asked([2]string{"pass", "pass"}, 1, 2, 3, 5) },
				[]string{"This run stopped early.", "stopped by signal", "Keep-up finished 2 of the 4 rates it was asked to test."}},
			{"stopped, and a step had ended the ladder", func() *run.Result { return asked([2]string{"pass", "fail"}, 1, 2, 3, 5) },
				[]string{"This run stopped early.", "stopped by signal"}},
			{"stopped, a refinement isn't a rate asked for", func() *run.Result {
				r := asked([2]string{"pass", "pass"}, 1, 2, 3)
				r.KeepUp.Steps[1].Refine = true
				return r
			}, []string{"This run stopped early.", "stopped by signal", "Keep-up finished 1 of the 3 rates it was asked to test."}},
			{"stopped in the first step", func() *run.Result {
				r := asked([2]string{"pass", "pass"}, 1)
				r.KeepUp.Steps = nil
				return r
			}, []string{"This run stopped early.", "stopped by signal", "Keep-up finished 0 of the 1 rate it was asked to test."}},
			{"stopped, without a ladder", func() *run.Result {
				r := asked([2]string{"pass", "pass"}, 1, 2)
				r.KeepUp = nil
				return r
			}, []string{"This run stopped early.", "stopped by signal"}},
			{"a failed check", failedPreflight, []string{"This run didn't start: a check failed.", "jmx http://b2/metrics: connection refused"}},
			{"failed later", func() *run.Result {
				r := quietSample()
				r.Status, r.Reason = "failed", "lag sampler: boom"
				r.Preflight.Checks = checks("pass", "warn")
				return r
			}, []string{"This run failed.", "lag sampler: boom"}},
			{"a status this build doesn't know", func() *run.Result {
				r := quietSample()
				r.Status, r.Reason = "paused", "why"
				return r
			}, []string{"This run ended with the status paused.", "why"}},
		} {
			var got []string
			for _, b := range pageOf(t, c.r()).classed("banner") {
				got = append(got, texts(b.all("p"))...)
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("%s: the banner says %q, want %q", c.name, got, c.want)
			}
		}
	})

	t.Run("before you rely on it", func(t *testing.T) {
		ladder := func(edit func(*run.Result)) *run.Result { r := quietSample(); edit(r); return r }
		observe := func(edit func(*run.Result)) *run.Result { r := quietObserve(); edit(r); return r }
		none := func(r *run.Result) { r.KeepUp.Steps = nil }
		conditions := &config.Conditions{JitterMs: 20}
		tooLarge := func(records int64) *run.Result {
			return ladder(func(r *run.Result) { r.Replay.TooLarge = &replay.TooLarge{Records: records, Needs: 866_904} })
		}
		stopped := tooLarge(34)
		stopped.Status, stopped.Reason = "aborted", "stopped by signal"
		noLadder := func(r *run.Result) *run.Result { r.KeepUp = nil; return r }
		for _, c := range []struct {
			name string
			r    *run.Result
			want string // "" when the section isn't there
		}{
			{"nothing to say", ladder(func(*run.Result) {}), ""},
			{"nothing to say, observe mode", observe(func(*run.Result) {}), ""},
			{"a broker on Understudy's machine", ladder(func(r *run.Result) { r.Preflight.Isolation.Tag = "contended" }),
				"Understudy ran on the same machine as a broker. Don't compare these numbers with another platform's."},
			{"uncommitted code", ladder(func(r *run.Result) { r.Tool.Version = "understudy dev (rev x+dirty)" }),
				"Understudy was built from uncommitted code: no commit reproduces this result."},
			{"one cluster", ladder(func(r *run.Result) { r.Replay.SameCluster = true }),
				"The source topics are on the tested cluster, so reading them added load to it."},
			{"one cluster, nothing replayed", ladder(func(r *run.Result) { r.Replay.SameCluster = true; none(r) }), ""},
			{"1 record too large", tooLarge(1), "1 record was too large to send, so no test counts it."},
			{"34 records too large", tooLarge(34), "34 records were too large to send, so no test counts them."},
			{"34,000 records too large", tooLarge(34_000), "34,000 records were too large to send, so no test counts them."},
			{"34 records too large, and the run was stopped", stopped, "34 records were too large to send, so no test counts them."},
			{"1 record too large, no ladder", noLadder(tooLarge(1)), "1 record was too large to send, so no test counts it."},
			{"34 records too large, no ladder", noLadder(tooLarge(34)), "34 records were too large to send, so no test counts them."},
			{"a clock that isn't trusted", observe(func(r *run.Result) {
				r.E2E.Clock = clock.E2E{Status: "cross-clock", Detail: "generator is elsewhere"}
			}), "End-to-end latency is reported only, not judged: generator is elsewhere"},
			{"no word about the clock", observe(func(r *run.Result) { r.E2E.Clock = clock.E2E{} }), ""},
			{"conditions", ladder(func(r *run.Result) { r.Config.Source.Conditions = conditions }), "The steps had planned pauses, bursts or late sends."},
			{"conditions, and no step ran", ladder(func(r *run.Result) { r.Config.Source.Conditions = conditions; none(r) }), ""},
			{"conditions that change nothing", ladder(func(r *run.Result) { r.Config.Source.Conditions = &config.Conditions{} }), ""},
			{"a planned pause alone", ladder(func(r *run.Result) {
				r.Config.Source.Conditions = &config.Conditions{Loop: &on, Events: []config.Event{{At: "8s", Pause: "3s"}}}
			}), "The steps had planned pauses, bursts or late sends."},
			// It makes a step's window one pass of the recorded one, and moves no send.
			{"loop: false alone", ladder(func(r *run.Result) { r.Config.Source.Conditions = &config.Conditions{Loop: &off} }), ""},
			{"no warning", ladder(func(r *run.Result) { r.Preflight.Checks = checks("pass", "fail") }), ""},
			{"1 warning", ladder(func(r *run.Result) { r.Preflight.Checks = checks("pass", "warn") }), "Preflight gave 1 warning."},
			{"2 warnings", ladder(func(r *run.Result) { r.Preflight.Checks = checks("warn", "warn") }), "Preflight gave 2 warnings."},
			{"1 failed read", ladder(func(r *run.Result) { r.KeepUp.Steps[0].Brokers[0].Coverage = gaps(1) }), "1 metric read failed while a step was measured."},
			{"3 failed reads", ladder(func(r *run.Result) { r.KeepUp.Steps[0].Brokers[0].Coverage = gaps(3) }), "3 metric reads failed while a step was measured."},
			{"1 failed read, no ladder", observe(func(r *run.Result) { r.Brokers[0].Coverage = gaps(1) }), "1 metric read failed while the traffic was measured."},
			{"3 failed reads, no ladder", observe(func(r *run.Result) { r.Brokers[0].Coverage = gaps(3) }), "3 metric reads failed while the traffic was measured."},
			{"a failed read, and nothing was measured", observe(func(r *run.Result) { r.Brokers[0].Coverage, r.WindowEnd = gaps(1), r.WindowStart }), ""},
		} {
			sec := pageOf(t, c.r).id("rely")
			if got := strings.Join(texts(sec.all("li")), "\n"); got != c.want || (sec == nil) != (c.want == "") {
				t.Errorf("%s: the section (there: %v) says %q, want %q", c.name, sec != nil, got, c.want)
			}
		}
	})

	t.Run("the sections", func(t *testing.T) {
		full := fixture(t, "mirror, every test")
		full.Config.Target.ObserveGroups, full.KeepUp.Steps[0].ObservedGroups = []string{"orders"}, []run.ObservedGroup{{Group: "orders", LagGrowthPerMin: ok(3), LagLast: ok(9)}}
		full.NoLoss = &run.NoLoss{Status: "pass", Verdict: "✅ No records lost.", Acked: 25000, Read: 24999, Lost: 1, Unread: 2, Expired: 3, Foreign: 4, OutOfOrder: 5, FailedSends: 6, PastStepEnd: 7000}
		full.Preflight.Checks = checks("pass", "warn", "pass", "fail")
		full.Notes = []string{"a note"}

		noBroker := fixture(t, "mirror, broker-loss alone")
		noBroker.BrokerLoss.LeftBroker = nil
		emptyNoLoss := quietSample()
		emptyNoLoss.NoLoss = &run.NoLoss{Status: "inconclusive", Verdict: "⚠️ No-loss: nothing was acknowledged.", FailedSends: 3}
		found := quietSample()
		found.NoLoss = &run.NoLoss{Status: "inconclusive", Verdict: "⚠️ x", Foreign: 3}
		oneCheck := quietSample()
		oneCheck.Preflight.Checks = checks("pass")
		noSteps := quietSample()
		noSteps.KeepUp.Steps, noSteps.Replay = nil, nil
		inconclusive := ladderSample()

		for _, c := range []struct {
			name string
			r    *run.Result
			ids  string
			has  map[string][]string // by section: elements with exactly this text
			not  map[string][]string // by section: texts that aren't in it
		}{
			{"every part", full, "verdict rely keep-up catch-up broker-loss no-loss groups brokers preflight settings gaps about files",
				map[string][]string{
					"keep-up": {"Steps", "p99: 99 of 100 records were at least this fast. End-to-end: from Understudy's send until its consumer had the record.", "Why 2x failed",
						"E2E p99 900.0 ms is over the 100 ms threshold", "request handlers 10% idle on broker 1 (below 20%)", "Latency in detail", "Understudy's own load", "Understudy's consumer"},
					"broker-loss": {"Timeline", "Measures"},
					"no-loss": {"Acknowledged", "25,000", "Read back", "24,999", "Lost", "1", "Not read back by the end", "2", "Deleted by retention before the read", "3",
						"Duplicate, or another writer's", "4", "Out of order", "5", "Failed sends", "6", "Unsent when a step ended", "7,000"},
					"brokers":   {"Load", "Health", "No node metrics were configured."},
					"preflight": {"2 checks passed"},
				}, map[string][]string{"keep-up": {"Why 1x"}}},
			{"a failed preflight", failedPreflight(), "verdict rely preflight settings gaps about files",
				map[string][]string{"gaps": {"No window was measured."}, "preflight": {"2 checks passed"}},
				map[string][]string{"gaps": {"None: every window scrape succeeded."}, "verdict": {"records/s"}}},
			{"one passed check", oneCheck, "verdict keep-up brokers preflight settings gaps about files", map[string][]string{"preflight": {"1 check passed"}}, nil},
			{"without a ladder", fixture(t, "mirror, broker-loss alone"), "verdict rely measured broker-loss brokers settings gaps about files",
				map[string][]string{"measured": {"The minute at 1x before the broker loss."}, "broker-loss": {"Timeline"}}, map[string][]string{"measured": {"No broker left."}}},
			{"no broker left", noBroker, "verdict rely measured broker-loss brokers settings gaps about files",
				map[string][]string{"measured": {"The minute at 1x. No broker left."}, "broker-loss": {"Measures"}}, map[string][]string{"broker-loss": {"Timeline", "measurement ended"}}},
			{"observe mode", quietObserve(), "verdict measured brokers settings gaps about files",
				map[string][]string{"measured": {"This is what the cluster did under the traffic it got. It isn't its capacity."}, "gaps": {"None: every window scrape succeeded."}}, nil},
			{"nothing acknowledged and nothing found", emptyNoLoss, "verdict keep-up brokers settings gaps about files", nil, nil},
			{"nothing acknowledged, and something found", found, "verdict keep-up no-loss brokers settings gaps about files", nil, nil},
			{"a ladder without a step, and nothing said of a replay", noSteps, "verdict settings gaps about files",
				map[string][]string{"gaps": {"No window was measured."}}, map[string][]string{"gaps": {"None: every window scrape succeeded."}}},
			{"an inconclusive step", inconclusive, "verdict rely keep-up brokers settings gaps about files",
				map[string][]string{"keep-up": {"Why 0.75x was inconclusive", "Why 1x failed"}}, map[string][]string{"keep-up": {"Why 0.5x"}}},
			{"nodes", fixture(t, "mirror with nodes"), "verdict rely keep-up brokers settings gaps about files",
				map[string][]string{"brokers": {"Nodes"}}, map[string][]string{"brokers": {"No node metrics were configured."}}},
		} {
			root := pageOf(t, c.r)
			var ids []string
			for _, s := range root.all("section") {
				ids = append(ids, s.Attr["id"])
			}
			if got := strings.Join(ids, " "); got != c.ids {
				t.Errorf("%s: the sections are\n%s, want\n%s", c.name, got, c.ids)
			}
			for id, want := range c.has {
				for _, s := range want {
					if holding(root.id(id), s) == 0 {
						t.Errorf("%s: the section %s lacks %q", c.name, id, s)
					}
				}
			}
			for id, not := range c.not {
				for _, s := range not {
					if strings.Contains(root.id(id).text(), s) {
						t.Errorf("%s: the section %s says %q", c.name, id, s)
					}
				}
			}
		}

		// The counts beside their labels.
		counts := map[string]string{}
		for _, row := range cellsOf(tableWith(pageOf(t, full).id("no-loss"))) {
			if len(row) == 2 {
				counts[row[0]] = row[1]
			}
		}
		for label, want := range map[string]string{"Lost": "1", "Not read back by the end": "2", "Deleted by retention before the read": "3", "Duplicate, or another writer's": "4", "Unsent when a step ended": "7,000"} {
			if counts[label] != want {
				t.Errorf("no loss: %s is %q, want %q", label, counts[label], want)
			}
		}
		// One line for each reason, under its own heading.
		if got := strings.Join(texts(pageOf(t, inconclusive).id("keep-up").all("li")), "|"); got != "a reason|another|a reason|another" {
			t.Errorf("the reasons of two steps are the lines %q", got)
		}
		// Only what passed is folded; a note never is.
		root := pageOf(t, full)
		var folded string
		for _, d := range root.all("details") {
			folded += d.text() + "\n"
		}
		for _, s := range []string{"detail 0", "detail 2"} {
			if !strings.Contains(folded, s) {
				t.Errorf("the passed check's %q isn't folded", s)
			}
		}
		for _, s := range []string{"detail 1", "detail 3", "a note"} {
			if strings.Contains(folded, s) || !strings.Contains(root.text(), s) {
				t.Errorf("%q is folded, or isn't on the page", s)
			}
		}
	})

	t.Run("the charts", func(t *testing.T) {
		const (
			parts   = "Times are UTC. Not shaded: a step's measured time. Shaded: warmup, and the other tests. Where the latency line breaks, no record was read. Where another line breaks, nothing was measured. The first and last second of each part are left out of the rates: they aren't whole. Sent: taken by Understudy's producer, acknowledged or not."
			judged  = " One second over the limit doesn't fail a step: a step is judged on all records of its measured time together."
			events  = " Thin gray bars on top: planned pauses and bursts."
			observe = "Times are UTC. Where the latency line breaks, no record was read. Where another line breaks, nothing was measured. The first and last second are left out of the rates: they aren't whole."
			leave   = "Seconds from when broker 12 left. Where the latency line breaks, no record was read. Where a broker's line breaks, its metrics couldn't be read."
		)
		noEvents, noSteps, watched := timedSample(), timedSample(), quietObserve()
		for i := range noEvents.KeepUp.Steps {
			noEvents.KeepUp.Steps[i].Events = nil
		}
		noSteps.KeepUp = nil
		watched.Series = points("observer", "records", 5, 6, 7, 8)
		for _, c := range []struct {
			name, section string
			r             *run.Result
			want          string
		}{
			{"steps with a pause and a burst", "over-time", timedSample(), parts + judged + events},
			{"steps", "over-time", noEvents, parts + judged},
			{"no steps", "over-time", noSteps, parts},
			{"observe mode", "over-time", watched, observe},
			{"a broker loss", "broker-loss", timedSample(), leave},
		} {
			sec := pageOf(t, c.r).id(c.section)
			if got := texts(sec.all("figcaption")); !slices.Equal(got, []string{c.want}) {
				t.Errorf("%s: the caption is %q, want %q", c.name, got, c.want)
			}
			if got := texts(sec.classed("sideways")); !slices.Equal(got, []string{"Scroll sideways for the rest."}) {
				t.Errorf("%s: for a phone it says %q", c.name, got)
			}
		}
		// No time series, no chart, and no link to one. Without a leave there is none of the broker loss.
		stayed := timedSample()
		stayed.BrokerLoss.LeftBroker = nil
		if sec := pageOf(t, quietSample()).id("over-time"); sec != nil {
			t.Errorf("a run without a time series has the section %q", sec.text())
		}
		if sec := pageOf(t, stayed).id("broker-loss"); sec == nil || len(sec.all("figure")) != 0 {
			t.Error("a broker loss without a leave has a chart, or no section")
		}
	})

	t.Run("a test that was off", func(t *testing.T) {
		r := quietSample()
		r.Config.Tests.KeepUp.Enabled, r.Config.Tests.CatchUp.Enabled = &on, &off
		var offs []string
		for _, row := range pageOf(t, r).id("verdict").classed("off") {
			offs = append(offs, texts(row.all("h2"))...)
		}
		// The two without a flag aren't off, and take one line on a phone too: there is nothing to say.
		if want := []string{"Catch-up", "Broker loss", "No loss"}; !slices.Equal(offs, want) {
			t.Errorf("the rows with the class off are %q, want %q", offs, want)
		}
	})

	t.Run("every folder of schema 12", func(t *testing.T) {
		dirs, err := filepath.Glob("testdata/schema-12/*")
		if err != nil || len(dirs) != 12 {
			t.Fatalf("%d folders (%v), want 12", len(dirs), err)
		}
		for _, d := range dirs {
			r, err := reportReader.Load(d)
			if err != nil {
				t.Fatal(err)
			}
			text := pageOf(t, r).text()
			if !strings.Contains(text, "About this run") {
				t.Errorf("%s: the page has no text to check", d)
			}
			for _, bad := range []string{"January 0001", "0001-01-01", "<nil>", "NaN", "%!"} {
				if strings.Contains(text, bad) {
					t.Errorf("%s: the page says %q", d, bad)
				}
			}
		}
	})
}

// steers says whether the string at path in a run.json decides what the page shows, or is a key: a
// status, a mode, a kind, the names of a series, a format, the isolation tag, a cluster's name.
func steers(path string) bool {
	last := path[strings.LastIndex(path, ".")+1:]
	switch last {
	case "status", "mode", "kind", "formats", "cluster", "source_cluster":
		return true
	case "source", "metric":
		return strings.HasPrefix(path, ".timeseries.")
	case "tag":
		return strings.HasPrefix(path, ".preflight.isolation.")
	}
	return false
}

// eachString replaces every string value in v, a decoded JSON document, by f's result.
func eachString(v any, path string, f func(path, s string) string) any {
	switch v := v.(type) {
	case string:
		return f(path, v)
	case []any:
		for i := range v {
			v[i] = eachString(v[i], path, f)
		}
	case map[string]any:
		for k := range v {
			v[k] = eachString(v[k], path+"."+k, f)
		}
	}
	return v
}

// A text from a config, a broker or an exporter stays text.
func TestPageHostileText(t *testing.T) {
	const hostile = `</script></style><img src=x onerror=alert(1)>"'&|` + "\u202e" + "\u05e9\u05dc\u05d5\u05dd 12\x00"
	base := func() *run.Result {
		r := fixture(t, "mirror, every test")
		r.SchemaVersion = run.ResultSchemaVersion
		r.Status, r.Reason, r.Notes = "aborted", "stopped", []string{"a note"}
		r.RerunOf = &run.RerunOf{RunID: "r0", RunJSONSHA256: "9f86"}
		r.Config.Target.ObserveGroups = []string{"orders"}
		r.Config.Output.Formats = []string{"md", "json"}
		r.KeepUp.Steps[0].ObservedGroups = []run.ObservedGroup{{Group: "orders", LagGrowthPerMin: ok(3), LagLast: ok(9)}}
		r.KeepUp.Steps[0].Volume, r.KeepUp.Steps[0].Send.BehindMs, r.KeepUp.Steps[0].Send.BehindTopic = &replay.Volume{}, 2500, "payments-docs"
		r.Preflight.Isolation.Tag = "isolated"
		r.Preflight.Checks = []run.Check{{Name: "kafka", Status: "pass", Detail: "fine"}, {Name: "jmx", Status: "fail", Detail: "refused"}, {Name: "ntp", Status: "warn", Detail: "no answer"}}
		r.Series = []run.Point{{Unix: float64(t0.Unix()), Phase: "step 0 window", Source: "observer", Metric: "records", Value: 1}}
		return r
	}
	// edited is base with its strings replaced by f.
	edited := func(f func(path, s string) string) *run.Result {
		b, err := json.Marshal(base())
		if err != nil {
			t.Fatal(err)
		}
		var doc any
		if err := json.Unmarshal(b, &doc); err != nil {
			t.Fatal(err)
		}
		if b, err = json.Marshal(eachString(doc, "", f)); err != nil {
			t.Fatal(err)
		}
		r := &run.Result{}
		if err := json.Unmarshal(b, r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	isTime := func(s string) bool { _, err := time.Parse(time.RFC3339Nano, s); return err == nil }
	elements := func(root *node) (names []string) {
		root.walk(func(n *node) {
			if n.Name != "bdi" {
				names = append(names, n.Name)
			}
		})
		return names
	}
	plain := elements(pageOf(t, base()))

	// Every free string at once. Two that were equal stay equal: a broker is one broker in every step.
	number := map[string]string{}
	all := edited(func(path, s string) string {
		if s == "" || isTime(s) || steers(path) {
			return s
		}
		if number[s] == "" {
			number[s] = fmt.Sprint(700001 + len(number))
		}
		bad := hostile + number[s]
		if strings.HasSuffix(path, ".verdict") && !strings.HasSuffix(path, ".steps.verdict") {
			mark, _, _ := strings.Cut(s, " ")
			return mark + " " + bad
		}
		return bad
	})
	root := pageOf(t, all)
	if got := elements(root); !slices.Equal(got, plain) {
		t.Errorf("hostile text changes the page's elements: %d, and %d without it", len(got), len(plain))
	}
	text, md := root.text(), Markdown(all)
	compared := 0
	for s, n := range number {
		want := strings.NewReplacer("\u202e", `\u202e`, "\x00", "\ufffd").Replace(hostile + n)
		if !strings.Contains(md, n) {
			continue
		}
		if s == "../lab/gen.json" { // only its last path element is shown
			want = want[strings.LastIndex(want, "/")+1:]
		}
		compared++
		if !strings.Contains(text, want) {
			t.Errorf("the text in place of %q is in report.md, and the page lacks %q", s, want)
		}
	}
	if compared < 30 {
		t.Errorf("compared %d texts of %d, want at least 30", compared, len(number))
	}
	if n := number["payments-docs"]; n == "" || !strings.Contains(md, n) { // then the loop passed it by
		t.Error("the topic of the sender that was behind isn't in report.md")
	}
	bdi := texts(root.all("bdi"))
	if len(bdi) < compared || slices.ContainsFunc(bdi, func(s string) bool { return s != "\u05e9\u05dc\u05d5\u05dd" }) {
		t.Errorf("%d runs of right-to-left letters stand apart, want one in each text: %.300q", len(bdi), bdi)
	}
	raw, err := page(all, render(all))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []string{"\u202e", "\x00"} {
		if bytes.Contains(raw, []byte(c)) {
			t.Errorf("the page holds the character %+q", c)
		}
	}

	// A string that steers, one at a time: a page, and nothing on it that isn't on another page.
	var known []string
	for _, fx := range pageFixtures() {
		known = append(known, elements(pageOf(t, fx.r))...)
	}
	paths := map[string]bool{}
	edited(func(path, s string) string {
		if s != "" && steers(path) {
			paths[path] = true
		}
		return s
	})
	if len(paths) < 10 {
		t.Errorf("only %d strings steer: %q", len(paths), slices.Sorted(maps.Keys(paths)))
	}
	for path := range paths {
		root := pageOf(t, edited(func(at, s string) string {
			if at == path {
				return hostile
			}
			return s
		}))
		for _, n := range elements(root) {
			if !slices.Contains(known, n) {
				t.Errorf("%s: hostile text there puts a <%s> on the page", path, n)
			}
		}
	}
}

// What a page can't hold is written out, wherever it stands, and right-to-left names stay whole.
func TestPageWritesOutControls(t *testing.T) {
	r := sample()
	r.Notes = []string{"a\x01b\u009fc\u061cd\u200ee\u200ff\u2066g\u2069h\u202ai\ufffej\uffffk\rl\x7fm", "tab\tand\nline", "\xff",
		"a \u05e9\u05dc\u05d5\u05dd \u05e2\u05d5\u05dc\u05dd 5 of 12"}
	sec := pageOf(t, r).id("gaps")
	want := []string{`a\u0001b\u009fc\u061cd\u200ee\u200ff\u2066g\u2069h\u202ai\ufffej\uffffk\u000dl\u007fm`, "tab\tand\nline", "\ufffd", r.Notes[3]}
	items := texts(sec.all("li"))
	if len(items) < len(want) || !slices.Equal(items[len(items)-len(want):], want) {
		t.Errorf("the notes read %+q, want them to end with %+q", items, want)
	}
	if got, want := texts(sec.all("bdi")), []string{"\u05e9\u05dc\u05d5\u05dd \u05e2\u05d5\u05dc\u05dd"}; !slices.Equal(got, want) {
		t.Errorf("the right-to-left runs are %+q, want %+q", got, want)
	}
	if css := string(readFile(t, "page.css")); strings.ContainsAny(css, "<&") {
		t.Error("page.css has a < or a &: the page wouldn't be well-formed")
	}
}
