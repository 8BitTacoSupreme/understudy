//go:build chrome

package report

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// views is the windows that every check is made in: a phone and a computer, light and dark.
var views = []view{{375, 800, "light"}, {375, 800, "dark"}, {1280, 900, "light"}, {1280, 900, "dark"}}

// finding is what is wrong with a page. Check is one of:
//
//	listener  a server on this machine got a request
//	request   the browser asked for anything but the page
//	console   the page put a message on the console
//	style     the page doesn't have its style sheet; no check of its look is made then
//	download  a click saves another name or other bytes than the file has
//	sideways  the page is wider than the window
//	overlap   two labels of a chart lie on each other, or a rate of the ladder lies on its state
//	broken    a number or a column heading takes more than one line; the headings of Record sizes may, between words
//	colour    a state's sign or bar has another colour than D11 gives it
//	paper     a PDF lacks text of a folded part or of a chart, or holds a file
//	digits    a number in a table on paper breaks over two lines, or a part of it is cut off
type finding struct{ Check, Detail string }

// colours is D11's table for the classes of a state, as a browser writes them.
var colours = map[string]map[string]string{
	"light": {"pass": "rgb(8, 118, 47)", "fail": "rgb(192, 42, 47)", "warn": "rgb(143, 91, 0)"},
	"dark":  {"pass": "rgb(76, 194, 116)", "fail": "rgb(242, 125, 125)", "warn": "rgb(224, 160, 48)"},
}

// inspectJS makes the checks of the page's look, with every fold open. It is called with the colours.
const inspectJS = `(colours => {
	const found = [], add = (Check, Detail) => found.push({Check, Detail});
	const quote = e => JSON.stringify(e.textContent.trim().slice(0, 60));
	document.querySelectorAll('details').forEach(e => e.open = true);

	const page = document.documentElement;
	if (page.scrollWidth > page.clientWidth) add('sideways', 'the page is ' + page.scrollWidth + ' px wide, the window ' + page.clientWidth);

	for (const figure of document.querySelectorAll('figure')) {
		const labels = [...figure.querySelectorAll('svg text')].map(e => [e, e.getBoundingClientRect()]).filter(([, box]) => box.width);
		labels.forEach(([e, a], i) => labels.slice(i + 1).forEach(([f, b]) => {
			// A label's box is a little higher than its letters.
			if (a.left < b.right && b.left < a.right && a.top < b.bottom - 3 && b.top < a.bottom - 3) add('overlap', quote(e) + ' and ' + quote(f));
		}));
	}

	for (const li of document.querySelectorAll('.ladder li')) {
		const text = document.createRange(), rate = li.querySelector('.rate'), state = li.querySelector('.state');
		text.selectNodeContents(rate);
		if (text.getBoundingClientRect().right > state.getBoundingClientRect().left) add('overlap', quote(rate) + ' and ' + quote(state));
	}

	for (const e of document.querySelectorAll('.num, th')) {
		if (e.matches('.sizes th')) continue; // TestSmokeSizesTable looks at these
		const text = document.createRange();
		text.selectNodeContents(e);
		const parts = [...text.getClientRects()].filter(box => box.width);
		if (parts.some(box => box.top >= parts[0].bottom - 1)) add('broken', quote(e));
	}

	for (const [state, colour] of Object.entries(colours)) {
		for (const e of document.querySelectorAll('.state.' + state + ' path, .' + state + ' .bar rect:not(.outline)')) {
			const style = getComputedStyle(e), got = e.tagName === 'path' ? style.stroke : style.fill;
			if (got !== colour) add('colour', 'the ' + e.tagName + ' of a ' + state + ' is ' + got + ', not ' + colour);
		}
	}
	return found;
})(%s)`

// wholeNumber is one in a text, such as 16788, 1,628, 172.00, 21:00:05 or 2026-11-29. Digits in a name aren't
// one.
var wholeNumber = regexp.MustCompile(`(?:^|[^\pL\d_])(\d{4}-\d\d-\d\d|\d+(?:[.,:]\d+)*)`)

// numbers counts the whole numbers in texts.
func numbers(texts []string) map[string]int {
	count := map[string]int{}
	for _, s := range texts {
		for _, m := range wholeNumber.FindAllStringSubmatch(s, -1) {
			count[m[1]]++
		}
	}
	return count
}

// cellsJS is the texts of all table cells but IDs and hashes, which are long and may break.
const cellsJS = `(() => {
	const texts = [], walk = document.createTreeWalker(document.querySelector('main'), NodeFilter.SHOW_TEXT);
	while (walk.nextNode()) if (walk.currentNode.parentElement.closest('td:not(.code)')) texts.push(walk.currentNode.data);
	return texts;
})()`

// inspect opens a page from a file, with scripts on, and makes every check in every view. files is what
// its downloads have to be.
func inspect(t *testing.T, c *chrome, html []byte, files map[string][]byte) []finding {
	t.Helper()
	var found []finding
	for _, v := range views {
		add := func(check, format string, args ...any) {
			found = append(found, finding{check, v.String() + ": " + fmt.Sprintf(format, args...)})
		}
		hits := c.hits.Load()
		p := c.open(t, html, v)

		// The body's 16 px are a browser's own size too. The title's 34 px are only the style sheet's.
		var title string
		p.eval(`getComputedStyle(document.querySelector('h1')).fontSize`, &title)
		if title != "34px" {
			add("style", "the title is %s high, not 34px", title)
		} else {
			// Paper first: the folds are closed, as somebody who prints the page left them.
			var folded []string
			p.eval(`[...document.querySelectorAll('details')].flatMap(d => [...d.querySelectorAll('summary, th, td')].map(e => e.textContent))`, &folded)
			squeezed := func(s string) string { return strings.Join(strings.Fields(s), "") }
			var cells []string
			p.eval(cellsJS, &cells)
			whole := numbers(cells)
			if len(whole) == 0 {
				add("digits", "the tables have no number")
			}
			// Narrow paper too: Chrome shrinks a page that is too wide, by a third at most, and a chart of 680 px
			// fits on A4 anyway.
			var text string
			for _, s := range sheets {
				pdf := p.paper(s)
				drawn, err := pdfText(pdf)
				if err != nil {
					add("paper", "%v", err)
				}
				text = squeezed(drawn)
				for _, f := range folded {
					if !strings.Contains(text, squeezed(f)) {
						add("paper", "the PDF on %s lacks %q", s.name, f)
					}
				}
				if bytes.Contains(pdf, []byte("data:text")) {
					add("paper", "the PDF on %s has a link to data:text", s.name)
				}
				// pdfText ends each line of a cell, so a number that breaks reads as two others. The same number
				// in the text or in a chart can make up for one of them.
				printed := numbers(strings.Split(drawn, "\n"))
				for _, n := range slices.Sorted(maps.Keys(whole)) {
					if printed[n] < whole[n] {
						add("digits", "on %s, %s is whole %d times, not %d", s.name, n, printed[n], whole[n])
					}
				}
			}
			// The charts to their right end, on the narrowest paper: each label after the one that is drawn before
			// it, because a table may say the same.
			var charts [][]string
			p.eval(`[...document.querySelectorAll('figure svg')].map(e => [...e.querySelectorAll('text')].map(e => e.textContent))`, &charts)
			for _, labels := range charts {
				for i := 1; i < len(labels); i++ {
					if !strings.Contains(text, squeezed(labels[i-1]+labels[i])) {
						add("paper", "the PDF lacks %q in a chart", labels[i])
					}
				}
			}

			b, err := json.Marshal(colours[v.scheme])
			if err != nil {
				t.Fatal(err)
			}
			var faults []finding
			p.eval(fmt.Sprintf(inspectJS, b), &faults)
			for _, f := range faults {
				add(f.Check, "%s", f.Detail)
			}
		}

		var links int
		p.eval(`document.querySelectorAll('a[download]').length`, &links)
		missing := maps.Clone(files)
		for i := range links {
			name, content, err := p.save(i)
			if err != nil {
				add("download", "link %d: %v", i+1, err)
				break // the next one would take as long to fail
			}
			if want, ok := missing[name]; !ok || !bytes.Equal(content, want) {
				add("download", "link %d saves %s with %d bytes, not the file's %d", i+1, name, len(content), len(want))
			} else {
				c.saved++
			}
			delete(missing, name)
		}
		for _, name := range slices.Sorted(maps.Keys(missing)) {
			add("download", "no link saves %s", name)
		}

		// Last, so that nothing the page did is left out.
		urls, said := p.asked()
		for _, u := range urls {
			if u != p.url {
				add("request", "%.200s", u)
			}
		}
		for _, s := range said {
			add("console", "%s", s)
		}
		if n := c.hits.Load() - hits; n > 0 {
			add("listener", "%d requests came to %s", n, c.url)
		}
		p.close()
	}
	return found
}

// TestSmokeBadPages proves the checks: each page is a good one with one fault, and only the checks that
// this fault belongs to find something.
func TestSmokeBadPages(t *testing.T) {
	c := startChrome(t)
	r := fixture(t, "mirror, every test, with a time series")
	files := render(r)
	swap := func(s, old, new string) string {
		t.Helper()
		if n := strings.Count(s, old); n != 1 {
			t.Fatalf("setup: %q is there %d times, want once", old, n)
		}
		return strings.Replace(s, old, new, 1)
	}
	first := func(element string) func(string) string { // puts it on top of the page
		return func(html string) string { return swap(html, "<main>", "<main>"+element) }
	}
	picture := first(`<img alt="" src="` + c.url + `/x.svg"/>`)
	policy := regexp.MustCompile(`<meta http-equiv="Content-Security-Policy"[^>]*>`)
	for _, bad := range []struct {
		name string
		css  func(string) string // the page's policy allows the changed style sheet
		html func(string) string
		want []string
		says []string // is in the details
	}{
		{"a picture and no policy", nil, func(html string) string { return picture(policy.ReplaceAllString(html, "")) },
			[]string{"listener", "request"}, []string{"/x.svg"}},
		{"a picture", nil, picture,
			[]string{"console", "request"}, []string{"/x.svg", "img-src"}},
		{"a script", nil, first("<script>document.title</script>"),
			[]string{"console"}, []string{"script-src"}},
		{"one more space in the style", nil, func(html string) string { return swap(html, "</style>", " </style>") },
			[]string{"console", "style"}, []string{"style-src"}},
		{"one byte of a download", nil, func(html string) string {
			link := `download="steps.csv" href="data:text/csv;charset=utf-8;base64,`
			return swap(html, link+"c", link+"d")
		}, []string{"download"}, []string{"steps.csv"}},
		{"a box that is too wide", nil, first(`<svg width="2000" height="1"/>`),
			[]string{"sideways"}, []string{"375-light", "375-dark", "1280-light", "1280-dark"}},
		{"two labels at one place", nil, first(`<figure><div class="scroll"><svg width="300" height="40"><text x="10" y="20">due</text><text x="20" y="22">acknowledged</text><text x="200" y="20">p99</text></svg></div></figure>`),
			[]string{"overlap"}, []string{`"due" and "acknowledged"`}},
		{"a number that may break", func(css string) string { return css + "@media screen { .num { white-space: normal; width: 20px; } }\n" }, nil,
			[]string{"broken"}, []string{`"837 records/s"`}},
		{"a heading that may break", func(css string) string {
			return swap(css, "white-space: nowrap; overflow-wrap: normal; }", "white-space: normal; overflow-wrap: normal; }")
		}, nil,
			[]string{"broken"}, []string{`"Records per second"`}},
		{"good and bad change colours", strings.NewReplacer("--good:", "--bad:", "--bad:", "--good:").Replace, nil,
			[]string{"colour"}, []string{"375-light: the path of a pass", "375-dark: the rect of a fail"}},
		{"charts keep their least width on paper", func(css string) string { return swap(css, "  figure svg { min-width: 0; }\n", "") }, nil,
			[]string{"paper"}, []string{`"21:04" in a chart`, `"30 s" in a chart`, `"The p99 limit, 100 ms, is above this chart." in a chart`}},
		{"a long rate has no more room than a short one", func(css string) string { return swap(css, "minmax(52px, max-content) 1fr auto", "52px 1fr auto") },
			func(html string) string {
				return swap(html, `<span class="rate num">3.5x</span>`, `<span class="rate num">0.33333x</span>`)
			},
			[]string{"overlap"}, []string{`375-light: "0.33333x" and "Pass"`}},
		{"numbers keep to one line on paper", func(css string) string {
			return swap(css, "  td.num { white-space: normal; overflow-wrap: normal; }\n", "")
		}, nil,
			[]string{"digits", "paper"}, []string{`the PDF on A4 at 200% lacks "240 to 420"`, "on A4 at 200%, 420 is whole 0 times, not 5"}},
		{"a number breaks anywhere on paper", func(css string) string {
			return swap(css, "td.num { white-space: normal; overflow-wrap: normal; }", "td.num { white-space: normal; }")
		}, nil,
			[]string{"digits"}, []string{"on A5, 16788 is whole 0 times, not 2", "on A4 at 200%, 16788 is whole 0 times, not 2"}},
		{"a date breaks after a hyphen on paper", func(css string) string { return swap(css, "  td.date { white-space: nowrap; }\n", "") },
			func(html string) string {
				return swap(html, `<td>1x warmup</td><td class="num right">21:00:00</td>`, `<td>1x warmup</td><td class="num date right">2026-11-29<span> 21:00:00</span></td>`)
			},
			[]string{"digits"}, []string{"on A4, 2026-11-29 is whole 1 times, not 2", "on A5, 2026-11-29 is", "on A4 at 200%, 2026-11-29 is"}},
		{"a number in a text breaks on paper", func(css string) string {
			return css + "@media print { td:not(.num) { min-width: 0; max-width: 3ch; } }\n"
		}, nil,
			[]string{"digits"}, []string{"on A4, 33554432 is whole 0 times, not 1", "on A5, 33554432 is", "on A4 at 200%, 33554432 is"}},
		{"a number breaks on wide paper alone", func(css string) string {
			return css + "@media print and (min-width: 601px) { #keep-up td.num { word-break: break-all; max-width: 3ch; } }\n"
		}, nil,
			[]string{"digits"}, []string{"on A4, 16788 is whole 0 times, not 2"}},
		{"a number breaks in one of its two places", func(css string) string {
			return css + "@media print { #keep-up td.num:nth-child(5) { word-break: break-all; max-width: 3ch; } }\n"
		}, nil,
			[]string{"digits"}, []string{"on A4, 16788 is whole 1 times, not 2"}},
		{"no rules for paper", func(css string) string { css, _, _ = strings.Cut(css, "@media print"); return css }, nil,
			[]string{"digits", "paper"}, []string{"lacks", "data:text"}},
	} {
		t.Run(slug(bad.name), func(t *testing.T) {
			good := pageCSS
			t.Cleanup(func() { pageCSS = good })
			if bad.css != nil {
				pageCSS = bad.css(good)
			}
			html, err := page(r, files)
			if err != nil {
				t.Fatal(err)
			}
			if bad.html != nil {
				html = []byte(bad.html(string(html)))
			}
			var red []string
			var details strings.Builder
			for _, f := range inspect(t, c, html, files) {
				red = append(red, f.Check)
				fmt.Fprintf(&details, "%s: %s\n", f.Check, f.Detail)
			}
			slices.Sort(red)
			if red = slices.Compact(red); !slices.Equal(red, bad.want) {
				t.Errorf("red are %q, want %q:\n%s", red, bad.want, details.String())
			}
			for _, s := range bad.says {
				if !strings.Contains(details.String(), s) {
					t.Errorf("no detail has %q:\n%s", s, details.String())
				}
			}
		})
	}
}

// look is what TestSmokeGoodPages asks of a page beyond inspect's checks, because it knows the page.
type look struct {
	Verdict float64  // where the verdict ends
	Signs   []string // the classes of the states
	Limits  int      // cells of the table of limits
	Cut     []string // those of them that can't be read without scrolling
	Banner  string
	Lost    int // lines of the banner that aren't in it, or not in the window
	Charts  int
}

const lookJS = `(() => {
	const box = document.querySelector('[aria-label="Limits"]'), edge = box && box.getBoundingClientRect();
	const limits = box ? [...box.querySelectorAll('th, td')] : [];
	const banner = document.querySelector('.banner'), frame = banner && banner.getBoundingClientRect();
	const text = document.createRange();
	if (banner) text.selectNodeContents(banner);
	return {
		Verdict: document.getElementById('verdict').getBoundingClientRect().bottom + scrollY,
		Signs: [...document.querySelectorAll('.state')].map(e => e.classList[1]),
		Limits: limits.length,
		Cut: limits.filter(e => {
			const cell = e.getBoundingClientRect();
			// The bar may go where there is no room: the numbers say the same.
			return cell.width ? cell.right > edge.right + 0.5 || e.scrollWidth > e.clientWidth : e.cellIndex < 3;
		}).map(e => e.textContent),
		Banner: banner ? banner.textContent : '',
		Lost: banner ? [...text.getClientRects()].filter(l => l.right > Math.min(frame.right, innerWidth) + 0.5 || l.bottom > frame.bottom + 0.5).length : 0,
		Charts: document.querySelectorAll('figure svg').length,
	};
})()`

// overMidnight is timedSample over midnight UTC, with three times the records of 1 kB each: the numbers
// behind its chart have dates and megabytes, and are as wide as those of a real run.
func overMidnight() *run.Result {
	evening := t0
	defer func() { t0 = evening }()
	t0 = time.Date(2026, 11, 29, 23, 58, 0, 0, time.UTC)
	r := timedSample()
	for i := range r.Series {
		switch p := &r.Series[i]; p.Metric {
		case "scheduled", "acked", "lag_records":
			p.Value *= 3
		case "send_bytes":
			p.Value *= 30
		}
	}
	return r
}

func TestSmokeGoodPages(t *testing.T) {
	c := startChrome(t)
	long := ladderSample()
	long.Status, long.Reason = "aborted", strings.Repeat("abcdefghij", 200)
	long.Config.Tests.KeepUp.Multiples = append([]float64{0.33333}, long.Config.Tests.KeepUp.Multiples...)
	good := []pageFixture{{"stopped, a long reason", long}, {"over midnight, megabytes a second", overMidnight()}}
	for _, fx := range pageFixtures() {
		if slices.Contains([]string{"mirror, every test", "mirror, every test, with a time series", "mirror, limits and groups", "mirror with nodes", "shadow aborted", "failed preflight", "observe complete"}, fx.name) {
			good = append(good, fx)
		}
	}
	pages, limits, charts, signs := 0, 0, 0, map[string]bool{}
	for _, fx := range good {
		t.Run(slug(fx.name), func(t *testing.T) {
			files := render(fx.r)
			html, err := page(fx.r, files)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range inspect(t, c, html, files) {
				t.Errorf("%s: %s", f.Check, f.Detail)
			}
			for _, v := range views {
				p := c.open(t, html, v)
				var got look
				p.eval(lookJS, &got)
				for _, s := range got.Signs {
					signs[s] = true
				}
				limits += got.Limits
				charts += got.Charts
				// The verdict stands on a computer's first screen, and within two of a phone's. Only a reason of
				// 2,000 letters may push it down, and that is all there.
				screens := float64(v.height)
				if v.width < 500 {
					screens *= 2
				}
				if fx.r == long {
					if !strings.Contains(got.Banner, long.Reason) {
						t.Errorf("%s: the banner lacks the reason: %q", v, got.Banner)
					}
				} else if got.Verdict > screens {
					t.Errorf("%s: the verdict ends at %.0f px, want at most %.0f", v, got.Verdict, screens)
				}
				if got.Lost > 0 {
					t.Errorf("%s: %d lines of the banner are cut off", v, got.Lost)
				}
				if len(got.Cut) > 0 {
					t.Errorf("%s: these cells of the limits can't be read without scrolling: %q", v, got.Cut)
				}
				if os.Getenv("HTML_SMOKE_PICTURES") != "" {
					saveOut(t, "HTML_SMOKE_PICTURES", slug(fx.name)+"-"+v.String()+".png", p.picture())
				}
				p.close()
			}
			pages++
		})
	}
	// Nine pages, each with its six files in four views, and two of them with both charts. Fewer means that
	// something wasn't looked at.
	if pages != 9 || c.saved != 9*6*4 || charts != 2*2*4 {
		t.Errorf("checked %d pages, %d downloads and %d charts, want 9, 216 and 16", pages, c.saved, charts)
	}
	if !signs["pass"] || !signs["fail"] || !signs["warn"] || limits == 0 {
		t.Errorf("the pages have the signs %v and %d cells of limits, want pass, fail and warn, and more than 0", signs, limits)
	}
}

// brokenJS is a function that returns the words of an element that don't stand on one line. A line may end
// after a hyphen: there a new word begins. Only a date is one word.
const brokenJS = `(e => {
	const found = [], nodes = document.createTreeWalker(e, NodeFilter.SHOW_TEXT);
	while (nodes.nextNode()) {
		for (const word of nodes.currentNode.data.matchAll(/\d{4}-\d\d-\d\d|[^\s-]+-?/g)) {
			const text = document.createRange();
			text.setStart(nodes.currentNode, word.index);
			text.setEnd(nodes.currentNode, word.index + word[0].length);
			if (text.getClientRects().length > 1) found.push(word[0]);
		}
	}
	return found;
})`

// TestSmokeNumbersOnPaper asks what the check digits does, but of the page itself, laid out for A4: the ranges
// behind a chart take two lines, and no number or date does. And the table doesn't reach into the margin.
func TestSmokeNumbersOnPaper(t *testing.T) {
	c := startChrome(t)
	r := overMidnight()
	html, err := page(r, render(r))
	if err != nil {
		t.Fatal(err)
	}
	for _, width := range []int{688, 344} { // A4 between its margins, and at 200%
		p := c.open(t, html, view{width, 900, "light"})
		p.call("Emulation.setEmulatedMedia", map[string]any{"media": "print"}, nil)
		var got struct {
			Wrapped int
			Broken  []string
			Right   float64
		}
		p.eval(`(() => {
			const cells = [...document.querySelectorAll('figure + details td.num')];
			const lines = e => { const text = document.createRange(); text.selectNodeContents(e); return [...text.getClientRects()]; };
			return {
				Wrapped: cells.filter(e => !e.matches('.date') && lines(e).length > 1).length,
				Broken: cells.flatMap(`+brokenJS+`),
				Right: Math.max(...cells.flatMap(lines).map(line => line.right)),
			};
		})()`, &got)
		if got.Wrapped == 0 || len(got.Broken) > 0 {
			t.Errorf("%d px: %d ranges take more than one line, want some, and these numbers do too: %q", width, got.Wrapped, got.Broken)
		}
		if most := 1.5 * float64(width); got.Right > most { // Chrome shrinks a page that is too wide, by a third at most
			t.Errorf("%d px: the numbers reach to %.0f px, want at most %.0f", width, got.Right, most)
		}
		p.close()
	}
}

// sizesLook is what TestSmokeSizesTable asks of the table of record sizes.
type sizesLook struct {
	Judged []string // the cells of the column that is judged, the last but one
	Lines  int      // the most lines that one of them takes
	Heads  int      // and a heading
	Broken []string // the words of the headings that take more than one line
	Hidden float64  // px of the last column that are outside the table's box
}

const sizesLookJS = `(() => {
	const box = document.querySelector('[aria-label="Record sizes"]');
	const [head, ...rows] = [...box.querySelectorAll('tr')].map(tr => [...tr.cells]);
	const lines = e => {
		const text = document.createRange();
		text.selectNodeContents(e);
		let n = 0, bottom = -Infinity;
		for (const part of text.getClientRects()) if (part.width && part.top >= bottom - 1) { n++; bottom = part.bottom; }
		return n;
	};
	const judged = rows.map(cells => cells.at(-2));
	return {
		Judged: judged.map(e => e.textContent),
		Lines: Math.max(...judged.map(lines)),
		Heads: Math.max(...head.map(lines)),
		Broken: head.flatMap(` + brokenJS + `),
		Hidden: Math.max(...[head, ...rows].map(cells => cells.at(-1).getBoundingClientRect().right)) - box.getBoundingClientRect().right,
	};
})()`

// TestSmokeSizesTable looks at the widest of the open tables: on a computer all of it is in sight, with the
// two rows of the spec's example, and with the longest name that a topic can have beside the longest rate.
func TestSmokeSizesTable(t *testing.T) {
	c := startChrome(t)
	first, second := specSizes()
	first.Verdict, second.Verdict = run.StepVerdict{Status: "pass"}, run.StepVerdict{Status: "fail", Reasons: []string{"too many bytes came late"}}
	slow, long := first, second
	slow.Send.BytesPerSec, slow.Volume = 400, &replay.Volume{Sent: first.Volume.Sent, InTime: first.Volume.InTime, WithinP99: first.Volume.WithinP99, BusiestSecond: 900, Sizes: first.Volume.Sizes}
	long.Send.BehindTopic = strings.Repeat("payments_", 27) + "abcdef"
	for _, tc := range []struct {
		name  string
		steps []run.Step
	}{{"sizes", []run.Step{first, second}}, {"sizes, a long name", []run.Step{slow, long}}} {
		r := limitsSample()
		for i, s := range tc.steps {
			step := &r.KeepUp.Steps[i]
			step.Multiple, step.Volume, step.Verdict = s.Multiple, s.Volume, s.Verdict
			step.Send.Sent, step.Send.BytesPerSec, step.Send.BehindMs, step.Send.BehindTopic = s.Send.Sent, s.Send.BytesPerSec, s.Send.BehindMs, s.Send.BehindTopic
		}
		files := render(r)
		html, err := page(r, files)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range inspect(t, c, html, files) {
			t.Errorf("%s: %s: %s", tc.name, f.Check, f.Detail)
		}
		for _, v := range views {
			p := c.open(t, html, v)
			var got sizesLook
			p.eval(sizesLookJS, &got)
			if want := []string{"0.00% / 0.00%", "0.12% / 20.83%"}; !slices.Equal(got.Judged, want) || got.Lines != 1 {
				t.Errorf("%s, %s: the column that is judged has %q in up to %d lines, want %q in one", tc.name, v, got.Judged, got.Lines, want)
			}
			most := 4 // 3 here, and one more for a wide font
			if v.width < 500 {
				most = 5
			}
			if got.Heads > most || len(got.Broken) > 0 {
				t.Errorf("%s, %s: a heading takes %d lines, want at most %d, and these words in the headings are broken: %q", tc.name, v, got.Heads, most, got.Broken)
			}
			if v.width > 1000 && got.Hidden > 0.5 { // on a phone the table scrolls
				t.Errorf("%s, %s: %.0f px of the last column are outside the table's box", tc.name, v, got.Hidden)
			}
			if os.Getenv("HTML_SMOKE_PICTURES") != "" {
				saveOut(t, "HTML_SMOKE_PICTURES", slug(tc.name)+"-"+v.String()+".png", p.picture())
			}
			p.close()
		}
	}
}

// TestSmokePDFText proves the reader of the check paper: a font that it can't read, or a PDF without
// text, must not pass for a page that lacks nothing.
func TestSmokePDFText(t *testing.T) {
	c := startChrome(t)
	const text = "Office’s fluffy config: (95.0%), 1,234 → 5×"
	for _, font := range []string{"system-ui", "serif", "monospace"} {
		p := c.open(t, []byte(`<!DOCTYPE html><meta charset="utf-8"/><p style="font-family:`+font+`">`+text+`</p>`), views[0])
		if got, err := pdfText(p.paper(sheets[0])); err != nil || strings.ReplaceAll(got, "\n", "") != text {
			t.Errorf("%s: read %q (%v), want %q", font, got, err, text)
		}
		p.close()
	}
	p := c.open(t, []byte(`<!DOCTYPE html><p></p>`), views[0])
	if got, err := pdfText(p.paper(sheets[0])); err == nil {
		t.Errorf("an empty page gives %q and no error", got)
	}
	p.close()
}
