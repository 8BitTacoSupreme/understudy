package report

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// point is one value at a time: Unix seconds in the run's chart, seconds from the leave in a broker
// loss's.
type point struct{ T, V float64 }

// line is one series. Class is blue for what the chart is about and gray for what goes with it. wide is a
// broad gray one that the blue one lies on.
type line struct {
	Name, Class string
	Points      []point
}

// panel is one plot. Why says why it has no points: then it is a line of text under the chart.
type panel struct {
	Title string
	Lines []line
	Limit *float64 // the p99 limit
	Why   string
}

type band struct {
	Name     string
	From, To float64
	Shaded   bool
	// Group, when set, is the one name of the bands that follow each other with it, drawn in place of
	// theirs when one of them is too narrow for its own.
	Group string
}

type chart struct {
	Title    string
	From, To float64
	Clock    bool // the x axis is a UTC clock
	Panels   []panel
	Bands    []band
	Events   []band // planned pauses and bursts
}

// unix is t as the time series has it.
func unix(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }

// seriesOf is a series' points between from and to, in time order. Their times count from zero.
func seriesOf(r *run.Result, source, metric string, zero, from, to float64) []point {
	var out []point
	for _, p := range r.Series {
		if t := p.Unix - zero; p.Source == source && p.Metric == metric && from <= t && t <= to {
			out = append(out, point{t, p.Value})
		}
	}
	slices.SortStableFunc(out, func(a, b point) int { return cmp.Compare(a.T, b.T) })
	return out
}

// runChart is the run over time, nil without a time series.
func runChart(r *run.Result) *chart {
	if len(r.Series) == 0 {
		return nil
	}
	c := &chart{Title: "The run over time", Clock: true, From: math.Inf(1), To: math.Inf(-1)}
	for _, p := range r.Series {
		c.From, c.To = min(c.From, p.Unix), max(c.To, p.Unix)
	}
	series := func(source, metric string) []point { return seriesOf(r, source, metric, 0, c.From, c.To) }

	var limit *float64
	rates := []line{{"read", "blue", series("observer", "records")}}
	title, bytes := "Bytes read per second, compressed", []line{{"", "blue", series("observer", "wire_bytes")}}
	if r.Config.Source.Mode != "observe" {
		limit = r.Config.Thresholds.P99Ms
		rates = []line{{"due", "wide", series("replay", "scheduled")}, {"acknowledged", "blue", series("replay", "acked")}}
		title, bytes = "Bytes sent per second", []line{{"", "blue", series("replay", "send_bytes")}}
		c.Bands, c.Events = runBands(r)
		end := c.From
		if n := len(c.Bands); n > 0 {
			end = c.Bands[n-1].To
		}
		if r.Status != "complete" && c.To-end > 1 {
			c.Bands = append(c.Bands, band{Name: unjudged, From: end, To: c.To, Shaded: true})
		}
	}
	whole := func(lines []line) []line {
		for i, l := range lines {
			lines[i].Points = withZeros(wholeSeconds(l.Points, edgesOf(l.Points, c.Bands)), l.Points, c.Bands)
		}
		return lines
	}
	c.Panels = []panel{{Title: "Records per second", Lines: whole(rates), Why: nothingMeasured},
		{Title: title, Lines: whole(bytes), Why: nothingMeasured}, latencyPanel(limit, series)}
	if r.Consumer != nil {
		c.Panels = append(c.Panels, panel{Title: "Records the consumer is behind", Why: whyNoLag(r),
			Lines: []line{{"", "blue", series("group:"+r.Consumer.Group, "lag_records")}}})
	}
	return c
}

// runBands is the parts of a run in time order, and the steps' pauses and bursts. A part needs a start in
// run.json, and an end or, in catch-up, the time it ended.
func runBands(r *run.Result) (bands, events []band) {
	add := func(name string, from, to time.Time, shaded bool) {
		if !from.IsZero() && to.After(from) {
			bands = append(bands, band{Name: name, From: unix(from), To: unix(to), Shaded: shaded})
		}
	}
	if r.KeepUp != nil {
		for _, s := range r.KeepUp.Steps {
			add(rateName(s.Multiple)+" warmup", s.Started, s.WindowStart, true)
			add(rateName(s.Multiple), s.WindowStart, s.WindowEnd, false)
			for _, e := range s.Events {
				events = append(events, band{Name: e.Kind, From: unix(e.Start), To: unix(e.End)})
			}
		}
	}
	if cu := r.CatchUp; cu != nil {
		first := len(bands)
		// One that ended early has no time for what never began: the last part lasts until it ended.
		add("steady", cu.BaselineStarted, cmp.Or(cu.Stopped, cu.Ended), true)
		add("consumer stopped", cu.Stopped, cmp.Or(cu.Rejoined, cu.Ended), true)
		add("clearing", cu.Rejoined, cu.Ended, true)
		for i := first; i < len(bands); i++ {
			bands[i].Group = "catch-up"
		}
	}
	if bl := r.BrokerLoss; bl != nil {
		add("broker loss", bl.BaselineStarted, bl.EndedAt, true)
	}
	return bands, events
}

// unjudged is the part after the last one that finished, in a run that stopped.
const unjudged = "stopped, not judged"

// edgesOf is the times that cut a second of a rate in two: where a part starts or ends, and where its
// sending does when run.json hasn't that time. A part's sending can start after it does: a step that never
// finished starts after the last one, catch-up's steady traffic and broker loss's wait for the consumer
// group's reset, and a stopped consumer's for the group to stop. That wait can be under a second, and then
// the second in which the sending starts looks like a whole one. So in these parts, catch-up's and broker
// loss's and the stopped one, the first second is always left out. A step's sending starts with its warmup:
// there it is left out only when it comes more than a second late. Catch-up's steady traffic also ends some
// seconds before its consumer stops.
func edgesOf(rate []point, bands []band) []float64 {
	var edges []float64
	for _, b := range bands {
		edges = append(edges, b.From, b.To)
	}
	for _, b := range partsOf(bands) {
		in := slices.DeleteFunc(slices.Clone(rate), func(p point) bool { return p.T < b.From || p.T+1 > b.To })
		if len(in) == 0 {
			continue
		}
		if first := in[0].T; first-b.From > 1 || b.Group != "" || b.Name == "broker loss" || b.Name == unjudged {
			edges = append(edges, first+0.5)
		}
		if last := in[len(in)-1].T; b.To-(last+1) > 1 {
			edges = append(edges, last+0.5)
		}
	}
	return edges
}

// brokerLossChart is the minute before a broker left and what came after it, nil when none left.
func brokerLossChart(r *run.Result) *chart {
	bl := r.BrokerLoss
	if bl == nil || bl.LeftBroker == nil || bl.LeftAt.IsZero() || !bl.EndedAt.After(bl.LeftAt) {
		return nil
	}
	since := func(t time.Time) float64 { return t.Sub(bl.LeftAt).Seconds() }
	c := &chart{Title: "Broker loss", From: -60, To: since(bl.EndedAt)}
	if !bl.BaselineStarted.IsZero() {
		c.From = max(c.From, since(bl.BaselineStarted))
	}
	series := func(source, metric string) []point {
		if source == "observer" { // whole seconds, as the judge counts them: with the leave's, without the end's
			return seriesOf(r, source, metric, float64(bl.LeftAt.Unix()), c.From, float64(bl.EndedAt.Unix()-bl.LeftAt.Unix()-1))
		}
		return seriesOf(r, source, metric, unix(bl.LeftAt), c.From, c.To)
	}

	left, back := fmt.Sprintf("broker %d", *bl.LeftBroker), c.To
	if !bl.IsrFullAt.IsZero() {
		back = since(bl.IsrFullAt)
	}
	c.Bands = []band{{Name: "steady 1x", From: c.From}, {Name: left + " out", To: back, Shaded: true}}
	if back < c.To {
		c.Bands = append(c.Bands, band{Name: left + " back", From: back, To: c.To})
	}

	const metric = "bytes_in_per_sec"
	source := fmt.Sprintf("broker:%d", *bl.LeftBroker)
	brokers := []line{{left, "blue", series(source, metric)}}
	var others []string
	for _, p := range r.Series {
		if strings.HasPrefix(p.Source, "broker:") && p.Source != source && p.Metric == metric {
			others = append(others, p.Source)
		}
	}
	slices.Sort(others)
	for _, s := range slices.Compact(others) {
		brokers = append(brokers, line{"other brokers", "gray", series(s, metric)})
	}
	c.Panels = []panel{latencyPanel(r.Config.Thresholds.P99Ms, series),
		{Title: "Bytes in per second, by broker", Lines: brokers, Why: whyNoBytes(r)}}
	return c
}

func latencyPanel(limit *float64, series func(source, metric string) []point) panel {
	return panel{Title: "End-to-end latency, ms", Limit: limit, Why: nothingMeasured, Lines: []line{
		{"p99", "blue", series("observer", "e2e_p99_ms")}, {"slowest record", "gray", series("observer", "e2e_max_ms")}}}
}

const nothingMeasured = "Nothing was measured here."

// nothingBecause is nothingMeasured with its reason, when there is one.
func nothingBecause(why string) string {
	if why == "" {
		return nothingMeasured
	}
	return "Nothing was measured here: " + why
}

func whyNoLag(r *run.Result) string {
	if r.Consumer.Members == 0 {
		return "The consumer group was off."
	}
	if r.KeepUp != nil && len(r.KeepUp.Steps) > 0 {
		if own := r.KeepUp.Steps[len(r.KeepUp.Steps)-1].Consumer; own != nil {
			return nothingBecause(own.LagLast.Why)
		}
	}
	return nothingMeasured
}

// whyNoBytes is that no broker has the metric, or else the error of the last read that failed.
func whyNoBytes(r *run.Result) string {
	const metric = "bytes in (BytesInPerSec)" // window.BrokerCoverage's name for it
	has := func(m run.MetricCoverage) bool { return !slices.Contains(m.Missing, metric) }
	if of := r.Preflight.BrokerMetrics; len(of) > 0 && !slices.ContainsFunc(of, has) {
		return nothingBecause(metric + " wasn't in the brokers' metrics.")
	}
	var last run.Gap
	for _, w := range stepWindows(r) {
		for _, b := range w.brokers {
			for _, g := range b.Coverage.Gaps {
				if g.At.After(last.At) {
					last = g
				}
			}
		}
	}
	return nothingBecause(last.Err)
}

// wholeSeconds is pts, one a second, without the seconds that an edge cuts in two. The first and the last
// go too: the series started and ended within them.
func wholeSeconds(pts []point, edges []float64) []point {
	var out []point
	for i, p := range pts {
		cut := slices.ContainsFunc(edges, func(edge float64) bool { return p.T < edge && edge < p.T+1 })
		if !cut && i > 0 && i < len(pts)-1 {
			out = append(out, p)
		}
	}
	return out
}

// partsOf is the bands, with a step's warmup and its measured time as one: it sends all through them.
func partsOf(bands []band) []band {
	var out []band
	for _, b := range bands {
		if n := len(out); n > 0 && out[n-1].Name == b.Name+" warmup" {
			b.From, out = out[n-1].From, out[:n-1]
		}
		out = append(out, b)
	}
	return out
}

// withZeros is whole, a rate's whole seconds, with a 0 in each second between two of one part that all, the
// series before the cut, lacks. The engine keeps a second only when something happened in it, so in a
// missing one no record was due or acknowledged, or read. Between two parts nothing is added: there the
// line breaks. Nor is it in a gap of more than a day, which is a clock that was set.
func withZeros(whole, all []point, bands []band) []point {
	parts := partsOf(bands)
	if len(parts) == 0 { // observe mode: the run is one part
		parts = []band{{From: math.Inf(-1), To: math.Inf(1)}}
	}
	part := func(p point) int {
		return slices.IndexFunc(parts, func(b band) bool { return b.From <= p.T && p.T+1 <= b.To })
	}
	has := map[float64]bool{}
	for _, p := range all {
		has[p.T] = true
	}
	const day = 86400
	var out []point
	for i, p := range whole {
		if i > 0 && part(p) >= 0 && part(p) == part(whole[i-1]) && p.T-whole[i-1].T <= day {
			for t := whole[i-1].T + 1; t < p.T; t++ {
				if !has[t] {
					out = append(out, point{T: t})
				}
			}
		}
		out = append(out, p)
	}
	return out
}

// splitAtGaps is the pieces of a line: it stops where two neighbours are more than 1.5 times the usual
// spacing apart, the median.
func splitAtGaps(pts []point) [][]point {
	if len(pts) == 0 {
		return nil
	}
	var spacing []float64
	for i := 1; i < len(pts); i++ {
		spacing = append(spacing, pts[i].T-pts[i-1].T)
	}
	slices.Sort(spacing)
	var out [][]point
	start := 0
	for i := 1; i < len(pts); i++ {
		if pts[i].T-pts[i-1].T > float64(1.5*spacing[len(spacing)/2]) {
			out, start = append(out, pts[start:i]), i
		}
	}
	return append(out, pts[start:])
}

// thin keeps the lowest and the highest point of a column that has more than two: no spike is lost, and
// every corner of the line is one of its points. Of equal ones it keeps those that are further apart.
func thin(pts []point, from, to float64, columns int) []point {
	column := func(p point) int {
		if from == to {
			return 0
		}
		return min(int(float64((p.T-from)/(to-from)*float64(columns))), columns-1)
	}
	var out []point
	for i := 0; i < len(pts); {
		low, high, end := i, i, i+1
		for ; end < len(pts) && column(pts[end]) == column(pts[i]); end++ {
			if pts[end].V < pts[low].V {
				low = end
			}
			if pts[end].V >= pts[high].V {
				high = end
			}
		}
		if end-i <= 2 {
			out = append(out, pts[i:end]...)
		} else {
			out = append(out, pts[min(low, high)], pts[max(low, high)])
		}
		i = end
	}
	return out
}

// niceStep is the smallest 1, 2 or 5 times a power of ten with at most 3 steps from lo to hi, both
// rounded outward.
func niceStep(lo, hi float64) float64 {
	for power := -9; ; power++ {
		for _, m := range []float64{1, 2, 5} {
			if step := float64(m * math.Pow10(power)); math.Ceil(hi/step)-math.Floor(lo/step) <= 3 {
				return step
			}
		}
	}
}

// clockStep is the smallest round step that fits at most 8 times into so many seconds: an axis has at
// most 9 marks, wherever it starts.
func clockStep(seconds float64) float64 {
	const minute, hour, day = 60, 3600, 86400
	for _, step := range []float64{1, 2, 5, 10, 15, 30, minute, 2 * minute, 5 * minute, 10 * minute, 15 * minute, 30 * minute,
		hour, 2 * hour, 3 * hour, 6 * hour, 12 * hour} {
		if seconds/step <= 8 {
			return step
		}
	}
	return float64(day * math.Ceil(seconds/day/8))
}

// axisNumber is the number at a gridline: "0.5", "1,000" or "1.5M".
func axisNumber(v float64) string {
	unit := ""
	if math.Abs(v) >= 1e6 {
		v, unit = v/1e6, "M"
	}
	if v == math.Trunc(v) {
		return run.Thousands(int64(v)) + unit
	}
	short, _ := strconv.ParseFloat(strconv.FormatFloat(v, 'g', 3, 64), 64) // 3 × 0.1 isn't quite 0.3
	return strconv.FormatFloat(short, 'f', -1, 64) + unit
}

// pos is a position in the drawing. Two decimals come out the same on every machine.
func pos(v float64) string {
	if s := strconv.FormatFloat(v, 'f', 2, 64); s != "-0.00" {
		return s
	}
	return "0.00"
}

// clockTime is Unix seconds as a time in UTC.
func clockTime(t float64) time.Time { return time.Unix(int64(math.Floor(t)), 0).UTC() }

// lowToHigh is the range of a series' values between two times: "0 to 1,996" for counts and "6.00 to 7.25"
// for measured ones, one number when both are the same, "n/a" for none.
func (l line) lowToHigh(in func(point) bool) string {
	low, high, counts := math.Inf(1), math.Inf(-1), true
	for _, p := range l.Points {
		counts = counts && p.V == math.Trunc(p.V)
		if in(p) {
			low, high = min(low, p.V), max(high, p.V)
		}
	}
	number := func(v float64) string {
		if counts || v == 0 || math.Abs(v) >= 1000 {
			return run.Thousands(int64(math.Round(v)))
		}
		return strconv.FormatFloat(v, 'f', 2, 64)
	}
	switch {
	case low > high:
		return "n/a"
	case number(low) == number(high):
		return number(low)
	}
	return number(low) + " to " + number(high)
}

func (p panel) empty() bool {
	return !slices.ContainsFunc(p.Lines, func(l line) bool { return len(l.Points) > 0 })
}

// series is the panel's lines, those of one name as one.
func (p panel) series() []line {
	var out []line
	for _, l := range p.Lines {
		if i := slices.IndexFunc(out, func(o line) bool { return o.Name == l.Name }); i >= 0 {
			out[i].Points = slices.Concat(out[i].Points, l.Points)
		} else {
			out = append(out, l)
		}
	}
	return out
}

// bandTable is the numbers behind a chart: a row for each band, with every series' lowest and highest
// value in it, of all points and not only of those that are drawn.
func bandTable(c *chart) table {
	t := table{Head: []string{"Part", "From", "To"}}
	at := func(t float64) string { return strconv.FormatFloat(t, 'f', 1, 64) + " s" }
	if c.Clock {
		layout := time.TimeOnly
		if clockTime(c.From).Format(time.DateOnly) != clockTime(c.To).Format(time.DateOnly) {
			layout = time.DateTime
		}
		at = func(t float64) string { return clockTime(t).Format(layout) }
	}
	var all []line
	for _, p := range c.Panels {
		if p.empty() {
			continue
		}
		for _, s := range p.series() {
			all = append(all, s)
			t.Head = append(t.Head, strings.TrimSuffix(p.Title+": "+s.Name, ": "))
		}
	}
	for _, b := range c.Bands {
		row := []string{b.Name, at(b.From), at(b.To)}
		for _, s := range all {
			row = append(row, s.lowToHigh(func(p point) bool { // the chart's last point is in its last band
				return b.From <= p.T && (p.T < b.To || p.T == b.To && b.To == c.To)
			}))
		}
		t.add(row...)
	}
	return t
}

// figure is a chart for page.tmpl: the drawing's places, each made by pos, and its texts, which hold
// numbers from the run, such as a rate or a broker's ID, and no text from it. The panels without a point
// stand under it, where a reason from the run wraps.
type figure struct {
	Title, Label  string // Label is what the drawing says, as a text; "" when there is no drawing
	Width, Height string
	Boxes         []box
	Strokes       []stroke
	Texts         []label
	Empty         []panel
}

type box struct{ Class, X, Y, Width, Height string }

type stroke struct {
	Class, Path string
	Dots        []dot
}

type dot struct{ X, Y string }

type label struct{ Class, X, Y, Text string }

// The drawing's measures. It is as wide as the page's column, so that its text of 14 px is 14 px.
const (
	chartWidth  = 960.0
	plotLeft    = 64.0 // room for "200,000"
	plotRight   = 932.0
	plotHeight  = 110.0
	bandsHeight = 28.0 // the bands' names, and below them the bars of pauses and bursts
	titleHeight = 28.0 // above each plot: its title and its legend
	panelGap    = 18.0
	columns     = 300
)

// textWidth is about what a text of 14 px takes in a wide font.
func textWidth(s string) float64 { return float64(8 * utf8.RuneCountInString(s)) }

func (f *figure) text(class string, x, y float64, s string) {
	f.Texts = append(f.Texts, label{class, pos(x), pos(y), s})
}

func (f *figure) stroke(class, path string, dots ...dot) {
	f.Strokes = append(f.Strokes, stroke{class, path, dots})
}

// across is a level line.
func across(from, to, y float64) string { return "M" + pos(from) + " " + pos(y) + "H" + pos(to) }

// x is the place of a time. What lies outside the chart is at its edge.
func (c *chart) x(t float64) float64 {
	if c.From == c.To {
		return (plotLeft + plotRight) / 2
	}
	return plotLeft + float64((min(max(t, c.From), c.To)-c.From)/(c.To-c.From)*(plotRight-plotLeft))
}

// draw is c with every place worked out: the bands, the panels one below the other, and the x axis.
func draw(c *chart) figure {
	f := figure{Title: c.Title}
	var panels []panel
	for _, p := range c.Panels {
		if p.empty() {
			f.Empty = append(f.Empty, p)
		} else {
			panels = append(panels, p)
		}
	}
	if len(panels) == 0 {
		return f
	}
	top := 0.0
	if len(c.Bands) > 0 {
		top = bandsHeight
	}
	bottom := top - panelGap + float64(float64(len(panels))*(titleHeight+plotHeight+panelGap))

	fits := func(name string, width float64) bool { return textWidth(name)+8 <= width }
	crowded := map[string]bool{} // the groups with a band too narrow for its name
	for _, b := range c.Bands {
		if b.Group != "" && !fits(b.Name, c.x(b.To)-c.x(b.From)) {
			crowded[b.Group] = true
		}
	}
	named := map[string]bool{} // the names that are drawn
	for i, b := range c.Bands {
		left, width := c.x(b.From), c.x(b.To)-c.x(b.From)
		if b.Shaded && width > 0 {
			f.Boxes = append(f.Boxes, box{"shade", pos(left), pos(0), pos(width), pos(bottom)})
			if i > 0 && c.Bands[i-1].Shaded && left-c.x(c.Bands[i-1].To) < 2 { // or the two look like one
				y := 0.0
				if named[b.Group] { // the group's name can stand over this border: the gap starts below it
					y = bandsHeight - 8
				}
				f.Boxes = append(f.Boxes, box{"split", pos(left - 1), pos(y), pos(2), pos(bottom - y)})
			}
		}
		name := b.Name
		if crowded[b.Group] {
			if i > 0 && c.Bands[i-1].Group == b.Group {
				continue // named with the first of its group
			}
			last := i
			for last+1 < len(c.Bands) && c.Bands[last+1].Group == b.Group {
				last++
			}
			name, width = b.Group, c.x(c.Bands[last].To)-left
		}
		if fits(name, width) {
			f.text("band", left+width/2, 14, name)
			named[name] = true
		}
	}
	for _, e := range c.Events { // at least 2 px, or a second of a long run isn't to be seen
		f.Boxes = append(f.Boxes, box{"event", pos(c.x(e.From)), pos(bandsHeight - 8), pos(max(c.x(e.To)-c.x(e.From), 2)), pos(4)})
	}
	f.Label = c.Title + "."
	for i, p := range panels {
		c.drawPanel(&f, p, top+float64(float64(i)*(titleHeight+plotHeight+panelGap)))
	}
	f.Width = pos(chartWidth)
	f.Height = pos(c.drawAxis(&f, bottom))
	return f
}

// drawPanel is one panel, whose title's row starts at top.
func (c *chart) drawPanel(f *figure, p panel, top float64) {
	title, low := top+16, top+titleHeight+plotHeight
	var lowest, highest float64
	for _, l := range p.Lines {
		for _, at := range l.Points {
			lowest, highest = min(lowest, at.V), max(highest, at.V)
		}
	}
	if lowest == highest { // 0 throughout
		highest = 1
	}
	step := niceStep(lowest, highest)
	first, last := math.Floor(lowest/step), math.Ceil(highest/step)
	y := func(v float64) float64 { return low - float64((v/step-first)/(last-first)*plotHeight) }
	var grid strings.Builder
	for i := first; i <= last; i++ {
		v := float64(i * step)
		grid.WriteString(across(plotLeft, plotRight, y(v)))
		f.text("scale", plotLeft-5, y(v)+5, axisNumber(v))
	}
	f.stroke("grid", grid.String())

	// The legend stands beside the title: a sample of each line, and its name.
	f.text("title", plotLeft, title, p.Title)
	at := plotLeft + textWidth(p.Title) + 20
	legend := func(class, name string) {
		f.stroke(class+" sample", across(at, at+22, title-5))
		f.text("name", at+28, title, name)
		at += 28 + textWidth(name) + 20
	}
	var ranges []string
	for _, s := range p.series() {
		if s.Name != "" {
			legend(s.Class, s.Name)
		}
		ranges = append(ranges, strings.TrimSpace(s.Name+" "+s.lowToHigh(func(point) bool { return true })))
	}
	f.Label += " " + p.Title + ": " + strings.Join(ranges, ", ") + "."
	if p.Limit != nil {
		limit := fmt.Sprintf("p99 limit, %g ms", *p.Limit)
		if *p.Limit <= float64(last*step) {
			f.stroke("limit", across(plotLeft, plotRight, y(*p.Limit)))
			legend("limit", limit)
		} else {
			f.text("above", plotRight, title, "The "+limit+", is above this chart.")
		}
	}

	for _, blue := range []bool{false, true} { // blue lies on gray
		for _, l := range p.Lines {
			if (l.Class == "blue") == blue {
				c.drawLine(f, l, y)
			}
		}
	}
}

// drawLine is one line in its pieces. A series of 30 points or fewer has a dot at each, and so has a
// point alone between two gaps: nobody would see it.
func (c *chart) drawLine(f *figure, l line, y func(float64) float64) {
	var path strings.Builder
	var dots []dot
	for _, piece := range splitAtGaps(l.Points) {
		if len(piece) == 1 || len(l.Points) <= 30 {
			for _, p := range piece {
				dots = append(dots, dot{pos(c.x(p.T)), pos(y(p.V))})
			}
		}
		if len(piece) == 1 {
			continue
		}
		command := "M"
		for _, p := range thin(piece, c.From, c.To, columns) {
			path.WriteString(command + pos(c.x(p.T)) + " " + pos(y(p.V)))
			command = "L"
		}
	}
	f.stroke(l.Class, path.String(), dots...)
}

// drawAxis is the x axis below the last plot, and returns where the drawing ends. On a clock the first
// mark has its date, and so has the first of each day.
func (c *chart) drawAxis(f *figure, bottom float64) float64 {
	step, day := clockStep(c.To-c.From), ""
	for i := math.Ceil(c.From / step); float64(i*step) <= c.To; i++ {
		t := float64(i * step)
		f.stroke("notch", "M"+pos(c.x(t))+" "+pos(bottom)+"V"+pos(bottom+5))
		text := func(class string, y float64, s string) { // it ends inside the drawing
			f.text(class, min(c.x(t), chartWidth-textWidth(s)/2-4), y, s)
		}
		if !c.Clock {
			text("tick", bottom+20, axisNumber(t)+" s")
			continue
		}
		at, layout := clockTime(t), "15:04"
		if step < 60 {
			layout = time.TimeOnly
		}
		text("tick", bottom+20, at.Format(layout))
		if today := at.Format("2 January"); today != day {
			text("date", bottom+38, today)
			day = today
		}
	}
	if c.Clock {
		return bottom + 44
	}
	return bottom + 26
}
