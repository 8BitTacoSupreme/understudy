// Package scrape fetches and parses Prometheus text exposition (format 0.0.4), as served
// by jmx_exporter and node_exporter. The parser is ours, not prometheus/common, to keep
// the dependency tree small (spec §5). It's strict: a malformed line fails the whole
// scrape, which then counts as a gap and never as zeros.
package scrape

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Label is one name="value" pair.
type Label struct{ Name, Value string }

// Sample is one series value from a scrape.
type Sample struct {
	Name   string
	Labels []Label // sorted by name
	Value  float64
}

// Label returns the value of the named label, or "".
func (s Sample) Label(name string) string {
	for _, l := range s.Labels {
		if l.Name == name {
			return l.Value
		}
	}
	return ""
}

// Snapshot is one scrape of one endpoint. A failed scrape has Err set and no samples.
type Snapshot struct {
	URL        string
	Start, End time.Time // request sent; response fully read
	Err        string
	Samples    []Sample
	index      map[string]int
}

// NewSnapshot indexes samples for lookup.
func NewSnapshot(url string, start, end time.Time, samples []Sample) *Snapshot {
	s := &Snapshot{URL: url, Start: start, End: end, Samples: samples, index: make(map[string]int, len(samples))}
	for i, smp := range samples {
		s.index[Key(smp.Name, smp.Labels)] = i
	}
	return s
}

// Keep returns s with only the samples keep accepts. A run keeps every scrape until it
// ends, so it stores only what its analysis reads.
func (s *Snapshot) Keep(keep func(Sample) bool) *Snapshot {
	if s.Err != "" {
		return s
	}
	var kept []Sample
	for _, smp := range s.Samples {
		if keep(smp) {
			kept = append(kept, smp)
		}
	}
	return NewSnapshot(s.URL, s.Start, s.End, kept)
}

// Mid is the best estimate of when the exporter read its values: somewhere between the
// request and the end of the response, so the midpoint, with error at most half the
// scrape duration.
func (s *Snapshot) Mid() time.Time { return s.Start.Add(s.End.Sub(s.Start) / 2) }

// Get returns the series with exactly these labels (given as name, value pairs). A series
// with extra labels does not match, so an aggregate is never confused with a per-topic one.
func (s *Snapshot) Get(name string, labelPairs ...string) (float64, bool) {
	if s == nil || s.index == nil {
		return 0, false
	}
	i, ok := s.index[Key(name, pairs(labelPairs))]
	if !ok {
		return 0, false
	}
	return s.Samples[i].Value, true
}

// Each calls fn for every series with this metric name.
func (s *Snapshot) Each(name string, fn func(Sample)) {
	if s == nil {
		return
	}
	for _, smp := range s.Samples {
		if smp.Name == name {
			fn(smp)
		}
	}
}

// SumWhere sums every series of name whose labels include all the given pairs. It reports
// false when no series matched, so "nothing there" is never summed to zero.
func (s *Snapshot) SumWhere(name string, labelPairs ...string) (float64, bool) {
	want := pairs(labelPairs)
	var sum float64
	n := 0
	s.Each(name, func(smp Sample) {
		for _, w := range want {
			if smp.Label(w.Name) != w.Value {
				return
			}
		}
		sum += smp.Value
		n++
	})
	return sum, n > 0
}

func pairs(kv []string) []Label {
	if len(kv)%2 != 0 {
		panic("scrape: label pairs must be name, value")
	}
	ls := make([]Label, 0, len(kv)/2)
	for i := 0; i < len(kv); i += 2 {
		ls = append(ls, Label{kv[i], kv[i+1]})
	}
	sort.Slice(ls, func(a, b int) bool { return ls[a].Name < ls[b].Name })
	return ls
}

// Key is the canonical series id: name{a="x",b="y"} with labels sorted and values quoted.
func Key(name string, labels []Label) string {
	if len(labels) == 0 {
		return name
	}
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte('{')
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(l.Name)
		b.WriteByte('=')
		b.WriteString(strconv.Quote(l.Value))
	}
	b.WriteByte('}')
	return b.String()
}

// Fetch scrapes url once. Timeout bounds the whole request including the body, and must
// be shorter than the scrape interval so a slow endpoint can't stack requests.
func Fetch(ctx context.Context, c *http.Client, url string, timeout time.Duration, maxBytes int64) *Snapshot {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	fail := func(format string, a ...any) *Snapshot {
		return &Snapshot{URL: url, Start: start, End: time.Now(), Err: fmt.Sprintf(format, a...)}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fail("%v", err)
	}
	// Ask for the text format; OpenMetrics and protobuf aren't parsed here.
	req.Header.Set("Accept", "text/plain;version=0.0.4")
	resp, err := c.Do(req)
	if err != nil {
		return fail("%v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return fail("reading body: %v", err)
	}
	end := time.Now()
	if resp.StatusCode != http.StatusOK {
		return fail("HTTP %d", resp.StatusCode)
	}
	if int64(len(body)) > maxBytes {
		return fail("response larger than %d bytes", maxBytes)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		return fail("unsupported content type %q (want text/plain)", ct)
	}
	samples, err := Parse(strings.NewReader(string(body)))
	if err != nil {
		return fail("%v", err)
	}
	return NewSnapshot(url, start, end, samples)
}

// Parse reads the text exposition format. Comments and blank lines are skipped.
func Parse(r io.Reader) ([]Sample, error) {
	var out []Sample
	seen := map[string]bool{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimRight(sc.Text(), "\r")
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		s, err := parseLine(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %v: %q", n, err, line)
		}
		k := Key(s.Name, s.Labels)
		if seen[k] {
			return nil, fmt.Errorf("line %d: duplicate series %s", n, k)
		}
		seen[k] = true
		out = append(out, s)
	}
	return out, sc.Err()
}

func parseLine(line string) (Sample, error) {
	var s Sample
	i := 0
	for i < len(line) && isNameChar(line[i], i == 0) {
		i++
	}
	if i == 0 {
		return s, fmt.Errorf("bad metric name")
	}
	s.Name = line[:i]
	if i < len(line) && line[i] == '{' {
		labels, n, err := parseLabels(line[i+1:])
		if err != nil {
			return s, err
		}
		sort.Slice(labels, func(a, b int) bool { return labels[a].Name < labels[b].Name })
		s.Labels = labels
		i += 1 + n
	}
	fields := strings.Fields(line[i:])
	if len(fields) == 0 {
		return s, fmt.Errorf("missing value")
	}
	if len(fields) > 2 {
		return s, fmt.Errorf("unexpected text after value and timestamp")
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return s, fmt.Errorf("bad value %q", fields[0])
	}
	s.Value = v
	if len(fields) == 2 {
		if _, err := strconv.ParseInt(fields[1], 10, 64); err != nil {
			return s, fmt.Errorf("bad timestamp %q", fields[1])
		}
	}
	return s, nil
}

// parseLabels parses `a="x",b="y"}` and returns the labels and the bytes consumed,
// including the closing brace.
func parseLabels(s string) ([]Label, int, error) {
	var labels []Label
	i := 0
	for {
		for i < len(s) && (s[i] == ' ' || s[i] == ',') {
			i++
		}
		if i < len(s) && s[i] == '}' {
			return labels, i + 1, nil
		}
		start := i
		for i < len(s) && isNameChar(s[i], i == start) && s[i] != ':' {
			i++
		}
		if i == start {
			return nil, 0, fmt.Errorf("bad label name")
		}
		name := s[start:i]
		if i+1 >= len(s) || s[i] != '=' || s[i+1] != '"' {
			return nil, 0, fmt.Errorf("label %s: want =\"value\"", name)
		}
		i += 2
		var v strings.Builder
		closed := false
		for i < len(s) {
			c := s[i]
			if c == '\\' && i+1 < len(s) {
				switch s[i+1] {
				case 'n':
					v.WriteByte('\n')
				case '\\', '"':
					v.WriteByte(s[i+1])
				default:
					v.WriteByte('\\')
					v.WriteByte(s[i+1])
				}
				i += 2
				continue
			}
			if c == '"' {
				closed = true
				i++
				break
			}
			v.WriteByte(c)
			i++
		}
		if !closed {
			return nil, 0, fmt.Errorf("label %s: unterminated value", name)
		}
		labels = append(labels, Label{name, v.String()})
		if i < len(s) && s[i] != ',' && s[i] != '}' {
			return nil, 0, fmt.Errorf("label %s: want , or } after value", name)
		}
	}
}

func isNameChar(c byte, first bool) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_', c == ':':
		return true
	case c >= '0' && c <= '9':
		return !first
	}
	return false
}
