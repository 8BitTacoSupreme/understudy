// Package report writes a run's results: run.json (the source of truth) and the files
// derived from it, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv,
// report.md and report.html, or those of them that output.formats asks for. Rebuild rewrites
// all of a results folder's derived files from its run.json alone. Latest moves results/latest.
package report

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/run"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// Files are the outputs Write can produce, in the order it writes them.
var Files = []string{"run.json", "summary.csv", "steps.csv", "timeseries.csv", "hardware.csv", "tunings.csv", "report.md", "report.html"}

// asked is the files that a run with this output.formats writes, in Files' order: each file whose ending
// is on the list, or all of them without a list. run.json is always one, because report and rerun read
// nothing else.
func asked(formats []string) []string {
	return slices.DeleteFunc(slices.Clone(Files), func(name string) bool {
		return name != "run.json" && len(formats) > 0 && !slices.Contains(formats, strings.TrimPrefix(filepath.Ext(name), "."))
	})
}

// PageError says that report.html, and only it, is missing from a results folder.
type PageError struct {
	Path string // of report.html
	Err  error
}

func (e *PageError) Error() string {
	return fmt.Sprintf("%s: can't make the page (%v); the other files are written", e.Path, e.Err)
}

// makePage is page; tests replace it with one that fails.
var makePage = page

// Write creates dir, writes the files into it that r's output.formats asks for, and returns their names.
// The page is made last: when that fails, the others are there and the error is a *PageError.
func Write(dir string, r *run.Result) ([]string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, "run.json"), append(b, '\n'), 0o644); err != nil {
		return nil, err
	}
	wrote, files := []string{"run.json"}, render(r)
	for _, name := range asked(r.Config.Output.Formats)[1:] {
		p := filepath.Join(dir, name)
		if name == "report.html" {
			if err := writePage(p, r, files); err != nil {
				return wrote, &PageError{p, bare(err)}
			}
		} else if err := os.WriteFile(p, files[name], 0o644); err != nil {
			return wrote, pathError(p, err)
		}
		wrote = append(wrote, name)
	}
	return wrote, nil
}

// writePage makes the page from the other files and writes it to p. A panic in it is an error: the run
// goes on to its verdicts.
func writePage(p string, r *run.Result, files map[string][]byte) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%v", v)
		}
	}()
	b, err := makePage(r, files)
	if err != nil {
		return err
	}
	return replaceFile(p, b, 0o644)
}

// replaceFile is os.WriteFile by way of a file beside p, which then takes p's place: p is whole, or as it
// was. A browser shows half a page as if it were all of it. A file that is there keeps its mode, as far as
// the umask lets it, and a link there becomes a file.
func replaceFile(p string, b []byte, mode os.FileMode) error {
	if st, err := os.Stat(p); err == nil {
		mode = st.Mode().Perm()
	}
	next := filepath.Join(filepath.Dir(p), fmt.Sprintf(".%s-%d", filepath.Base(p), os.Getpid()))
	err := os.WriteFile(next, b, mode)
	if err == nil {
		err = os.Rename(next, p)
	}
	if err != nil {
		os.Remove(next)
	}
	return err
}

// render is every derived file's bytes, keyed by name, but for report.html, which holds the others.
func render(r *run.Result) map[string][]byte {
	out := map[string][]byte{"report.md": []byte(Markdown(r))}
	for name, rows := range map[string][][]string{
		"summary.csv":    summary(r),
		"steps.csv":      steps(r),
		"timeseries.csv": timeseries(r),
		"hardware.csv":   hardware(r),
		"tunings.csv":    tunings(r),
	} {
		var b bytes.Buffer
		// Into a bytes.Buffer with csv's own comma, WriteAll can't fail.
		csv.NewWriter(&b).WriteAll(rows)
		out[name] = b.Bytes()
	}
	return out
}

// num formats a measured value; a missing one is an empty cell, never 0.
func num(v window.Value) string {
	if !v.OK {
		return ""
	}
	return strconv.FormatFloat(v.V, 'g', 10, 64)
}

func f(x float64) string { return strconv.FormatFloat(x, 'g', 10, 64) }

func lat(l consume.Latency, pick func(consume.Latency) float64) string {
	if !l.OK {
		return ""
	}
	return f(pick(l))
}

// distribution is a latency's columns in steps.csv, the same for send delay, time to ack
// and E2E: percentiles of every value in the step's window.
var distribution = []struct {
	name string
	pick func(consume.Latency) float64
}{
	{"p50", func(l consume.Latency) float64 { return l.P50 }},
	{"p90", func(l consume.Latency) float64 { return l.P90 }},
	{"p95", func(l consume.Latency) float64 { return l.P95 }},
	{"p99", func(l consume.Latency) float64 { return l.P99 }},
	{"p999", func(l consume.Latency) float64 { return l.P999 }},
	{"max", func(l consume.Latency) float64 { return l.Max }},
}

func distributionHead(prefix string) []string {
	var h []string
	for _, d := range distribution {
		h = append(h, prefix+"_"+d.name+"_ms")
	}
	return h
}

func distributionRow(l consume.Latency) []string {
	var r []string
	for _, d := range distribution {
		r = append(r, lat(l, d.pick))
	}
	return r
}

// worstOf picks the smallest (or largest) value. If any entity has no value the worst is
// unknown, because the missing one may be the worst: the result is then not OK, and its
// reason names the missing entity and the worst of the known ones.
func worstOf(names []string, vals []window.Value, smallest bool) window.Value {
	best, have := 0.0, false
	var missing []string
	for i, v := range vals {
		if !v.OK {
			missing = append(missing, names[i]+": "+v.Why)
			continue
		}
		if !have || (smallest && v.V < best) || (!smallest && v.V > best) {
			best, have = v.V, true
		}
	}
	switch {
	case len(vals) == 0:
		return window.Value{Why: "nothing measured"}
	case len(missing) > 0 && have:
		return window.Value{Why: fmt.Sprintf("%s unknown; worst of the others %.4g", strings.Join(missing, "; "), best)}
	case len(missing) > 0:
		return window.Value{Why: strings.Join(missing, "; ")}
	}
	return window.Value{V: best, OK: true}
}

func worst(r *run.Result, get func(window.Broker) window.Value, smallest bool) window.Value {
	return worstBroker(r.Brokers, get, smallest)
}

func worstBroker(bs []run.EndpointBroker, get func(window.Broker) window.Value, smallest bool) window.Value {
	var names []string
	var vals []window.Value
	for _, b := range bs {
		names = append(names, "broker "+b.Window.ID)
		vals = append(vals, get(b.Window))
	}
	return worstOf(names, vals, smallest)
}

func nodeWorst(r *run.Result, get func(window.Node) window.Value) window.Value {
	return worstNode(r.Nodes, get)
}

func worstNode(ns []run.EndpointNode, get func(window.Node) window.Value) window.Value {
	var names []string
	var vals []window.Value
	for _, n := range ns {
		names = append(names, "node "+n.Window.Nodename)
		vals = append(vals, get(n.Window))
	}
	return worstOf(names, vals, false)
}

func windowSeconds(r *run.Result) float64 { return r.WindowEnd.Sub(r.WindowStart).Seconds() }

// observerRate is records/s over the whole observer seconds that were counted.
func observerRate(r *run.Result) window.Value { return r.E2E.RecordsPerSec }

func summary(r *run.Result) [][]string {
	e := r.E2E.Window
	kuVerdict, kuLow, kuHigh := keepUpCells(r)
	var cuStatus, cuDrain, cuResolution string // empty without a catch-up result
	if cu := r.CatchUp; cu != nil {
		cuStatus, cuDrain = cu.Status, num(cu.DrainSeconds)
		// The drain stays raw, as in run.json; the resolution beside it says how fine it is.
		cuResolution = f(cu.ResolutionSeconds)
	}
	var blStatus, blRecovery, blPeakP99 string // empty without a broker-loss result
	if bl := r.BrokerLoss; bl != nil {
		blStatus, blPeakP99 = bl.Status, num(bl.PeakP99Ms)
		if bl.RecoverySeconds != nil {
			blRecovery = f(*bl.RecoverySeconds)
		}
	}
	cols := []struct{ k, v string }{
		{"run_id", r.RunID},
		{"status", r.Status},
		{"test", r.Config.Name},
		{"test_hash", r.TestHash},
		{"cluster", r.Cluster},
		{"cluster_hash", r.ClusterHash},
		{"environment_tag", environmentTag(r)},
		{"traffic_kind", trafficKind(r)},
		{"mode", r.Config.Source.Mode},
		{"keep_up_verdict", kuVerdict},
		{"capacity_low", kuLow},
		{"capacity_high", kuHigh},
		{"isolation", r.Preflight.Isolation.Tag},
		{"e2e_clock", r.E2E.Clock.Status},
		{"e2e_gateable", strconv.FormatBool(r.E2E.Clock.Gateable)},
		{"window_start", r.WindowStart.Format(time.RFC3339)},
		{"window_seconds", f(windowSeconds(r))},
		{"observer_records", strconv.FormatInt(e.Records, 10)},
		{"observer_records_per_sec", num(observerRate(r))},
		{"observer_bytes_per_sec", num(r.Reconcile.ObserverBytesPerSec)},
		{"broker_topic_bytes_in_per_sec", num(r.Reconcile.BrokerBytesPerSec)},
		{"reconciliation_diff_pct", num(r.Reconcile.DiffPct)},
		{"reconciliation_ok", strconv.FormatBool(r.Reconcile.OK)},
		{"e2e_n", strconv.FormatInt(e.E2E.N, 10)},
		{"e2e_min_ms", lat(e.E2E, func(l consume.Latency) float64 { return l.Min })},
		{"e2e_p50_ms", lat(e.E2E, func(l consume.Latency) float64 { return l.P50 })},
		{"e2e_p90_ms", lat(e.E2E, func(l consume.Latency) float64 { return l.P90 })},
		{"e2e_p95_ms", lat(e.E2E, func(l consume.Latency) float64 { return l.P95 })},
		{"e2e_p99_ms", lat(e.E2E, func(l consume.Latency) float64 { return l.P99 })},
		{"e2e_p999_ms", lat(e.E2E, func(l consume.Latency) float64 { return l.P999 })},
		{"e2e_max_ms", lat(e.E2E, func(l consume.Latency) float64 { return l.Max })},
		{"e2e_negatives", strconv.FormatInt(e.Negatives, 10)},
		{"rtt_floor_ms", f(r.E2E.MinRTTFloorMs)},
		{"rh_idle_min", num(worst(r, func(b window.Broker) window.Value { return b.RequestHandlerIdle }, true))},
		{"rh_idle_bound", strings.TrimSuffix(strings.TrimPrefix(rhBound(r), " ± "), "%")},
		{"np_idle_min", num(worst(r, func(b window.Broker) window.Value { return b.NetworkProcessorIdle }, true))},
		{"produce_total_time_ms_max", num(worst(r, func(b window.Broker) window.Value { return b.ProduceTotalTimeMs }, false))},
		{"fetch_consumer_total_time_ms_max", num(worst(r, func(b window.Broker) window.Value { return b.FetchConsumerTotalTimeMs }, false))},
		{"under_replicated_max", num(worst(r, func(b window.Broker) window.Value { return b.UnderReplicatedMax }, false))},
		{"isr_shrinks", num(worst(r, func(b window.Broker) window.Value { return b.ISRShrinks }, false))},
		{"gc_seconds_per_sec_max", num(worst(r, func(b window.Broker) window.Value { return b.GCSecondsPerSec }, false))},
		{"node_cpu_busy_max", num(nodeWorst(r, func(n window.Node) window.Value { return n.CPUBusy }))},
		{"node_cpu_steal_max", num(nodeWorst(r, func(n window.Node) window.Value { return n.CPUSteal }))},
		{"node_cpu_iowait_max", num(nodeWorst(r, func(n window.Node) window.Value { return n.CPUIOWait }))},
		{"tool_version", r.Tool.Version},
		{"dirty_build", strconv.FormatBool(dirtyBuild(r))},
		{"catch_up_status", cuStatus},
		{"catch_up_drain_seconds", cuDrain},
		{"catch_up_resolution_seconds", cuResolution},
		{"broker_loss_status", blStatus},
		{"broker_loss_recovery_seconds", blRecovery},
		{"broker_loss_peak_p99_ms", blPeakP99},
	}
	head, vals := make([]string, len(cols)), make([]string, len(cols))
	for i, c := range cols {
		head[i], vals[i] = c.k, c.v
	}
	return [][]string{head, vals}
}

func timeseries(r *run.Result) [][]string {
	rows := [][]string{{"unix", "phase", "source", "metric", "value"}}
	for _, p := range r.Series {
		rows = append(rows, []string{strconv.FormatFloat(p.Unix, 'f', 3, 64), p.Phase, p.Source, p.Metric, f(p.Value)})
	}
	return rows
}

func hardware(r *run.Result) [][]string {
	rows := [][]string{{"entity", "key", "value", "source"}}
	add := func(entity, key, value, source string) {
		if value != "" {
			rows = append(rows, []string{entity, key, value, source})
		}
	}
	o := r.Preflight.Observer
	add("observer", "hostname", o.Hostname, "detected")
	add("observer", "goos/goarch", o.GOOS+"/"+o.GOARCH, "detected")
	add("observer", "num_cpu", strconv.Itoa(o.NumCPU), "detected")
	add("observer", "gomaxprocs", strconv.Itoa(o.GOMAXPROCS), "detected")
	add("observer", "in_container", strconv.FormatBool(o.InContainer), "detected")
	if o.BootTime != 0 {
		add("observer", "boot_time", strconv.FormatInt(o.BootTime, 10), "detected (/proc/stat)")
	}
	keys := make([]string, 0, len(o.Sysinfo))
	for k := range o.Sysinfo {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		add("observer", "sysinfo."+k, o.Sysinfo[k], "detected (/proc/sysinfo)")
	}
	if cl := r.Config.Clusters[r.Cluster]; cl != nil {
		add("cluster", "environment_tag", cl.EnvironmentTag, "declared")
		add("cluster", "placement.observer", cl.Placement.Observer, "declared")
		add("cluster", "placement.generator", cl.Placement.Generator, "declared")
	}
	add("cluster", "isolation", r.Preflight.Isolation.Tag+": "+r.Preflight.Isolation.Detail, "assessed (ADR-0002)")
	if c := r.Preflight.Cluster; c != nil {
		add("cluster", "cluster_id", c.ClusterID, "detected (metadata)")
		add("cluster", "brokers", strconv.Itoa(len(c.Brokers)), "detected (metadata)")
		add("cluster", "controller", strconv.Itoa(int(c.Controller)), "detected (metadata)")
		for _, b := range c.Brokers {
			add(fmt.Sprintf("broker:%d", b.ID), "advertised", fmt.Sprintf("%s:%d", b.Host, b.Port), "detected (metadata)")
			if b.Rack != "" {
				add(fmt.Sprintf("broker:%d", b.ID), "rack", b.Rack, "detected (metadata)")
			}
		}
	}
	brokers, nodes := measuredEndpoints(r)
	for _, b := range firstNamed(brokers, func(b run.EndpointBroker) (string, string) { return b.Endpoint, b.Window.ID }) {
		add("broker:"+b.Window.ID, "jvm", strings.TrimSpace(b.Window.JVM), "detected (jmx_exporter jvm_runtime_info)")
		add("broker:"+b.Window.ID, "jmx_endpoint", b.Endpoint, "declared")
	}
	for _, n := range firstNamed(nodes, func(n run.EndpointNode) (string, string) { return n.Endpoint, n.Window.Nodename }) {
		w := n.Window
		e := "node:" + w.Nodename
		add(e, "machine", w.Machine, "detected (node_exporter)")
		add(e, "kernel", w.Release, "detected (node_exporter)")
		add(e, "os", w.OS, "detected (node_exporter)")
		if w.CPUs > 0 { // 0: the node never said
			add(e, "cpus", strconv.Itoa(w.CPUs), "detected (node_exporter)")
		}
		add(e, "mem_total_bytes", num(w.MemTotalBytes), "detected (node_exporter)")
		add(e, "endpoint", n.Endpoint, "declared")
	}
	return rows
}

// measuredEndpoints is every measured window's brokers and nodes: the run's own window's and, with
// a ladder, each step's, which leaves the run's empty.
func measuredEndpoints(r *run.Result) (brokers []run.EndpointBroker, nodes []run.EndpointNode) {
	brokers, nodes = slices.Clone(r.Brokers), slices.Clone(r.Nodes)
	if r.KeepUp != nil {
		for _, s := range r.KeepUp.Steps {
			brokers, nodes = append(brokers, s.Brokers...), append(nodes, s.Nodes...)
		}
	}
	return brokers, nodes
}

// firstNamed is one item per endpoint: its first that has a name, or one without when none has. An
// endpoint that didn't answer in one step can still have named its broker or node in another.
func firstNamed[T any](items []T, key func(T) (endpoint, name string)) []T {
	var out []T
	at := map[string]int{} // endpoint -> its index in out
	for _, it := range items {
		endpoint, _ := key(it)
		i, seen := at[endpoint]
		if !seen {
			at[endpoint] = len(out)
			out = append(out, it)
		} else if _, name := key(out[i]); name == "" {
			out[i] = it
		}
	}
	return out
}

func tunings(r *run.Result) [][]string {
	rows := [][]string{{"scope", "resource", "key", "value", "source", "is_default", "synonyms"}}
	for _, t := range r.Tunings {
		rows = append(rows, []string{t.Scope, t.Resource, t.Key, t.Value, t.Source, strconv.FormatBool(t.IsDefault), t.Synonyms})
	}
	gen := ""
	if r.GeneratorFile != "" {
		gen = filepath.Base(r.GeneratorFile)
	}
	for _, k := range sortedKeys(r.Generator) {
		rows = append(rows, []string{"generator", gen, k, r.Generator[k], "archived generator config", "", ""})
	}
	// How every client reached each cluster used (the password stays in its env var).
	used := []string{r.Cluster}
	if r.Replay != nil && r.Replay.SourceCluster != r.Cluster {
		used = append(used, r.Replay.SourceCluster)
	}
	for _, key := range used {
		if cl := r.Config.Clusters[key]; cl != nil {
			rows = append(rows, []string{"client", key, "security.protocol", cl.Security.Protocol, "declared", "", ""})
			if sa := cl.Security.SASL; sa != nil {
				rows = append(rows, []string{"client", key, "sasl.mechanism", sa.Mechanism, "declared", "", ""})
			}
		}
	}
	for _, k := range sortedKeys(r.Observer) {
		rows = append(rows, []string{"observer", "consumer", k, r.Observer[k], "understudy", "", ""})
	}
	if r.Replay != nil {
		for _, k := range sortedKeys(r.Replay.Producer) {
			rows = append(rows, []string{"producer", r.Replay.Producer["client.id"], k, r.Replay.Producer[k], "understudy", "", ""})
		}
		for _, k := range sortedKeys(r.Replay.Reader) {
			rows = append(rows, []string{"replay-reader", r.Replay.Reader["client.id"], k, r.Replay.Reader[k], "understudy", "", ""})
		}
	}
	return rows
}

// steps is steps.csv: one row per keep-up step (header only in observe mode).
func steps(r *run.Result) [][]string {
	head := []string{"step", "multiple", "refine", "status", "reasons", "window_start", "window_seconds",
		"scheduled", "sent", "acked", "failed", "send_bytes_per_sec"}
	head = append(append(append(append(head, distributionHead("send_delay")...), distributionHead("ack")...), "e2e_n"), distributionHead("e2e")...)
	head = append(head, "rh_idle_min", "produce_total_time_ms_max",
		"under_replicated_max", "isr_shrinks", "node_cpu_busy_max", "node_cpu_steal_max", "reconciliation_diff_pct", "reader_connections",
		"host_load1", "understudy_cores", "cpus", "throttled_ms", "lag_growth_per_min", "lag_last", "consumer_throttled_ms")
	head = append(head, "group_e2e_n")
	head = append(head, distributionHead("group_e2e")...)
	head = append(head, "group_missed")
	rows := [][]string{head}
	if r.KeepUp == nil {
		return rows
	}
	i64 := func(n int64) string { return strconv.FormatInt(n, 10) }
	for _, s := range r.KeepUp.Steps {
		e := s.E2E.E2E
		// A step from before run.json version 5 has no host: an empty cell, not 0 CPUs.
		cpus := ""
		if s.Host.CPUs > 0 {
			cpus = strconv.Itoa(s.Host.CPUs)
		}
		row := []string{
			strconv.Itoa(s.Index), f(s.Multiple), strconv.FormatBool(s.Refine), s.Verdict.Status, strings.Join(s.Verdict.Reasons, "; "),
			s.WindowStart.Format(time.RFC3339), f(s.WindowEnd.Sub(s.WindowStart).Seconds()),
			i64(s.Send.Scheduled), i64(s.Send.Sent), i64(s.Send.Acked), i64(s.Send.Failed), f(s.Send.BytesPerSec)}
		row = append(append(append(append(row, distributionRow(s.Send.Delay)...), distributionRow(s.Send.Ack)...), i64(e.N)), distributionRow(e)...)
		// No Consumer (a schema-5 step, or the group off): three empty cells, never 0.
		var lagGrowth, lagLast, consumerThrottled window.Value
		if c := s.Consumer; c != nil {
			lagGrowth, lagLast, consumerThrottled = c.LagGrowthPerMin, c.LagLast, c.ThrottledMs
		}
		row = append(row,
			num(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.RequestHandlerIdle }, true)),
			num(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.ProduceTotalTimeMs }, false)),
			num(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.UnderReplicatedMax }, false)),
			num(worstBroker(s.Brokers, func(b window.Broker) window.Value { return b.ISRShrinks }, false)),
			num(worstNode(s.Nodes, func(n window.Node) window.Value { return n.CPUBusy })),
			num(worstNode(s.Nodes, func(n window.Node) window.Value { return n.CPUSteal })),
			num(s.Reconcile.DiffPct), i64(s.ReaderConnections),
			num(s.Host.Load1), num(s.Host.Cores), cpus, num(s.Send.ThrottledMs),
			num(lagGrowth), num(lagLast), num(consumerThrottled),
		)
		rows = append(rows, append(row, groupE2ECells(s.GroupE2E)...))
	}
	return rows
}

// dirtyBuild: the binary was built from a working tree with uncommitted changes (Go's
// vcs.modified, which versionString renders as "+dirty").
func dirtyBuild(r *run.Result) bool { return strings.Contains(r.Tool.Version, "+dirty") }

// keepUpCells are summary.csv's keep-up verdict and capacity range; empty without a ladder.
func keepUpCells(r *run.Result) (verdict, low, high string) {
	ku := r.KeepUp
	if ku == nil {
		return "", "", ""
	}
	if ku.CapacityLow > 0 {
		low = f(ku.CapacityLow)
	}
	if ku.CapacityHigh > 0 {
		high = f(ku.CapacityHigh)
	}
	return ku.Verdict, low, high
}

// environmentTag is the run cluster's declared platform label.
func environmentTag(r *run.Result) string {
	if cl := r.Config.Clusters[r.Cluster]; cl != nil {
		return cl.EnvironmentTag
	}
	return ""
}

// trafficKind says where the load came from: the generator's kind in observe mode, the
// replay mode otherwise.
func trafficKind(r *run.Result) string {
	if g := r.Config.Source.Generator; g != nil {
		return g.Kind
	}
	return r.Config.Source.Mode
}

func sortedKeys(m map[string]string) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// groupE2ECells is a step's group E2E columns in steps.csv: group_e2e_n, the distribution,
// group_missed. The group off: all eight cells empty, never 0.
func groupE2ECells(g run.GroupE2E) []string {
	if g.Members == 0 {
		return make([]string, 2+len(distribution))
	}
	return append(append([]string{strconv.FormatInt(g.E2E.N, 10)}, distributionRow(g.E2E)...), strconv.FormatInt(g.Missed, 10))
}
