package run

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/hdr"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

const (
	wantGroupE2EOff      = "Understudy's consumer group is off (target.consumers.members: 0)"
	wantGroupE2ENoneRead = "the group read none of the window's records"
)

// The window's whole seconds are [12:00:01, 12:00:20): the 100 ms reads at 12:00:00.7 and
// 12:00:20.1 fall in its partial seconds, outside, as the observer's do.
func TestStepGroupE2E(t *testing.T) {
	at := func(sec, ms int) time.Time { return time.Date(2026, 12, 22, 12, 0, sec, ms*1e6, time.UTC) }
	from, to := at(0, 500), at(20, 500)
	type read struct {
		at time.Time
		d  time.Duration
	}
	seconds := func(reads ...read) []consume.Second {
		o := consume.NewObserver()
		for _, r := range reads {
			o.RecordE2E(r.at, r.d)
		}
		return o.Seconds()
	}
	outside := []read{{at(0, 700), 100 * time.Millisecond}, {at(20, 100), 100 * time.Millisecond}}
	all := seconds(slices.Concat(outside, []read{
		{at(1, 200), 5 * time.Millisecond}, {at(10, 0), 6 * time.Millisecond}, {at(19, 900), 7 * time.Millisecond}})...)

	g := stepGroupE2E(1, all, from, to, replay.GroupTiming{Missed: 3, CapReached: true, Impossible: 2})
	if g.Members != 1 || !g.E2E.OK || g.E2E.N != 3 || g.E2E.Max >= 8 || g.Why != "" {
		t.Errorf("on: got %+v, want members 1, n 3 (the window's whole seconds only), max < 8 ms, why empty", g)
	}
	if g.Missed != 3 || !g.CapReached || g.Impossible != 2 {
		t.Errorf("on: missed %d, cap_reached %v, impossible %d; want 3, true, 2 copied from the timing", g.Missed, g.CapReached, g.Impossible)
	}

	if g := stepGroupE2E(0, all, from, to, replay.GroupTiming{Missed: 3, CapReached: true, Impossible: 2}); g != (GroupE2E{Why: wantGroupE2EOff}) {
		t.Errorf("off: got %+v, want only why %q", g, wantGroupE2EOff)
	}

	g = stepGroupE2E(1, seconds(outside...), from, to, replay.GroupTiming{Missed: 12})
	if g.Members != 1 || g.E2E.OK || g.E2E.N != 0 || g.Why != wantGroupE2ENoneRead || g.Missed != 12 {
		t.Errorf("on, none read: got %+v, want members 1, n 0, not ok, why %q, missed 12", g, wantGroupE2ENoneRead)
	}
}

func TestGroupProgress(t *testing.T) {
	p99 := hdr.Latency{OK: true, N: 10, P99: 7.5}
	for _, c := range []struct {
		name string
		g    GroupE2E
		want string
	}{
		{"on", GroupE2E{Members: 1, E2E: p99}, ", group E2E p99 7.50 ms"},
		{"on, missed", GroupE2E{Members: 1, E2E: p99, Missed: 3}, ", group E2E p99 7.50 ms (3 missed)"},
		{"off", GroupE2E{Why: wantGroupE2EOff}, ", group E2E p99 n/a"},
		{"on, none read", GroupE2E{Members: 1, Missed: 12, Why: wantGroupE2ENoneRead}, ", group E2E p99 n/a (12 missed)"},
	} {
		if got := groupProgress(c.g); got != c.want {
			t.Errorf("%s: groupProgress = %q, want %q", c.name, got, c.want)
		}
	}
}

// The group's seconds come from its own store, never the observer's.
func TestGroupSecondsAreTheGroupsStore(t *testing.T) {
	at := time.Date(2026, 12, 22, 12, 0, 0, 500e6, time.UTC)
	obs := consume.NewObserver()
	obs.RecordE2E(at, 5*time.Millisecond)
	s := &session{obs: obs, groupE2E: consume.NewObserver()}
	s.groupE2E.RecordE2E(at, 9*time.Millisecond)
	if got := consume.Summarize(s.groupSeconds(), at.Unix(), at.Unix()+1).E2E; !got.OK || got.N != 1 || got.Max < 8.9 || got.Max > 9.1 {
		t.Errorf("group on: the group's seconds summarize to %+v, want its one 9 ms E2E", got)
	}
	func() {
		defer func() {
			if p := recover(); p != nil {
				t.Errorf("group off: groupSeconds panicked: %v", p)
			}
		}()
		if got := (&session{obs: obs}).groupSeconds(); got != nil {
			t.Errorf("group off: groupSeconds = %v, want nil", got)
		}
	}()
}

func TestGroupE2EJSONNames(t *testing.T) {
	keys := func(t *testing.T, raw []byte) map[string]json.RawMessage {
		t.Helper()
		var m map[string]json.RawMessage
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	sorted := func(m map[string]json.RawMessage) []string { return slices.Sorted(maps.Keys(m)) }
	out, err := json.Marshal(Step{GroupE2E: GroupE2E{Members: 1, E2E: hdr.Latency{OK: true, N: 2}, Missed: 3, CapReached: true, Impossible: 1, Why: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	g := keys(t, keys(t, out)["group_e2e"])
	if got, want := sorted(g), []string{"cap_reached", "e2e", "impossible", "members", "missed", "why"}; !slices.Equal(got, want) {
		t.Errorf("group_e2e keys = %q, want %q", got, want)
	}
	if got, want := sorted(keys(t, g["e2e"])), []string{"max_ms", "min_ms", "n", "ok", "p50_ms", "p90_ms", "p95_ms", "p999_ms", "p99_ms"}; !slices.Equal(got, want) {
		t.Errorf("group_e2e.e2e keys = %q, want %q", got, want)
	}
	if out, err = json.Marshal(Step{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := keys(t, out)["group_e2e"]; !ok {
		t.Errorf("a zero GroupE2E is omitted: %s", out)
	}
}

// R1, S4: the group is timed only inside keep-up's steps, so no catch-up, broker-loss or
// no-loss read is ever timed. Each timing call occurs once in the package, in keepUp.
func TestGroupIsTimedOnlyInKeepUpSteps(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	calls := map[string][]string{} // StartGroupTiming / StopGroupTiming -> enclosing funcs
	fset := token.NewFileSet()
	parsed := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		parsed++
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fd, func(n ast.Node) bool {
				if c, ok := n.(*ast.CallExpr); ok {
					if sel, ok := c.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "StartGroupTiming" || sel.Sel.Name == "StopGroupTiming") {
						calls[sel.Sel.Name] = append(calls[sel.Sel.Name], fd.Name.Name)
					}
				}
				return true
			})
		}
	}
	if parsed == 0 {
		t.Fatal("no non-test .go files parsed")
	}
	for _, name := range []string{"StartGroupTiming", "StopGroupTiming"} {
		if got := calls[name]; !slices.Equal(got, []string{"keepUp"}) {
			t.Errorf("%s is called in %q, want exactly once, in keepUp", name, got)
		}
	}
}

// A signal ends keep-up's step loop with `if ctx.Err() != nil { ... break }`, so the group's
// timing stops first: StopGroupTiming is a statement of the loop's own body (not inside a
// branch a signal can skip), before that break.
func TestKeepUpStopsGroupTimingBeforeTheSignalBreak(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "replaymode.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var loops []*ast.ForStmt
	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok && fd.Name.Name == "keepUp" {
			for _, s := range fd.Body.List {
				if l, ok := s.(*ast.ForStmt); ok {
					loops = append(loops, l)
				}
			}
		}
	}
	if len(loops) != 1 {
		t.Fatalf("keepUp in replaymode.go has %d top-level for loops, want 1: the step loop", len(loops))
	}
	isStop := func(s ast.Stmt) bool {
		var e ast.Expr
		switch s := s.(type) {
		case *ast.AssignStmt:
			if len(s.Rhs) == 1 {
				e = s.Rhs[0]
			}
		case *ast.ExprStmt:
			e = s.X
		}
		c, ok := e.(*ast.CallExpr)
		if !ok {
			return false
		}
		sel, ok := c.Fun.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "StopGroupTiming"
	}
	isSignalBreak := func(s ast.Stmt) bool {
		ifs, ok := s.(*ast.IfStmt)
		return ok && types.ExprString(ifs.Cond) == "ctx.Err() != nil" && slices.ContainsFunc(ifs.Body.List, func(b ast.Stmt) bool {
			br, ok := b.(*ast.BranchStmt)
			return ok && br.Tok == token.BREAK
		})
	}
	stop, brk := -1, -1
	for i, s := range loops[0].Body.List {
		if stop < 0 && isStop(s) {
			stop = i
		}
		if brk < 0 && isSignalBreak(s) {
			brk = i
		}
	}
	if stop < 0 || brk < 0 || stop > brk {
		t.Errorf("keepUp's step loop: StopGroupTiming is statement %d of its body, `if ctx.Err() != nil { ... break }` is statement %d (-1: not a statement of the body); want both, the stop first", stop, brk)
	}
}
