package run

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// lagSample is one group at one tick: the committed lag summed over its partitions, and
// the partitions' end offsets summed (the judge reads the landed rate from them).
type lagSample struct {
	Lag window.Value
	End int64
	// DeletedUnread is the records retention deleted before the group read them: per
	// partition, the log start's offset past the group's commit. Committed lag still counts them.
	DeletedUnread int64
}

// lagSampleOf turns a kadm.Lag answer into group g's sample. A group that can't be read
// gets a missing Lag, with the reason.
func lagSampleOf(l kadm.DescribedGroupLags, g string) lagSample {
	d, found := l[g]
	if !found {
		return lagSample{Lag: window.Value{Why: "no answer for the group"}}
	}
	if err := d.Error(); err != nil {
		return lagSample{Lag: window.Value{Why: err.Error()}}
	}
	if d.State == "Dead" {
		return lagSample{Lag: window.Value{Why: "the group doesn't exist"}}
	}
	var lag, end, deleted int64
	n := 0
	for _, topic := range slices.Sorted(maps.Keys(d.Lag)) {
		parts := d.Lag[topic]
		for _, p := range slices.Sorted(maps.Keys(parts)) {
			m := parts[p]
			if m.Lag < 0 {
				return lagSample{Lag: window.Value{Why: fmt.Sprintf("partition %s[%d]: %v", topic, p, m.Err)}}
			}
			lag += m.Lag
			end += m.End.Offset
			if m.Start.Err == nil && m.Commit.At >= 0 && m.Start.Offset > m.Commit.At {
				deleted += m.Start.Offset - m.Commit.At
			}
			n++
		}
	}
	if n == 0 {
		return lagSample{Lag: window.Value{Why: "the group has no committed offsets"}}
	}
	return lagSample{Lag: window.Value{V: float64(lag), OK: true}, End: end, DeletedUnread: deleted}
}

// lagPoint is one group's sample at one tick.
type lagPoint struct {
	At time.Time
	lagSample
}

// groupPoints is group's sample at each tick keep selects, one point per tick, a missing
// sample included.
func groupPoints(ticks []tick, group string, keep func(tick) bool) []lagPoint {
	var out []lagPoint
	for _, t := range ticks {
		if keep(t) {
			out = append(out, lagPoint{At: t.At, lagSample: t.Lag[group]})
		}
	}
	return out
}

// lagWindow reads a group's window from its points. growth is the least-squares slope of
// the present samples' lag in records per minute, and last the last present lag. With
// fewer than two present, or fewer than half the points, both are unknown. allowance is
// the records one commit interval explains: the landed rate, from the present samples'
// summed end offsets, times commit.
func lagWindow(points []lagPoint, commit time.Duration) (growth, last window.Value, allowance float64) {
	var present []lagPoint
	lastMissing, missing := "", false
	for _, p := range points {
		if p.Lag.OK {
			present = append(present, p)
		} else {
			lastMissing, missing = p.Lag.Why, true
		}
	}
	if len(present) < 2 || 2*len(present) < len(points) {
		why := "no samples in the window"
		if len(points) > 0 {
			why = fmt.Sprintf("%d of %d samples in the window", len(present), len(points))
		}
		if missing {
			why += "; last: " + lastMissing
		}
		return window.Value{Why: why}, window.Value{Why: why}, 0
	}
	first, end := present[0], present[len(present)-1]
	// Seconds from the first present sample: the slope's x.
	x := func(p lagPoint) float64 { return p.At.Sub(first.At).Seconds() }
	var mx, my float64
	for _, p := range present {
		mx += x(p)
		my += p.Lag.V
	}
	mx /= float64(len(present))
	my /= float64(len(present))
	var sxy, sxx float64
	for _, p := range present {
		sxy += (x(p) - mx) * (p.Lag.V - my)
		sxx += (x(p) - mx) * (x(p) - mx)
	}
	rate := float64(end.End-first.End) / x(end)
	return window.Value{V: sxy / sxx * 60, OK: true}, end.Lag, rate * commit.Seconds()
}

// groupOffWhy is why a step's consumer values aren't measured with the group off.
const groupOffWhy = "the own consumer group is off (target.consumers.members: 0)"

// stepConsumer is a step's StepConsumer. With the group off (on false) nothing is
// measured, and each value says why. Otherwise points are the group's lag samples in the
// window, commit its commit interval, throttle the most throttle one broker gave its
// members in the window, and rebalances the rebalances they saw in it.
func stepConsumer(on bool, points []lagPoint, commit, throttle time.Duration, rebalances int) *StepConsumer {
	if !on {
		off := window.Value{Why: groupOffWhy}
		return &StepConsumer{LagGrowthPerMin: off, LagLast: off, ThrottledMs: off}
	}
	growth, last, allowance := lagWindow(points, commit)
	return &StepConsumer{LagGrowthPerMin: growth, LagLast: last, LagAllowance: allowance,
		ThrottledMs: window.Value{V: float64(throttle.Milliseconds()), OK: true}, Rebalances: rebalances}
}

// observedGroups is each of groups over the ticks keep selects: reported, never judged.
func observedGroups(ticks []tick, groups []string, keep func(tick) bool) []ObservedGroup {
	var out []ObservedGroup
	for _, g := range groups {
		growth, last, _ := lagWindow(groupPoints(ticks, g, keep), 0)
		out = append(out, ObservedGroup{Group: g, LagGrowthPerMin: growth, LagLast: last})
	}
	return out
}

// ownGroup is the name of Understudy's own consumer group, understudy-<run_id>, in the
// replay modes (mirror and shadow) with members > 0; "" when the group is off.
func ownGroup(cfg *config.Config, runID string) string {
	if !replays(cfg) || *cfg.Target.Consumers.Members <= 0 {
		return ""
	}
	return config.OwnGroupPrefix + runID
}

// groupCap is the cap the group's join runs with: replay.MaxGroupHeld when the group is on
// (members > 0), else 0.
func groupCap(members int) int {
	if members > 0 {
		return replay.MaxGroupHeld
	}
	return 0
}

// replays is whether Understudy replays into the target: mirror and shadow do, observe doesn't.
func replays(cfg *config.Config) bool {
	return cfg.Source.Mode == "mirror" || cfg.Source.Mode == "shadow"
}

// groupLeftNote is the run's note when Understudy's group couldn't be deleted.
func groupLeftNote(name string, err error, cl *config.Cluster) string {
	note := fmt.Sprintf("consumer group %s was not deleted (%v)", name, err)
	if errors.Is(err, kerr.GroupAuthorizationFailed) {
		note += ": Understudy needs DELETE on groups prefixed " + config.OwnGroupPrefix
	}
	secured := cl.Security.Protocol != "PLAINTEXT"
	note += ". Delete it with: kafka-consumer-groups --bootstrap-server " + strings.Join(cl.Brokers, ",")
	if secured {
		note += " --command-config <client.properties>"
	}
	note += " --delete --group " + name
	if secured {
		note += " (<client.properties>: a properties file with the cluster's security settings)"
	}
	return note
}

// closableGroup is what closeGroup needs of Understudy's group (*replay.Group).
type closableGroup interface {
	Close(ctx context.Context) error
	Name() string
}

// groupCloseTimeout bounds the delete when Understudy's group closes. The members leave
// first, on their own clients' contexts, which it doesn't bound.
const groupCloseTimeout = 30 * time.Second

// closeGroup closes g, once, and returns notes with groupLeftNote added if the group
// couldn't be deleted: a run never leaves its group behind without saying so.
func closeGroup(g closableGroup, notes []string, cl *config.Cluster, w io.Writer) []string {
	ctx, cancel := context.WithTimeout(context.Background(), groupCloseTimeout)
	defer cancel()
	if err := g.Close(ctx); err != nil {
		note := groupLeftNote(g.Name(), err, cl)
		fmt.Fprintln(w, note)
		return append(notes, note)
	}
	return notes
}

// lagGroups is the one place the sampled groups are listed: target.observeGroups, plus
// Understudy's own group when it is on.
func (e *engine) lagGroups() []string {
	groups := slices.Clone(e.cfg.Target.ObserveGroups)
	if g := ownGroup(e.cfg, e.r.RunID); g != "" {
		groups = append(groups, g)
	}
	return groups
}

// lagClient opens the understudy-lag admin client the lag samples go through (in mirror
// mode, each step's end offsets too). With no groups it opens nothing and returns nil.
func (e *engine) lagClient(groups []string) (*kadm.Client, error) {
	if len(groups) == 0 {
		return nil, nil
	}
	kc, err := kgo.NewClient(slices.Concat(e.conn, []kgo.Opt{kgo.ClientID("understudy-lag")})...)
	if err != nil {
		return nil, err
	}
	return kadm.NewClient(kc), nil
}

// lagSampler opens the admin client the lag samples go through and returns the function
// that takes one sample, and the one that closes the client. With no groups it returns a
// nil function.
func (e *engine) lagSampler(groups []string) (func(context.Context) map[string]lagSample, func(), error) {
	adm, err := e.lagClient(groups)
	if adm == nil {
		return nil, func() {}, err
	}
	return lagSampleFunc(adm.Lag, groups), adm.Close, nil
}

// lagCall is the one kadm call the sampler makes; tests give it a fake.
type lagCall func(ctx context.Context, groups ...string) (kadm.DescribedGroupLags, error)

// lagSampleFunc takes one sample of groups per call: one kadm call per group, all at once.
// kadm fails a whole call when any group or topic in it is unauthorized, so one call per
// group keeps each group's error its own. A failed call marks its group missing, with the
// error.
func lagSampleFunc(call lagCall, groups []string) func(context.Context) map[string]lagSample {
	return func(ctx context.Context) map[string]lagSample {
		samples := make([]lagSample, len(groups))
		var wg sync.WaitGroup
		for i, g := range groups {
			wg.Go(func() {
				l, err := call(ctx, g)
				if err != nil {
					samples[i] = lagSample{Lag: window.Value{Why: err.Error()}}
					return
				}
				samples[i] = lagSampleOf(l, g)
			})
		}
		wg.Wait()
		out := make(map[string]lagSample, len(groups))
		for i, g := range groups {
			out[g] = samples[i]
		}
		return out
	}
}

// sampleTick runs the tick's scrapes and, alongside them, its lag sample (nil lag: no
// groups), both under one scrapeTimeout, so the lag call doesn't push the grid.
func (e *engine) sampleTick(ctx context.Context, endpoints []string, lag func(context.Context) map[string]lagSample) ([]*scrape.Snapshot, map[string]lagSample) {
	var sample map[string]lagSample
	done := make(chan struct{})
	go func() {
		defer close(done)
		if lag == nil {
			return
		}
		lctx, cancel := context.WithTimeout(ctx, e.scrapeTimeout())
		defer cancel()
		sample = lag(lctx)
	}()
	snaps := e.scrapeAll(ctx, endpoints)
	<-done
	return snaps, sample
}
