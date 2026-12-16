package run

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// lagSample is one group at one tick: the committed lag summed over its partitions, and
// the partitions' end offsets summed (the judge reads the landed rate from them).
type lagSample struct {
	Lag window.Value
	End int64
}

// lagSamples turns one kadm.Lag answer into a sample per group in groups. A group that
// can't be read gets a missing Lag, with the reason.
func lagSamples(l kadm.DescribedGroupLags, groups []string) map[string]lagSample {
	out := make(map[string]lagSample, len(groups))
	for _, g := range groups {
		out[g] = lagSampleOf(l, g)
	}
	return out
}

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
	var lag, end int64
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
			n++
		}
	}
	if n == 0 {
		return lagSample{Lag: window.Value{Why: "the group has no committed offsets"}}
	}
	return lagSample{Lag: window.Value{V: float64(lag), OK: true}, End: end}
}

// lagGroups is the one place the sampled groups are listed: target.observeGroups now,
// plus Understudy's own group once it exists.
func (e *engine) lagGroups() []string {
	return slices.Clone(e.cfg.Target.ObserveGroups)
}

// lagSampler opens the admin client the lag samples go through and returns the function
// that takes one sample, and the one that closes the client. With no groups it returns a
// nil function. A failed call marks every group missing, with the error.
func (e *engine) lagSampler(groups []string) (func(context.Context) map[string]lagSample, func(), error) {
	if len(groups) == 0 {
		return nil, func() {}, nil
	}
	kc, err := kgo.NewClient(slices.Concat(e.conn, []kgo.Opt{kgo.ClientID("understudy-lag")})...)
	if err != nil {
		return nil, nil, err
	}
	adm := kadm.NewClient(kc)
	return lagSampleFunc(adm.Lag, groups), kc.Close, nil
}

// lagCall is the one kadm call the sampler makes; tests give it a fake.
type lagCall func(ctx context.Context, groups ...string) (kadm.DescribedGroupLags, error)

// lagSampleFunc takes one sample of groups per call. A failed call marks every group
// missing, with the error.
func lagSampleFunc(call lagCall, groups []string) func(context.Context) map[string]lagSample {
	return func(ctx context.Context) map[string]lagSample {
		l, err := call(ctx, groups...)
		if err != nil {
			out := make(map[string]lagSample, len(groups))
			for _, g := range groups {
				out[g] = lagSample{Lag: window.Value{Why: err.Error()}}
			}
			return out
		}
		return lagSamples(l, groups)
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
