package run

import (
	"context"
	"errors"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// checkOwnGroup reports whether Understudy's own consumer group will run, and what it
// will read. Mirror mode only. The READ ACL can't be known here: the session proves it
// when it opens, before any load.
func (e *engine) checkOwnGroup() {
	name := ownGroup(e.cfg, e.r.RunID)
	if name == "" {
		e.check("consumer group", "pass", "off (target.consumers.members: 0): no group is made, and consumer lag isn't judged")
		return
	}
	n := *e.cfg.Target.Consumers.Members
	members := "members"
	if n == 1 {
		members = "member"
	}
	e.check("consumer group", "pass", "%s: %d %s will read %s, committing every %d ms; its READ ACL is proven when the session opens, before any load",
		name, n, members, strings.Join(e.topics, ", "), *e.cfg.Target.Consumers.CommitIntervalMs)
}

// checkObservedGroups reads each target.observeGroups group once, read-only, and says
// whether its lag will be readable. It never fails a run: an unreadable group's lag reads
// unknown, with the reason.
func (e *engine) checkObservedGroups(ctx context.Context,
	describe func(context.Context, ...string) (kadm.DescribedGroups, error),
	fetch func(context.Context, string) (kadm.OffsetResponses, error)) {
	groups := e.cfg.Target.ObserveGroups
	if len(groups) == 0 {
		return
	}
	described, err := describe(ctx, groups...)
	for _, g := range groups {
		name := "observed group " + g
		if err != nil {
			e.check(name, "warn", "cannot describe it: %v; its lag will read unknown", err)
			continue
		}
		d := described[g]
		switch {
		case errors.Is(d.Err, kerr.GroupAuthorizationFailed):
			e.check(name, "warn", "not authorized to describe it: Understudy needs DESCRIBE on group %s; its lag will read unknown", g)
			continue
		case d.Err != nil:
			e.check(name, "warn", "cannot describe it: %v; its lag will read unknown", d.Err)
			continue
		case d.State == "Dead":
			e.check(name, "warn", "doesn't exist on the target cluster; its lag will read unknown")
			continue
		}
		offsets, err := fetch(ctx, g)
		if err != nil {
			e.check(name, "warn", "cannot read its committed offsets: %v; its lag will read unknown", err)
			continue
		}
		k := 0
		for _, parts := range offsets {
			k += len(parts)
		}
		if k == 0 {
			e.check(name, "warn", "has no committed offsets; its lag will read unknown")
			continue
		}
		e.check(name, "pass", "%s, %d members, commits on %d partitions; reported, never judged", d.State, len(d.Members), k)
	}
}
