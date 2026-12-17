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
	e.check("consumer group", "pass", "%s: %d %s will read %s, committing every %d ms; its READ ACL is proven when the session opens, before any load; deleting it when the run ends needs DELETE on understudy- groups",
		name, n, members, strings.Join(e.topics, ", "), *e.cfg.Target.Consumers.CommitIntervalMs)
}

// checkObservedGroups reads each target.observeGroups group once, read-only, and says
// whether its lag will be readable. It never fails a run: an unreadable group's lag reads
// unknown, with the reason. Each group is described alone: kadm fails a whole
// DescribeGroups call with *AuthError when any group in it is denied.
func (e *engine) checkObservedGroups(ctx context.Context,
	describe func(context.Context, ...string) (kadm.DescribedGroups, error),
	fetch func(context.Context, string) (kadm.OffsetResponses, error)) {
	for _, g := range e.cfg.Target.ObserveGroups {
		name := "observed group " + g
		described, err := describe(ctx, g)
		d := described[g]
		switch {
		case errors.Is(err, kerr.GroupAuthorizationFailed):
			e.check(name, "warn", "not authorized to describe it: Understudy needs DESCRIBE on group %s; its lag will read unknown", g)
			continue
		case err != nil:
			e.check(name, "warn", "cannot describe it: %v; its lag will read unknown", err)
			continue
		case d.Err != nil:
			e.check(name, "warn", "cannot describe it: %v; its lag will read unknown", d.Err)
			continue
		case d.State == "Dead":
			e.check(name, "warn", "doesn't exist on the target cluster; its lag will read unknown")
			continue
		}
		// Only a partition with no error counts. With none, the fetch's error, or else the
		// first partition's, says why.
		offsets, err := fetch(ctx, g)
		k := 0
		for _, o := range offsets.Sorted() {
			switch {
			case o.Err == nil:
				k++
			case err == nil:
				err = o.Err
			}
		}
		switch {
		case k == 0 && err != nil:
			e.check(name, "warn", "cannot read its committed offsets: %v; its lag will read unknown", err)
		case k == 0:
			e.check(name, "warn", "has no committed offsets; its lag will read unknown")
		default:
			e.check(name, "pass", "%s, %d members, commits on %d partitions; reported, never judged", d.State, len(d.Members), k)
		}
	}
}
