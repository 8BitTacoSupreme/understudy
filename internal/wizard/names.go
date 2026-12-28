package wizard

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
)

// proof matches the topics that only MirrorMaker 2 makes, on the cluster it writes to, and captures
// the source cluster's alias. A.heartbeats proves nothing (a team's own topic can have that name),
// and neither does the offset-syncs topic, which by default sits on the source side.
var proof = regexp.MustCompile(`^(?:mm2-(?:offsets|status|configs)\.(.+)|(.+)\.checkpoints)\.internal$`)

// aliases is the MirrorMaker 2 source clusters that the topics' names prove.
func aliases(topics []string) []string {
	var as []string
	for _, t := range topics {
		if m := proof.FindStringSubmatch(t); m != nil {
			as = append(as, m[1]+m[2]) // one of the two is empty
		}
	}
	// The longest first: with a and a.b both proven, a.b.orders comes from a.b.
	slices.SortFunc(as, func(x, y string) int { return cmp.Or(len(y)-len(x), strings.Compare(x, y)) })
	return slices.Compact(as)
}

// ownTopic reports a topic that MirrorMaker 2 keeps for itself.
func ownTopic(as []string, topic string) bool {
	if proof.MatchString(topic) || strings.HasPrefix(topic, "mm2-offset-syncs.") && strings.HasSuffix(topic, ".internal") {
		return true
	}
	a, ok := strings.CutSuffix(topic, ".heartbeats")
	return ok && slices.Contains(as, a)
}

// mirrorOf is the source cluster and topic that a topic's name says it is a mirror of.
func mirrorOf(as []string, topic string) (alias, original string, ok bool) {
	if ownTopic(as, topic) {
		return "", "", false
	}
	for _, a := range as {
		if rest, found := strings.CutPrefix(topic, a+"."); found && rest != "" {
			return a, rest, true
		}
	}
	return "", "", false
}
