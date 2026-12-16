package run

import (
	"context"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// The quota keys that can throttle each client: what it sends, or reads, and the share of
// a broker's request threads either may take.
var producerQuotaKeys = []string{"producer_byte_rate", "request_percentage"}
var observerQuotaKeys = []string{"consumer_byte_rate", "request_percentage"}

// quotasFor lists, sorted and one per entity and key, the quotas in qs that apply to
// any client in clients (client-id -> keys), connecting as user ("" when not SASL).
func quotasFor(qs kadm.DescribedClientQuotas, user string, clients map[string][]string) []string {
	seen := map[string]bool{}
	for _, q := range qs {
		for clientID, keys := range clients {
			if !quotaApplies(q.Entity, user, clientID) {
				continue
			}
			for _, v := range q.Values {
				for _, k := range keys {
					if v.Key == k {
						seen[q.Entity.String()+" "+k+"="+strconv.FormatFloat(v.Value, 'f', -1, 64)] = true
					}
				}
			}
		}
	}
	var lines []string
	for l := range seen {
		lines = append(lines, l)
	}
	sort.Strings(lines)
	return lines
}

// userQuotasUnmatched counts the entities that name a user and would apply to one of
// clients if that user were ours: no other component rules them out, and one value's key
// is one the client's quotas use. It is what Understudy can't check without a SASL user.
func userQuotasUnmatched(qs kadm.DescribedClientQuotas, clients map[string][]string) int {
	n := 0
	for _, q := range qs {
		named := ""
		for _, c := range q.Entity {
			if c.Type == "user" && c.Name != nil {
				named = *c.Name
			}
		}
		if named == "" {
			continue
		}
		// Match as the entity's own user: only the other components can rule it out.
		for clientID, keys := range clients {
			if quotaApplies(q.Entity, named, clientID) && hasKey(q, keys) {
				n++
				break
			}
		}
	}
	return n
}

func hasKey(q kadm.DescribedClientQuota, keys []string) bool {
	for _, v := range q.Values {
		if slices.Contains(keys, v.Key) {
			return true
		}
	}
	return false
}

// quotaApplies reports whether every component of the entity matches this connection.
// Any component type other than client-id and user (an ip, say) is skipped: Understudy
// can't tell which address the broker sees.
func quotaApplies(entity kadm.ClientQuotaEntity, user, clientID string) bool {
	for _, c := range entity {
		switch c.Type {
		case "client-id":
			if c.Name != nil && *c.Name != clientID {
				return false
			}
		case "user":
			// A named user only matches a SASL connection as that user.
			if c.Name != nil && (user == "" || *c.Name != user) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// checkQuotas warns when a client quota applies to Understudy's clients on the target
// cluster: a broker then throttles a step by policy, and the ladder reports a lower
// capacity than the hardware has. It only reads.
func (e *engine) checkQuotas(ctx context.Context,
	describe func(context.Context) (kadm.DescribedClientQuotas, error), user string, mirror, group bool) {
	clients := map[string][]string{consume.ClientID: observerQuotaKeys}
	names := consume.ClientID
	if mirror {
		clients[replay.ClientID] = producerQuotaKeys
		names = replay.ClientID + " or " + consume.ClientID
		if group {
			// The group's members read, so a consumer quota throttles them.
			clients[replay.GroupClientID] = observerQuotaKeys
			names = replay.ClientID + ", " + consume.ClientID + " or " + replay.GroupClientID
		}
	}
	qs, err := describe(ctx)
	if err != nil {
		e.check("client quotas", "warn", "cannot read client quotas: %v", err)
		return
	}
	if lines := quotasFor(qs, user, clients); len(lines) > 0 {
		e.check("client quotas", "warn", "client quotas apply to Understudy's clients, so a broker can throttle a step by policy: %s", strings.Join(lines, "; "))
		return
	}
	// Without a SASL user a named-user quota can't be matched: that is an unanswered
	// question, not a pass.
	if n := userQuotasUnmatched(qs, clients); user == "" && n > 0 {
		quotas := "user quotas"
		if n == 1 {
			quotas = "user quota"
		}
		e.check("client quotas", "warn", "cannot tell whether a user quota applies: Understudy connects without a SASL user, and the cluster has %d %s that would apply to its clients", n, quotas)
		return
	}
	suffix := ""
	if user != "" {
		suffix = " as user " + user
	}
	e.check("client quotas", "pass", "no client quota applies to %s%s", names, suffix)
}
