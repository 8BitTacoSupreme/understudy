package run

import (
	"context"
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

// quotaApplies reports whether every component of the entity matches this connection.
// An ip entity is skipped: Understudy can't tell which address the broker sees.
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
	describe func(context.Context) (kadm.DescribedClientQuotas, error), user string, mirror bool) {
	clients := map[string][]string{consume.ClientID: observerQuotaKeys}
	names := consume.ClientID
	if mirror {
		clients[replay.ClientID] = producerQuotaKeys
		names = replay.ClientID + " or " + consume.ClientID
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
	suffix := ""
	if user != "" {
		suffix = " as user " + user
	}
	e.check("client quotas", "pass", "no client quota applies to %s%s", names, suffix)
}
