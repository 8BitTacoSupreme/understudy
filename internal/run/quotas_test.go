package run

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
)

func quotaEntity(comps ...any) kadm.ClientQuotaEntity {
	var e kadm.ClientQuotaEntity
	for i := 0; i < len(comps); i += 2 {
		c := kadm.ClientQuotaEntityComponent{Type: comps[i].(string)}
		if s, ok := comps[i+1].(string); ok {
			c.Name = &s
		}
		e = append(e, c)
	}
	return e
}

func described(e kadm.ClientQuotaEntity, kv ...any) kadm.DescribedClientQuota {
	d := kadm.DescribedClientQuota{Entity: e}
	for i := 0; i < len(kv); i += 2 {
		d.Values = append(d.Values, kadm.ClientQuotaValue{Key: kv[i].(string), Value: kv[i+1].(float64)})
	}
	return d
}

func TestQuotasFor(t *testing.T) {
	both := map[string][]string{"understudy-replay": producerQuotaKeys, "understudy-observer": observerQuotaKeys}
	cases := []struct {
		name string
		qs   kadm.DescribedClientQuotas
		user string
		want []string
	}{
		{"named client-id", kadm.DescribedClientQuotas{described(quotaEntity("client-id", "understudy-replay"), "producer_byte_rate", 500000.0)},
			"", []string{"{client-id=understudy-replay} producer_byte_rate=500000"}},
		{"default client-id, both clients' keys", kadm.DescribedClientQuotas{described(quotaEntity("client-id", nil), "producer_byte_rate", 1e6, "consumer_byte_rate", 2e6)},
			"", []string{"{client-id=<default>} consumer_byte_rate=2000000", "{client-id=<default>} producer_byte_rate=1000000"}},
		{"other client-id", kadm.DescribedClientQuotas{described(quotaEntity("client-id", "other"), "producer_byte_rate", 1.0)}, "", nil},
		{"named user matches", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice"), "producer_byte_rate", 7.0)},
			"alice", []string{"{user=alice} producer_byte_rate=7"}},
		{"named user, not SASL", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice"), "producer_byte_rate", 7.0)}, "", nil},
		{"default user, not SASL", kadm.DescribedClientQuotas{described(quotaEntity("user", nil), "producer_byte_rate", 7.0)},
			"", []string{"{user=<default>} producer_byte_rate=7"}},
		{"user and observer client-id", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice", "client-id", "understudy-observer"), "consumer_byte_rate", 9.0)},
			"alice", []string{"{user=alice, client-id=understudy-observer} consumer_byte_rate=9"}},
		{"ip entity", kadm.DescribedClientQuotas{described(quotaEntity("ip", "10.0.0.1"), "producer_byte_rate", 1.0)}, "", nil},
		{"unrelated key", kadm.DescribedClientQuotas{described(quotaEntity("client-id", "understudy-replay"), "controller_mutation_rate", 1.0)}, "", nil},
		{"consumer key on the replay client only", kadm.DescribedClientQuotas{described(quotaEntity("client-id", "understudy-replay"), "consumer_byte_rate", 1.0)}, "", nil},
		{"request_percentage once", kadm.DescribedClientQuotas{described(quotaEntity("client-id", nil), "request_percentage", 50.0)},
			"", []string{"{client-id=<default>} request_percentage=50"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := quotasFor(c.qs, c.user, both); !slices.Equal(got, c.want) {
				t.Errorf("quotasFor = %q, want %q", got, c.want)
			}
		})
	}
}

func TestCheckQuotas(t *testing.T) {
	const passBoth = "no client quota applies to understudy-replay or understudy-observer"
	one := kadm.DescribedClientQuotas{described(quotaEntity("client-id", "understudy-replay"), "producer_byte_rate", 500000.0)}
	cases := []struct {
		name   string
		qs     kadm.DescribedClientQuotas
		err    error
		user   string
		mirror bool
		status string
		detail string
	}{
		{"describe fails", nil, errors.New("denied"), "", true, "warn", "cannot read client quotas: denied"},
		{"none", nil, nil, "", true, "pass", passBoth},
		{"none, as user", nil, nil, "alice", true, "pass", passBoth + " as user alice"},
		{"none, observe", nil, nil, "", false, "pass", "no client quota applies to understudy-observer"},
		{"none, observe, as user", nil, nil, "alice", false, "pass", "no client quota applies to understudy-observer as user alice"},
		{"observe ignores a producer quota", one, nil, "", false, "pass", "no client quota applies to understudy-observer"},
		{"observe: a consumer quota on the observer", kadm.DescribedClientQuotas{described(quotaEntity("client-id", "understudy-observer"), "consumer_byte_rate", 1e6)},
			nil, "", false, "warn",
			"client quotas apply to Understudy's clients, so a broker can throttle a step by policy: {client-id=understudy-observer} consumer_byte_rate=1000000"},
		{"observe: a producer quota on the default client-id", kadm.DescribedClientQuotas{described(quotaEntity("client-id", nil), "producer_byte_rate", 1e6)},
			nil, "", false, "pass", "no client quota applies to understudy-observer"},
		// Without a SASL user a named-user quota can't be matched: say so rather than pass.
		{"no SASL user, one user quota for our client", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice", "client-id", "understudy-replay"), "producer_byte_rate", 5e5)},
			nil, "", true, "warn",
			"cannot tell whether a user quota applies: Understudy connects without a SASL user, and the cluster has 1 user quota that would apply to its clients"},
		{"no SASL user, two user quotas for our clients", kadm.DescribedClientQuotas{
			described(quotaEntity("user", "alice", "client-id", "understudy-replay"), "producer_byte_rate", 5e5),
			described(quotaEntity("user", "bob"), "request_percentage", 10.0)},
			nil, "", true, "warn",
			"cannot tell whether a user quota applies: Understudy connects without a SASL user, and the cluster has 2 user quotas that would apply to its clients"},
		{"no SASL user, user quota for another client-id", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice", "client-id", "other"), "producer_byte_rate", 5e5)},
			nil, "", true, "pass", passBoth},
		{"no SASL user, user quota on an unrelated key", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice"), "controller_mutation_rate", 1.0)},
			nil, "", true, "pass", passBoth},
		{"no SASL user, user quota that also names an ip", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice", "ip", "10.0.0.1"), "producer_byte_rate", 5e5)},
			nil, "", true, "pass", passBoth},
		{"known user, someone else's user quota", kadm.DescribedClientQuotas{described(quotaEntity("user", "alice"), "producer_byte_rate", 5e5)},
			nil, "bob", true, "pass", passBoth + " as user bob"},
		{"one quota", one, nil, "", true, "warn",
			"client quotas apply to Understudy's clients, so a broker can throttle a step by policy: {client-id=understudy-replay} producer_byte_rate=500000"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := &engine{r: &Result{}, o: Options{Out: io.Discard}}
			e.checkQuotas(context.Background(), func(context.Context) (kadm.DescribedClientQuotas, error) { return c.qs, c.err }, c.user, c.mirror, false)
			want := []Check{{Name: "client quotas", Status: c.status, Detail: c.detail}}
			if got := e.r.Preflight.Checks; !slices.Equal(got, want) {
				t.Errorf("checks = %+v, want %+v", got, want)
			}
		})
	}
}

// With the own group on, its members' client id is checked too, for a consumer quota.
func TestCheckQuotasWithOwnGroup(t *testing.T) {
	cases := []struct {
		name   string
		qs     kadm.DescribedClientQuotas
		status string
		detail string
	}{
		{"none", nil, "pass", "no client quota applies to understudy-replay, understudy-observer or understudy-consumer"},
		{"a consumer quota on the group's members", kadm.DescribedClientQuotas{described(quotaEntity("client-id", "understudy-consumer"), "consumer_byte_rate", 150000.0)},
			"warn", "client quotas apply to Understudy's clients, so a broker can throttle a step by policy: {client-id=understudy-consumer} consumer_byte_rate=150000"},
		{"a producer quota on the group's members is no throttle", kadm.DescribedClientQuotas{described(quotaEntity("client-id", "understudy-consumer"), "producer_byte_rate", 150000.0)},
			"pass", "no client quota applies to understudy-replay, understudy-observer or understudy-consumer"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := &engine{r: &Result{}, o: Options{Out: io.Discard}}
			e.checkQuotas(context.Background(), func(context.Context) (kadm.DescribedClientQuotas, error) { return c.qs, nil }, "", true, true)
			want := []Check{{Name: "client quotas", Status: c.status, Detail: c.detail}}
			if got := e.r.Preflight.Checks; !slices.Equal(got, want) {
				t.Errorf("checks = %+v, want %+v", got, want)
			}
		})
	}
}
