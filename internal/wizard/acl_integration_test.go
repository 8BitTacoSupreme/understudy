//go:build integration

package wizard

// Against a throwaway broker that enforces ACLs, which neither lab does: SASL_PLAINTEXT with PLAIN, admin
// as a super user, and a user understudy without any ACL. Skipped unless UNDERSTUDY_IT_ACL_BOOTSTRAP names it.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// grant gives User:understudy ops, on one kind of resource, until the test ends.
func grant(t *testing.T, ctx context.Context, adm *kadm.Client, on *kadm.ACLBuilder, ops ...kadm.ACLOperation) {
	t.Helper()
	acls := on.Allow("User:understudy").AllowHosts("*").Operations(ops...)
	created, err := adm.CreateACLs(ctx, acls)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		deleted := 0
		results, err := adm.DeleteACLs(cctx, acls)
		for _, r := range results {
			err = errors.Join(err, r.Err)
			deleted += len(r.Deleted)
		}
		if err != nil || deleted != len(created) {
			t.Errorf("cleanup: %d of %d ACLs deleted: %v", deleted, len(created), err)
		}
	})
	for _, r := range created {
		if r.Err != nil {
			t.Fatalf("ACL on %s: %v", r.Name, r.Err)
		}
	}
	for { // the broker hears of them a little after the controller
		described, seen := 0, kadm.DescribeACLsResults(nil)
		if seen, err = adm.DescribeACLs(ctx, acls); err != nil {
			t.Fatal(err)
		}
		for _, r := range seen {
			described += len(r.Described)
		}
		if described == len(created) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// What a broker hides from a user, and what init makes of it. src holds oneAhead's false peaks, and noread
// the same rate all along. The user may READ src and dst, DESCRIBE noread, and doesn't see hidden.
func TestACLInit(t *testing.T) {
	const passwordEnv, adminEnv = "UNDERSTUDY_IT_ACL_PASSWORD", "UNDERSTUDY_IT_ACL_ADMIN_PASSWORD"
	boot := os.Getenv("UNDERSTUDY_IT_ACL_BOOTSTRAP")
	if boot == "" {
		t.Skip("UNDERSTUDY_IT_ACL_BOOTSTRAP is not set: this test needs a throwaway broker that enforces ACLs")
	}
	if os.Getenv(passwordEnv) == "" || os.Getenv(adminEnv) == "" {
		t.Fatalf("%s or %s is not set", passwordEnv, adminEnv)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn := connection{bootstrap: boot, protocol: "SASL_PLAINTEXT", mechanism: "PLAIN", user: "admin", passwordEnv: adminEnv}
	cl := liveClient(t, conn)
	adm := kadm.NewClient(cl)
	now := time.Now().UTC()
	peak := now.Truncate(bucket).Add(-2 * time.Hour)
	at := minutes(peak)
	name := func(what string) string {
		return "understudy-it-init-acl-" + what + "-" + strconv.FormatInt(now.UnixNano(), 36)
	}
	src, dst, noread, hidden, none := name("src"), name("dst"), name("noread"), name("hidden"), name("none")
	liveTopics(t, ctx, cl, map[string]int32{src: 1, dst: 1, noread: 1, hidden: 1})
	plant(t, ctx, cl, src, 1, peak, true, oneAhead)
	plant(t, ctx, cl, noread, 1, peak, false, []traffic{{-30, 100, 1}})
	plant(t, ctx, cl, hidden, 1, peak, false, []traffic{{-30, 0, 1}}) // so that nothing but the ACLs is in the way
	topics := func(names ...string) *kadm.ACLBuilder {
		return kadm.NewACLs().Topics(names...).ResourcePatternType(kadm.ACLPatternLiteral)
	}
	grant(t, ctx, adm, topics(src, dst), kadm.OpRead)
	grant(t, ctx, adm, topics(noread), kadm.OpDescribe)

	conn.user, conn.passwordEnv = "understudy", passwordEnv
	c, err := dial(ctx, conn.cluster(), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()

	t.Run("what the broker answers", func(t *testing.T) {
		if seen := slices.Sorted(maps.Keys(c.topics)); !slices.Equal(seen, []string{dst, noread, src}) {
			t.Errorf("the user sees %q, want src, dst and noread", seen)
		}
		for topic, want := range map[string][]kadm.ACLOperation{src: {kadm.OpRead, kadm.OpDescribe}, noread: {kadm.OpDescribe}} {
			ops, err := c.rights(ctx, topic)
			slices.Sort(ops)
			if err != nil || !slices.Equal(ops, want) {
				t.Errorf("rights to %s: %v, %v; want %v", topic, ops, err, want)
			}
		}
		// The same for a topic that exists as for one that doesn't.
		for _, topic := range []string{hidden, none} {
			if ops, err := c.rights(ctx, topic); len(ops) > 0 || !errors.Is(err, kerr.TopicAuthorizationFailed) {
				t.Errorf("rights to %s: %v, %v; want %v", topic, ops, err, kerr.TopicAuthorizationFailed)
			}
		}
		if configs, err := c.configs(ctx, src); len(configs) > 0 || !errors.Is(err, kerr.TopicAuthorizationFailed) {
			t.Errorf("configs: %d values, %v; want %v", len(configs), err, kerr.TopicAuthorizationFailed)
		}
		if may, err := c.groups(ctx); may || err != nil {
			t.Errorf("groups: %t, %v; want a no", may, err)
		}
		if sizes := c.sizes(ctx, src); len(sizes) > 0 { // that needs DESCRIBE on the cluster
			t.Errorf("the logs' sizes are %v, want none", sizes)
		}
		some := map[int32]replay.Range{0: {Start: 0, End: 10}}
		if first, err := c.firstRecords(ctx, replay.Ranges{src: some}); err != nil || len(first[part{src, 0}]) != 10 {
			t.Errorf("src's first records: %d, %v; want 10", len(first[part{src, 0}]), err)
		}
		for _, rs := range []replay.Ranges{{noread: some}, {src: some, noread: some}} {
			if first, err := c.firstRecords(ctx, rs); !errors.Is(err, kerr.TopicAuthorizationFailed) {
				t.Errorf("the first records of %d topics: %v, %v; want %v", len(rs), first, err, kerr.TopicAuthorizationFailed)
			}
		}
	})

	// The answers up to question 14. The rest is the topics, their targets, the lookback, no endpoint and a name.
	login := []string{boot, "SASL_PLAINTEXT", "PLAIN", "understudy", passwordEnv, c.id, "no", "acl", ""}
	asUser := func(t *testing.T, o Options, topics ...string) initRun {
		t.Helper()
		o.Now = func() time.Time { return now }
		return liveInit(t, ctx, o, passwordEnv, slices.Concat(login, topics, []string{"1", "", "acl"})...)
	}
	lacks := func(op, topic string) string { return fmt.Sprintf("give the user %s on topic %q", op, topic) }
	create := fmt.Sprintf("create %q, which doesn't exist or which your user may not see: kafka-topics --bootstrap-server %s --create --topic %s"+
		" --partitions 1 --replication-factor 1 --command-config client.properties", hidden, boot, hidden)
	const groups = "give the user READ on consumer groups that start with understudy-"
	const metrics = "give metrics.prometheus the brokers' endpoints: validate refuses the file until then"
	const unknown = "How long it stays readable is unknown: the topics' configs can't be read."
	unchecked := fmt.Sprintf("without READ on %q, init can't check that topic for records stamped ahead", noread)
	refused := func(topics ...string) (lines string) {
		for _, topic := range topics {
			lines += fmt.Sprintf("The configs of topic %q can't be read: %v\n", topic, kerr.TopicAuthorizationFailed)
		}
		return lines
	}
	notesOfSrc := func(readable string) []string {
		return append([]string{
			"The window is " + at(0) + " to " + at(20) + ": 2,400 records, 2.0/s on average.",
			"It is the busiest 20 min by number of records from " + at(-30) + " to " + at(120) + ", apart from what is passed over below.",
			"Its busiest 5 min average 2.0/s. The median 20 min of that range average 1.0/s.",
			readable,
		}, passedOver(peak, src)...)
	}
	notesOfBoth := slices.Concat([]string{
		"The window is " + at(0) + " to " + at(20) + ": 3,600 records, 3.0/s on average.",
		fmt.Sprintf("%q: 1,200 records; %q: 2,400 records.", noread, src),
		"It is the busiest 20 min by number of records from " + at(-30) + " to " + at(120) + ", apart from what is passed over below.",
		"Its busiest 5 min average 3.0/s. The median 20 min of that range average 2.0/s.",
		unknown,
	}, passedOver(peak, src), []string{unchecked})
	// An older broker doesn't say what a user may do. The refusal comes when the first records are read.
	silent := func(ctx context.Context, cl *config.Cluster, getenv func(string) string) (*cluster, error) {
		c, err := dial(ctx, cl, getenv)
		if err == nil {
			c.rights = func(context.Context, string) ([]kadm.ACLOperation, error) { return nil, nil }
		}
		return c, err
	}

	for _, tc := range []struct {
		name     string
		o        Options
		topics   []string // the answers to questions 15 and 16
		from, to int
		notes    []string
		todo     []string
		errs     string
	}{
		{"no WRITE", Options{}, []string{src, dst}, 0, 20, notesOfSrc(unknown), []string{lacks("WRITE", dst), groups, metrics}, refused(src)},
		{"a hidden target", Options{}, []string{src, hidden}, 0, 20, notesOfSrc(unknown), []string{create, groups, metrics}, refused(src)},
		{"no READ", Options{}, []string{noread, dst}, 80, 100, []string{
			"The window is " + at(80) + " to " + at(100) + ": 1,200 records, 1.0/s on average.",
			"The number of records a second from " + at(-30) + " to " + at(120) + " is flat, so any busy 20 min would do. This is the newest one.",
			"Its busiest 5 min average 1.0/s. The median 20 min of that range average 1.0/s.",
			unknown,
			unchecked,
			fmt.Sprintf("%q: 1 partition has records in this window and none after it. If a transaction marker ends it, a run can't finish it.", noread),
		}, []string{lacks("READ", noread), lacks("WRITE", dst), groups, metrics}, refused(noread)},
		{"no READ on one, and a false peak on the other", Options{}, []string{src + "," + noread, dst, hidden}, 0, 20, notesOfBoth,
			[]string{lacks("READ", noread), lacks("WRITE", dst), create, groups, metrics}, refused(src, noread)},
		{"the same, found out", Options{connect: silent}, []string{src + "," + noread, dst, hidden}, 0, 20, notesOfBoth,
			[]string{create, groups, lacks("READ", noread), metrics}, refused(src, noread)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := asUser(t, tc.o, tc.topics...)
			if r.code != 1 || r.errs.String() != tc.errs || !slices.Equal(r.todos(), tc.todo) {
				t.Errorf("exit %d, stderr\n%sto do\n%s\nwant 1,\n%sand\n%s", r.code, r.errs, strings.Join(r.todos(), "\n"), tc.errs, strings.Join(tc.todo, "\n"))
			}
			r.found(t, at(tc.from), at(tc.to), tc.notes...)
		})
	}

	t.Run("a hidden source", func(t *testing.T) {
		for _, topic := range []string{hidden, none} {
			want := fmt.Sprintf("understudy init: the topics to replay: no topic %q is visible to this user\nnothing written\n", topic)
			if r := asUser(t, Options{}, topic); r.code != 1 || r.errs.String() != want || r.file != "" {
				t.Errorf("exit %d, stderr %q, a file of %d bytes; want 1, %q and no file", r.code, r.errs, len(r.file), want)
			}
		}
	})

	grant(t, ctx, adm, topics(dst), kadm.OpWrite)
	grant(t, ctx, adm, topics(src), kadm.OpDescribeConfigs)
	grant(t, ctx, adm, kadm.NewACLs().Groups(config.OwnGroupPrefix).ResourcePatternType(kadm.ACLPatternPrefixed), kadm.OpRead)
	t.Run("every right", func(t *testing.T) {
		r := asUser(t, Options{}, src, dst)
		if r.code != 1 || r.errs.Len() > 0 || !slices.Equal(r.todos(), []string{metrics}) {
			t.Errorf("exit %d, stderr %q, to do\n%s\nwant 1, nothing, and only the endpoints", r.code, r.errs, strings.Join(r.todos(), "\n"))
		}
		r.found(t, at(0), at(20), notesOfSrc("Readable until about "+at(7*24*60)+", when retention reaches its start.")...)
	})
}
