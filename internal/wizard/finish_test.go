package wizard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

const (
	askTopics = "Topics to replay, by exact name, comma-separated, or part of a name to search"
	askTarget = "The topic to replay orders into"
	askPeak   = "Where to look for the peak: days back (1 to 31), a day (2026-11-30, UTC) or its start (2026-11-30T21:00:00Z) [7]"
)

// connected is a wizard after question 9, on c over PLAINTEXT, at noon and a quarter of a second.
// answers are to question 15 and on. What it said before that is gone.
func connected(t *testing.T, terminal bool, c *cluster, answers ...string) (w *wizard, out, errs *bytes.Buffer) {
	t.Helper()
	w, out, errs = script(t, Options{Terminal: terminal, connect: connectTo(c), Now: func() time.Time { return noon.Add(250 * time.Millisecond) }},
		append([]string{"b1:9092,b2:9092", "PLAINTEXT", "MkU3"}, answers...)...)
	if err := w.connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	return w, out, errs
}

// through asks question 15 and on, up to last.
func through(w *wizard, last int) error {
	for i, ask := range []func(context.Context) error{w.askTopics, w.askTargets, w.askPeak} {
		if 15+i > last {
			break
		}
		if err := ask(context.Background()); err != nil {
			return err
		}
	}
	return nil
}

// bytesPointerWords is what init says last about a window that it chose among others, word for word.
const bytesPointerWords = "If your records differ in size, the busiest 20 min by bytes can be another window: " +
	"look at your brokers' bytes-in graph, and change from and to in the file to test that one."

// afterReadable is what the window's notes say after the line on how long it stays readable, without
// the pointer to the bytes-in graph. It fails when a note isn't on the screen, or not a comment in the
// file; when a search's last note isn't the pointer; and when a start that the user typed gets a word
// on what was searched.
func afterReadable(t *testing.T, w *wizard, out *bytes.Buffer) []string {
	t.Helper()
	file, err := render(w.page)
	if err != nil {
		t.Fatalf("the file: %v", err)
	}
	for _, note := range w.page.WindowNotes {
		if !strings.Contains(out.String(), "\n"+note+"\n") {
			t.Errorf("not on the screen: %s", note)
		}
		if !strings.Contains(string(file), "\n    # "+note+"\n") {
			t.Errorf("not in the file: %s", note)
		}
	}
	notes := w.page.WindowNotes
	if len(notes) == 0 {
		t.Fatal("no notes on the window")
	}
	if strings.HasPrefix(notes[0], "The window you asked for ") {
		for _, note := range notes {
			if strings.Contains(note, "by number of records") || strings.Contains(note, "bytes-in") {
				t.Errorf("nothing was searched, but a note says: %s", note)
			}
		}
	} else if last := len(notes) - 1; notes[last] != bytesPointerWords {
		t.Errorf("the last note is %q, want the pointer to the bytes-in graph", notes[last])
	} else {
		notes = notes[:last]
	}
	i := slices.IndexFunc(notes, func(note string) bool { return strings.HasPrefix(note, "Readable until about ") })
	if i < 0 {
		t.Fatalf("notes %q, want a window that is readable until some time", notes)
	}
	return notes[i+1:]
}

func one(stamps ...time.Time) fakeLog { return fakeLog{stamps} }

func TestTopicQuestion(t *testing.T) {
	record := one(noon.Add(-time.Hour))
	logs := map[string]fakeLog{"orders": {{noon.Add(-time.Hour)}, {noon.Add(-2 * time.Hour)}}, "payments": record, "empty": {nil, nil},
		"_schemas": record, "secret": record, "mm2-offset-syncs.ord.internal": record, "east.checkpoints.internal": record, "east.Ledger": record}
	cl := func() *cluster {
		c := clusterOf(logs)
		c.topics["secret"] = topic{partitions: 1, rf: 1, internal: true}
		return c
	}

	// A bad answer: asked again on a terminal, the end through a pipe.
	broken := func(first func(kadm.ListedOffsets) error) func() *cluster { // the first answer is changed
		return func() *cluster {
			c := cl()
			works := c.offsetsAt
			c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
				c.offsetsAt = works
				l, _ := works(ctx, ms, topics...)
				return l, first(l)
			}
			return c
		}
	}
	down := kadm.ListedOffset{Topic: "orders", Partition: 1, Err: kerr.LeaderNotAvailable}
	for _, tc := range []struct {
		answer, reason string
		c              func() *cluster
	}{
		{"orders,nope", `no topic "nope" is visible to this user`, cl},
		{"orders,Payments", `no topic "Payments" is visible to this user`, cl},
		{"orders,", `no topic "" is visible to this user`, cl},
		{"_schemas", `"_schemas" is an internal topic`, cl},
		{"secret", `"secret" is an internal topic`, cl},
		{"east.checkpoints.internal", `"east.checkpoints.internal" is an internal topic`, cl},
		{"orders, payments ,orders", `"orders" is named twice`, cl},
		{"orders,empty", `"empty" holds no record`, cl},
		{"orders", "offsets of the oldest records: no answer for orders[1]",
			broken(func(l kadm.ListedOffsets) error { delete(l["orders"], 1); return nil })},
		{"orders", "offsets of the oldest records: orders[1]: " + down.Err.Error(),
			broken(func(l kadm.ListedOffsets) error { l["orders"][1] = down; return nil })},
		{"orders", "offsets of the oldest records: orders[0]: " + down.Err.Error(),
			broken(func(l kadm.ListedOffsets) error { l["orders"] = map[int32]kadm.ListedOffset{-1: down}; return nil })},
		{"orders", "offsets of the oldest records: boom", broken(func(kadm.ListedOffsets) error { return errors.New("boom") })},
	} {
		w, out, errs := connected(t, true, tc.c(), tc.answer, "orders")
		if err := through(w, 15); err != nil || errs.String() != tc.reason+"\n" || !slices.Equal(w.sources, []string{"orders"}) {
			t.Errorf("%s on a terminal: took %q, %v, stderr %q; want %q, then orders", tc.answer, w.sources, err, errs, tc.reason)
		}
		if n := strings.Count(out.String(), askTopics+": "); n != 2 {
			t.Errorf("%s on a terminal: asked %d times, want 2", tc.answer, n)
		}
		w, out, _ = connected(t, false, tc.c(), tc.answer, "orders")
		if err := through(w, 15); message(err) != "the topics to replay: "+tc.reason || !slices.Equal(prompts(out), []string{askTopics}) {
			t.Errorf("%s through a pipe: %v after %q, want %q", tc.answer, err, prompts(out), tc.reason)
		}
	}
	w, out, _ := connected(t, false, cl(), "nope", "orders")
	if err := through(w, 15); message(err) != `the topics to replay: no topic "nope" is visible to this user` {
		t.Errorf("a name that isn't there, through a pipe: %v, stdout %q", err, out)
	}

	// What is taken, and what init says about it.
	w, out, errs := connected(t, false, cl(), " orders ,east.Ledger")
	err := through(w, 15)
	want := askTopics + ": \n  orders  2 partitions, RF 3, not checked for Cluster Linking\n" +
		`  east.Ledger  1 partition, RF 3, a likely mirror of "Ledger" from "east" (MirrorMaker 2)` + "\n"
	if err != nil || out.String() != want || errs.Len() != 0 || len(w.todo) != 0 {
		t.Errorf("two topics: %v, stdout %q, stderr %q, to do %q; want %q", err, out, errs, w.todo, want)
	}
	if want := []topicPair{{Name: "orders", Note: "not checked for Cluster Linking"},
		{Name: "east.Ledger", Note: `a likely mirror of "Ledger" from "east" (MirrorMaker 2)`}}; !slices.Equal(w.page.Topics, want) {
		t.Errorf("two topics: the file gets %q, want %q", w.page.Topics, want)
	}

	// With a REST list, both lines say what it says.
	w, out, _ = connected(t, false, cl(), "orders,payments")
	w.links = &links{mirrors: map[string]mirror{"orders": {"dr", "orders", "ACTIVE"}}}
	err = through(w, 15)
	want = askTopics + ": \n" + `  orders  2 partitions, RF 3, a mirror of "orders" over link "dr" (ACTIVE)` + "\n" +
		"  payments  1 partition, RF 3, not listed as a mirror\n"
	if err != nil || out.String() != want {
		t.Errorf("with a REST list: %v, stdout %q; want %q", err, out, want)
	}
	if want := []topicPair{{Name: "orders", Note: `a mirror of "orders" over link "dr" (ACTIVE)`},
		{Name: "payments", Note: "not listed as a mirror"}}; !slices.Equal(w.page.Topics, want) {
		t.Errorf("with a REST list: the file gets %q, want %q", w.page.Topics, want)
	}
}

func TestTopicSearch(t *testing.T) {
	record := one(noon.Add(-time.Hour))
	logs := map[string]fakeLog{"payments": record, "_ord": record, "mm2-offset-syncs.ord.internal": record, "secret-ord": record}
	for i := range 25 {
		logs[fmt.Sprintf("ord-%02d", i)] = record
	}
	var exactly []string
	for i := range 20 {
		exactly = append(exactly, fmt.Sprintf("z-%02d", i))
		logs[exactly[i]] = record
	}
	c := clusterOf(logs)
	c.topics["secret-ord"] = topic{partitions: 1, rf: 1, internal: true}
	list := func(names ...string) string {
		s := ""
		for _, name := range names {
			s += "  " + name + "  1 partition, RF 3, not checked for Cluster Linking\n"
		}
		return s
	}
	twenty := slices.Sorted(maps.Keys(logs))[2:22] // after _ord and mm2-offset-syncs
	for _, tc := range []struct{ part, want string }{
		{"ORD", list(twenty...) + "25 topics match. These are the first 20: type more of the name\n"},
		{"z-", list(exactly...) + "20 topics match\n"},
		{"d-1", list("ord-10", "ord-11", "ord-12", "ord-13", "ord-14", "ord-15", "ord-16", "ord-17", "ord-18", "ord-19") + "10 topics match\n"},
		{"ay", list("payments") + "1 topic matches\n"},
		{"xyz", `no topic visible to this user has "xyz" in its name` + "\n"},
		{"_or", `no topic visible to this user has "_or" in its name, apart from internal ones` + "\n"},
	} {
		w, out, errs := connected(t, true, c, tc.part, "ord-07")
		err := through(w, 15)
		if want := askTopics + ": " + tc.want + askTopics + ": " + list("ord-07"); err != nil || out.String() != want || errs.Len() != 0 {
			t.Errorf("%s: %v, stderr %q, stdout\n%s\nwant\n%s", tc.part, err, errs, out, want)
		}
		if !slices.Equal(w.sources, []string{"ord-07"}) {
			t.Errorf("%s, then ord-07: took %q", tc.part, w.sources)
		}
	}
}

// With an alias proven and no topic under it, the mirrors have other names.
func TestMirrorsUnderTheirOwnNames(t *testing.T) {
	record := one(noon.Add(-time.Hour))
	w, out, _ := connected(t, false, clusterOf(map[string]fakeLog{"orders": record, "east.checkpoints.internal": record, "east.heartbeats": record,
		"west.checkpoints.internal": record, "west.orders": record}), "orders")
	err := through(w, 15)
	before, _, _ := strings.Cut(out.String(), askTopics)
	if want := `MirrorMaker 2 copies from "east" to this cluster, but no topic is named east.…: its mirrors may keep their original names` + "\n"; err != nil || before != want {
		t.Errorf("before question 15: %q, %v; want %q", before, err, want)
	}
}

func TestReplayTargets(t *testing.T) {
	record := one(noon.Add(-time.Hour))
	six := fakeLog{record[0], nil, nil, nil, nil, nil}
	logs := map[string]fakeLog{"orders": six, "payments": record, "bench.orders": make(fakeLog, 6), "bench.small": {nil}, "bench.used": six,
		"secret": record, "_schemas": record, "east.checkpoints.internal": record, "linked": six, "promoted": six}
	mirrors := &links{mirrors: map[string]mirror{"linked": {"dr", "orders", "ACTIVE"}, "promoted": {"dr", "orders", "STOPPED"}}}
	begin := func(terminal bool, c *cluster, answers ...string) (*wizard, *bytes.Buffer, *bytes.Buffer) {
		c.topics["secret"] = topic{partitions: 1, rf: 1, internal: true}
		w, out, errs := connected(t, terminal, c, answers...)
		w.links = mirrors
		return w, out, errs
	}

	const notAName = "isn't a topic name"
	for _, tc := range []struct{ answer, reason string }{
		{"bench orders", notAName},
		{"bench,orders", notAName},
		{".", notAName},
		{"..", notAName},
		{strings.Repeat("a", 250), notAName},
		{"orders", `"orders" is one of the topics to replay`},
		{"payments", `"payments" is one of the topics to replay`},
		{"secret", `"secret" is an internal topic`},
		{"_schemas", `"_schemas" is an internal topic`},
		{"_new", `"_new" is an internal topic`},
		{"east.heartbeats", `"east.heartbeats" is an internal topic`},
		{"east.orders", `"east.orders" is a likely mirror of "orders" from "east" (MirrorMaker 2)`},
		{"linked", `"linked" is a mirror of "orders" over link "dr" (ACTIVE)`},
	} {
		w, _, errs := begin(true, clusterOf(logs), "orders,payments", tc.answer, "promoted", "bench.small")
		if err := through(w, 16); err != nil || errs.String() != tc.reason+"\n" || w.page.Topics[0].ReplayAs != "promoted" || w.page.Topics[1].ReplayAs != "bench.small" {
			t.Errorf("%s on a terminal: %q, %v, stderr %q; want %q, and asked again", tc.answer, w.page.Topics, err, errs, tc.reason)
		}
		w, _, _ = begin(false, clusterOf(logs), "orders,payments", tc.answer, "promoted", "bench.small")
		if err := through(w, 16); message(err) != "the topic to replay orders into: "+tc.reason {
			t.Errorf("%s through a pipe: %v, want %q", tc.answer, err, tc.reason)
		}
	}
	w, out, _ := begin(false, clusterOf(logs), "orders,payments", "bench.orders", "bench.orders")
	if err := through(w, 16); message(err) != `the topic to replay payments into: "bench.orders" is named twice` {
		t.Errorf("one target for two topics: %v", err)
	}
	if want := []string{askTopics, askTarget, "The topic to replay payments into"}; !slices.Equal(prompts(out), want) {
		t.Errorf("asked %q, want %q", prompts(out), want)
	}

	// What is left to do, in order.
	const group = "give the user READ on consumer groups that start with understudy-"
	boom := errors.New("boom")
	may := func(ops map[string][]kadm.ACLOperation) func(context.Context, string) ([]kadm.ACLOperation, error) {
		return func(_ context.Context, name string) ([]kadm.ACLOperation, error) { return ops[name], nil }
	}
	read, write := []kadm.ACLOperation{kadm.OpDescribe, kadm.OpRead}, []kadm.ACLOperation{kadm.OpDescribe, kadm.OpWrite}
	takes := func(largest map[string]string) func(*cluster) { // max.message.bytes. One that isn't there can't be read
		return func(c *cluster) {
			c.configs = func(_ context.Context, name string) (map[string]string, error) {
				if largest[name] == "" {
					return nil, boom
				}
				return map[string]string{"max.message.bytes": largest[name]}, nil
			}
		}
	}
	const raise = "orders takes batches of up to 5,000,000 bytes, but the replay's producer refuses a record above target.producer.batchBytes (131,072): " +
		"raise that if orders holds larger records\n"
	createNew := func(more string) []string {
		return []string{`create "bench.new", which doesn't exist or which your user may not see: ` +
			"kafka-topics --bootstrap-server b1:9092,b2:9092 --create --topic bench.new --partitions 6 --replication-factor 3" + more}
	}
	for _, tc := range []struct {
		name          string
		change        func(*cluster)
		answers       string // to 15 and 16
		todo          []string
		said, errored string // on stdout after the last question, on stderr
	}{
		{"nothing", nil, "orders|bench.orders", nil, "", ""},
		{"a name of 249", nil, "orders|" + strings.Repeat("a", 249), []string{`create "` + strings.Repeat("a", 249) +
			`", which doesn't exist or which your user may not see: kafka-topics --bootstrap-server b1:9092,b2:9092 --create --topic ` +
			strings.Repeat("a", 249) + " --partitions 6 --replication-factor 3"}, "", ""},
		{"a target that doesn't exist, and the group refused",
			func(c *cluster) { c.groups = func(context.Context) (bool, error) { return false, nil } }, "orders|bench.new",
			[]string{`create "bench.new", which doesn't exist or which your user may not see: kafka-topics --bootstrap-server b1:9092,b2:9092 --create --topic bench.new --partitions 6 --replication-factor 3`, group}, "", ""},
		{"READ on a source, WRITE on its target",
			func(c *cluster) {
				c.rights = may(map[string][]kadm.ACLOperation{"orders": write, "bench.orders": read})
			}, "orders|bench.orders",
			[]string{`give the user READ on topic "orders"`, `give the user WRITE on topic "bench.orders"`}, "", ""},
		{"READ on a target",
			func(c *cluster) {
				c.rights = may(map[string][]kadm.ACLOperation{"orders": read, "bench.orders": write})
			}, "orders|bench.orders",
			[]string{`give the user READ on topic "bench.orders"`}, "", ""},
		{"both on a target",
			func(c *cluster) { c.rights = may(map[string][]kadm.ACLOperation{"bench.orders": {kadm.OpDescribe}}) }, "orders|bench.orders",
			[]string{`give the user READ on topic "bench.orders"`, `give the user WRITE on topic "bench.orders"`}, "", ""},
		{"rights that the broker doesn't say", func(c *cluster) { c.rights = may(nil) }, "orders|bench.orders", nil, "", ""},
		{"rights that can't be checked", func(c *cluster) {
			c.rights = func(context.Context, string) ([]kadm.ACLOperation, error) { return nil, boom }
			c.groups = func(context.Context) (bool, error) { return false, boom }
		}, "orders|bench.orders", nil, "", `The rights to topic "orders" can't be checked: boom` + "\n" +
			`The rights to topic "bench.orders" can't be checked: boom` + "\nThe rights to consumer groups can't be checked: boom\n"},
		{"fewer partitions", nil, "orders|bench.small", nil,
			"bench.small has 1 partition and orders has 6: keys are hashed again, so the replay's partition skew can differ from the source's\n", ""},
		{"more partitions", nil, "payments|bench.orders", nil,
			"bench.orders has 6 partitions and payments has 1: keys are hashed again, so the replay's partition skew can differ from the source's\n", ""},
		{"a target with records of its own", nil, "orders|bench.used", nil,
			`"bench.used" already holds records: a run adds its own to them, and whatever reads that topic gets them` + "\n", ""},
		{"records that can't be looked for", func(c *cluster) {
			works := c.offsetsAt
			c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
				if slices.Contains(topics, "bench.used") {
					return nil, boom
				}
				return works(ctx, ms, topics...)
			}
		}, "orders|bench.used", nil, "", `Whether topic "bench.used" holds records can't be checked: offsets of the oldest records: boom` + "\n"},
		{"larger batches, and no target yet", takes(map[string]string{"orders": "5000000"}), "orders|bench.new",
			createNew(" --config max.message.bytes=5000000"), raise, ""},
		{"Kafka's default, and no target yet", takes(map[string]string{"orders": "1048588"}), "orders|bench.new", createNew(""), "", ""},
		{"larger batches than the target takes", takes(map[string]string{"orders": "5000000", "bench.orders": "1048588"}), "orders|bench.orders", nil,
			raise + "bench.orders refuses batches above 1,048,588 bytes (max.message.bytes), and orders takes up to 5,000,000\n", ""},
		{"a target below Kafka's default", takes(map[string]string{"orders": "1048588", "bench.orders": "500000"}), "orders|bench.orders", nil,
			"bench.orders refuses batches above 500,000 bytes (max.message.bytes), and orders takes up to 1,048,588\n", ""},
		{"the same on both", takes(map[string]string{"orders": "5000000", "bench.orders": "5000000"}), "orders|bench.orders", nil, raise, ""},
		{"a target whose configs can't be read", takes(map[string]string{"orders": "1048588"}), "orders|bench.orders", nil, "", ""},
		{"a source whose configs can't be read", takes(map[string]string{"bench.orders": "500000"}), "orders|bench.orders", nil, "", ""},
	} {
		c := clusterOf(logs)
		if tc.change != nil {
			tc.change(c)
		}
		w, out, errs := begin(false, c, strings.Split(tc.answers, "|")...)
		err := through(w, 16)
		if err != nil || !slices.Equal(w.todo, tc.todo) || errs.String() != tc.errored {
			t.Errorf("%s: %v, stderr %q, to do\n%s\nwant %q,\n%s", tc.name, err, errs, strings.Join(w.todo, "\n"), tc.errored, strings.Join(tc.todo, "\n"))
		}
		if _, said, _ := strings.Cut(out.String(), " into: \n"); said != tc.said {
			t.Errorf("%s: says %q, want %q", tc.name, said, tc.said)
		}
	}

	// Over anything but PLAINTEXT, kafka-topics needs a file with the login.
	w, _, _ = script(t, Options{connect: connectTo(clusterOf(logs))}, "b1:9093", "SSL", "", "", "MkU3", "payments", "bench.new")
	err := errors.Join(w.connect(context.Background()), through(w, 16))
	want := []string{`create "bench.new", which doesn't exist or which your user may not see: kafka-topics --bootstrap-server b1:9093 ` +
		"--create --topic bench.new --partitions 1 --replication-factor 3 --command-config client.properties"}
	if err != nil || !slices.Equal(w.todo, want) {
		t.Errorf("over SSL: %v, to do %q, want %q", err, w.todo, want)
	}

	// zsh takes [::1] for a pattern, and refuses the line.
	w, _, _ = script(t, Options{connect: connectTo(clusterOf(logs))}, "[::1]:9092", "PLAINTEXT", "MkU3", "payments", "bench.new")
	err = errors.Join(w.connect(context.Background()), through(w, 16))
	want = []string{`create "bench.new", which doesn't exist or which your user may not see: kafka-topics --bootstrap-server '[::1]:9092' ` +
		"--create --topic bench.new --partitions 1 --replication-factor 3"}
	if err != nil || !slices.Equal(w.todo, want) {
		t.Errorf("an IPv6 address: %v, to do %q, want %q", err, w.todo, want)
	}
}

// Two topics over SSL: each one's own limit, the note beside its own target, and the rights to a target in use.
func TestTwoTargetsWithALogin(t *testing.T) {
	record := one(noon.Add(-time.Hour))
	c := clusterOf(map[string]fakeLog{"orders": record, "payments": record, "bench.used": record})
	c.configs = func(_ context.Context, name string) (map[string]string, error) {
		return map[string]string{"max.message.bytes": map[string]string{"orders": "1048588", "payments": "5000000", "bench.used": "1048588"}[name]}, nil
	}
	c.rights = func(context.Context, string) ([]kadm.ACLOperation, error) {
		return []kadm.ACLOperation{kadm.OpDescribe, kadm.OpRead}, nil
	}
	w, out, errs := script(t, Options{connect: connectTo(c)}, "b1:9093", "SSL", "", "", "MkU3", "payments,orders", "bench.new", "bench.used")
	if err := errors.Join(w.connect(context.Background()), through(w, 16)); err != nil || errs.Len() != 0 {
		t.Fatalf("%v, stderr %q; want neither", err, errs)
	}
	want := []string{`create "bench.new", which doesn't exist or which your user may not see: kafka-topics --bootstrap-server b1:9093 ` +
		"--create --topic bench.new --partitions 1 --replication-factor 3 --config max.message.bytes=5000000 --command-config client.properties",
		`give the user WRITE on topic "bench.used"`}
	if !slices.Equal(w.todo, want) {
		t.Errorf("to do\n%s\nwant\n%s", strings.Join(w.todo, "\n"), strings.Join(want, "\n"))
	}
	const holds = `"bench.used" already holds records: a run adds its own to them, and whatever reads that topic gets them`
	if w.page.Topics[0].Holds != "" || w.page.Topics[1].Holds != holds {
		t.Errorf("the notes in the file are %q, want only the second topic's", w.page.Topics)
	}
	const says = "payments takes batches of up to 5,000,000 bytes, but the replay's producer refuses a record above target.producer.batchBytes (131,072): " +
		"raise that if payments holds larger records\nThe topic to replay orders into: \n" + holds + "\n"
	if _, said, _ := strings.Cut(out.String(), "The topic to replay payments into: \n"); said != says {
		t.Errorf("says\n%s\nwant\n%s", said, says)
	}
}

// The peak of busyNight, with the default answer.
func TestThePeakIsFound(t *testing.T) {
	w, out, errs := connected(t, false, clusterOf(map[string]fakeLog{"orders": busyNight(), "bench.orders": {nil, nil}}), "orders", "bench.orders", "")
	err := through(w, 17)
	if err != nil || errs.Len() != 0 || len(w.todo) != 0 {
		t.Errorf("%v, stderr %q, to do %q; want none of them", err, errs, w.todo)
	}
	if !slices.Equal(prompts(out), []string{askTopics, askTarget, askPeak}) {
		t.Errorf("asked %q", prompts(out))
	}
	if w.page.From != "2026-11-30T21:00:00Z" || w.page.To != "2026-11-30T21:20:00Z" {
		t.Errorf("window %s to %s, want 2026-11-30T21:00:00Z to 21:20", w.page.From, w.page.To)
	}
	_, said, _ := strings.Cut(out.String(), askPeak)
	want := ": \n"
	for _, done := range []int{58, 116, 174, 231, 289, 347, 404, 462, 520, 577} {
		want += fmt.Sprintf("searched %d of 577 boundaries\n", done)
	}
	want += `The window is 2026-11-30T21:00:00Z to 2026-11-30T21:20:00Z: 200 records, 0.2/s on average.
It is the busiest 20 min by number of records from 2026-11-29T12:00:00Z to 2026-12-01T12:00:00Z.
Its busiest 5 min average 0.2/s. The median 20 min of that range average under 0.1/s.
Readable until about 2026-12-07T21:00:00Z, when retention reaches its start.
` + bytesPointerWords + "\n"
	if said != want {
		t.Errorf("says\n%s\nwant\n%s", said, want)
	}
	if extra := afterReadable(t, w, out); len(extra) != 0 {
		t.Errorf("warnings %q, want none", extra)
	}

	// A long search's numbers have commas.
	long := busyNight()
	long[0] = append([]time.Time{noon.Add(-7 * 24 * time.Hour)}, long[0]...)
	w, out, _ = connected(t, false, clusterOf(map[string]fakeLog{"orders": long}), "orders", "bench.orders", "7")
	if err := through(w, 17); err != nil || !strings.Contains(out.String(), "\nsearched 202 of 2,017 boundaries\n") {
		t.Errorf("a week: %v, stdout %q", err, out)
	}
}

// When the window is all that was searched, no other can be busier, by records or by bytes: init doesn't
// point to the bytes-in graph. With 5 minutes more there is another window, and it does.
func TestTheOnlyWindowHasNoPointer(t *testing.T) {
	for _, tc := range []struct {
		minutes int // of history
		from    string
		points  bool
	}{
		{13, "2026-12-01T11:50:00Z", false}, // the window is as short as the range
		{20, "2026-12-01T11:40:00Z", false},
		{25, "2026-12-01T11:40:00Z", true},
	} {
		w, out, errs := connected(t, false, clusterOf(map[string]fakeLog{"orders": one(evenly(noon.Add(-time.Duration(tc.minutes)*time.Minute), noon, 5)...)}),
			"orders", "bench.orders", "")
		if err := through(w, 17); err != nil || errs.Len() != 0 || w.page.From != tc.from || w.page.To != "2026-12-01T12:00:00Z" {
			t.Fatalf("%d minutes: %v, stderr %q, window %s to %s; want neither, from %s to noon", tc.minutes, err, errs, w.page.From, w.page.To, tc.from)
		}
		file, err := render(w.page)
		if err != nil {
			t.Fatal(err)
		}
		if screen, inFile := strings.Contains(out.String(), "bytes-in"), strings.Contains(string(file), "bytes-in"); screen != tc.points || inFile != tc.points {
			t.Errorf("%d minutes: the pointer is on the screen: %t, in the file: %t; want %t", tc.minutes, screen, inFile, tc.points)
		}
	}
}

func TestSearchWarnings(t *testing.T) {
	night := sampleStart.Add(windowLength) // the window's end
	withConfig := func(name, key, value string) func(*cluster) {
		return func(c *cluster) {
			read := c.configs
			c.configs = func(ctx context.Context, topic string) (map[string]string, error) {
				values, err := read(ctx, topic)
				if topic == name {
					values[key] = value
				}
				return values, err
			}
		}
	}
	const cut = "orders[0]: the window starts at the oldest record still kept (offset 500): retention may have deleted its beginning"
	// 150 records, a minute apart. The one at offset 100 is stamped two hours from now.
	ahead := evenly(noon.Add(-150*time.Minute), noon, 5)
	ahead[100] = noon.Add(2 * time.Hour)
	ends := func(l fakeLog, some ...int) fakeLog { // these partitions hold nothing after the window
		for _, p := range some {
			l[p] = l[p][:slices.IndexFunc(l[p], func(t time.Time) bool { return !t.Before(night) })]
		}
		return l
	}
	four := func() fakeLog { return append(busyNight(), busyNight()...) }
	for _, tc := range []struct {
		name    string
		logs    map[string]fakeLog
		change  func(*cluster)
		sources string
		want    []string
	}{
		{"none", map[string]fakeLog{"orders": busyNight()}, nil, "orders", nil},
		{"the run's own", map[string]fakeLog{"orders": busyNight()}, func(c *cluster) {
			window := c.window
			c.window = func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error) {
				rs, _, err := window(ctx, topics, from, to)
				return rs, []string{cut}, err
			}
		}, "orders", []string{cut}},
		{"no record", map[string]fakeLog{"orders": busyNight(), "payments": one(noon.Add(-48*time.Hour), noon.Add(-time.Hour))}, nil, "orders,payments",
			[]string{`"payments" has no record in this window.`}},
		{"compacted", map[string]fakeLog{"orders": busyNight(), "payments": busyNight()}, withConfig("orders", "cleanup.policy", "compact,delete"), "payments,orders",
			[]string{`"orders" is compacted: the count is what was written, and less may be left.`}},
		{"a mirror stamped when it was copied", map[string]fakeLog{"east.orders": busyNight(), "east.checkpoints.internal": one(noon)},
			withConfig("east.orders", "message.timestamp.type", "LogAppendTime"), "east.orders",
			[]string{`"east.orders" is a mirror stamped with LogAppendTime: the times are when it was copied, not when it was produced.`}},
		{"a mirror that keeps its stamps", map[string]fakeLog{"east.orders": busyNight(), "east.checkpoints.internal": one(noon)}, nil, "east.orders", nil},
		{"no mirror, stamped by the broker", map[string]fakeLog{"east.orders": busyNight()},
			withConfig("east.orders", "message.timestamp.type", "LogAppendTime"), "east.orders", nil},
		{"stamped later than now", map[string]fakeLog{"orders": {ahead}}, nil, "orders",
			[]string{`"orders" holds a record stamped later than now: the search can't see the 50 records from it on.`}},
		{"the last one stamped later than now", map[string]fakeLog{"orders": {append(slices.Clone(busyNight()[0]), noon.Add(2*time.Hour)), busyNight()[1]}}, nil, "orders",
			[]string{`"orders" holds a record stamped later than now: the search can't see the 1 record from it on.`}},
		{"stamped half a minute later than now", map[string]fakeLog{"orders": {append(slices.Clone(busyNight()[0]), noon.Add(30*time.Second)), busyNight()[1]}}, nil, "orders", nil},
		// Ten records come in to orders[0] after each of the two calls: they aren't hidden.
		{"on a live topic", map[string]fakeLog{"orders": {busyNight()[0], append(slices.Clone(busyNight()[0]), noon.Add(2*time.Hour))}}, func(c *cluster) {
			came, ends, at := int64(0), c.ends, c.offsetsAt
			live := func(l kadm.ListedOffsets) kadm.ListedOffsets {
				o := l["orders"][0]
				o.Offset += came
				l["orders"][0] = o
				came += 10
				return l
			}
			c.ends = func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
				l, err := ends(ctx, topics...)
				return live(l), err
			}
			c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
				l, err := at(ctx, ms, topics...)
				if ms > noon.UnixMilli() {
					l = live(l)
				}
				return l, err
			}
		}, "orders", []string{`"orders" holds a record stamped later than now: the search can't see the 1 record from it on.`}},
		{"nothing after the window", map[string]fakeLog{"orders": ends(four(), 0, 1, 3)}, nil, "orders",
			[]string{`"orders": 3 partitions have records in this window and none after it. If a transaction marker ends one, a run can't finish it.`}},
		{"nothing after it in one partition", map[string]fakeLog{"orders": append(ends(busyNight(), 1), one(noon.Add(-48*time.Hour))...)}, nil, "orders",
			[]string{`"orders": 1 partition has records in this window and none after it. If a transaction marker ends it, a run can't finish it.`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clusterOf(tc.logs)
			if tc.change != nil {
				tc.change(c)
			}
			targets := strings.Split(strings.ReplaceAll(tc.sources, "east.", ""), ",")
			for i := range targets {
				targets[i] = "bench." + targets[i]
			}
			w, out, errs := connected(t, false, c, slices.Concat([]string{tc.sources}, targets, []string{""})...)
			if err := through(w, 17); err != nil || errs.Len() != 0 {
				t.Fatalf("%v, stderr %q; want neither", err, errs)
			}
			if got := afterReadable(t, w, out); !slices.Equal(got, tc.want) {
				t.Errorf("warnings\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// The search takes ten minutes. The records that come in meanwhile aren't stamped later than now.
func TestALiveTopicIsNotStampedAhead(t *testing.T) {
	live := busyNight()
	for p := range live {
		live[p] = append(slices.Clone(live[p]), evenly(noon, noon.Add(10*time.Minute), 5)...)
	}
	w, out, _ := connected(t, false, clusterOf(map[string]fakeLog{"orders": live}), "orders", "bench.orders", "")
	calls := 0
	w.o.Now = func() time.Time {
		if calls++; calls == 1 {
			return noon
		}
		return noon.Add(10 * time.Minute)
	}
	if err := through(w, 17); err != nil {
		t.Fatal(err)
	}
	if got := afterReadable(t, w, out); len(got) != 0 {
		t.Errorf("warnings %q, want none", got)
	}
	if !strings.Contains(w.page.WindowNotes[1], " to 2026-12-01T12:00:00Z.") {
		t.Errorf("%q, want the range to end at the now of the answer", w.page.WindowNotes[1])
	}
}

// Each answer to question 17 is judged by the time it was given: not by when the question was first
// shown, or by when an earlier answer came.
func TestEachAnswerHasItsOwnNow(t *testing.T) {
	live := busyNight()
	for p := range live {
		live[p] = append(slices.Clone(live[p]), evenly(noon, noon.Add(30*time.Minute), 5)...)
	}
	const start = "2026-12-01T12:05:00Z"
	const early = "the 20 minutes from there end after now\n"
	for _, tc := range []struct {
		name    string
		answers []string // to question 17
		early   int      // answers given at noon. The others are given half an hour later
		errored string
	}{
		{"a slow answer", []string{start}, 0, ""},
		{"a second try", []string{start, start}, 1, early},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, out, errs := connected(t, true, clusterOf(map[string]fakeLog{"orders": live}), append([]string{"orders", "bench.orders"}, tc.answers...)...)
			w.o.Now = func() time.Time {
				if strings.Count(out.String(), askPeak) > tc.early {
					return noon.Add(30 * time.Minute)
				}
				return noon
			}
			if err := through(w, 17); err != nil || errs.String() != tc.errored || w.page.From != start {
				t.Errorf("%v, stderr %q, window from %q; want %q, then %s", err, errs, w.page.From, tc.errored, start)
			}
		})
	}
}

// retention.bytes counts where a log starts above 0: by the age of its oldest record.
func TestRetentionBytesCounts(t *testing.T) {
	c := clusterOf(map[string]fakeLog{"orders": busyNight()})
	starts := c.starts
	c.starts = func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
		l, err := starts(ctx, topics...)
		for p, o := range l["orders"] {
			o.Offset = 7
			l["orders"][p] = o
		}
		return l, err
	}
	read := c.configs
	c.configs = func(ctx context.Context, name string) (map[string]string, error) {
		values, err := read(ctx, name)
		values["retention.bytes"] = "1000"
		return values, err
	}
	w, out, _ := connected(t, false, c, "orders", "bench.orders", "")
	if err := through(w, 17); err != nil {
		t.Fatal(err)
	}
	afterReadable(t, w, out)
	// The oldest record is 48 hours old at noon, and the window starts at 21:00 the evening before.
	const want = "Readable until about 2026-12-02T21:00:00Z"
	if !slices.ContainsFunc(w.page.WindowNotes, func(note string) bool { return strings.HasPrefix(note, want) }) {
		t.Errorf("notes %q, want %q", w.page.WindowNotes, want)
	}
}

// A weekly batch began eight hours ago, and retention.ms had deleted last week's: both logs start above 0,
// far below retention.bytes. The peak is their first hour's end, and it goes when retention.ms says.
func TestAWeeklyBatchIsNotCutBySize(t *testing.T) {
	began, busy := noon.Add(-8*time.Hour), noon.Add(-7*time.Hour)
	batch := slices.Concat(evenly(began, busy, 5), evenly(busy, busy.Add(windowLength), 25), evenly(busy.Add(windowLength), noon, 5))
	const guess = "init can't tell whether retention.bytes or retention.ms took a log's first records: that needs DESCRIBE on the cluster, " +
		"and with tiered storage it can't be told at all. If it was retention.ms, a window with records of that log may stay readable longer than init says."
	const (
		peak  = "2026-12-01T05:00:00Z"
		quiet = "2026-12-01T11:40:00Z" // the newest that lasts six hours, if the logs are cut
	)
	for _, tc := range []struct {
		name        string
		sizes       map[part]int64
		set         string // a config that is true
		from, until string
		guessed     bool
	}{
		{"the sizes are known", map[part]int64{{"orders", 0}: 172_000, {"orders", 1}: 172_000}, "", peak, "2026-12-03T05:00:00Z", false},
		{"one log is at the limit", map[part]int64{{"orders", 0}: 172_000, {"orders", 1}: 1 << 30}, "", quiet, "2026-12-01T19:40:00Z", false},
		{"no size is known", nil, "", quiet, "2026-12-01T19:40:00Z", true},
		{"one size is not known", map[part]int64{{"orders", 0}: 172_000}, "", quiet, "2026-12-01T19:40:00Z", true},
		{"tiered storage", map[part]int64{{"orders", 0}: 172_000, {"orders", 1}: 172_000}, "remote.storage.enable", quiet, "2026-12-01T19:40:00Z", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clusterOf(map[string]fakeLog{"orders": {batch, batch}})
			c.starts = func(context.Context, ...string) (kadm.ListedOffsets, error) {
				return kadm.ListedOffsets{"orders": {0: {Offset: 1200}, 1: {Offset: 1200}}}, nil
			}
			c.configs = func(context.Context, string) (map[string]string, error) {
				return map[string]string{"cleanup.policy": "delete", "retention.ms": "172800000", "retention.bytes": "1073741824", tc.set: "true"}, nil
			}
			c.sizes = func(context.Context, ...string) map[part]int64 { return tc.sizes }
			w, out, _ := connected(t, false, c, "orders", "bench.orders", "")
			if err := through(w, 17); err != nil {
				t.Fatal(err)
			}
			extra := afterReadable(t, w, out) // each note is on the screen and in the file
			if w.page.From != tc.from {
				t.Errorf("window from %s, want %s", w.page.From, tc.from)
			}
			if want := "Readable until about " + tc.until + ", when retention reaches its start."; !slices.Contains(w.page.WindowNotes, want) {
				t.Errorf("notes %q, want %q", w.page.WindowNotes, want)
			}
			if slices.Contains(extra, guess) != tc.guessed {
				t.Errorf("notes %q, want that init can't tell which limit it was: %t", extra, tc.guessed)
			}
		})
	}
}

// A given start needs a log's size only where retention.bytes can cut it. A search compares the sizes of
// all the topics' logs with the window's records, and asks once.
func TestTheSizesAreAskedOnlyWhereTheyCount(t *testing.T) {
	limits := func(policy, bytes string) map[string]string {
		return map[string]string{"cleanup.policy": policy, "retention.ms": "604800000", "retention.bytes": bytes}
	}
	for _, tc := range []struct {
		name             string
		orders, payments map[string]string
		asked            []string // the topics of each question, after a given start
	}{
		{"no limit", limits("delete", "-1"), limits("delete", "-1"), nil},
		{"compacted", limits("compact", "1000"), limits("delete", "-1"), nil},
		{"the configs can't be read", nil, limits("delete", "-1"), nil},
		{"one of two", limits("delete", "-1"), limits("compact,delete", "1000"), []string{"payments"}},
		{"both", limits("delete", "0"), limits("delete", "1000"), []string{"orders payments"}},
	} {
		c := clusterOf(map[string]fakeLog{"orders": busyNight(), "payments": busyNight()})
		c.configs = func(_ context.Context, name string) (map[string]string, error) {
			values := map[string]map[string]string{"orders": tc.orders, "payments": tc.payments}[name]
			if values == nil {
				return nil, errors.New("boom")
			}
			return values, nil
		}
		var asked []string
		c.sizes = func(ctx context.Context, topics ...string) map[part]int64 {
			if ends, limited := ctx.Deadline(); !limited || time.Until(ends) > 30*time.Second {
				t.Errorf("%s: the call may take until %s, want at most 30 s", tc.name, ends)
			}
			asked = append(asked, strings.Join(topics, " "))
			return nil
		}
		for answer, want := range map[string][]string{"2026-11-30T21:00:00Z": tc.asked, "1": {"orders payments"}} {
			asked = nil
			w, _, _ := connected(t, false, c, "orders,payments", "bench.orders", "bench.payments", answer)
			if err := through(w, 17); err != nil || !slices.Equal(asked, want) {
				t.Errorf("%s, answer %s: %v, asked for the sizes of %q, want %q", tc.name, answer, err, asked, want)
			}
		}
	}
}

// Each partition's first records count by its number of records in the window: 100 of 100 bytes and 300 of
// 200 bytes are 175 on average, and one document more makes them 400. Of a partition without a record there
// nothing is read, and nothing is missing.
func TestTheWindowsMeanSize(t *testing.T) {
	head := func(p int32, start, end int64) readAt {
		return readAt{ordersParts[p], replay.Range{Start: start, End: end}}
	}
	two := map[int32]replay.Range{0: {Start: 7, End: 107}, 1: {Start: 40, End: 340}}
	heads := map[readAt]stored{head(0, 7, 107): {10_000, 100}, head(1, 40, 340): {20_000, 100},
		head(0, 107, 900): {90_000, 100}, head(1, 340, 900): {90_000, 100}, // what comes after the window
		head(0, 7, 207): {90_000, 101}, head(1, 0, 340): {90_000, 101}, // other windows, with the same start or end
		{part{"audit", 0}, replay.Range{Start: 3, End: 4}}: {90_400, 1}}
	for _, tc := range []struct {
		name  string
		rs    replay.Ranges
		heads map[readAt]stored
		want  float64
		ok    bool
	}{
		{"two partitions", replay.Ranges{"orders": two}, heads, 175, true},
		{"a topic with one record there, and a partition without any", replay.Ranges{"orders": two, "audit": {0: {Start: 3, End: 4}, 1: {Start: 5, End: 5}}}, heads, 400, true},
		{"nothing read of one partition", replay.Ranges{"orders": two}, map[readAt]stored{head(0, 7, 107): {10_000, 100}}, 0, false},
		{"nothing kept", replay.Ranges{"orders": two}, nil, 0, false},
		{"no record", replay.Ranges{"orders": {0: {Start: 7, End: 7}, 1: {Start: 40, End: 40}}}, heads, 0, false},
	} {
		if got, ok := windowMean(tc.rs, tc.heads); got != tc.want && tc.ok || ok != tc.ok {
			t.Errorf("%s: %v, %t; want %v, %t", tc.name, got, ok, tc.want, tc.ok)
		}
	}
}

// sizesDiffer is the warning that the logs' records are larger than the window's, word for word.
func sizesDiffer(logs, window string) string {
	return "The topics' logs hold " + logs + " bytes a record on average, and the first records of this window " + window +
		", as stored: at other times records are larger, or batches smaller."
}

// The logs' mean against that of the window's first 100 records, for planted topics whose every batch is known.
func TestSizeWarning(t *testing.T) {
	for _, tc := range []struct {
		name   string
		logs   stored
		window float64
		want   string
	}{
		{"one size", stored{1154, 10}, 115.4, ""},
		{"a nightly job of large records", stored{1972, 10}, 115.4, sizesDiffer("197", "115")},
		{"records that compress worse at night", stored{479, 10}, 29.1, sizesDiffer("48", "29")},
		{"small records and a topic of documents", stored{2211, 10}, 150.3, sizesDiffer("221", "150")},
		{"bursts once an hour", stored{1867, 10}, 115.4, sizesDiffer("187", "115")},
		{"the same bursts on the hour", stored{1863, 10}, 2494.3, ""},
		{"36 large records in one night", stored{1359, 10}, 115.4, ""},
		{"a heavy tail", stored{2834, 10}, 214.7, ""},
		{"1.4 times", stored{14_000, 100}, 100, sizesDiffer("140", "100")},
		{"1.39 times", stored{13_900, 100}, 100, ""},
		{"1.396 times, which reads as 1.4", stored{13_960, 100}, 100, ""},
		{"documents", stored{12_345_600, 100}, 1500, sizesDiffer("123,456", "1,500")},
	} {
		if got := sizeWarning(tc.logs, tc.window); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// The logs hold 197 bytes a record, and the window's first ones 115. init says so once it has searched,
// after what else there is to know about the window, and reads no more records for it than it did before.
// Where a part of either number isn't known, it says nothing.
func TestTheLogsHoldLargerRecords(t *testing.T) {
	set := func(name, key, value string) func(*cluster) {
		return func(c *cluster) {
			read := c.configs
			c.configs = func(ctx context.Context, topic string) (map[string]string, error) {
				values, err := read(ctx, topic)
				if topic == name {
					values[key] = value
				}
				return values, err
			}
		}
	}
	// orders' logs hold 2,000 records each, from offset 960 on, and payments' 3.
	sizes := map[part]int64{{"orders", 0}: 394_000, {"orders", 1}: 393_400, {"payments", 0}: 2_000}
	const (
		readable = "Readable until about 2026-12-07T21:00:00Z, when retention reaches its start."
		quiet    = `"payments" has no record in this window.`
		noREAD   = `without READ on "payments", init can't check that topic for records stamped ahead`
	)
	found := []string{"The window is 2026-11-30T21:00:00Z to 2026-11-30T21:20:00Z: 200 records, 0.2/s on average.",
		`"orders": 200 records; "payments": 0 records.`,
		"It is the busiest 20 min by number of records from 2026-11-29T12:00:00Z to 2026-12-01T12:00:00Z.",
		"Its busiest 5 min average 0.2/s. The median 20 min of that range average under 0.1/s."}
	given := []string{"The window you asked for is 2026-11-30T21:00:00Z to 2026-11-30T21:20:00Z: 200 records, 0.2/s on average.", found[1]}
	silent := slices.Concat(found, []string{readable, quiet, bytesPointerWords})
	unread := slices.Concat(found, []string{readable, noREAD, quiet, bytesPointerWords})
	inside, past := map[int32]replay.Range{0: {Start: 1980, End: 2080}, 1: {Start: 1980, End: 2080}}, map[int32]replay.Range{0: {Start: 2080, End: 2960}, 1: {Start: 2080, End: 2960}}
	both := []replay.Ranges{{"orders": inside, "payments": {0: {Start: 2, End: 2}}}, {"orders": past, "payments": {0: {Start: 2, End: 3}}}}
	day, moved, last := slices.Clone(found), slices.Clone(found), replay.Range{Start: 2860, End: 2880}
	day[2] = "It is the busiest 20 min by number of records from 2026-11-30T00:00:00Z to 2026-12-01T00:00:00Z."
	moved[0], moved[1] = strings.Replace(found[0], " 200 ", " 199 ", 1), strings.Replace(found[1], " 200 ", " 199 ", 1)
	var logs map[string]fakeLog // of the case that runs
	for _, tc := range []struct {
		name    string
		change  func(*cluster)
		answer  string
		notes   []string // all of them
		errored string
		reads   []replay.Ranges // every read of first records that gives some
	}{
		{"they do", nil, "", slices.Concat(found, []string{readable, quiet, sizesDiffer("197", "115"), bytesPointerWords}), "", both},
		{"they do, and one day was searched", nil, "2026-11-30", slices.Concat(day, []string{readable, quiet, sizesDiffer("197", "115"), bytesPointerWords}), "", both},
		{"they do, at a flat rate", func(*cluster) { // 1,920 records a partition, from offset 960 on
			steady := evenly(noon.Add(-48*time.Hour), noon, 5)
			logs["orders"] = fakeLog{steady, steady}
		}, "", []string{"The window is 2026-12-01T11:40:00Z to 2026-12-01T12:00:00Z: 40 records, under 0.1/s on average.",
			`"orders": 40 records; "payments": 0 records.`,
			"The number of records a second from 2026-11-29T12:00:00Z to 2026-12-01T12:00:00Z is flat, so any busy 20 min would do. This is the newest one that stays readable for 24 hours.",
			"Its busiest 5 min average under 0.1/s. The median 20 min of that range average under 0.1/s.",
			"Readable until about 2026-12-08T11:40:00Z, when retention reaches its start.",
			`"orders": 2 partitions have records in this window and none after it. If a transaction marker ends one, a run can't finish it.`,
			quiet, sizesDiffer("205", "115"), bytesPointerWords}, "", []replay.Ranges{
			{"orders": {0: {Start: 2820, End: 2840}, 1: {Start: 2820, End: 2840}}, "payments": {0: {Start: 2, End: 3}}}, // from 11:00, the busiest by payments' last record
			{"orders": {0: last, 1: last}, "payments": {0: {Start: 3, End: 3}}},
			{"orders": {0: {Start: 2880, End: 2880}, 1: {Start: 2880, End: 2880}}, "payments": {0: {Start: 3, End: 3}}}}},
		// The window's first record went between the search and the last look at the window: what was read isn't what it has.
		{"the window has moved since it was read", func(c *cluster) {
			window := c.window
			c.window = func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error) {
				rs, notes, err := window(ctx, topics, from, to)
				if r, ok := rs["orders"][0]; ok {
					rs["orders"][0] = replay.Range{Start: r.Start + 1, End: r.End}
				}
				return rs, notes, err
			}
		}, "", slices.Concat(moved, []string{readable, quiet, bytesPointerWords}), "", both},
		{"without READ on one topic", func(c *cluster) {
			c.rights = func(_ context.Context, name string) ([]kadm.ACLOperation, error) {
				if name == "payments" {
					return []kadm.ACLOperation{kadm.OpDescribe}, nil
				}
				return nil, nil
			}
		}, "", unread, "", []replay.Ranges{{"orders": inside}, {"orders": past}}},
		// No record of payments is in the window, so the read past its end is the first to be refused.
		{"READ on one topic is refused after the window", func(c *cluster) {
			c.rights = func(context.Context, string) ([]kadm.ACLOperation, error) { return nil, nil }
			read := c.firstRecords
			c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
				if r := rs["payments"][0]; r.End > r.Start {
					return nil, kerr.TopicAuthorizationFailed
				}
				return read(ctx, rs)
			}
		}, "", unread, "", []replay.Ranges{both[0], {"orders": past}, {"orders": past}}},
		{"without the size of one partition", func(c *cluster) {
			c.sizes = func(context.Context, ...string) map[part]int64 {
				some := maps.Clone(sizes)
				delete(some, part{"payments", 0})
				return some
			}
		}, "", silent, "", both},
		{"without DESCRIBE on the cluster, or an answer in 30 s", func(c *cluster) {
			c.sizes = func(context.Context, ...string) map[part]int64 { return map[part]int64{} }
		}, "", silent, "", both},
		{"tiered storage", set("payments", "remote.storage.enable", "true"), "", silent, "", both},
		{"Confluent's tiered storage", set("payments", "confluent.tier.enable", "true"), "", silent, "", both},
		{"configs that can't be read", func(c *cluster) {
			read := c.configs
			c.configs = func(ctx context.Context, name string) (map[string]string, error) {
				if name == "payments" {
					return nil, errors.New("boom")
				}
				return read(ctx, name)
			}
		}, "", slices.Concat(found, []string{"How long it stays readable is unknown: the topics' configs can't be read.", quiet, bytesPointerWords}),
			`The configs of topic "payments" can't be read: boom` + "\n", both},
		{"a given start", func(c *cluster) { // the sizes are known, and nobody asks where the logs end
			c.starts = func(context.Context, ...string) (kadm.ListedOffsets, error) {
				return kadm.ListedOffsets{"orders": {0: {}, 1: {}}, "payments": {0: {}}}, nil
			}
			set("orders", "retention.bytes", "1000000000")(c)
			set("payments", "retention.bytes", "1000000000")(c)
		}, "2026-11-30T21:00:00Z", slices.Concat(given, []string{readable, "The window can go sooner, if a log reaches retention.bytes first.", quiet}), "", both},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payments := one(noon.Add(-48*time.Hour), noon.Add(-24*time.Hour), noon.Add(-time.Hour))
			logs = map[string]fakeLog{"orders": busyNight(), "payments": payments, "bench.orders": {nil, nil}, "bench.payments": {nil}}
			c := clusterOf(logs)
			c.starts = func(context.Context, ...string) (kadm.ListedOffsets, error) {
				return kadm.ListedOffsets{"orders": {0: {Offset: 960}, 1: {Offset: 960}}, "payments": {0: {}}}, nil
			}
			c.sizes = func(context.Context, ...string) map[part]int64 { return sizes }
			c.heads = map[readAt]stored{}
			var reads []replay.Ranges
			read := c.firstRecords
			c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
				reads = append(reads, rs)
				for name, ps := range rs {
					for p, r := range ps {
						head := stored{40_000, 100} // past the window's end
						if r.Start == 1980 || r == last {
							head.bytes = 11_540
						}
						if r.End > r.Start {
							c.heads[readAt{part{name, p}, r}] = head
						}
					}
				}
				return read(ctx, rs)
			}
			if tc.change != nil {
				tc.change(c)
			}
			w, out, errs := connected(t, false, c, "orders,payments", "bench.orders", "bench.payments", tc.answer)
			if err := through(w, 17); err != nil || errs.String() != tc.errored {
				t.Fatalf("%v, stderr %q; want no error, and %q", err, errs, tc.errored)
			}
			if !slices.Equal(w.page.WindowNotes, tc.notes) {
				t.Errorf("notes\n%s\nwant\n%s", strings.Join(w.page.WindowNotes, "\n"), strings.Join(tc.notes, "\n"))
			}
			if want := strings.Join(tc.notes, "\n") + "\n"; !strings.HasSuffix(out.String(), "\n"+want) {
				t.Errorf("stdout\n%s\nwant at its end\n%s", out, want)
			}
			file, err := render(w.page)
			if want := "  window:\n    # " + strings.Join(tc.notes, "\n    # ") + "\n    from: "; err != nil || !strings.Contains(string(file), want) {
				t.Errorf("the file, %v,\n%s\nwant in it\n%s", err, file, want)
			}
			if !reflect.DeepEqual(reads, tc.reads) {
				t.Errorf("read the first records of\n%v\nwant\n%v", reads, tc.reads)
			}
		})
	}
}

// The window has one record of payments, and init reads it a second time together with a document that comes
// after the window. The document isn't in the window's mean.
func TestOnlyTheWindowIsInItsMean(t *testing.T) {
	night := sampleStart.Add(windowLength)
	at := func(h, m, s int) time.Time { return time.Date(2026, 12, 1, h, m, s, 0, time.UTC) }
	steady := slices.Concat(evenly(at(9, 0, 0), at(11, 35, 0), 100), evenly(at(11, 35, 0), at(11, 40, 0), 104), evenly(at(11, 40, 0), at(12, 0, 0), 100))
	ahead := append([]time.Time{at(9, 0, 0), at(11, 40, 30)}, slices.Repeat([]time.Time{at(11, 36, 0)}, 20)...)
	for _, tc := range []struct {
		name     string
		orders   fakeLog // records of 110 bytes
		payments []time.Time
		bytes    []int64 // of payments' records
		from     string
		want     []string
	}{
		// They make init read the last record of each partition in the window again, with the one behind it.
		{"late records after the window", fakeLog{lateLog(night), lateLog(night)},
			[]time.Time{noon.Add(-48 * time.Hour), night.Add(-time.Minute), night.Add(time.Hour), night.Add(2 * time.Hour)}, []int64{110, 2_000, 1_000_000, 110},
			"2026-11-30T21:00:00Z", []string{sizesDiffer("278", "119")}},
		// The rate is flat. The busiest window, from 11:35, is checked first, and then the newest, from 11:40, which
		// orders[1] starts with a record stamped ahead. Both start at the same record of payments.
		{"a later window that is passed over", fakeLog{steady, ahead}, []time.Time{at(9, 0, 0), at(11, 50, 0), at(11, 57, 0)}, []int64{110, 110, 1_000_000},
			"2026-12-01T11:35:00Z", []string{"Passed over: the 20 min from 2026-12-01T11:40:00Z, because orders[1] starts it with a record stamped 2026-12-01T11:40:30Z, " +
				"and the next older one is stamped 2026-12-01T11:36:00Z: the search can't see that partition's traffic between the two.",
				`"orders": 1 partition has records in this window and none after it. If a transaction marker ends it, a run can't finish it.`, sizesDiffer("386", "110")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clusterOf(map[string]fakeLog{"orders": tc.orders, "payments": {tc.payments}})
			sizes := map[part]int64{}
			for p, stamps := range tc.orders {
				sizes[part{"orders", int32(p)}] = 110 * int64(len(stamps))
			}
			for _, size := range tc.bytes {
				sizes[part{"payments", 0}] += size
			}
			c.sizes = func(context.Context, ...string) map[part]int64 { return sizes }
			// hold is what a range's first records take, each in a batch of its own.
			hold := func(topic string, r replay.Range) (s stored) {
				for o := r.Start; o < min(r.End, r.Start+fewRecords); o++ {
					size := int64(110)
					if topic == "payments" {
						size = tc.bytes[o]
					}
					s = stored{s.bytes + size, s.records + 1}
				}
				return s
			}
			c.heads = map[readAt]stored{}
			read := c.firstRecords
			c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
				for name, ps := range rs {
					for p, r := range ps {
						if r.End > r.Start {
							c.heads[readAt{part{name, p}, r}] = hold(name, r)
						}
					}
				}
				return read(ctx, rs)
			}
			w, out, errs := connected(t, false, c, "orders,payments", "bench.orders", "bench.payments", "")
			if err := through(w, 17); err != nil || errs.Len() != 0 || w.page.From != tc.from {
				t.Fatalf("%v, stderr %q, window from %s; want neither, and %s", err, errs, w.page.From, tc.from)
			}
			if got := afterReadable(t, w, out); !slices.Equal(got, tc.want) {
				t.Errorf("notes\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

func TestAGivenStart(t *testing.T) {
	const line = "Its first record in orders[0] is stamped 2026-12-01T11:20:00Z, and the next older one 2026-12-01T10:50:05Z: " +
		"the records behind it that are older than the window would all be sent at once. Check the start you gave."
	// The error's text has a newline, which no comment in the file can hold.
	const unchecked = "The window's first records can't be read: boom\nand more\n"
	const noted = "The window's first records couldn't be read, so init didn't check them for records stamped ahead."
	log := aheadLog()
	log[0][len(log[0])-1] = noon.Add(2 * time.Hour) // the search's warning, which nothing says here
	for _, tc := range []struct {
		name, start string
		change      func(*cluster)
		warnings    []string
		errored     string
	}{
		{"at a record stamped ahead", "2026-12-01T11:20:00Z", nil, []string{line}, ""},
		{"in another zone", "2026-12-01T12:20:00+01:00", nil, []string{line}, ""},
		{"and the check fails", "2026-12-01T11:20:00Z", func(c *cluster) {
			c.firstRecords = func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
				return nil, errors.New("boom\nand more")
			}
		}, []string{noted}, unchecked},
		{"without READ", "2026-12-01T11:20:00Z", func(c *cluster) {
			c.rights = func(context.Context, string) ([]kadm.ACLOperation, error) {
				return []kadm.ACLOperation{kadm.OpWrite}, nil
			}
		}, []string{`without READ on "orders", init can't check that topic for records stamped ahead`}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clusterOf(map[string]fakeLog{"orders": log})
			if tc.change != nil {
				tc.change(c)
			}
			w, out, errs := connected(t, false, c, "orders", "bench.orders", tc.start)
			if err := through(w, 17); err != nil || errs.String() != tc.errored {
				t.Fatalf("%v, stderr %q; want %q and init goes on", err, errs, tc.errored)
			}
			if w.page.From != "2026-12-01T11:20:00Z" || w.page.To != "2026-12-01T11:40:00Z" {
				t.Errorf("window %s to %s, want the 20 minutes asked for", w.page.From, w.page.To)
			}
			if got := afterReadable(t, w, out); !slices.Equal(got, tc.warnings) {
				t.Errorf("warnings %q, want %q", got, tc.warnings)
			}
			_, said, _ := strings.Cut(out.String(), askPeak+": \n")
			if want := strings.Join(w.page.WindowNotes, "\n") + "\n"; said != want {
				t.Errorf("says %q, want %q: nothing is searched", said, want)
			}
		})
	}
}

// A typed start without READ on one topic, when the other's first records can't be read: the file
// says both.
func TestAGivenStartThatNothingChecks(t *testing.T) {
	c := clusterOf(map[string]fakeLog{"orders": busyNight(), "payments": busyNight()})
	c.rights = func(_ context.Context, name string) ([]kadm.ACLOperation, error) {
		if name == "payments" {
			return []kadm.ACLOperation{kadm.OpDescribe}, nil
		}
		return []kadm.ACLOperation{kadm.OpDescribe, kadm.OpRead, kadm.OpWrite}, nil
	}
	c.firstRecords = func(context.Context, replay.Ranges) (map[part][]time.Time, error) { return nil, errors.New("boom") }
	w, out, _ := connected(t, false, c, "orders,payments", "bench.orders", "bench.payments", "2026-11-30T21:00:00Z")
	if err := through(w, 17); err != nil {
		t.Fatal(err)
	}
	want := []string{"The window's first records couldn't be read, so init didn't check them for records stamped ahead.",
		`without READ on "payments", init can't check that topic for records stamped ahead`}
	if got := afterReadable(t, w, out); !slices.Equal(got, want) {
		t.Errorf("warnings %q, want %q", got, want)
	}
}

// payments has the last day only, one partition cut by retention.bytes, and a record stamped later than
// now. All of it counts, whichever topic is named first.
func TestASecondTopicCountsToo(t *testing.T) {
	logs := map[string]fakeLog{"orders": busyNight(), "payments": one(append(evenly(noon.Add(-24*time.Hour), noon, 5), noon.Add(2*time.Hour))...)}
	for _, sources := range []string{"orders,payments", "payments,orders"} {
		c := clusterOf(logs)
		starts, read := c.starts, c.configs
		c.starts = func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
			l, err := starts(ctx, topics...)
			if o, ok := l["payments"][0]; ok {
				o.Offset = 7
				l["payments"][0] = o
			}
			return l, err
		}
		c.configs = func(ctx context.Context, name string) (map[string]string, error) {
			values, err := read(ctx, name)
			if name == "payments" {
				values["retention.bytes"] = "1000"
			}
			return values, err
		}
		w, _, _ := connected(t, false, c, sources, "bench.a", "bench.b", "")
		if err := through(w, 17); err != nil {
			t.Fatal(err)
		}
		notes := strings.Join(w.page.WindowNotes, "\n")
		for _, want := range []string{
			"It is the busiest 20 min by number of records from 2026-11-30T12:00:00Z to 2026-12-01T12:00:00Z.",
			"Readable until about 2026-12-01T21:00:00Z",
			`"payments" holds a record stamped later than now: the search can't see the 1 record from it on.`,
		} {
			if !strings.Contains(notes, want) {
				t.Errorf("%s: no %q in\n%s", sources, want, notes)
			}
		}
	}
}

// audit's history starts after orders' peak, so the search doesn't get there: init says why, and how to.
func TestAYoungTopicCutsTheSearchShort(t *testing.T) {
	const line = `That range starts with the oldest record of "audit", and another topic goes back further: to look further back, start init again without "audit".`
	quiet := func(hours int) fakeLog { return one(evenly(noon.Add(-time.Duration(hours)*time.Hour), noon, 1)...) }
	for _, tc := range []struct {
		name  string
		audit fakeLog
		days  string
		from  string
		said  bool
	}{
		{"it starts after the peak", quiet(8), "7", "2026-12-01T11:40:00Z", true},
		{"it covers the day asked for", quiet(13), "2026-12-01", "2026-12-01T11:40:00Z", false},
		{"it is as old as the other", quiet(48), "7", "2026-11-30T21:00:00Z", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, out, errs := connected(t, false, clusterOf(map[string]fakeLog{"orders": busyNight(), "audit": tc.audit}),
				"orders,audit", "bench.orders", "bench.audit", tc.days)
			if err := through(w, 17); err != nil || errs.Len() != 0 {
				t.Fatalf("%v, stderr %q; want neither", err, errs)
			}
			afterReadable(t, w, out) // each note is on the screen and in the file
			if said := slices.Contains(w.page.WindowNotes, line); w.page.From != tc.from || said != tc.said {
				t.Errorf("window from %s, want %s; notes\n%s\nwant the line on audit: %t", w.page.From, tc.from, strings.Join(w.page.WindowNotes, "\n"), tc.said)
			}
		})
	}
}

// orders[2] has two records in the peak, and the second is twelve minutes late: no reason to pass it over.
func TestALateRecordOnAQuietPartition(t *testing.T) {
	at := func(m int) time.Time { return sampleStart.Add(time.Duration(m) * time.Minute) }
	log := append(busyNight(), []time.Time{at(-600), at(5), at(-7), at(600)})
	w, out, _ := connected(t, false, clusterOf(map[string]fakeLog{"orders": log}), "orders", "bench.orders", "")
	if err := through(w, 17); err != nil {
		t.Fatal(err)
	}
	if extra := afterReadable(t, w, out); w.page.From != stamp(at(0)) || len(extra) != 0 {
		t.Errorf("window from %s, then %q; want %s and nothing", w.page.From, extra, stamp(at(0)))
	}
}

// hiding is busyNight's partition with the record of at stamped at to.
func hiding(at, to time.Time) []time.Time {
	log := slices.Clone(busyNight()[0])
	log[slices.IndexFunc(log, func(t time.Time) bool { return t.Equal(at) })] = to
	return log
}

// hidden is the note on a partition whose first record past the window's end has older ones behind it.
func hidden(partition, first, older string) string {
	return partition + " holds a record stamped " + first + ", and behind it in the log an older one, stamped " + older + ": " +
		"the window lacks the records behind the first that are stamped before its end."
}

// A record stamped ahead can hide its partition past the window's end. The window then lacks what the
// partition received, whether init found it or the user gave its start.
func TestARecordStampedAheadHidesThePeak(t *testing.T) {
	before, during := sampleStart.Add(-bucket), sampleStart.Add(bucket) // the next records are of 20:56:00 and 21:05:12
	past := sampleStart.Add(25 * time.Minute)
	with := func(log []time.Time) map[string]fakeLog { // five others, so that no false window counts more than the peak
		return map[string]fakeLog{"orders": append(slices.Repeat(fakeLog{busyNight()[0]}, 5), log)}
	}
	const start = "2026-11-30T21:00:00Z"
	for _, tc := range []struct {
		name, answer, sources string
		logs                  map[string]fakeLog
		records               string
		want                  []string
	}{
		{"a search", "", "orders", with(hiding(before, past)), "500",
			[]string{hidden("orders[5]", "2026-11-30T21:25:00Z", "2026-11-30T20:56:00Z")}},
		{"the last 15 minutes only", "", "orders", with(hiding(during, past)), "525",
			[]string{hidden("orders[5]", "2026-11-30T21:25:00Z", "2026-11-30T21:05:12Z")}},
		{"the last 3 minutes only", "", "orders", with(hiding(sampleStart.Add(16*time.Minute+48*time.Second), past)), "584",
			[]string{hidden("orders[5]", "2026-11-30T21:25:00Z", "2026-11-30T21:17:00Z")}},
		// Two producers' clocks can be that far apart.
		{"the last minute only", "", "orders", with(hiding(sampleStart.Add(18*time.Minute+48*time.Second), past)), "594", nil},
		{"a given start", start, "orders", with(hiding(before, past)), "500",
			[]string{hidden("orders[5]", "2026-11-30T21:25:00Z", "2026-11-30T20:56:00Z")}},
		{"a given start, stamped later than now", start, "orders", with(hiding(before, noon.Add(2*time.Hour))), "500",
			[]string{hidden("orders[5]", "2026-12-01T14:00:00Z", "2026-11-30T20:56:00Z")}},
		{"on the second topic", start, "orders,payments", map[string]fakeLog{"orders": busyNight(), "payments": {hiding(before, past)}}, "200",
			[]string{hidden("payments[0]", "2026-11-30T21:25:00Z", "2026-11-30T20:56:00Z"), `"payments" has no record in this window.`}},
		// The window holds all of the partition's records then, only not in the right minutes.
		{"a stamp inside the window", "", "orders", with(hiding(before, sampleStart.Add(15*time.Minute))), "605", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, out, errs := connected(t, false, clusterOf(tc.logs), slices.Concat([]string{tc.sources},
				strings.Split("bench."+strings.ReplaceAll(tc.sources, ",", ",bench."), ","), []string{tc.answer})...)
			if err := through(w, 17); err != nil || errs.Len() != 0 {
				t.Fatalf("%v, stderr %q; want neither", err, errs)
			}
			if w.page.From != start || !strings.Contains(w.page.WindowNotes[0], ": "+tc.records+" records, ") {
				t.Errorf("window from %s: %s; want %s and %s records", w.page.From, w.page.WindowNotes[0], start, tc.records)
			}
			if got := afterReadable(t, w, out); !slices.Equal(got, tc.want) {
				t.Errorf("notes\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// lateLog is busyNight's partition, whose window ends at night, and a dozen records of the afternoon that
// come in after the first one past it.
func lateLog(night time.Time) []time.Time {
	log := slices.Clone(busyNight()[0])
	i := slices.IndexFunc(log, func(t time.Time) bool { return !t.Before(night) })
	return slices.Insert(log, i+1, evenly(night.Add(-4*time.Hour), night.Add(-3*time.Hour), 1)...)
}

// Late records after the window look like those that a record stamped ahead hides. The record before the
// first one is newer than they are: the window lacks none of what was sent in it, and init says nothing.
func TestLateRecordsAreNotHidden(t *testing.T) {
	night := sampleStart.Add(windowLength)
	batch := busyNight()[0][:slices.Index(busyNight()[0], night)] // it ends with its peak
	straggler := append(slices.Clone(batch), night.Add(51*time.Second), night.Add(-3*time.Minute))
	past := night.Add(bucket)
	after := func(last time.Time) []time.Time { // last is stamped on the record before the one stamped ahead
		log := hiding(sampleStart.Add(-bucket), past) // the next record is of 20:56:00
		log[slices.Index(log, past)-1] = last
		return log
	}
	four := slices.Repeat(fakeLog{busyNight()[0]}, 4) // so that no false window counts more than the peak
	real := []string{hidden("orders[5]", "2026-11-30T21:25:00Z", "2026-11-30T20:56:00Z")}
	for _, tc := range []struct {
		name string
		log  fakeLog
		want []string
	}{
		{"a straggler after a batch that ends with its peak", fakeLog{straggler, straggler}, nil},
		{"a backfill right after the window", fakeLog{lateLog(night), lateLog(night)}, nil},
		{"a backfill, and another partition's record is stamped ahead", slices.Concat(fakeLog{lateLog(night)}, four, fakeLog{hiding(sampleStart.Add(-bucket), past)}), real},
		{"stamped ahead, after one a minute newer than the next", slices.Concat(four, four[:1], fakeLog{after(sampleStart.Add(-3 * time.Minute))}), real},
		{"over a minute newer", slices.Concat(four, four[:1], fakeLog{after(sampleStart.Add(-3*time.Minute + time.Second))}), nil},
	} {
		for _, answer := range []string{"", "2026-11-30T21:00:00Z"} {
			t.Run(tc.name+" "+answer, func(t *testing.T) {
				c, reads := clusterOf(map[string]fakeLog{"orders": tc.log}), 0
				read := c.firstRecords
				c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
					reads++
					return read(ctx, rs)
				}
				w, out, errs := connected(t, false, c, "orders", "bench.orders", answer)
				if err := through(w, 17); err != nil || errs.Len() != 0 || w.page.From != "2026-11-30T21:00:00Z" {
					t.Fatalf("%v, stderr %q, window from %s; want neither, and 2026-11-30T21:00:00Z", err, errs, w.page.From)
				}
				if got := afterReadable(t, w, out); !slices.Equal(got, tc.want) {
					t.Errorf("notes\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
				}
				if reads != 3 { // the window's first records, those after it, and one read more for all partitions
					t.Errorf("read first records %d times, want 3", reads)
				}
			})
		}
	}
}

// Without the record before the first one, nothing tells late records from hidden ones. The note is true of
// both, so it stays, and init says no more than that.
func TestTheNoteStaysWithoutTheRecordBefore(t *testing.T) {
	night := sampleStart.Add(windowLength)
	alone := lateLog(night)
	alone = append(make([]time.Time, 7), alone[slices.Index(alone, night):]...) // seven deleted records: the log starts at the first one past the window
	quiet := busyNight()[0]
	for _, tc := range []struct {
		name string
		log  fakeLog
		last func() (map[part][]time.Time, error) // from the third read on, nil for the cluster's own
		note string
	}{
		{"the read fails", fakeLog{lateLog(night), quiet}, func() (map[part][]time.Time, error) { return nil, errors.New("boom\nand more") }, "orders[0]"},
		{"READ is refused by now", fakeLog{lateLog(night), quiet}, func() (map[part][]time.Time, error) { return nil, kerr.TopicAuthorizationFailed }, "orders[0]"},
		// A compacted offset, or a transaction marker's.
		{"it gives no two records", fakeLog{lateLog(night), quiet}, func() (map[part][]time.Time, error) { return nil, nil }, "orders[0]"},
		{"the log starts there", fakeLog{quiet, quiet, alone}, nil, "orders[2]"},
	} {
		for _, answer := range []string{"", "2026-11-30T21:00:00Z"} {
			t.Run(tc.name+" "+answer, func(t *testing.T) {
				c, reads := clusterOf(map[string]fakeLog{"orders": tc.log, "bench.orders": make(fakeLog, len(tc.log))}), 0
				starts, _ := c.starts(context.Background(), "orders")
				read := c.firstRecords
				c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
					for p, r := range rs["orders"] {
						if first := starts["orders"][p].Offset; r.Start < first { // a broker refuses it, and -1 is the log's end
							t.Errorf("reads orders[%d] from %d, and its log starts at %d", p, r.Start, first)
							return nil, errors.New("offset out of range")
						}
					}
					if reads++; reads >= 3 && tc.last != nil {
						return tc.last()
					}
					return read(ctx, rs)
				}
				w, out, errs := connected(t, false, c, "orders", "bench.orders", answer)
				if err := through(w, 17); err != nil || errs.Len() != 0 || len(w.todo) != 0 {
					t.Fatalf("%v, stderr %q, to do %q; want none of them", err, errs, w.todo)
				}
				if got, want := afterReadable(t, w, out), []string{hidden(tc.note, "2026-11-30T21:20:00Z", "2026-11-30T17:20:00Z")}; !slices.Equal(got, want) {
					t.Errorf("notes\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
				}
			})
		}
	}
}

// After a given start, a call for what follows the window only warns.
func TestAGivenStartWhoseEndNothingChecks(t *testing.T) {
	const noted = "The records after the window couldn't be read, so init didn't check whether one stamped ahead hides some of the window's."
	boom := errors.New("boom\nand more") // no comment in the file can hold the newline
	for _, tc := range []struct {
		name    string
		change  func(*cluster)
		errored string
	}{
		{"no log ends", func(c *cluster) {
			c.ends = func(context.Context, ...string) (kadm.ListedOffsets, error) { return nil, boom }
		}, "The records after the window can't be read: log end offsets: boom\nand more\n"},
		{"no records", func(c *cluster) {
			read, reads := c.firstRecords, 0
			c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
				if reads++; reads == 2 {
					return nil, boom
				}
				return read(ctx, rs)
			}
		}, "The records after the window can't be read: boom\nand more\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clusterOf(map[string]fakeLog{"orders": busyNight()})
			tc.change(c)
			w, out, errs := connected(t, false, c, "orders", "bench.orders", "2026-11-30T21:00:00Z")
			if err := through(w, 17); err != nil || errs.String() != tc.errored {
				t.Fatalf("%v, stderr %q; want %q and init goes on", err, errs, tc.errored)
			}
			if got := afterReadable(t, w, out); !slices.Equal(got, []string{noted}) {
				t.Errorf("notes %q, want %q", got, noted)
			}
		})
	}
}

// Without READ on a topic, the others are checked all the same, and the file says which one isn't.
func TestWithoutREAD(t *testing.T) {
	const that, those = " init can't check that topic for records stamped ahead", " init can't check those topics for records stamped ahead"
	const night, morning = "2026-11-30T21:00:00Z", "2026-12-01T10:10:00Z" // the peaks of busyNight and aheadLog
	boom := ""
	for _, name := range []string{"orders", "payments", "bench.orders", "bench.payments"} {
		boom += fmt.Sprintf("The rights to topic %q can't be checked: boom\n", name)
	}
	type rights = func(context.Context, string) ([]kadm.ACLOperation, error)
	only := func(others []kadm.ACLOperation, denied ...string) rights {
		return func(_ context.Context, name string) ([]kadm.ACLOperation, error) {
			if slices.Contains(denied, name) {
				return []kadm.ACLOperation{kadm.OpDescribe}, nil
			}
			return others, nil
		}
	}
	every, unknown := []kadm.ACLOperation{kadm.OpDescribe, kadm.OpRead, kadm.OpWrite}, []kadm.ACLOperation(nil)
	todo := func(names ...string) (all []string) {
		for _, name := range names {
			all = append(all, fmt.Sprintf("give the user READ on topic %q", name))
		}
		return all
	}
	var passed []string // aheadLog's false peaks
	for _, from := range []string{"11:20", "11:15", "11:10"} {
		passed = append(passed, "Passed over: the 20 min from 2026-12-01T"+from+":00Z, because orders[0] starts it with a record stamped 2026-12-01T11:20:00Z, "+
			"and the next older one is stamped 2026-12-01T10:50:05Z: the search can't see that partition's traffic between the two.")
	}
	refusal := fmt.Errorf("reading the first records: payments[0]: %w", kerr.TopicAuthorizationFailed)
	for _, tc := range []struct {
		name    string
		orders  fakeLog
		rights  rights
		refuses []string // topics, when their first records are read
		from    string
		reads   []string // the topics of each read of first records. The last is past the window's end
		notes   []string // after the line on how long the window stays readable
		todo    []string
		errored string
	}{
		{"on one", busyNight(), only(every, "payments"), []string{"payments"}, night,
			[]string{"orders", "orders"}, []string{`without READ on "payments",` + that}, todo("payments"), ""},
		{"on one, and a false peak on the other", aheadLog(), only(every, "payments"), []string{"payments"}, morning,
			slices.Repeat([]string{"orders"}, 5), append(slices.Clone(passed), `without READ on "payments",`+that), todo("payments"), ""},
		{"on both", busyNight(), only(every, "payments", "orders"), []string{"payments", "orders"}, night,
			nil, []string{`without READ on "orders" and "payments",` + those}, todo("orders", "payments"), ""},
		// The rights are unknown, and the read is refused: for both, then for one of them. The other is read again.
		{"found out", busyNight(), only(unknown), []string{"payments"}, night,
			[]string{"orders payments", "orders", "payments", "orders", "orders"}, []string{`without READ on "payments",` + that}, todo("payments"), ""},
		{"found out, and a false peak on the other", aheadLog(), only(unknown), []string{"payments"}, morning,
			append([]string{"orders payments", "orders", "payments"}, slices.Repeat([]string{"orders"}, 5)...),
			append(slices.Clone(passed), `without READ on "payments",`+that), todo("payments"), ""},
		{"on one, and found out on the other", busyNight(), only(unknown, "payments"), []string{"payments", "orders"}, night,
			[]string{"orders", "orders"}, []string{`without READ on "payments" and "orders",` + those}, todo("payments", "orders"), ""},
		{"not known", busyNight(), func(context.Context, string) ([]kadm.ACLOperation, error) { return nil, errors.New("boom") }, nil, night,
			[]string{"orders payments", "orders payments"}, nil, nil, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clusterOf(map[string]fakeLog{"orders": tc.orders, "payments": busyNight(), "bench.orders": make(fakeLog, len(tc.orders)), "bench.payments": {nil, nil}})
			c.rights = tc.rights
			var reads []string
			read := c.firstRecords
			c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
				names := slices.Sorted(maps.Keys(rs))
				reads = append(reads, strings.Join(names, " "))
				if slices.ContainsFunc(names, func(name string) bool { return slices.Contains(tc.refuses, name) }) {
					return nil, refusal
				}
				return read(ctx, rs)
			}
			w, out, errs := connected(t, false, c, "orders,payments", "bench.orders", "bench.payments", "1")
			err := through(w, 17)
			if err != nil || errs.String() != tc.errored || w.page.From != tc.from {
				t.Errorf("window from %q, %v, stderr %q; want %s and %q", w.page.From, err, errs, tc.from, tc.errored)
			}
			if !slices.Equal(w.todo, tc.todo) || !slices.Equal(reads, tc.reads) {
				t.Errorf("to do %q after reads of %q, want %q after %q", w.todo, reads, tc.todo, tc.reads)
			}
			if got := afterReadable(t, w, out); !slices.Equal(got, tc.notes) {
				t.Errorf("warnings\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.notes, "\n"))
			}
		})
	}
}

func TestAFailedSearch(t *testing.T) {
	at := func(h int) time.Time { return noon.Add(-time.Duration(h) * time.Hour) }
	gap := fakeLog{{at(72), at(2)}, {at(70), at(3)}} // nothing on November 29 and 30
	const none = "a search by time finds no record there"
	const back = "Come back after 2026-12-01T12:05:00Z"
	boom := errors.New("boom")
	fails := func(context.Context, ...string) (kadm.ListedOffsets, error) { return nil, boom }
	failsAt := func(at time.Time) func(*cluster) {
		return func(c *cluster) {
			asked := c.offsetsAt
			c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
				if ms == at.UnixMilli() {
					return nil, boom
				}
				return asked(ctx, ms, topics...)
			}
		}
	}
	for _, tc := range []struct {
		name, answer string
		log          fakeLog
		change       func(*cluster)
		reason       string
		ends         bool // init, on a terminal too
	}{
		{"a missing partition", "", busyNight(), func(c *cluster) {
			asked := c.offsetsAt
			c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
				l, err := asked(ctx, ms, topics...)
				if ms == at(1).UnixMilli() {
					delete(l["orders"], 1)
				}
				return l, err
			}
		}, "offsets at 2026-12-01T11:00:00Z: no answer for orders[1]", false},
		{"no answer", "", busyNight(), func(c *cluster) {
			starts := c.starts
			c.starts = func(context.Context, ...string) (kadm.ListedOffsets, error) { c.starts = starts; return nil, boom }
		}, "log start offsets: boom", false},
		{"no end", "", busyNight(), func(c *cluster) {
			ends := c.ends
			c.ends = func(context.Context, ...string) (kadm.ListedOffsets, error) { c.ends = ends; return nil, boom }
		}, "log end offsets: boom", false},
		{"no look past now", "", busyNight(), failsAt(noon.Add(time.Minute + 250*time.Millisecond)), "offsets at 2026-12-01T12:01:00.25Z: boom", false},
		{"no look past the window", "2026-11-30T20:00:00Z", busyNight(), failsAt(sampleStart.Add(-40 * time.Minute)), "offsets at 2026-11-30T20:20:00Z: boom", false},
		{"the run's own look", "", busyNight(), func(c *cluster) {
			window := c.window
			c.window = func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error) {
				c.window = window // it works from then on
				return nil, nil, boom
			}
		}, "boom", false},
		{"nothing left to replay", "", busyNight(), func(c *cluster) {
			window := c.window
			c.window = func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error) {
				c.window = window
				return replay.Ranges{"orders": {0: {Start: 9, End: 9}, 1: {}}}, nil, nil
			}
		}, none + ": the newest is from 2026-12-01T11:59:00Z", false},
		{"a refusal that doesn't come back", "", busyNight(), func(c *cluster) {
			read := c.firstRecords
			c.firstRecords = func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
				c.firstRecords = read
				return nil, kerr.TopicAuthorizationFailed
			}
		}, "checking the window from 2026-11-30T21:00:00Z: " + kerr.TopicAuthorizationFailed.Error() + ". Give that time instead to take it unchecked", false},
		{"no read past the window", "", busyNight(), func(c *cluster) {
			read, reads := c.firstRecords, 0
			c.firstRecords = func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
				if reads++; reads == 2 {
					return nil, boom
				}
				return read(ctx, rs)
			}
		}, "checking the window from 2026-11-30T21:00:00Z: boom. Give that time instead to take it unchecked", false},
		{"a bad answer", "0", busyNight(), nil, "days back must be 1 to 31", false},
		{"before the history", "2026-11-28", busyNight(), nil,
			"no whole 5 minutes there: the chosen topics' history starts at 2026-11-29T12:00:00Z, and it is now 2026-12-01T12:00:00Z", false},
		{"no record in the range", "2026-11-29", gap, nil, none + ": the newest is from 2026-12-01T10:00:00Z", false},
		{"no record from the start on", "2026-11-28T11:00:00Z", busyNight(), nil, none + ": the newest is from 2026-12-01T11:59:00Z", false},
		// 10:30 and 10:40 are there, behind a record stamped an hour ahead of them.
		{"no record that isn't hidden", "2026-12-01T10:30:00Z", fakeLog{{at(3), at(2), noon.Add(-30 * time.Minute), noon.Add(-90 * time.Minute), noon.Add(-80 * time.Minute),
			noon.Add(-20 * time.Minute)}}, nil, none + ": the newest is from 2026-12-01T11:40:00Z", false},
		// A record stamped a year ahead comes before the one that the day received.
		{"no record that a search can see", "2026-11-30", fakeLog{{at(72), noon.Add(365 * 24 * time.Hour), at(20)}, {at(71), at(2)}}, nil,
			"no record found there: one is stamped 2027-12-01T12:00:00Z, later than now, and a search by time can't see the records after it", false},
		// The clock is 250 ms past noon.
		{"no record, and the newest a minute ahead", "2026-11-29", fakeLog{{at(72), at(2), noon.Add(time.Minute)}}, nil, none + ": the newest is from 2026-12-01T12:01:00Z", false},
		{"no record, and the newest over a minute ahead", "2026-11-29", fakeLog{{at(72), at(2), noon.Add(61 * time.Second)}}, nil,
			"no record found there: one is stamped 2026-12-01T12:01:01Z, later than now, and a search by time can't see the records after it", false},
		{"no record, and the newest unknown", "2026-11-29", gap, func(c *cluster) { c.newest = fails }, none, false},
		{"no record, and none at all by now", "2026-11-29", gap, func(c *cluster) {
			c.newest = func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
				return c.offsetsAt(ctx, noon.UnixMilli(), topics...) // -1 for each
			}
		}, none, false},
		{"too new", "", one(noon.Add(-3 * time.Minute)), nil,
			"the chosen topics' history starts at 2026-12-01T11:57:00Z: there is no whole 5 minutes yet. " + back, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			begin := func(terminal bool, answers ...string) (*wizard, *bytes.Buffer, *bytes.Buffer) {
				c := clusterOf(map[string]fakeLog{"orders": tc.log})
				if tc.change != nil {
					tc.change(c)
				}
				return connected(t, terminal, c, append([]string{"orders", "bench.orders"}, answers...)...)
			}
			failed := "where to look for the peak: " + tc.reason

			w, out, _ := begin(false, tc.answer, "2026-11-30T21:00:00Z")
			if err := through(w, 17); message(err) != failed || strings.Count(out.String(), askPeak) != 1 || w.page.From != "" {
				t.Errorf("through a pipe: %v after %q, window from %q; want %q", err, prompts(out), w.page.From, failed)
			}
			second := "2026-11-30T21:00:00Z"
			if len(tc.log[0]) < 10 {
				second = "2026-12-01T10:00:00Z"
			}
			w, out, errs := begin(true, tc.answer, second)
			err := through(w, 17)
			asked := strings.Count(out.String(), askPeak)
			if tc.ends && (message(err) != failed || asked != 1) {
				t.Errorf("on a terminal: %v, asked %d times; want %q", err, asked, failed)
			}
			if !tc.ends && (err != nil || errs.String() != tc.reason+"\n" || asked != 2 || w.page.From != second) {
				t.Errorf("on a terminal: %v, stderr %q, asked %d times, window from %q; want %q, then %s", err, errs, asked, w.page.From, tc.reason, second)
			}
		})
	}
}

// Configs that can't be read aren't configs without a limit.
func TestUnreadableConfigs(t *testing.T) {
	c := clusterOf(map[string]fakeLog{"orders": busyNight(), "payments": busyNight()})
	read := c.configs
	c.configs = func(ctx context.Context, name string) (map[string]string, error) {
		if name == "payments" {
			return map[string]string{}, errors.New("boom")
		}
		return read(ctx, name)
	}
	w, out, errs := connected(t, false, c, "orders,payments", "bench.orders", "bench.payments", "1")
	err := through(w, 17)
	if want := `The configs of topic "payments" can't be read: boom` + "\n"; err != nil || errs.String() != want {
		t.Errorf("%v, stderr %q; want %q and init goes on", err, errs, want)
	}
	if want := "How long it stays readable is unknown: the topics' configs can't be read."; !slices.Contains(w.page.WindowNotes, want) {
		t.Errorf("notes %q, stdout %q; want %q", w.page.WindowNotes, out, want)
	}
}
