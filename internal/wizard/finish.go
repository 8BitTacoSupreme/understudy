package wizard

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

const maxMatches = 20 // topics listed for one search

var topicName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

// askTopics is question 15, and the rights to the topics it takes (R2).
func (w *wizard) askTopics(ctx context.Context) error {
	names := slices.Collect(maps.Keys(w.c.topics))
	w.as = aliases(names)
	for _, a := range w.as {
		if !slices.ContainsFunc(names, func(name string) bool { from, _, _ := mirrorOf(w.as, name); return from == a }) {
			fmt.Fprintf(w.o.Out, "MirrorMaker 2 copies from %q to this cluster, but no topic is named %s.…: its mirrors may keep their original names\n", a, a)
		}
	}
	for w.sources == nil { // a search takes no topic
		_, err := w.q.ask(question{name: "the topics to replay", text: "Topics to replay, by exact name, comma-separated, or part of a name to search",
			check: func(v string) (answer string, err error) {
				w.sources, err = w.take(ctx, v)
				return v, err
			}})
		if err != nil {
			return err
		}
	}
	for _, name := range w.sources {
		note, _ := label(w.as, w.links, name)
		w.page.Topics = append(w.page.Topics, topicPair{Name: name, Note: note})
		fmt.Fprintln(w.o.Out, w.about(name))
		if !w.may(ctx, name, kadm.OpRead) {
			w.unread = append(w.unread, name)
		}
	}
	return nil
}

// take is the topics that an answer to question 15 names. On a terminal, one that isn't a visible
// topic is a search: it lists the matches and takes none.
func (w *wizard) take(ctx context.Context, answer string) ([]string, error) {
	names := strings.Split(answer, ",")
	for i := range names {
		name := strings.TrimSpace(names[i])
		_, visible := w.c.topics[name]
		switch {
		case !visible && len(names) == 1 && w.o.Terminal:
			w.search(name)
			return nil, nil
		case !visible:
			return nil, fmt.Errorf("no topic %q is visible to this user", name)
		case w.internal(name):
			return nil, fmt.Errorf("%q is an internal topic", name)
		case slices.Contains(names[:i], name):
			return nil, fmt.Errorf("%q is named twice", name)
		}
		names[i] = name
	}
	oldest, err := w.offsets(ctx, names, "offsets of the oldest records", w.after(0))
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if _, some := stamped(oldest[name]); !some {
			return nil, fmt.Errorf("%q holds no record", name)
		}
	}
	w.oldest = oldest
	return names, nil
}

// search lists the topics with s in their names.
func (w *wizard) search(s string) {
	var found []string
	internal := ""
	for _, name := range slices.Sorted(maps.Keys(w.c.topics)) {
		switch {
		case !strings.Contains(strings.ToLower(name), strings.ToLower(s)):
		case w.internal(name):
			internal = ", apart from internal ones"
		default:
			found = append(found, name)
		}
	}
	for _, name := range found[:min(len(found), maxMatches)] {
		fmt.Fprintln(w.o.Out, w.about(name))
	}
	switch len(found) {
	case 0:
		fmt.Fprintf(w.o.Out, "no topic visible to this user has %q in its name%s\n", s, internal)
	case 1:
		fmt.Fprintln(w.o.Out, "1 topic matches")
	default:
		more := ""
		if len(found) > maxMatches {
			more = fmt.Sprintf(". These are the first %d: type more of the name", maxMatches)
		}
		fmt.Fprintf(w.o.Out, "%s match%s\n", count(len(found), "topic"), more)
	}
}

// internal reports a topic that init neither lists nor takes.
func (w *wizard) internal(name string) bool {
	return w.c.topics[name].internal || strings.HasPrefix(name, "_") || ownTopic(w.as, name)
}

// about is the line on a visible topic.
func (w *wizard) about(name string) string {
	t := w.c.topics[name]
	text, _ := label(w.as, w.links, name)
	return fmt.Sprintf("  %s  %s, RF %d, %s", name, count(t.partitions, "partition"), t.rf, text)
}

// may reports whether the user has each of ops on a topic, as far as the broker says. One that is
// missing is left to do.
func (w *wizard) may(ctx context.Context, name string, ops ...kadm.ACLOperation) bool {
	has, err := w.c.rights(ctx, name)
	if err != nil {
		fmt.Fprintf(w.o.Err, "The rights to topic %q can't be checked: %v\n", name, err)
		return true
	}
	all := true
	for _, op := range ops {
		if len(has) > 0 && !slices.Contains(has, op) {
			all = false
			w.lacks(op, name)
		}
	}
	return all
}

func (w *wizard) lacks(op kadm.ACLOperation, name string) {
	w.todo = append(w.todo, fmt.Sprintf("give the user %s on topic %q", op, name))
}

// askTargets is question 16, once for each topic, and the rights to the targets and to groups.
func (w *wizard) askTargets(ctx context.Context) error {
	for i, source := range w.sources {
		target, err := w.q.ask(question{name: "the topic to replay " + source + " into", text: "The topic to replay " + source + " into", check: w.target})
		if err != nil {
			return err
		}
		w.page.Topics[i].ReplayAs = target
		from := w.c.topics[source]
		more, largest := "", w.largest(ctx, source)
		if largest > defaultLargest {
			more = fmt.Sprintf(" --config max.message.bytes=%d", largest)
			fmt.Fprintf(w.o.Out, "%s takes batches of up to %s bytes, but the replay's producer refuses a record above target.producer.batchBytes (131,072): raise that if %[1]s holds larger records\n",
				source, run.Thousands(largest))
		}
		to, visible := w.c.topics[target]
		if !visible {
			if w.conn.protocol != "PLAINTEXT" {
				more += " --command-config client.properties"
			}
			w.todo = append(w.todo, fmt.Sprintf("create %q, which doesn't exist or which your user may not see: "+
				"kafka-topics --bootstrap-server %s --create --topic %s --partitions %d --replication-factor %d%s",
				target, shellWord(w.conn.bootstrap), target, from.partitions, from.rf, more))
			continue
		}
		if to.partitions != from.partitions { // preflight's warning
			fmt.Fprintf(w.o.Out, "%s has %s and %s has %s: keys are hashed again, so the replay's partition skew can differ from the source's\n",
				target, count(to.partitions, "partition"), source, run.Thousands(int64(from.partitions)))
		}
		if n := w.largest(ctx, target); n > 0 && n < largest {
			fmt.Fprintf(w.o.Out, "%s refuses batches above %s bytes (max.message.bytes), and %s takes up to %s\n",
				target, run.Thousands(n), source, run.Thousands(largest))
		}
		oldest, err := w.offsets(ctx, []string{target}, "offsets of the oldest records", w.after(0))
		if err != nil {
			fmt.Fprintf(w.o.Err, "Whether topic %q holds records can't be checked: %v\n", target, err)
		}
		if _, some := stamped(oldest[target]); some { // it can be somebody's, or a run's before
			w.page.Topics[i].Holds = fmt.Sprintf("%q already holds records: a run adds its own to them, and whatever reads that topic gets them", target)
			fmt.Fprintln(w.o.Out, w.page.Topics[i].Holds)
		}
		w.may(ctx, target, kadm.OpRead, kadm.OpWrite)
	}
	switch may, err := w.c.groups(ctx); {
	case err != nil:
		fmt.Fprintf(w.o.Err, "The rights to consumer groups can't be checked: %v\n", err)
	case !may:
		w.todo = append(w.todo, "give the user READ on consumer groups that start with "+config.OwnGroupPrefix)
	}
	return nil
}

const defaultLargest = 1048588 // Kafka's default for max.message.bytes

// largest is a topic's max.message.bytes, 0 when it can't be read. Question 17 says so of a source.
func (w *wizard) largest(ctx context.Context, topic string) int64 {
	c, _ := w.c.configs(ctx, topic)
	n, _ := strconv.ParseInt(c["max.message.bytes"], 10, 64)
	return n
}

// target checks an answer to question 16.
func (w *wizard) target(v string) (string, error) {
	text, isMirror := label(w.as, w.links, v)
	switch {
	case !topicName.MatchString(v) || v == "." || v == "..":
		return "", errors.New("isn't a topic name")
	case slices.Contains(w.sources, v):
		return "", fmt.Errorf("%q is one of the topics to replay", v)
	case w.internal(v):
		return "", fmt.Errorf("%q is an internal topic", v)
	case slices.ContainsFunc(w.page.Topics, func(t topicPair) bool { return t.ReplayAs == v }):
		return "", fmt.Errorf("%q is named twice", v)
	case isMirror:
		return "", fmt.Errorf("%q is %s", v, text)
	}
	return v, nil
}

// askPeak is question 17. A failed search is a bad answer to it.
func (w *wizard) askPeak(ctx context.Context) error {
	_, err := w.q.ask(question{name: "where to look for the peak",
		text: "Where to look for the peak: days back (1 to 31), a day (2026-11-30, UTC) or its start (2026-11-30T21:00:00Z)", def: "7",
		check: func(v string) (string, error) {
			now := w.o.Now().UTC().Truncate(time.Second) // when this answer came, for all of it
			l, err := parseLookback(v, now)
			if err == nil {
				err = w.findPeak(ctx, l, now)
			}
			if _, tooNew := errors.AsType[tooNewError](err); tooNew {
				err = fatal{err} // D5: init stops
			}
			return v, err
		}})
	return err
}

// findPeak searches where l says, or takes the start it gives (R4), and fills the page's window.
func (w *wizard) findPeak(ctx context.Context, l lookback, now time.Time) error {
	configs := map[string]map[string]string{}
	var bySize []string // the topics that retention.bytes can cut
	for _, name := range w.sources {
		c, err := w.c.configs(ctx, name)
		if err != nil {
			fmt.Fprintf(w.o.Err, "The configs of topic %q can't be read: %v\n", name, err)
			c = nil // unknown, not "no limit"
		}
		configs[name] = c
		if sizeLimit(c) >= 0 {
			bySize = append(bySize, name)
		}
	}
	starts, err := w.offsets(ctx, w.sources, "log start offsets", w.c.starts)
	if err != nil {
		return err
	}
	searched := l.start.IsZero()
	sized := bySize // the topics whose logs' sizes count
	if searched {
		sized = w.sources // sizeWarning needs them all
	}
	var sizes map[part]int64
	if len(sized) > 0 {
		cctx, cancel := context.WithTimeout(ctx, callTimeout)
		sizes = w.c.sizes(cctx, sized...)
		cancel()
	}
	keep := retentionOf(configs, starts, w.oldest, sizes, now)

	p := &peak{from: l.start, to: l.start.Add(windowLength)}
	if searched {
		if p, err = w.searchPeak(ctx, l, now, keep); err != nil {
			return w.orNewest(ctx, err)
		}
	}
	rs, notes, err := w.c.window(ctx, w.sources, p.from, p.to)
	switch {
	case err != nil:
		return err
	case rs.Offsets() == 0:
		return w.orNewest(ctx, errNoRecords)
	}
	if err := (replay.Schedule{From: p.from, Length: p.to.Sub(p.from)}).CheckSameTraffic(windowLength, 1); err != nil {
		return err
	}
	var unchecked []string // what wasn't checked for records stamped ahead: the file says it too
	if !searched {
		if p, err = given(ctx, rs, l.start, now, keep, w.firstRecords); err != nil {
			fmt.Fprintf(w.o.Err, "The window's first records can't be read: %v\n", err)
			// Without the error's text, which a comment may not be able to hold.
			unchecked = append(unchecked, "The window's first records couldn't be read, so init didn't check them for records stamped ahead.")
		}
	}
	after, err := w.offsets(ctx, w.sources, "offsets at "+stamp(p.to), w.after(p.to.UnixMilli()))
	if err != nil {
		return err
	}
	warnings, ends, err := w.warnings(ctx, configs, rs, after, searched)
	if err != nil {
		return err
	}
	// Before hides, which can read the window's last record again with the one behind it: where that record
	// is the window's only one, heads then has both.
	window, read := windowMean(rs, w.c.heads)
	if len(unchecked) == 0 { // else the user would wait for a second read that fails like the first
		p.hides, err = w.hides(ctx, after, p.to)
		switch {
		case err != nil && searched:
			return uncheckable(p.from, now, err)
		case err != nil:
			fmt.Fprintf(w.o.Err, "The records after the window can't be read: %v\n", err)
			unchecked = append(unchecked, "The records after the window couldn't be read, so init didn't check whether one stamped ahead hides some of the window's.")
		}
	}

	if len(w.unread) > 0 {
		var names []string
		for _, name := range w.unread {
			names = append(names, fmt.Sprintf("%q", name))
		}
		which := "that topic"
		if len(names) > 1 {
			which = "those topics"
		}
		unchecked = append(unchecked, fmt.Sprintf("without READ on %s, init can't check %s for records stamped ahead", strings.Join(names, " and "), which))
	}
	if searched && len(w.unread) == 0 {
		logs, known := logsHold(configs, starts, ends, sizes)
		if known && read {
			if note := sizeWarning(logs, window); note != "" {
				warnings = append(warnings, note)
			}
		}
	}
	w.page.From, w.page.To = stamp(p.from), stamp(p.to)
	w.page.WindowNotes = slices.Concat(p.lines(rs), unchecked, notes, warnings)
	if searched {
		w.page.WindowNotes = append(w.page.WindowNotes, bytesPointer)
	}
	for _, note := range w.page.WindowNotes {
		fmt.Fprintln(w.o.Out, note)
	}
	return nil
}

func (w *wizard) searchPeak(ctx context.Context, l lookback, now time.Time, keep retention) (*peak, error) {
	oldest := map[string]time.Time{}
	for _, name := range w.sources {
		oldest[name], _ = stamped(w.oldest[name])
	}
	start, end, young, err := l.span(oldest, now)
	if err != nil {
		return nil, err
	}
	list := func(ctx context.Context, ms int64) (kadm.ListedOffsets, error) {
		return w.c.offsetsAt(ctx, ms, w.sources...)
	}
	g, err := sample(ctx, list, w.parts(w.sources), start, end, func(done, calls int) {
		fmt.Fprintf(w.o.Out, "searched %s of %s boundaries\n", run.Thousands(int64(done)), run.Thousands(int64(calls)))
	})
	if err != nil {
		return nil, err
	}
	p, err := pick(ctx, g, now, keep, w.firstRecords)
	if err != nil {
		return nil, err
	}
	p.young = young
	return p, nil
}

// firstRecords is the cluster's, for the topics with READ: only those are checked. A refusal shows
// that READ is missing where the broker didn't say it before: which topic it is about is in no
// field, so each is then read by itself, and those that aren't refused once more.
func (w *wizard) firstRecords(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
	rs = maps.Clone(rs)
	for _, name := range w.unread {
		delete(rs, name)
	}
	for len(rs) > 0 {
		first, err := w.c.firstRecords(ctx, rs)
		if !errors.Is(err, kerr.TopicAuthorizationFailed) {
			return first, err
		}
		asked := len(rs)
		for _, name := range w.sources {
			r, left := rs[name]
			if !left {
				continue
			}
			if _, err := w.c.firstRecords(ctx, replay.Ranges{name: r}); errors.Is(err, kerr.TopicAuthorizationFailed) {
				w.unread = append(w.unread, name)
				w.lacks(kadm.OpRead, name)
				delete(rs, name)
			}
		}
		if len(rs) == asked {
			return nil, err // no topic is refused by itself
		}
	}
	return nil, nil
}

// orNewest adds the time of the newest record to errNoRecords, on brokers that can say it (R14).
func (w *wizard) orNewest(ctx context.Context, err error) error {
	if !errors.Is(err, errNoRecords) {
		return err
	}
	l, _ := w.offsets(ctx, w.sources, "newest records", w.c.newest)
	newest := int64(-1) // an empty partition's
	l.Each(func(o kadm.ListedOffset) { newest = max(newest, o.Timestamp) })
	if newest < 0 { // no answer, or no record left
		return err
	}
	if t := time.UnixMilli(newest); t.After(w.o.Now().Add(slack)) {
		return fmt.Errorf("no record found there: one is stamped %s, later than now, and a search by time can't see the records after it", stamp(t))
	}
	return fmt.Errorf("%w: the newest is from %s", err, stamp(time.UnixMilli(newest)))
}

// hides checks what follows the window that ends at to as stampedAhead checks a window: a record stamped
// ahead that comes first there hides the ones before to that are behind it. Late records look the same
// there, but the record before the first one is newer than they are. after is the offsets at to.
func (w *wizard) hides(ctx context.Context, after kadm.ListedOffsets, to time.Time) (*passed, error) {
	ends, err := w.offsets(ctx, w.sources, "log end offsets", w.c.ends)
	if err != nil {
		return nil, err
	}
	rest := replay.Ranges{}
	for name, ps := range after {
		rest[name] = map[int32]replay.Range{}
		for p, o := range ps {
			rest[name][p] = replay.Range{Start: o.Offset, End: ends[name][p].Offset}
		}
	}
	first, err := w.firstRecords(ctx, rest)
	if err != nil {
		return nil, err
	}
	judge := func() *passed { // it reads nothing, so there is no error
		h, _ := stampedAhead(ctx, func(context.Context, replay.Ranges) (map[part][]time.Time, error) { return first, nil }, rest, to)
		return h
	}
	h := judge()
	if h == nil {
		return nil, nil
	}
	edge := replay.Ranges{} // of every partition at once: many can have late records
	for tp := range first {
		if edge[tp.topic] == nil {
			edge[tp.topic] = map[int32]replay.Range{}
		}
		if o := rest[tp.topic][tp.p].Start; o > w.oldest[tp.topic][tp.p].Offset {
			edge[tp.topic][tp.p] = replay.Range{Start: o - 1, End: o + 1}
		}
	}
	last, _ := w.c.firstRecords(ctx, edge) // without an answer h stays: what lines says of it is true of late records too
	for h != nil && len(last[h.part]) == 2 && last[h.part][0].After(h.next.Add(slack)) {
		delete(first, h.part)
		h = judge()
	}
	return h, nil
}

// warnings is what else to know about the window rs. after is the offsets at its end. None of them makes
// the search fail, but a call without an answer does. ends is where the logs end, which only a search asks for.
func (w *wizard) warnings(ctx context.Context, configs map[string]map[string]string, rs replay.Ranges, after kadm.ListedOffsets, searched bool) (out []string, ends kadm.ListedOffsets, err error) {
	unseen := map[string]int64{} // records that a record stamped later than now hides from the search
	if searched {
		// The ends first: a record that comes in between the two calls isn't counted. The clock is read
		// again, because a live topic's newest records are later than the now of the answer.
		ends, err = w.offsets(ctx, w.sources, "log end offsets", w.c.ends)
		if err != nil {
			return nil, nil, err
		}
		later := w.o.Now().Add(slack)
		ahead, err := w.offsets(ctx, w.sources, "offsets at "+stamp(later), w.after(later.UnixMilli()))
		if err != nil {
			return nil, nil, err
		}
		ends.Each(func(end kadm.ListedOffset) {
			unseen[end.Topic] += max(0, end.Offset-ahead[end.Topic][end.Partition].Offset)
		})
	}

	add := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }
	for _, name := range w.sources {
		last := 0 // partitions whose log ends with the window
		for p, r := range rs[name] {
			if r.End > r.Start && after[name][p].Timestamp == -1 {
				last++
			}
		}
		if (replay.Ranges{name: rs[name]}).Offsets() == 0 {
			add("%q has no record in this window.", name)
		}
		if strings.Contains(configs[name]["cleanup.policy"], "compact") {
			add("%q is compacted: the count is what was written, and less may be left.", name)
		}
		if _, _, mirrored := mirrorOf(w.as, name); mirrored && configs[name]["message.timestamp.type"] == "LogAppendTime" {
			add("%q is a mirror stamped with LogAppendTime: the times are when it was copied, not when it was produced.", name)
		}
		if n := unseen[name]; n > 0 {
			add("%q holds a record stamped later than now: the search can't see the %s from it on.", name, count(int(n), "record"))
		}
		switch {
		case last == 1:
			add("%q: 1 partition has records in this window and none after it. If a transaction marker ends it, a run can't finish it.", name)
		case last > 1:
			add("%q: %s have records in this window and none after it. If a transaction marker ends one, a run can't finish it.", name, count(last, "partition"))
		}
	}
	return out, ends, nil
}

// logsHold is what the topics' whole logs hold, their records by the start and end offsets. false: a log's
// size isn't known, or a topic's configs aren't, which say whether that size is the whole log's.
func logsHold(configs map[string]map[string]string, starts, ends kadm.ListedOffsets, sizes map[part]int64) (logs stored, ok bool) {
	for topic, c := range configs {
		if c == nil || isTiered(c) {
			return stored{}, false
		}
		for p, start := range starts[topic] {
			size, sized := sizes[part{topic, p}]
			if !sized {
				return stored{}, false
			}
			logs.bytes += size
			logs.records += ends[topic][p].Offset - start.Offset
		}
	}
	return logs, true
}

// windowMean is the mean size of the window's records as stored, from the batches that firstRecords has
// read of each partition: each counts by its number of records in the window, one that has a single record
// too. false: a partition with records there wasn't read, or none has any.
func windowMean(rs replay.Ranges, heads map[readAt]stored) (bytes float64, ok bool) {
	var records int64
	for topic, ps := range rs {
		for p, r := range ps {
			n := r.End - r.Start
			if n < 1 {
				continue
			}
			head, read := heads[readAt{part{topic, p}, r.Start}]
			if !read {
				return 0, false
			}
			bytes += float64(n) * float64(head.bytes) / float64(head.records)
			records += n
		}
	}
	if records == 0 {
		return 0, false
	}
	return bytes / float64(records), true
}

// sizeWarning compares the logs' mean record size with the window's: "" when it is under 1.4 times that.
// logs has records in it, at least the window's.
func sizeWarning(logs stored, window float64) string {
	mean := float64(logs.bytes) / float64(logs.records)
	if 10*mean < 14*window {
		return ""
	}
	whole := func(bytes float64) string { return run.Thousands(int64(math.Round(bytes))) }
	return fmt.Sprintf("The topics' logs hold %s bytes a record on average, and the first records of this window %s, as stored: "+
		"at other times records are larger, or batches smaller.", whole(mean), whole(window))
}

type listing = func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error)

// after lists each partition's first offset stamped at or after ms, or its end offset.
func (w *wizard) after(ms int64) listing {
	return func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
		return w.c.offsetsAt(ctx, ms, topics...)
	}
}

// offsets is what list says about topics, with an answer for every partition. what is for an error.
func (w *wizard) offsets(ctx context.Context, topics []string, what string, list listing) (kadm.ListedOffsets, error) {
	l, err := list(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	for _, p := range w.parts(topics) {
		o, ok := l.Lookup(p.topic, p.p)
		if !ok {
			o, ok = l.Lookup(p.topic, -1) // kadm gives a topic's own error there
		}
		switch {
		case !ok:
			return nil, fmt.Errorf("%s: no answer for %s", what, p)
		case o.Err != nil:
			return nil, fmt.Errorf("%s: %s: %w", what, p, o.Err)
		}
	}
	return l, nil
}

// parts is every partition of topics.
func (w *wizard) parts(topics []string) []part {
	var ps []part
	for _, name := range topics {
		for p := range w.c.topics[name].partitions {
			ps = append(ps, part{name, int32(p)})
		}
	}
	return ps
}

// askEndpoints is question 18. It scrapes each endpoint once, with the kind of client a run uses.
func (w *wizard) askEndpoints(ctx context.Context) error {
	_, err := w.q.ask(question{name: "the Prometheus endpoints",
		text: "The brokers' Prometheus endpoints, comma-separated, or :PORT for that port on every broker, empty for none yet", none: true,
		check: func(v string) (answer string, err error) {
			w.page.Metrics, err = endpoints(v, w.c.brokers)
			return v, err
		}})
	if err != nil {
		return err
	}
	if len(w.page.Metrics) == 0 {
		w.todo = append(w.todo, "give metrics.prometheus the brokers' endpoints: validate refuses the file until then")
		return nil
	}
	var blind []string // to do before all else: no step can pass
	note := func(format string, args ...any) string {
		s := fmt.Sprintf(format, args...)
		w.page.MetricsNotes = append(w.page.MetricsNotes, s)
		return s
	}
	ps := probe(ctx, &http.Client{}, w.page.Metrics)
	for _, p := range ps {
		if p.err != "" {
			hint := ""
			if u, err := url.Parse(p.url); err == nil && u.Host != "" && strings.Trim(u.Path, "/") == "" { // host:port gets /metrics
				hint = " (an exporter's path is usually /metrics)"
			}
			w.todo = append(w.todo, fmt.Sprintf("%q gives no metrics here (%s): check the address%s, and check it from the host that will run the test", p.url, p.err, hint))
			continue
		}
		switch {
		case p.broker == "":
			note("%q doesn't say which broker it is.", p.url)
		case !slices.ContainsFunc(w.c.brokers, p.is):
			// Another cluster's, or a KRaft controller's. What else it lacks says nothing about this cluster's brokers.
			w.todo = append(w.todo, note("%q reports the ID %q, and this cluster lists no broker with that ID: check the address", p.url, p.broker))
			continue
		default:
			note("%q is broker %q.", p.url, p.broker)
		}
		if len(p.judged) > 0 {
			them := "it"
			if len(p.judged) > 1 {
				them = "them"
			}
			blind = append(blind, note("%q lacks %s, and every step is judged by %s: its exporter must use %s",
				p.url, strings.Join(p.judged, "; "), them, rulesURL))
		}
		switch {
		case p.other == 1:
			note("%q lacks 1 other metric: its panel will be empty.", p.url)
		case p.other > 1:
			note("%q lacks %s: their panels will be empty.", p.url, count(p.other, "other metric"))
		}
	}
	w.todo = slices.Concat(blind, w.todo)
	none := "No endpoint reports broker %d: its capacity can't be judged."
	if slices.ContainsFunc(ps, func(p probed) bool { return p.err != "" }) {
		none = "No endpoint that answers from here reports broker %d." // the test's host may reach one that does
	}
	for _, b := range unreported(ps, w.c.brokers) {
		note(none, b.ID)
	}
	for _, line := range w.page.MetricsNotes {
		fmt.Fprintln(w.o.Out, line)
	}
	return nil
}

// askName is question 19.
func (w *wizard) askName(context.Context) (err error) {
	w.page.Name, err = w.q.ask(question{name: "the test's name", text: "A name for this test", check: shortName})
	return err
}

// finish writes the file, reads it back, and says what is left to do and what comes next. An error
// means that it wrote none.
func (w *wizard) finish() error {
	w.page.Made = w.o.Now().UTC().Format(time.DateOnly)
	b, err := render(w.page)
	if err != nil {
		return err
	}
	if err := create(w.o.Path, b); err != nil {
		return err
	}
	unsupported, err := readBack(w.o.Path)
	if err != nil {
		w.todo = slices.Insert(w.todo, 0, fmt.Sprintf("Load refuses this file (%v): that is a bug in init, please report it", err))
	}
	for _, u := range unsupported {
		if !strings.HasPrefix(u, "clusters."+w.page.Key+".metrics.prometheus:") { // question 18 left that one to do
			w.todo = append(w.todo, u)
		}
	}

	say := func(format string, args ...any) { fmt.Fprintf(w.o.Out, format+"\n", args...) }
	left := "nothing"
	if len(w.todo) > 0 {
		left = count(len(w.todo), "thing")
		say("Left to do before a run can pass:")
	}
	for i, todo := range w.todo {
		say("  %d. %s", i+1, todo)
	}
	if w.page.Mechanism != "" || w.page.Cert != "" { // a user of its own, whose rights init can't all see
		say("The ACLs a run needs:")
		for _, t := range w.page.Topics {
			say("  READ on topic %q", t.Name)
		}
		for _, t := range w.page.Topics {
			say("  READ and WRITE on topic %q", t.ReplayAs)
		}
		say("  READ and DELETE on consumer groups that start with %s", config.OwnGroupPrefix)
	}
	file := ""
	if w.o.Path != "understudy.yaml" { // the default of every command
		file = " -c " + shellWord(w.o.Path)
	}
	say("A default run takes about 2 hours when every step passes, and up to 5.7.")
	say("Next: understudy validate%s", file)
	say("      understudy preflight%s", file)
	say("wrote %s; %s left to do", w.o.Path, left)
	return nil
}

// unquoted matches a word that a shell takes as it is.
var unquoted = regexp.MustCompile(`^[\pL\pN_./,:@%+-]+$`)

// shellWord is s as one word of a command: in single quotes when a shell would split or expand it.
func shellWord(s string) string {
	if unquoted.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// stamped is the time of a topic's oldest record, given each partition's. false: it holds none.
func stamped(oldest map[int32]kadm.ListedOffset) (time.Time, bool) {
	ms := int64(math.MaxInt64)
	for _, o := range oldest {
		if o.Timestamp != -1 {
			ms = min(ms, o.Timestamp)
		}
	}
	return time.UnixMilli(ms), ms != math.MaxInt64
}
