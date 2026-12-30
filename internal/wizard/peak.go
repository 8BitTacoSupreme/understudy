package wizard

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

const (
	windowLength = 20 * time.Minute // tests.keepUp.stepMinutes × the lowest multiple, at the defaults (R18)
	slack        = time.Minute      // a stamp further out of line than this is out of line
	maxPassed    = 20               // windows passed over for a record stamped ahead
	fewRecords   = 100              // records of each partition read to check a window
)

// bytesPointer is the last of what init says about a window that it chose among others.
const bytesPointer = "If your records differ in size, the busiest 20 min by bytes can be another window: " +
	"look at your brokers' bytes-in graph, and change from and to in the file to test that one."

// lookback is question 17's answer. One field is set.
type lookback struct {
	days       int
	day, start time.Time
}

func parseLookback(s string, now time.Time) (lookback, error) {
	if strings.Trim(s, "0123456789") == "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > 31 {
			return lookback{}, errors.New("days back must be 1 to 31")
		}
		return lookback{days: n}, nil
	}
	if day, err := time.Parse(time.DateOnly, s); err == nil {
		if day.After(now) {
			return lookback{}, errors.New("that day hasn't started yet")
		}
		return lookback{day: day}, nil
	}
	start, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return lookback{}, errors.New("must be a number of days, a day (2026-11-30) or a time (2026-11-30T21:00:00Z)")
	}
	if start.Add(windowLength).After(now) {
		return lookback{}, errors.New("the 20 minutes from there end after now")
	}
	return lookback{start: start}, nil
}

// span is the range to search, both ends on the grid. oldest is each topic's oldest record. young is
// the topic without which the range would start earlier: "" if none would.
func (l lookback) span(oldest map[string]time.Time, now time.Time) (start, end time.Time, young string, err error) {
	up := func(t time.Time) time.Time { return t.Add(bucket - 1).Truncate(bucket) }
	var history time.Time // of all the topics together: it starts where the latest topic's does
	var next time.Time    // where it would start without that topic
	var latest string
	for name, t := range oldest {
		if t.After(history) {
			history, next, latest = t, history, name
		} else if t.After(next) {
			next = t
		}
	}
	first, last := up(history), now.Truncate(bucket)
	if first.Add(bucket).After(last) {
		return start, end, "", tooNewError{history, first.Add(bucket)}
	}
	start, end = l.day, l.day.Add(24*time.Hour)
	if l.days > 0 {
		start, end = up(now.Add(-time.Duration(l.days)*24*time.Hour)), last
	}
	if start.Before(first) {
		start = first
		if !next.IsZero() && up(next).Before(first) {
			young = latest
		}
	}
	if end.After(last) {
		end = last
	}
	if start.Add(bucket).After(end) {
		return start, end, "", fmt.Errorf("no whole 5 minutes there: the chosen topics' history starts at %s, and it is now %s",
			stamp(history), stamp(now))
	}
	return start, end, young, nil
}

// tooNewError says that there is no whole bucket at all yet.
type tooNewError struct{ oldest, back time.Time }

func (e tooNewError) Error() string {
	return fmt.Sprintf("the chosen topics' history starts at %s: there is no whole 5 minutes yet. Come back after %s",
		stamp(e.oldest), stamp(e.back))
}

// retention is how long the chosen topics' records stay readable.
type retention struct {
	known   bool // every chosen topic's configs were read
	limited bool // by time
	keep    time.Duration
	cut     []cut // by name, so that lines says the same every time
	bySize  bool  // a topic has retention.bytes
	guessed bool  // a log in cut may have lost its records to retention.ms: nobody knows its size
}

// cut is a partition that retention.bytes cuts, as far as its log's size shows, and that records have gone from.
type cut struct {
	part   part
	oldest time.Time // its oldest record
}

func byName(a, b part) int {
	return cmp.Or(strings.Compare(a.topic, b.topic), cmp.Compare(a.p, b.p))
}

// sizeLimit is a topic's retention.bytes, under 0 where that cuts nothing.
func sizeLimit(config map[string]string) int64 {
	limit, err := strconv.ParseInt(config["retention.bytes"], 10, 64)
	if err != nil || !strings.Contains(config["cleanup.policy"], "delete") {
		return -1
	}
	return limit
}

// isTiered reports a topic whose logs' sizes, as the brokers say them, are of the local part only.
func isTiered(c map[string]string) bool {
	return c["remote.storage.enable"] == "true" || c["confluent.tier.enable"] == "true"
}

// retentionOf reads the topics' configs, nil where they can't be read. starts is where each
// partition's log starts, oldest its oldest record, sizes its log's bytes where the brokers say them.
func retentionOf(configs map[string]map[string]string, starts, oldest kadm.ListedOffsets, sizes map[part]int64, now time.Time) retention {
	r := retention{known: true}
	for topic, c := range configs {
		if c == nil {
			return retention{}
		}
		if !strings.Contains(c["cleanup.policy"], "delete") {
			continue
		}
		// A Duration holds 292 years. More, such as the largest int64, is no limit.
		const most = math.MaxInt64 / int64(time.Millisecond)
		var keep time.Duration // 0 without a limit
		if ms, err := strconv.ParseInt(c["retention.ms"], 10, 64); err == nil && ms >= 0 && ms <= most {
			if keep = time.Duration(ms) * time.Millisecond; !r.limited || keep < r.keep {
				r.limited, r.keep = true, keep
			}
		}
		limit := sizeLimit(c)
		if limit < 0 {
			continue
		}
		r.bySize = true
		tiered := isTiered(c)
		for p, start := range starts[topic] {
			size, sized := sizes[part{topic, p}]
			sized = sized && !tiered
			if sized && size < limit {
				continue // a broker cuts a log down to the limit and no further: this one lost its records to time
			}
			// Records have gone from a log that starts above 0.
			if o, ok := oldest.Lookup(topic, p); ok && start.Offset > 0 && o.Timestamp >= 0 {
				at := time.UnixMilli(o.Timestamp)
				r.cut = append(r.cut, cut{part{topic, p}, at})
				// Where the oldest record is as old as retention.ms, that ends each window first, whatever cut the log.
				r.guessed = r.guessed || !sized && max(0, now.Sub(at)) < keep
			}
		}
	}
	slices.SortFunc(r.cut, func(a, b cut) int { return byName(a.part, b.part) })
	return r
}

// expiry is when the window from from to to goes, zero without a limit, and its tier: 0 when it
// stays readable for 24 hours, 1 for 6, else 2, too short for the longest default run (5.7).
func (r retention) expiry(from, to, now time.Time) (until time.Time, tier int) {
	if r.limited {
		until = from.Add(r.keep)
	}
	for _, c := range r.cut {
		// That partition's records go at about the oldest one's age. It holds none of an earlier window's.
		age := now.Sub(c.oldest).Truncate(time.Second) // records are stamped in milliseconds
		if goes := from.Add(age); c.oldest.Before(to) && (until.IsZero() || goes.Before(until)) {
			until = goes
		}
	}
	if until.IsZero() {
		return until, 0
	}
	switch left := until.Sub(now); {
	case left < 6*time.Hour:
		return until, 2
	case left < 24*time.Hour:
		return until, 1
	}
	return until, 0
}

// stamps are the times of the first few records, in log order, in each range that has two or more.
type stamps func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error)

// passed is a window whose first record in part is stamped (at) ahead of most of those behind it.
// next is the first of them that is older than the window. The broker answers with the first record
// for every time between the two, so the search counts what the partition received between them in
// the bucket that holds at.
type passed struct {
	from     time.Time
	part     part
	at, next time.Time
}

// stampedAhead checks the window rs, which starts at from. nil: no partition starts it with a
// record stamped ahead of most of those behind it, or firstRecords is nil, which means no check. One
// record behind it isn't enough: it can be of the same batch, stamped ahead too, or be a late one.
// With fewer than nine behind it, a late one or two are most of them, so those partitions count only
// together, from a tenth of the window's records on: fewer make no false peak.
func stampedAhead(ctx context.Context, firstRecords stamps, rs replay.Ranges, from time.Time) (*passed, error) {
	if firstRecords == nil {
		return nil, nil
	}
	first, err := firstRecords(ctx, rs)
	if err != nil {
		return nil, err
	}
	// The partitions with fewer than nine behind the first that look false: the first of them, and their records.
	var quiet *passed
	var held int64
	for _, tp := range slices.SortedFunc(maps.Keys(first), byName) { // the message is the same every time
		behind := first[tp][1:]
		var older []time.Time
		for i, t := range behind {
			if t.Before(from.Add(-slack)) {
				older = append(older, t)
			}
			// Most of them, from the ninth on: a quiet partition has few older ones before the window's own.
			if n := i + 1; 2*len(older) > n && (n >= 9 || n == len(behind)) {
				bad := &passed{from, tp, first[tp][0], older[0]}
				if n >= 9 {
					return bad, nil
				}
				quiet = cmp.Or(quiet, bad)
				held += rs[tp.topic][tp.p].End - rs[tp.topic][tp.p].Start
			}
		}
	}
	if held*10 < rs.Offsets() {
		return nil, nil
	}
	return quiet, nil
}

// uncheckable is why a search fails when a read of stampedAhead's does. The way out is the window's
// start, given (R4), if the 20 minutes from it have passed.
func uncheckable(from, now time.Time, err error) error {
	err = fmt.Errorf("checking the window from %s: %w", stamp(from), err)
	if from.Add(windowLength).After(now) {
		return err
	}
	return fmt.Errorf("%w. Give that time instead to take it unchecked", err)
}

type bigger struct { // a busier window passed over because it expires sooner
	from, until time.Time
	records     int64
}

type peak struct {
	from, to time.Time
	searched [2]time.Time // zero: the user gave the start
	young    string       // span's
	records  int64        // in the window, as the search counted them
	best     int64        // in the busiest real window
	busiest  int64        // in the window's busiest bucket
	middle   [2]int64     // the two middle windows' records
	flat     bool         // the rate is flat, and this is the newest of the busy windows
	keep     retention
	until    time.Time // zero without a limit
	tier     int       // expiry's
	ahead    []passed  // searched: the windows passed over. A given start: the window itself
	hides    *passed   // the same at the window's end: a record with older ones behind it, which the window lacks
	bigger   *bigger
}

// errNoRecords doesn't say that there is none: a record stamped ahead can hide them all.
var errNoRecords = errors.New("a search by time finds no record there")

func (g *grid) time(i int) time.Time { return g.start.Add(time.Duration(i) * bucket) }

// counts is the records in each bucket, all partitions together.
func (g *grid) counts() []int64 {
	counts := make([]int64, len(g.at)-1)
	for i := range counts {
		for j := range g.parts {
			counts[i] += g.at[i+1][j] - g.at[i][j]
		}
	}
	return counts
}

// ranges is each partition's part of the n buckets from bucket i on.
func (g *grid) ranges(i, n int) replay.Ranges {
	rs := replay.Ranges{}
	for j, p := range g.parts {
		if rs[p.topic] == nil {
			rs[p.topic] = map[int32]replay.Range{}
		}
		rs[p.topic][p.p] = replay.Range{Start: g.at[i][j], End: g.at[i+n][j]}
	}
	return rs
}

type candidate struct {
	first   int // its first bucket
	records int64
}

// windows is every run of n buckets.
func windows(counts []int64, n int) []candidate {
	var all []candidate
	for i := range len(counts) - n + 1 {
		c := candidate{first: i}
		for _, records := range counts[i : i+n] {
			c.records += records
		}
		all = append(all, c)
	}
	return all
}

// pick is the busiest window of the grid that lasts long enough and is a real one.
func pick(ctx context.Context, g *grid, now time.Time, keep retention, firstRecords stamps) (*peak, error) {
	counts := g.counts()
	n := min(int(windowLength/bucket), len(counts)) // buckets in a window
	all := windows(counts, n)
	byCount := func(a, b candidate) int { // the most records first, the newest of equals first
		return cmp.Or(cmp.Compare(b.records, a.records), b.first-a.first)
	}
	slices.SortFunc(all, byCount)
	best, m1, m2 := all[0].records, all[len(all)/2].records, all[(len(all)-1)/2].records
	if best == 0 {
		return nil, errNoRecords
	}
	flat := len(all) > 1 && best*20 < (m1+m2)*11 // the best is under 1.1 × the median
	// By a window's first bucket.
	until, tier := make([]time.Time, len(all)), make([]int, len(all))
	for i := range all {
		until[i], tier[i] = keep.expiry(g.time(i), g.time(i+n), now)
	}
	busy := func(c candidate) bool { return flat && c.records*11 >= best*10 }
	order := slices.Clone(all)
	slices.SortStableFunc(order, func(a, b candidate) int {
		ta, tb := tier[a.first], tier[b.first]
		if ta != tb {
			return ta - tb // the lowest first
		}
		switch {
		case ta == 2:
			return until[b.first].Compare(until[a.first]) // the one that lasts longest
		case busy(a) && busy(b):
			return b.first - a.first // the newest
		}
		return byCount(a, b) // a busy one before a quiet one too: it holds more
	})

	p := &peak{searched: [2]time.Time{g.start, g.time(len(counts))}, middle: [2]int64{m1, m2}, keep: keep}
	odd := map[int]bool{} // windows that start at a record stamped ahead
	check := func(c candidate) (bad bool, err error) {
		a, err := stampedAhead(ctx, firstRecords, g.ranges(c.first, n), g.time(c.first))
		if err != nil {
			return false, uncheckable(g.time(c.first), now, err)
		}
		if a == nil {
			return false, nil
		}
		odd[c.first] = true
		p.ahead = append(p.ahead, *a)
		return true, nil
	}
	var top *candidate // the busiest real window
	for _, c := range all {
		if c.records == 0 || len(p.ahead) == maxPassed {
			break // the rest are empty too, or enough were tried
		}
		bad, err := check(c)
		if err != nil {
			return nil, err
		}
		if !bad {
			top = &c
			break
		}
	}
	if top == nil {
		which := "the busiest window starts"
		if len(p.ahead) > 1 {
			which = fmt.Sprintf("the %d busiest windows each start", len(p.ahead))
		}
		return nil, fmt.Errorf("%s at a record stamped ahead of its neighbours: give the peak's start time instead", which)
	}
	p.best = top.records
	var chosen *candidate
	for _, c := range order {
		if odd[c.first] || c.records*10 < top.records { // nearly empty: no peak, however long it lasts (R19)
			continue
		}
		if c.first != top.first { // top is checked already
			if len(p.ahead) == maxPassed {
				continue // enough were tried: take top, which is still to come
			}
			if bad, err := check(c); err != nil {
				return nil, err
			} else if bad {
				continue
			}
		}
		chosen = &c // at the latest top itself, so never nil
		break
	}

	p.from, p.to, p.records = g.time(chosen.first), g.time(chosen.first+n), chosen.records
	p.busiest = slices.Max(counts[chosen.first : chosen.first+n])
	p.until, p.tier = until[chosen.first], tier[chosen.first]
	// A quiet window can be taken when every busy one goes soon. After maxPassed it is top, not the newest.
	p.flat = busy(*chosen) && len(p.ahead) < maxPassed
	if !p.flat && top.records > chosen.records {
		p.bigger = &bigger{from: g.time(top.first), until: until[top.first], records: top.records}
	}
	return p, nil
}

// given is the window the user gave the start of (R4): not searched, checked as pick checks one.
// The peak is good with an error too: the error is stampedAhead's, and the check wasn't made.
func given(ctx context.Context, rs replay.Ranges, from, now time.Time, keep retention, firstRecords stamps) (*peak, error) {
	p := &peak{from: from, to: from.Add(windowLength), keep: keep}
	p.until, p.tier = keep.expiry(from, p.to, now)
	ahead, err := stampedAhead(ctx, firstRecords, rs, from)
	if ahead != nil {
		p.ahead = []passed{*ahead}
	}
	return p, err
}

// rate is records over d: "0.3/s", "under 0.1/s", "1,234/s".
func rate(records float64, d time.Duration) string {
	r := records / d.Seconds()
	switch {
	case r < 0.05:
		return "under 0.1/s"
	case r >= 999.95: // one decimal would make it 1000.0
		return run.Thousands(int64(math.Round(r))) + "/s"
	}
	return fmt.Sprintf("%.1f/s", r)
}

// lines say the window, on the screen and as comments in the file. rs is what the run will replay.
func (p *peak) lines(rs replay.Ranges) []string {
	var out []string
	add := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }
	length := p.to.Sub(p.from)
	span := run.Span(length)
	asked := p.searched[0].IsZero() // the user gave the start

	what := "The window"
	if asked {
		what = "The window you asked for"
	}
	add("%s is %s to %s: %s, %s on average.", what, stamp(p.from), stamp(p.to),
		count(int(rs.Offsets()), "record"), rate(float64(rs.Offsets()), length))
	if len(rs) > 1 {
		var each []string
		for _, topic := range slices.Sorted(maps.Keys(rs)) {
			each = append(each, fmt.Sprintf("%q: %s", topic, count(int(replay.Ranges{topic: rs[topic]}.Offsets()), "record")))
		}
		add("%s.", strings.Join(each, "; "))
	}

	if !asked {
		searched := stamp(p.searched[0]) + " to " + stamp(p.searched[1])
		why, flat := fmt.Sprintf("It is the busiest %s by number of records from %s", span, searched), fmt.Sprintf("The number of records a second from %s is flat, so any busy %s would do. ", searched, span)
		lasting := " that stays readable for 24 hours"
		if p.tier == 1 {
			lasting = " that stays readable for 6 hours"
		}
		switch {
		case p.flat && !p.keep.limited && len(p.keep.cut) == 0:
			why = flat + "This is the newest one"
		case p.flat && p.tier == 2:
			why = flat + "This one lasts longest"
		case p.flat: // a newer one can go sooner
			why = flat + "This is the newest one" + lasting
		case p.records == p.best: // no window counted more, or each that did is in ahead
		case p.tier == 2:
			why = fmt.Sprintf("No %s from %s with a tenth of the busiest one's records stays readable for 6 hours. This one lasts longest", span, searched)
		default:
			why += lasting
		}
		if len(p.ahead) > 0 {
			why += ", apart from what is passed over below"
		}
		add("%s.", why)
		add("Its busiest 5 min average %s. The median %s of that range average %s.", rate(float64(p.busiest), bucket),
			span, rate(float64(p.middle[0]+p.middle[1])/2, length))
		if p.young != "" {
			add("That range starts with the oldest record of %q, and another topic goes back further: to look further back, start init again without %q.",
				p.young, p.young)
		}
	}

	switch {
	case !p.keep.known:
		add("How long it stays readable is unknown: the topics' configs can't be read.")
	case p.until.IsZero() && len(p.keep.cut) > 0:
		add("Retention sets no limit on this window yet: retention.bytes hasn't cut a partition that holds its records.")
	case p.until.IsZero() && p.keep.bySize:
		add("Retention sets no limit on this window yet: retention.bytes hasn't cut these topics.")
	case p.until.IsZero():
		add("Retention sets no limit on these topics.")
	case p.tier == 2:
		add("Readable until about %s, when retention reaches its start. A default run can take 5.7 hours: start it soon.", stamp(p.until))
	default:
		add("Readable until about %s, when retention reaches its start.", stamp(p.until))
	}
	if p.keep.bySize && p.until.Equal(p.from.Add(p.keep.keep)) { // retention.ms's time, not a cut log's
		add("The window can go sooner, if a log reaches retention.bytes first.")
	}
	if p.keep.guessed {
		add("init can't tell whether retention.bytes or retention.ms took a log's first records: that needs DESCRIBE on the cluster, " +
			"and with tiered storage it can't be told at all. If it was retention.ms, a window with records of that log may stay readable longer than init says.")
	}
	lacking, latest := 0, cut{} // the cut partitions that hold nothing as old as the window, and the latest of them
	for _, c := range p.keep.cut {
		if c.oldest.Before(p.to) {
			continue
		}
		if lacking++; c.oldest.After(latest.oldest) {
			latest = c
		}
	}
	goesBackTo := stamp(latest.oldest.Truncate(time.Second)) // records are stamped in milliseconds
	switch {
	case lacking == 1:
		add("The window lacks what 1 partition received, because retention has cut it: %s goes back only to %s.", latest.part, goesBackTo)
	case lacking > 1:
		add("The window lacks what %d partitions received, because retention has cut them: %s, for one, goes back only to %s.",
			lacking, latest.part, goesBackTo)
	}
	if h := p.hides; h != nil {
		add("%s holds a record stamped %s, and behind it in the log an older one, stamped %s: the window lacks the records behind the first that are stamped before its end.",
			h.part, stamp(h.at), stamp(h.next))
	}
	if b := p.bigger; b != nil {
		add("Passed over, because it goes sooner (about %s): the %s from %s, %s records, %s on average.", stamp(b.until),
			span, stamp(b.from), run.Thousands(b.records), rate(float64(b.records), length))
	}
	for _, a := range p.ahead {
		if asked {
			add("Its first record in %s is stamped %s, and the next older one %s: the records behind it that are older than the window would all be sent at once. Check the start you gave.",
				a.part, stamp(a.at), stamp(a.next))
			continue
		}
		add("Passed over: the %s from %s, because %s starts it with a record stamped %s, and the next older one is stamped %s: the search can't see that partition's traffic between the two.",
			span, stamp(a.from), a.part, stamp(a.at), stamp(a.next))
	}
	return out
}
