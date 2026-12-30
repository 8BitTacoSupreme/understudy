package wizard

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// noon is now in these tests.
var noon = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

var noLimit = retention{known: true}

func keepFor(d time.Duration) retention { return retention{known: true, limited: true, keep: d} }

// toNoon is gridOf with the last bucket ending at noon.
func toNoon(counts ...int64) *grid {
	return gridOf(noon.Add(-time.Duration(len(counts))*bucket), counts...)
}

// planted is 10 records a bucket for the given hours up to noon, with peaks of four buckets: how
// many hours before noon each starts, and its records a bucket.
func planted(hours int, peaks map[int]int64) []int64 {
	counts := slices.Repeat([]int64{10}, hours*12)
	for back, n := range peaks {
		copy(counts[(hours-back)*12:], []int64{n, n, n, n})
	}
	return counts
}

var threePeaks = planted(29, map[int]int64{28: 100, 20: 50, 4: 30})

// peakGone has its peak 4 hours before noon and nothing in its last 25 minutes.
var peakGone = append(planted(5, map[int]int64{4: 100})[:55], 0, 0, 0, 0, 0)

// aheadStart is boundary 0 of aheadLog, 2026-12-01T10:00:00Z.
var aheadStart = noon.Add(-24 * bucket)

func boundary(i int) time.Time { return aheadStart.Add(time.Duration(i) * bucket) }

// inOrder is one partition's 24 buckets of 60 records, 120 in the four from bucket peak on.
func inOrder(peak int) []time.Time {
	var records []time.Time
	for i := range 24 {
		n := 60
		if i >= peak && i < peak+4 {
			n = 120
		}
		for k := range n {
			records = append(records, boundary(i).Add(time.Duration(k)*bucket/time.Duration(n)))
		}
	}
	return records
}

// batchAhead is one partition with its peak in buckets 2 to 5. The first n records at or after
// boundary 10 are stamped 30 minutes later, from boundary 16 on.
func batchAhead(n int) fakeLog {
	records := inOrder(2)
	i := slices.IndexFunc(records, func(t time.Time) bool { return !t.Before(boundary(10)) })
	for k := range n {
		records[i+k] = records[i+k].Add(30 * time.Minute)
	}
	return fakeLog{records}
}

func aheadLog() fakeLog { return batchAhead(1) }

func (l fakeLog) stamps(_ context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
	return l.firstRecords("orders", rs), nil
}

// searched is l as the search samples it.
func (l fakeLog) searched(t *testing.T) *grid {
	t.Helper()
	list := func(_ context.Context, ms int64) (kadm.ListedOffsets, error) { return l.at("orders", ms), nil }
	g, err := sample(context.Background(), list, ordersParts[:1], aheadStart, noon, func(int, int) {})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func aheadGrid(t *testing.T) *grid { t.Helper(); return aheadLog().searched(t) }

// aheadRanges is the window from boundary i in aheadLog, as a run would read it.
func aheadRanges(i int) replay.Ranges {
	l := aheadLog()
	return replay.Ranges{"orders": {0: {
		Start: l.at("orders", boundary(i).UnixMilli())["orders"][0].Offset,
		End:   l.at("orders", boundary(i).Add(windowLength).UnixMilli())["orders"][0].Offset,
	}}}
}

func TestPick(t *testing.T) {
	for _, tc := range []struct {
		name    string
		counts  []int64
		at      int // the window's first bucket
		length  time.Duration
		records int64
		flat    bool
	}{
		{"a tie", []int64{10, 10, 10, 10, 0, 10, 10, 10, 10}, 5, windowLength, 40, false},
		{"a batch, then quiet", []int64{1, 1, 5, 5, 5, 5, 0, 0}, 2, windowLength, 20, false},
		{"the log ends with its peak", []int64{1, 1, 1, 5, 5, 5, 5}, 3, windowLength, 20, false},
		{"short history", []int64{3, 9}, 0, 10 * time.Minute, 12, false},
		{"flat", []int64{100, 101, 99, 100, 100, 100}, 2, windowLength, 399, true},
		{"flat, then quiet", append(slices.Repeat([]int64{100}, 20), 0, 0, 0, 0), 16, windowLength, 400, true},
		{"exactly 1.1 times the median", append([]int64{35}, slices.Repeat([]int64{25}, 7)...), 0, windowLength, 110, false},
		{"just under 1.1", append([]int64{34}, slices.Repeat([]int64{25}, 7)...), 4, windowLength, 100, true},
		// Two windows, 100 and 85 records, then 100 and 50: the median is between the two.
		{"flat by both middle windows", []int64{40, 20, 20, 20, 25}, 0, windowLength, 100, true},
		{"not flat by both middle windows", []int64{70, 10, 10, 10, 20}, 0, windowLength, 100, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := toNoon(tc.counts...)
			p, err := pick(context.Background(), g, noon, noLimit, nil)
			if err != nil {
				t.Fatal(err)
			}
			from := g.start.Add(time.Duration(tc.at) * bucket)
			if !p.from.Equal(from) || !p.to.Equal(from.Add(tc.length)) {
				t.Errorf("window %s to %s, want %s to %s", stamp(p.from), stamp(p.to), stamp(from), stamp(from.Add(tc.length)))
			}
			if p.records != tc.records || p.flat != tc.flat {
				t.Errorf("%d records, flat %t; want %d, %t", p.records, p.flat, tc.records, tc.flat)
			}
		})
	}
	t.Run("no record", func(t *testing.T) {
		if p, err := pick(context.Background(), toNoon(0, 0, 0, 0, 0, 0), noon, noLimit, nil); err != errNoRecords {
			t.Errorf("got %+v and error %v, want errNoRecords", p, err)
		}
	})
}

func TestPickCountsEveryPartition(t *testing.T) {
	// 4, 7, 7, 7, 7 records a bucket in all; orders[0] alone has its peak in the first four.
	g := &grid{
		start: noon.Add(-5 * bucket),
		parts: []part{{"orders", 0}, {"orders", 1}, {"payments", 0}},
		at:    [][]int64{{10, 0, 5}, {13, 0, 6}, {15, 4, 7}, {17, 8, 8}, {19, 12, 9}, {21, 16, 10}},
	}
	var read replay.Ranges
	p, err := pick(context.Background(), g, noon, noLimit, func(_ context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
		read = rs
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if from := noon.Add(-4 * bucket); !p.from.Equal(from) || p.records != 28 {
		t.Errorf("window from %s with %d records, want %s with 28", stamp(p.from), p.records, stamp(from))
	}
	want := replay.Ranges{"orders": {0: {Start: 13, End: 21}, 1: {Start: 0, End: 16}}, "payments": {0: {Start: 6, End: 10}}}
	if !reflect.DeepEqual(read, want) {
		t.Errorf("checked the ranges %v, want %v", read, want)
	}
}

func TestPickAndExpiry(t *testing.T) {
	const h = time.Hour
	goesSooner := func(back, until time.Duration) *bigger {
		return &bigger{from: noon.Add(-back), until: noon.Add(until), records: 400}
	}
	for _, tc := range []struct {
		name    string
		counts  []int64
		keep    retention
		back    time.Duration // how long before noon the window starts
		records int64
		until   time.Time
		tier    int
		bigger  *bigger
		reads   int // windows whose first records are read
	}{
		{"readable for 24 hours", threePeaks, keepFor(30 * h), 4 * h, 120, noon.Add(26 * h), 0, goesSooner(28*h, 2*h), 2},
		{"no limit", threePeaks, noLimit, 28 * h, 400, time.Time{}, 0, nil, 1},
		{"readable for 6 hours", planted(19, map[int]int64{18: 100, 10: 50}), keepFor(20 * h),
			10 * h, 200, noon.Add(10 * h), 1, goesSooner(18*h, 2*h), 2},
		// Below, windows that last longer hold under a tenth of the busiest one's records.
		{"all go soon", peakGone, keepFor(5 * h), 45 * time.Minute, 40, noon.Add(4*h + 15*time.Minute), 2, goesSooner(4*h, h), 2},
		{"flat, but the busy ones go sooner", append(slices.Repeat([]int64{100}, 120), slices.Repeat([]int64{1}, 12)...), keepFor(7 * h),
			65 * time.Minute, 103, noon.Add(5*h + 55*time.Minute), 2, goesSooner(80*time.Minute, 5*h+40*time.Minute), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			p, err := pick(context.Background(), toNoon(tc.counts...), noon, tc.keep,
				func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
					reads++
					return nil, nil
				})
			if err != nil {
				t.Fatal(err)
			}
			if from := noon.Add(-tc.back); !p.from.Equal(from) || p.records != tc.records {
				t.Errorf("window from %s with %d records, want %s with %d", stamp(p.from), p.records, stamp(from), tc.records)
			}
			if !p.until.Equal(tc.until) || p.tier != tc.tier {
				t.Errorf("until %s, tier %d; want %s, %d", stamp(p.until), p.tier, stamp(tc.until), tc.tier)
			}
			if !reflect.DeepEqual(p.bigger, tc.bigger) {
				t.Errorf("bigger %+v, want %+v", p.bigger, tc.bigger)
			}
			if p.flat {
				t.Error("the window is called one of a flat rate's busy ones")
			}
			if reads != tc.reads {
				t.Errorf("read %d windows' first records, want %d", reads, tc.reads)
			}
		})
	}
}

// orders has retention.ms and retention.bytes, and orders[1] was emptied before: its log starts above 0.
func TestPickWithRetentionBySize(t *testing.T) {
	const h, gib = time.Hour, 1 << 30
	for _, tc := range []struct {
		name    string
		ms      string
		size    int64         // of orders[1]'s log. The limit is a GiB
		oldest  time.Duration // how long before noon orders[1]'s oldest record is stamped
		back    time.Duration // how long before noon the window starts
		records int64
		until   time.Time
		tier    int
	}{
		{"it holds one new record", "604800000", gib, 10 * time.Minute, 28 * h, 400, noon.Add(140 * h), 0},
		{"its oldest is stamped later than now", "604800000", gib, -48 * h, 28 * h, 400, noon.Add(140 * h), 0},
		{"it is cut at 30 hours", "604800000", gib, 30 * h, 4 * h, 120, noon.Add(26 * h), 0},
		{"time emptied it 30 hours ago", "604800000", gib - 1, 30 * h, 28 * h, 400, noon.Add(140 * h), 0},
		{"all go soon, the newest first", "18000000", gib, 10 * time.Minute, 30 * time.Minute, 40, noon.Add(4*h + 30*time.Minute), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keep := retentionOf(
				map[string]map[string]string{"orders": {"cleanup.policy": "delete", "retention.ms": tc.ms, "retention.bytes": "1073741824"}},
				kadm.ListedOffsets{"orders": {0: {Offset: 0}, 1: {Offset: 5}}},
				kadm.ListedOffsets{"orders": {
					0: {Offset: 0, Timestamp: noon.Add(-29 * h).UnixMilli()},
					1: {Offset: 5, Timestamp: noon.Add(-tc.oldest).UnixMilli()},
				}},
				map[part]int64{{"orders", 1}: tc.size}, noon)
			p, err := pick(context.Background(), toNoon(threePeaks...), noon, keep, nil)
			if err != nil {
				t.Fatal(err)
			}
			if from := noon.Add(-tc.back); !p.from.Equal(from) || p.records != tc.records {
				t.Errorf("window from %s with %d records, want %s with %d", stamp(p.from), p.records, stamp(from), tc.records)
			}
			if !p.until.Equal(tc.until) || p.tier != tc.tier {
				t.Errorf("until %s, tier %d; want %s, %d", stamp(p.until), p.tier, stamp(tc.until), tc.tier)
			}
		})
	}
}

func TestPickPassesOverARecordStampedAhead(t *testing.T) {
	g := aheadGrid(t)
	want := []int64{60, 60, 120, 120, 120, 120, 60, 60, 60, 60, 0, 0, 0, 0, 0, 0, 420, 60, 60, 60, 60, 60, 60, 60}
	for i, n := range want {
		if got := g.at[i+1][0] - g.at[i][0]; got != n {
			t.Fatalf("bucket %d counts %d, want %d: the fake log is wrong", i, got, n)
		}
	}
	p, err := pick(context.Background(), g, noon, noLimit, aheadLog().stamps)
	if err != nil {
		t.Fatal(err)
	}
	orders0, next := part{"orders", 0}, boundary(10).Add(5*time.Second)
	ahead := []passed{
		{boundary(16), orders0, boundary(16), next},
		{boundary(15), orders0, boundary(16), next},
		{boundary(14), orders0, boundary(16), next},
	}
	if !reflect.DeepEqual(p.ahead, ahead) {
		t.Errorf("passed over %v, want %v", p.ahead, ahead)
	}
	if !p.from.Equal(boundary(2)) || p.records != 480 {
		t.Errorf("window from %s with %d records, want %s with 480", stamp(p.from), p.records, stamp(boundary(2)))
	}
}

// The second record alone doesn't show it: a fast clock moves a producer's whole batch, and a record can be late.
func TestPickLooksBehindTheSecondRecord(t *testing.T) {
	late := inOrder(12)
	i := slices.IndexFunc(late, func(t time.Time) bool { return !t.Before(boundary(12)) })
	late = slices.Insert(late, i+1, boundary(12).Add(-2*time.Hour))
	for _, tc := range []struct {
		name    string
		log     fakeLog
		at      int // the boundary the window starts at
		records int64
		ahead   int // windows passed over
	}{
		{"two records stamped ahead", batchAhead(2), 2, 480, 3},
		{"ten records stamped ahead", batchAhead(10), 2, 480, 3},
		{"a late record in second place", fakeLog{late}, 12, 481, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := pick(context.Background(), tc.log.searched(t), noon, noLimit, tc.log.stamps)
			if err != nil {
				t.Fatal(err)
			}
			if !p.from.Equal(boundary(tc.at)) || p.records != tc.records {
				t.Errorf("window from %s with %d records, want %s with %d", stamp(p.from), p.records, stamp(boundary(tc.at)), tc.records)
			}
			if len(p.ahead) != tc.ahead {
				t.Errorf("passed over %v, want %d windows", p.ahead, tc.ahead)
			}
		})
	}
}

func TestStampedAheadNeedsMostOfTheRecordsBehind(t *testing.T) {
	const older, inside = "o", "."
	rep := strings.Repeat
	for _, tc := range []struct {
		name   string
		behind string // the records behind the first, each older than the window or not
		want   bool
	}{
		{"a quiet partition", rep(older, 5) + rep(inside, 94), true},
		{"one fewer", rep(older, 4) + rep(inside, 95), false},
		{"a batch of 50", rep(inside, 49) + rep(older, 50), true},
		{"a batch of 51", rep(inside, 50) + rep(older, 49), false}, // a known limit
		{"a late record", older + rep(inside, 98), false},
		{"three records", older + inside, false},
		{"two records", older, true},
	} {
		first := []time.Time{noon.Add(time.Second)}
		for i, r := range tc.behind {
			at := noon.Add(-2*time.Minute + time.Duration(i)*time.Millisecond)
			if string(r) == inside {
				at = noon
			}
			first = append(first, at)
		}
		var want *passed
		if tc.want {
			want = &passed{noon, part{"orders", 0}, first[0], first[1+strings.Index(tc.behind, older)]}
		}
		got, err := stampedAhead(context.Background(), func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
			return map[part][]time.Time{{"orders", 0}: first}, nil
		}, nil, noon)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %+v and error %v, want %+v", tc.name, got, err, want)
		}
	}
}

// A late record or two are most of a quiet partition's few. Such partitions make a false peak only
// together, where one producer whose clock is ahead writes to each: from a tenth of the window's records on.
func TestStampedAheadJudgesQuietPartitionsTogether(t *testing.T) {
	const late = -10 * time.Minute
	stamped := func(behind ...time.Duration) []time.Time { // the first one is in line
		first := []time.Time{noon.Add(time.Minute)}
		for _, d := range behind {
			first = append(first, noon.Add(d))
		}
		return first
	}
	inLine := stamped(make([]time.Duration, fewRecords-1)...)
	type partition struct {
		records int64
		first   []time.Time
	}
	busy, quiet := partition{1200, inLine}, partition{2, stamped(late)}
	for _, tc := range []struct {
		name string
		ps   []partition
		want int // the partition that is named, -1 for none
	}{
		{"one late record beside two busy partitions", []partition{busy, busy, quiet}, -1},
		{"just under a tenth", []partition{{19, inLine}, quiet}, -1},
		{"a tenth", []partition{{18, inLine}, quiet}, 1},
		{"a tenth, from two of them", []partition{{36, inLine}, quiet, quiet}, 1},
		{"the quiet ones in line don't count", []partition{{36, inLine}, quiet, {2, stamped(0)}}, -1},
		{"many, from one producer", slices.Repeat([]partition{{3, stamped(late, late)}}, 50), 0},
		{"eight behind the first", []partition{busy, {9, stamped(slices.Repeat([]time.Duration{late}, 8)...)}}, -1},
		{"nine behind it are judged alone", []partition{busy, {10, stamped(slices.Repeat([]time.Duration{late}, 9)...)}}, 1},
		{"nine behind the second, after a quiet one", []partition{quiet, {10, stamped(slices.Repeat([]time.Duration{late}, 9)...)}}, 1},
	} {
		first, rs := map[part][]time.Time{}, replay.Ranges{"orders": {}}
		for i, p := range tc.ps {
			first[part{"orders", int32(i)}] = p.first
			rs["orders"][int32(i)] = replay.Range{Start: 7, End: 7 + p.records}
		}
		a, err := stampedAhead(context.Background(), func(context.Context, replay.Ranges) (map[part][]time.Time, error) { return first, nil }, rs, noon)
		named := -1
		if a != nil {
			named = int(a.part.p)
		}
		if err != nil || named != tc.want {
			t.Errorf("%s: %+v and error %v, want partition %d", tc.name, a, err, tc.want)
		}
	}
}

// Two producers' clocks can be a little apart: a record up to a minute older than the window is in line.
func TestStampedAheadAllowsAMinute(t *testing.T) {
	for _, tc := range []struct {
		back time.Duration // the second record's stamp before the window's start
		want bool
	}{
		{60 * time.Second, false},
		{61 * time.Second, true},
	} {
		a, err := stampedAhead(context.Background(), func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
			return map[part][]time.Time{{"orders", 0}: {noon, noon.Add(-tc.back)}}, nil
		}, nil, noon)
		if err != nil || (a != nil) != tc.want {
			t.Errorf("%s before: got %+v and error %v, want it named: %t", tc.back, a, err, tc.want)
		}
	}
}

func TestStampedAheadNamesTheFirstPartition(t *testing.T) {
	ahead := []time.Time{noon, noon.Add(-time.Hour)}
	a, err := stampedAhead(context.Background(), func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
		return map[part][]time.Time{{"payments", 0}: ahead, {"orders", 10}: ahead, {"orders", 2}: ahead, {"orders", 1}: {noon, noon}}, nil
	}, nil, noon)
	if err != nil || a == nil || a.part != (part{"orders", 2}) {
		t.Errorf("got %+v and error %v, want orders[2]", a, err)
	}
}

func TestPickNamesABiggerWindowOnlyIfItIsReal(t *testing.T) {
	g := toNoon(threePeaks...)
	const before = 24 // the bucket at now − 27 h
	p, err := pick(context.Background(), g, noon, keepFor(30*time.Hour),
		func(_ context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
			if rs["orders"][0].Start >= g.at[before][0] {
				return nil, nil
			}
			return map[part][]time.Time{{"orders", 0}: {noon, noon.Add(-48 * time.Hour)}}, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if from := noon.Add(-4 * time.Hour); !p.from.Equal(from) || p.records != 120 {
		t.Errorf("window from %s with %d records, want %s with 120", stamp(p.from), p.records, stamp(from))
	}
	var at []int
	for _, a := range p.ahead {
		at = append(at, int(a.from.Sub(g.start)/bucket))
	}
	if want := []int{12, 13, 11, 14, 10}; !slices.Equal(at, want) {
		t.Errorf("passed over the windows at buckets %v, want %v", at, want)
	}
	if want := (&bigger{from: noon.Add(-20 * time.Hour), until: noon.Add(10 * time.Hour), records: 200}); !reflect.DeepEqual(p.bigger, want) {
		t.Errorf("bigger %+v, want %+v", p.bigger, want)
	}
}

func TestPickGivesUpAfterTwenty(t *testing.T) {
	var counts []int64
	for i := range 40 {
		counts = append(counts, int64(i+1))
	}
	calls := 0
	_, err := pick(context.Background(), toNoon(counts...), noon, noLimit,
		func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
			calls++
			return map[part][]time.Time{{"orders", 0}: {noon, noon.Add(-48 * time.Hour)}}, nil
		})
	if calls != 20 {
		t.Errorf("read %d windows' first records, want 20", calls)
	}
	want := "the 20 busiest windows each start at a record stamped ahead of its neighbours: give the peak's start time instead"
	if err == nil || err.Error() != want {
		t.Errorf("error %v, want %q", err, want)
	}
}

// After 20 windows passed over, the busiest real one is taken, though a newer or longer-lasting one was wanted.
func TestPickTakesTheBusiestRealWindowAfterTwenty(t *testing.T) {
	flat := slices.Repeat([]int64{100}, 60)
	flat[10] = 102
	for _, tc := range []struct {
		name    string
		counts  []int64
		keep    retention
		odd     int // every window from this bucket on starts at a record stamped ahead
		at      int // the window's first bucket
		records int64
		tier    int
		why     string
	}{
		{"flat, and the newest are odd", flat, noLimit, 30, 10, 402, 0,
			"It is the busiest 20 min by number of records from 2026-12-01T07:00:00Z to 2026-12-01T12:00:00Z, apart from what is passed over below."},
		{"it goes soon, and the later ones are odd, a busier one too", planted(29, map[int]int64{28: 100, 3: 200}), keepFor(30 * time.Hour), 23, 12, 400, 2,
			"It is the busiest 20 min by number of records from 2026-11-30T07:00:00Z to 2026-12-01T12:00:00Z, apart from what is passed over below."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := toNoon(tc.counts...)
			reads := 0
			p, err := pick(context.Background(), g, noon, tc.keep,
				func(_ context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
					reads++
					if rs["orders"][0].Start < g.at[tc.odd][0] {
						return nil, nil
					}
					return map[part][]time.Time{{"orders", 0}: {noon, noon.Add(-48 * time.Hour)}}, nil
				})
			if err != nil {
				t.Fatal(err)
			}
			if !p.from.Equal(g.time(tc.at)) || p.records != tc.records || p.tier != tc.tier {
				t.Errorf("window from %s with %d records, tier %d; want %s with %d, tier %d",
					stamp(p.from), p.records, p.tier, stamp(g.time(tc.at)), tc.records, tc.tier)
			}
			if reads != 21 || len(p.ahead) != 20 || p.bigger != nil {
				t.Errorf("read %d windows' first records, passed over %d, bigger %+v; want 21, 20 and none", reads, len(p.ahead), p.bigger)
			}
			if why := p.lines(replay.Ranges{"orders": {0: {Start: 0, End: p.records}}})[1]; why != tc.why {
				t.Errorf("got  %s\nwant %s", why, tc.why)
			}
		})
	}
}

// An empty window has no first record, so nothing calls it stamped ahead.
func TestPickTakesNoEmptyWindow(t *testing.T) {
	p, err := pick(context.Background(), toNoon(0, 0, 0, 0, 0, 10, 0, 0, 0, 0), noon, noLimit,
		func(_ context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
			if rs.Offsets() == 0 {
				return nil, nil
			}
			return map[part][]time.Time{{"orders", 0}: {noon, noon.Add(-48 * time.Hour)}}, nil
		})
	want := "the 4 busiest windows each start at a record stamped ahead of its neighbours: give the peak's start time instead"
	if err == nil || err.Error() != want {
		t.Errorf("got %+v and error %v, want %q", p, err, want)
	}
}

func TestPickWithOneFalseWindow(t *testing.T) {
	p, err := pick(context.Background(), toNoon(3, 9), noon, noLimit,
		func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
			return map[part][]time.Time{{"orders", 0}: {noon, noon.Add(-48 * time.Hour)}}, nil
		})
	want := "the busiest window starts at a record stamped ahead of its neighbours: give the peak's start time instead"
	if err == nil || err.Error() != want {
		t.Errorf("got %+v and error %v, want %q", p, err, want)
	}
}

// The error names the window and the way out: its start, given, takes it unchecked. A window shorter
// than 20 minutes has none, because the 20 from its start end after now.
func TestPickStopsWhenACheckFails(t *testing.T) {
	boom := errors.New("boom")
	const wayOut = ". Give that time instead to take it unchecked"
	for _, tc := range []struct {
		name   string
		counts []int64
		fail   int // the read that fails
		want   string
	}{
		{"the busiest window's", threePeaks, 1, "checking the window from 2026-11-30T08:00:00Z: boom" + wayOut},
		{"the window that lasts longer", threePeaks, 2, "checking the window from 2026-12-01T08:00:00Z: boom" + wayOut},
		{"the last 20 minutes'", []int64{1, 9, 9, 9, 9}, 1, "checking the window from 2026-12-01T11:40:00Z: boom" + wayOut},
		{"a short history's", []int64{9, 9, 9}, 1, "checking the window from 2026-12-01T11:45:00Z: boom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			p, err := pick(context.Background(), toNoon(tc.counts...), noon, keepFor(30*time.Hour),
				func(context.Context, replay.Ranges) (map[part][]time.Time, error) {
					if reads++; reads == tc.fail {
						return nil, boom
					}
					return nil, nil
				})
			if !errors.Is(err, boom) || err.Error() != tc.want || p != nil {
				t.Errorf("got %+v and error %v, want only %q", p, err, tc.want)
			}
		})
	}
}

func TestGiven(t *testing.T) {
	ctx := context.Background()
	rs := aheadRanges(16)
	if n := rs.Offsets(); n != 600 {
		t.Fatalf("the window holds %d records, want 600: the fake log is wrong", n)
	}
	itself := []passed{{boundary(16), part{"orders", 0}, boundary(16), boundary(10).Add(5 * time.Second)}}
	boom := errors.New("boom")
	for _, tc := range []struct {
		name  string
		rs    replay.Ranges
		from  time.Time
		keep  time.Duration
		first stamps
		until string
		tier  int
		ahead []passed
		err   error
	}{
		{"stamped ahead", rs, boundary(16), 30 * time.Hour, aheadLog().stamps, "2026-12-02T17:20:00Z", 0, itself, nil},
		{"and it goes soon", rs, boundary(16), 5 * time.Hour, aheadLog().stamps, "2026-12-01T16:20:00Z", 2, itself, nil},
		{"in order", aheadRanges(2), boundary(2), 30 * time.Hour, aheadLog().stamps, "2026-12-02T16:10:00Z", 0, nil, nil},
		{"no READ", rs, boundary(16), 30 * time.Hour, nil, "2026-12-02T17:20:00Z", 0, nil, nil},
		{"the check fails", rs, boundary(16), 5 * time.Hour,
			func(context.Context, replay.Ranges) (map[part][]time.Time, error) { return nil, boom },
			"2026-12-01T16:20:00Z", 2, nil, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := given(ctx, tc.rs, tc.from, noon, keepFor(tc.keep), tc.first)
			if !errors.Is(err, tc.err) {
				t.Errorf("error %v, want %v", err, tc.err)
			}
			if !p.from.Equal(tc.from) || !p.to.Equal(tc.from.Add(20*time.Minute)) {
				t.Errorf("window %s to %s, want 20 minutes from %s", stamp(p.from), stamp(p.to), stamp(tc.from))
			}
			if stamp(p.until) != tc.until || p.tier != tc.tier || !reflect.DeepEqual(p.keep, keepFor(tc.keep)) {
				t.Errorf("until %s, tier %d, keep %+v; want %s, %d, %s", stamp(p.until), p.tier, p.keep, tc.until, tc.tier, tc.keep)
			}
			if !reflect.DeepEqual(p.ahead, tc.ahead) {
				t.Errorf("ahead %v, want %v", p.ahead, tc.ahead)
			}
			if !p.searched[0].IsZero() {
				t.Errorf("searched from %s, want no search", stamp(p.searched[0]))
			}
		})
	}
}

func TestRetentionOf(t *testing.T) {
	config := func(policy, ms, bytes string) map[string]string {
		return map[string]string{"cleanup.policy": policy, "retention.ms": ms, "retention.bytes": bytes}
	}
	old := func(h int) int64 { return noon.Add(-time.Duration(h) * time.Hour).UnixMilli() }
	starts := kadm.ListedOffsets{
		"orders":   {0: {Offset: 500}, 1: {Offset: 0}},
		"payments": {0: {Offset: 9}},
		"audit":    {0: {Offset: 7}, 1: {Offset: 8}},
	}
	oldest := kadm.ListedOffsets{
		"orders":   {0: {Offset: 500, Timestamp: old(30)}, 1: {Offset: 0, Timestamp: old(10)}},
		"payments": {0: {Offset: 9, Timestamp: -1}}, // every record is deleted
		"audit":    {0: {Offset: 7, Timestamp: old(20)}, 1: {Offset: 8, Timestamp: old(40)}},
	}
	orders0 := cut{part{"orders", 0}, time.UnixMilli(old(30))}
	const week, day, gib = "604800000", "86400000", "1073741824"
	for _, tc := range []struct {
		name    string
		configs map[string]map[string]string
		want    retention
	}{
		{"by time", map[string]map[string]string{"orders": config("delete", week, "-1")}, keepFor(168 * time.Hour)},
		{"by size too", map[string]map[string]string{"orders": config("delete", week, gib)},
			retention{known: true, limited: true, keep: 168 * time.Hour, cut: []cut{orders0}, bySize: true, guessed: true}},
		{"by size, three partitions", map[string]map[string]string{"orders": config("delete", "-1", gib), "audit": config("delete", "-1", gib)},
			retention{known: true, bySize: true, cut: []cut{
				{part{"audit", 0}, time.UnixMilli(old(20))}, {part{"audit", 1}, time.UnixMilli(old(40))}, orders0}}},
		{"by size, with no record left", map[string]map[string]string{"payments": config("delete", "-1", gib)}, retention{known: true, bySize: true}},
		{"compacted, with a size", map[string]map[string]string{"orders": config("compact", "-1", gib)}, noLimit},
		{"no limit", map[string]map[string]string{"orders": config("delete", "-1", "-1")}, noLimit},
		{"longer than a Duration", map[string]map[string]string{"orders": config("delete", "9223372036854775807", "-1")}, noLimit},
		{"compacted", map[string]map[string]string{"orders": config("compact", week, "-1")}, noLimit},
		{"compacted and deleted", map[string]map[string]string{"orders": config("compact,delete", week, "-1")}, keepFor(168 * time.Hour)},
		{"the lowest of two topics", map[string]map[string]string{"orders": config("delete", week, "-1"), "payments": config("delete", day, "-1")},
			keepFor(24 * time.Hour)},
		{"a topic's configs can't be read", map[string]map[string]string{"orders": config("delete", week, "-1"), "payments": nil}, retention{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 50 { // a map's order changes
				if got := retentionOf(tc.configs, starts, oldest, nil, noon); !reflect.DeepEqual(got, tc.want) {
					t.Fatalf("got %+v, want %+v", got, tc.want)
				}
			}
		})
	}

	// One log's size isn't known, and the other's is over the limit: the first stays a guess, whichever comes first.
	want := retention{known: true, limited: true, keep: 168 * time.Hour, bySize: true, guessed: true,
		cut: []cut{{part{"audit", 0}, time.UnixMilli(old(20))}, {part{"audit", 1}, time.UnixMilli(old(40))}}}
	for range 50 {
		got := retentionOf(map[string]map[string]string{"audit": config("delete", week, gib)}, starts, oldest, map[part]int64{{"audit", 1}: 1<<30 + 1}, noon)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("one size of two: got %+v, want %+v", got, want)
		}
	}
}

// A broker cuts a log by size down to retention.bytes and no further, so a smaller log lost its records
// to retention.ms. The log here starts above 0.
func TestRetentionOfALogsSize(t *testing.T) {
	const gib, unknown, week, age = 1 << 30, -1, 168 * time.Hour, 30 * time.Hour
	for _, tc := range []struct {
		name    string
		size    int64
		keep    time.Duration // retention.ms, 0 for no limit
		age     time.Duration // the oldest record's
		set     string        // a config that is true
		cut     bool
		guessed bool
	}{
		{"a byte below the limit", gib - 1, week, age, "", false, false},
		{"empty before its new records", 0, week, age, "", false, false},
		{"at the limit", gib, week, age, "", true, false},
		{"over it", gib + 1, week, age, "", true, false},
		{"not known", unknown, week, age, "", true, true},
		// Retention by time takes such windows no later than the log's oldest record goes, so nothing is a guess.
		{"not known, and as old as retention.ms", unknown, age, age, "", true, false},
		{"not known, and without retention.ms", unknown, 0, age, "", true, false},
		{"the same, and stamped later than now", unknown, 0, -time.Hour, "", true, false},
		{"tiered: only the local part is known", 1, week, age, "remote.storage.enable", true, true},
		{"tiered by Confluent", 1, week, age, "confluent.tier.enable", true, true},
	} {
		c := map[string]string{"cleanup.policy": "delete", "retention.ms": "-1", "retention.bytes": "1073741824",
			"remote.storage.enable": "false", "confluent.tier.enable": "false"}
		want := retention{known: true, bySize: true, guessed: tc.guessed}
		at := noon.Add(-tc.age)
		if tc.keep > 0 {
			c["retention.ms"] = strconv.FormatInt(tc.keep.Milliseconds(), 10)
			want.limited, want.keep = true, tc.keep
		}
		if tc.set != "" {
			c[tc.set] = "true"
		}
		if tc.cut {
			want.cut = []cut{{part{"orders", 3}, time.UnixMilli(at.UnixMilli())}}
		}
		sizes := map[part]int64{{"orders", 3}: tc.size, {"orders", 4}: 1} // orders[4] starts at 0
		if tc.size == unknown {
			delete(sizes, part{"orders", 3})
		}
		got := retentionOf(map[string]map[string]string{"orders": c}, kadm.ListedOffsets{"orders": {3: {Offset: 7}, 4: {Offset: 0}}},
			kadm.ListedOffsets{"orders": {3: {Offset: 7, Timestamp: at.UnixMilli()}, 4: {Offset: 0, Timestamp: 0}}}, sizes, noon)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, want)
		}
	}
}

func TestExpiryTiers(t *testing.T) {
	from := noon.Add(-time.Hour)
	for _, tc := range []struct {
		left time.Duration
		tier int
	}{
		{24 * time.Hour, 0},
		{24*time.Hour - time.Second, 1},
		{6 * time.Hour, 1},
		{6*time.Hour - time.Second, 2},
	} {
		until, tier := keepFor(time.Hour+tc.left).expiry(from, from.Add(windowLength), noon)
		if want := noon.Add(tc.left); !until.Equal(want) || tier != tc.tier {
			t.Errorf("%s left: until %s, tier %d; want %s, %d", tc.left, stamp(until), tier, stamp(want), tc.tier)
		}
	}
}

func TestExpiryBySize(t *testing.T) {
	const h = time.Hour
	ago := func(ds ...time.Duration) []cut {
		var cuts []cut
		for i, d := range ds {
			cuts = append(cuts, cut{part{"orders", int32(i)}, noon.Add(-d)})
		}
		return cuts
	}
	from := noon.Add(-10 * h)
	for _, tc := range []struct {
		name  string
		r     retention
		until time.Time
		tier  int
	}{
		{"by size, before time", retention{known: true, limited: true, keep: 168 * h, cut: ago(30 * h)}, noon.Add(20 * h), 1},
		{"by time, before size", retention{known: true, limited: true, keep: 12 * h, cut: ago(30 * h)}, noon.Add(2 * h), 2},
		{"the partition that goes first", retention{known: true, cut: ago(50*h, 30*h, 40*h)}, noon.Add(20 * h), 1},
		{"the oldest record is in the window", retention{known: true, cut: ago(10*h - windowLength + time.Second)}, noon.Add(-windowLength + time.Second), 2},
		{"the window ends at the oldest record", retention{known: true, cut: ago(10*h - windowLength)}, time.Time{}, 0},
		{"an age with milliseconds", retention{known: true, cut: ago(30*h - 123*time.Millisecond)}, noon.Add(20*h - time.Second), 1},
	} {
		if until, tier := tc.r.expiry(from, from.Add(windowLength), noon); !until.Equal(tc.until) || tier != tc.tier {
			t.Errorf("%s: until %s, tier %d; want %s, %d", tc.name, stamp(until), tier, stamp(tc.until), tc.tier)
		}
		p, err := given(context.Background(), nil, from, noon, tc.r, nil)
		if err != nil || !p.until.Equal(tc.until) || p.tier != tc.tier {
			t.Errorf("%s, a given start: until %s, tier %d, error %v; want %s, %d", tc.name, stamp(p.until), p.tier, err, stamp(tc.until), tc.tier)
		}
	}
}

func TestLookback(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, tc := range []struct {
		answer string
		want   lookback
		err    string
	}{
		{"7", lookback{days: 7}, ""},
		{"0", lookback{}, "days back must be 1 to 31"},
		{"31", lookback{days: 31}, ""},
		{"32", lookback{}, "days back must be 1 to 31"},
		{"2026-11-30", lookback{day: at("2026-11-30T00:00:00Z")}, ""},
		{"2026-12-02", lookback{}, "that day hasn't started yet"},
		{"2026-12-01T11:40:00Z", lookback{start: at("2026-12-01T11:40:00Z")}, ""},
		{"2026-12-01T11:41:00Z", lookback{}, "the 20 minutes from there end after now"},
		{"yesterday", lookback{}, "must be a number of days, a day (2026-11-30) or a time (2026-11-30T21:00:00Z)"},
	} {
		got, err := parseLookback(tc.answer, noon)
		msg := ""
		if err != nil {
			msg = err.Error()
		}
		if got != tc.want || msg != tc.err {
			t.Errorf("%q gives %+v and error %q, want %+v and %q", tc.answer, got, msg, tc.want, tc.err)
		}
	}

	now := at("2026-12-01T12:03:20Z")
	both := map[string]time.Time{"orders": at("2026-11-28T10:02:00Z"), "payments": at("2026-11-29T09:58:30Z")}
	near := map[string]time.Time{"orders": at("2026-11-29T09:55:01Z"), "payments": at("2026-11-29T09:58:30Z")}
	three := map[string]time.Time{"audit": at("2026-11-25T08:00:00Z"), "orders": at("2026-11-29T09:55:01Z"), "payments": at("2026-11-29T09:58:30Z")}
	from := func(s string) map[string]time.Time { return map[string]time.Time{"orders": at(s)} }
	day := func(s string) lookback { return lookback{day: at(s + "T00:00:00Z")} }
	for _, tc := range []struct {
		name   string
		l      lookback
		oldest map[string]time.Time
		want   string // the span, or the error
		young  string // the topic without which it would start earlier
	}{
		{"days before the history", lookback{days: 7}, both, "2026-11-29T10:00:00Z to 2026-12-01T12:00:00Z", "payments"},
		{"days before the history, and the other's starts with it", lookback{days: 7}, near, "2026-11-29T10:00:00Z to 2026-12-01T12:00:00Z", ""},
		{"only the third goes back further", lookback{days: 7}, three, "2026-11-29T10:00:00Z to 2026-12-01T12:00:00Z", ""},
		{"days inside it", lookback{days: 1}, both, "2026-11-30T12:05:00Z to 2026-12-01T12:00:00Z", ""},
		{"a day", day("2026-11-30"), both, "2026-11-30T00:00:00Z to 2026-12-01T00:00:00Z", ""},
		{"the day the history starts", day("2026-11-29"), both, "2026-11-29T10:00:00Z to 2026-11-30T00:00:00Z", "payments"},
		{"today", day("2026-12-01"), both, "2026-12-01T00:00:00Z to 2026-12-01T12:00:00Z", ""},
		{"a day before the history", day("2026-11-28"), both,
			"no whole 5 minutes there: the chosen topics' history starts at 2026-11-29T09:58:30Z, and it is now 2026-12-01T12:03:20Z", ""},
		{"one whole bucket", lookback{days: 7}, from("2026-12-01T11:55:00Z"), "2026-12-01T11:55:00Z to 2026-12-01T12:00:00Z", ""},
	} {
		for range 50 { // a map's order changes
			start, end, young, err := tc.l.span(tc.oldest, now)
			got := stamp(start) + " to " + stamp(end)
			if err != nil {
				got, young = err.Error(), ""
			}
			if got != tc.want || young != tc.young {
				t.Fatalf("%s: got %s, cut short by %q, want %s, %q", tc.name, got, young, tc.want, tc.young)
			}
		}
	}

	_, _, _, err := lookback{days: 7}.span(from("2026-12-01T11:57:12Z"), now)
	want := "the chosen topics' history starts at 2026-12-01T11:57:12Z: there is no whole 5 minutes yet. Come back after 2026-12-01T12:05:00Z"
	if tooNew, ok := errors.AsType[tooNewError](err); !ok || tooNew.Error() != want {
		t.Errorf("error %v, want tooNewError: %s", err, want)
	}
}

func TestPeakLines(t *testing.T) {
	ctx := context.Background()
	picked := func(g *grid, keep retention, firstRecords stamps) *peak {
		p, err := pick(ctx, g, noon, keep, firstRecords)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	asked := func(i int, keep retention) *peak {
		p, err := given(ctx, aheadRanges(i), boundary(i), noon, keep, aheadLog().stamps)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	orders := func(n int64) replay.Ranges { return replay.Ranges{"orders": {0: {Start: 7, End: 7 + n}}} }
	for _, tc := range []struct {
		name string
		p    *peak
		rs   replay.Ranges
		want string
	}{
		{"readable for 24 hours", picked(toNoon(threePeaks...), keepFor(30*time.Hour), nil), orders(120), `
The window is 2026-12-01T08:00:00Z to 2026-12-01T08:20:00Z: 120 records, 0.1/s on average.
It is the busiest 20 min by number of records from 2026-11-30T07:00:00Z to 2026-12-01T12:00:00Z that stays readable for 24 hours.
Its busiest 5 min average 0.1/s. The median 20 min of that range average under 0.1/s.
Readable until about 2026-12-02T14:00:00Z, when retention reaches its start.
Passed over, because it goes sooner (about 2026-12-01T14:00:00Z): the 20 min from 2026-11-30T08:00:00Z, 400 records, 0.3/s on average.`},
		{"readable for 6 hours", picked(toNoon(planted(19, map[int]int64{18: 100, 10: 50})...), keepFor(20*time.Hour), nil), orders(200), `
The window is 2026-12-01T02:00:00Z to 2026-12-01T02:20:00Z: 200 records, 0.2/s on average.
It is the busiest 20 min by number of records from 2026-11-30T17:00:00Z to 2026-12-01T12:00:00Z that stays readable for 6 hours.
Its busiest 5 min average 0.2/s. The median 20 min of that range average under 0.1/s.
Readable until about 2026-12-01T22:00:00Z, when retention reaches its start.
Passed over, because it goes sooner (about 2026-12-01T14:00:00Z): the 20 min from 2026-11-30T18:00:00Z, 400 records, 0.3/s on average.`},
		{"all go soon", picked(toNoon(peakGone...), keepFor(5*time.Hour), nil), orders(40), `
The window is 2026-12-01T11:15:00Z to 2026-12-01T11:35:00Z: 40 records, under 0.1/s on average.
No 20 min from 2026-12-01T07:00:00Z to 2026-12-01T12:00:00Z with a tenth of the busiest one's records stays readable for 6 hours. This one lasts longest.
Its busiest 5 min average under 0.1/s. The median 20 min of that range average under 0.1/s.
Readable until about 2026-12-01T16:15:00Z, when retention reaches its start. A default run can take 5.7 hours: start it soon.
Passed over, because it goes sooner (about 2026-12-01T13:00:00Z): the 20 min from 2026-12-01T08:00:00Z, 400 records, 0.3/s on average.`},
		// The run's count is 999.96 a second, and not the search's: the topic is live.
		{"the busiest, and unknown", picked(toNoon(threePeaks...), retention{}, nil), orders(1_199_952), `
The window is 2026-11-30T08:00:00Z to 2026-11-30T08:20:00Z: 1,199,952 records, 1,000/s on average.
It is the busiest 20 min by number of records from 2026-11-30T07:00:00Z to 2026-12-01T12:00:00Z.
Its busiest 5 min average 0.3/s. The median 20 min of that range average under 0.1/s.
How long it stays readable is unknown: the topics' configs can't be read.`},
		{"the busiest, with a limit", picked(toNoon(threePeaks...), keepFor(168*time.Hour), nil), orders(400), `
The window is 2026-11-30T08:00:00Z to 2026-11-30T08:20:00Z: 400 records, 0.3/s on average.
It is the busiest 20 min by number of records from 2026-11-30T07:00:00Z to 2026-12-01T12:00:00Z.
Its busiest 5 min average 0.3/s. The median 20 min of that range average under 0.1/s.
Readable until about 2026-12-07T08:00:00Z, when retention reaches its start.`},
		{"flat, two topics", picked(toNoon(100, 101, 99, 100, 100, 100), noLimit, nil),
			replay.Ranges{"payments": {0: {Start: 5, End: 25}}, "orders": {0: {Start: 0, End: 60}, 1: {Start: 10, End: 50}}}, `
The window is 2026-12-01T11:40:00Z to 2026-12-01T12:00:00Z: 120 records, 0.1/s on average.
"orders": 100 records; "payments": 20 records.
The number of records a second from 2026-12-01T11:30:00Z to 2026-12-01T12:00:00Z is flat, so any busy 20 min would do. This is the newest one.
Its busiest 5 min average 0.3/s. The median 20 min of that range average 0.3/s.
Retention sets no limit on these topics.`},
		{"flat, with a limit", picked(toNoon(100, 101, 99, 100, 100, 100), keepFor(168*time.Hour), nil), orders(399), `
The window is 2026-12-01T11:40:00Z to 2026-12-01T12:00:00Z: 399 records, 0.3/s on average.
The number of records a second from 2026-12-01T11:30:00Z to 2026-12-01T12:00:00Z is flat, so any busy 20 min would do. This is the newest one that stays readable for 24 hours.
Its busiest 5 min average 0.3/s. The median 20 min of that range average 0.3/s.
Readable until about 2026-12-08T11:40:00Z, when retention reaches its start.`},
		{"flat, and readable for 6 hours", picked(toNoon(slices.Repeat([]int64{100}, 12)...), keepFor(20*time.Hour), nil), orders(400), `
The window is 2026-12-01T11:40:00Z to 2026-12-01T12:00:00Z: 400 records, 0.3/s on average.
The number of records a second from 2026-12-01T11:00:00Z to 2026-12-01T12:00:00Z is flat, so any busy 20 min would do. This is the newest one that stays readable for 6 hours.
Its busiest 5 min average 0.3/s. The median 20 min of that range average 0.3/s.
Readable until about 2026-12-02T07:40:00Z, when retention reaches its start.`},
		{"flat, and all go soon", picked(toNoon(slices.Repeat([]int64{100}, 12)...), keepFor(5*time.Hour), nil), orders(400), `
The window is 2026-12-01T11:40:00Z to 2026-12-01T12:00:00Z: 400 records, 0.3/s on average.
The number of records a second from 2026-12-01T11:00:00Z to 2026-12-01T12:00:00Z is flat, so any busy 20 min would do. This one lasts longest.
Its busiest 5 min average 0.3/s. The median 20 min of that range average 0.3/s.
Readable until about 2026-12-01T16:40:00Z, when retention reaches its start. A default run can take 5.7 hours: start it soon.`},
		// The windows after 06:00 are as busy and newer, and they go sooner.
		{"flat, and a partition was cut six hours ago", picked(toNoon(slices.Repeat([]int64{100}, 120)...),
			retention{known: true, bySize: true, cut: []cut{{part{"orders", 3}, noon.Add(-6 * time.Hour)}}}, nil), orders(400), `
The window is 2026-12-01T05:40:00Z to 2026-12-01T06:00:00Z: 400 records, 0.3/s on average.
The number of records a second from 2026-12-01T02:00:00Z to 2026-12-01T12:00:00Z is flat, so any busy 20 min would do. This is the newest one that stays readable for 24 hours.
Its busiest 5 min average 0.3/s. The median 20 min of that range average 0.3/s.
Retention sets no limit on this window yet: retention.bytes hasn't cut a partition that holds its records.
The window lacks what 1 partition received, because retention has cut it: orders[3] goes back only to 2026-12-01T06:00:00Z.`},
		{"retention.bytes hasn't cut anything yet", asked(2, retention{known: true, bySize: true}), aheadRanges(2), `
The window you asked for is 2026-12-01T10:10:00Z to 2026-12-01T10:30:00Z: 480 records, 0.4/s on average.
Retention sets no limit on this window yet: retention.bytes hasn't cut these topics.`},
		{"retention.bytes hasn't cut anything yet, and time ends it", asked(2, retention{known: true, limited: true, keep: 168 * time.Hour, bySize: true}), aheadRanges(2), `
The window you asked for is 2026-12-01T10:10:00Z to 2026-12-01T10:30:00Z: 480 records, 0.4/s on average.
Readable until about 2026-12-08T10:10:00Z, when retention reaches its start.
The window can go sooner, if a log reaches retention.bytes first.`},
		{"a partition was cut, and time ends it first", asked(2, retention{known: true, limited: true, keep: 5 * time.Hour, bySize: true,
			cut: []cut{{part{"orders", 0}, noon.Add(-6 * time.Hour)}}}), aheadRanges(2), `
The window you asked for is 2026-12-01T10:10:00Z to 2026-12-01T10:30:00Z: 480 records, 0.4/s on average.
Readable until about 2026-12-01T15:10:00Z, when retention reaches its start. A default run can take 5.7 hours: start it soon.
The window can go sooner, if a log reaches retention.bytes first.`},
		{"nobody knows which limit cut a log", asked(2, retention{known: true, limited: true, keep: 168 * time.Hour, bySize: true, guessed: true,
			cut: []cut{{part{"orders", 0}, boundary(0)}}}), aheadRanges(2), `
The window you asked for is 2026-12-01T10:10:00Z to 2026-12-01T10:30:00Z: 480 records, 0.4/s on average.
Readable until about 2026-12-01T12:10:00Z, when retention reaches its start. A default run can take 5.7 hours: start it soon.
init can't tell whether retention.bytes or retention.ms took a log's first records: that needs DESCRIBE on the cluster, and with tiered storage it can't be told at all. If it was retention.ms, a window with records of that log may stay readable longer than init says.`},
		{"a single record", asked(2, noLimit), replay.Ranges{"payments": {0: {Start: 5, End: 6}}, "orders": {0: {Start: 9, End: 9}}}, `
The window you asked for is 2026-12-01T10:10:00Z to 2026-12-01T10:30:00Z: 1 record, under 0.1/s on average.
"orders": 0 records; "payments": 1 record.
Retention sets no limit on these topics.`},
		{"no limit, records stamped ahead", picked(aheadGrid(t), noLimit, aheadLog().stamps), orders(480), `
The window is 2026-12-01T10:10:00Z to 2026-12-01T10:30:00Z: 480 records, 0.4/s on average.
It is the busiest 20 min by number of records from 2026-12-01T10:00:00Z to 2026-12-01T12:00:00Z, apart from what is passed over below.
Its busiest 5 min average 0.4/s. The median 20 min of that range average 0.2/s.
Retention sets no limit on these topics.
Passed over: the 20 min from 2026-12-01T11:20:00Z, because orders[0] starts it with a record stamped 2026-12-01T11:20:00Z, and the next older one is stamped 2026-12-01T10:50:05Z: the search can't see that partition's traffic between the two.
Passed over: the 20 min from 2026-12-01T11:15:00Z, because orders[0] starts it with a record stamped 2026-12-01T11:20:00Z, and the next older one is stamped 2026-12-01T10:50:05Z: the search can't see that partition's traffic between the two.
Passed over: the 20 min from 2026-12-01T11:10:00Z, because orders[0] starts it with a record stamped 2026-12-01T11:20:00Z, and the next older one is stamped 2026-12-01T10:50:05Z: the search can't see that partition's traffic between the two.`},
		{"no limit yet, and a partition is cut", picked(toNoon(planted(29, map[int]int64{20: 50, 4: 100})...),
			retention{known: true, cut: []cut{{part{"orders", 3}, noon.Add(-11 * time.Hour)}}}, nil), orders(200), `
The window is 2026-11-30T16:00:00Z to 2026-11-30T16:20:00Z: 200 records, 0.2/s on average.
It is the busiest 20 min by number of records from 2026-11-30T07:00:00Z to 2026-12-01T12:00:00Z that stays readable for 24 hours.
Its busiest 5 min average 0.2/s. The median 20 min of that range average under 0.1/s.
Retention sets no limit on this window yet: retention.bytes hasn't cut a partition that holds its records.
The window lacks what 1 partition received, because retention has cut it: orders[3] goes back only to 2026-12-01T01:00:00Z.
Passed over, because it goes sooner (about 2026-12-01T19:00:00Z): the 20 min from 2026-12-01T08:00:00Z, 400 records, 0.3/s on average.`},
		// orders[0] holds records of the window's, and orders[1]'s start at its end.
		{"a given start, and three partitions are cut", asked(2, retention{known: true, cut: []cut{
			{part{"orders", 0}, boundary(1)}, {part{"orders", 1}, boundary(6)},
			{part{"orders", 2}, boundary(13).Add(250 * time.Millisecond)}, {part{"orders", 3}, boundary(12)}}}), aheadRanges(2), `
The window you asked for is 2026-12-01T10:10:00Z to 2026-12-01T10:30:00Z: 480 records, 0.4/s on average.
Readable until about 2026-12-01T12:05:00Z, when retention reaches its start. A default run can take 5.7 hours: start it soon.
The window lacks what 3 partitions received, because retention has cut them: orders[2], for one, goes back only to 2026-12-01T11:05:00Z.`},
		{"a given start", asked(16, keepFor(30*time.Hour)), aheadRanges(16), `
The window you asked for is 2026-12-01T11:20:00Z to 2026-12-01T11:40:00Z: 600 records, 0.5/s on average.
Readable until about 2026-12-02T17:20:00Z, when retention reaches its start.
Its first record in orders[0] is stamped 2026-12-01T11:20:00Z, and the next older one 2026-12-01T10:50:05Z: the records behind it that are older than the window would all be sent at once. Check the start you gave.`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := strings.Split(tc.want[1:], "\n")
			if got := tc.p.lines(tc.rs); !slices.Equal(got, want) {
				t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}
