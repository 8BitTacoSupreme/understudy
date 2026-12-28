package wizard

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// sampleStart is 2026-11-30T21:00:00Z, 1796072400000 ms.
var sampleStart = time.Date(2026, 11, 30, 21, 0, 0, 0, time.UTC)

var ordersParts = []part{{"orders", 0}, {"orders", 1}}

// listed is an answer for the topic orders: offsets[p] is partition p's.
func listed(offsets ...int64) kadm.ListedOffsets {
	ps := map[int32]kadm.ListedOffset{}
	for p, o := range offsets {
		ps[int32(p)] = kadm.ListedOffset{Topic: "orders", Partition: int32(p), Offset: o}
	}
	return kadm.ListedOffsets{"orders": ps}
}

func TestSample(t *testing.T) {
	answers := [][]int64{{0, 5}, {3, 5}, {7, 9}, {7, 12}}
	var asked []int64
	list := func(_ context.Context, ms int64) (kadm.ListedOffsets, error) {
		asked = append(asked, ms)
		if len(asked) > len(answers) {
			return nil, errors.New("one call too many")
		}
		return listed(answers[len(asked)-1]...), nil
	}
	var tenths [][2]int
	g, err := sample(context.Background(), list, ordersParts, sampleStart, sampleStart.Add(15*time.Minute),
		func(done, calls int) { tenths = append(tenths, [2]int{done, calls}) })
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{1796072400000, 1796072700000, 1796073000000, 1796073300000}; !slices.Equal(asked, want) {
		t.Errorf("asked at %v, want %v", asked, want)
	}
	if !reflect.DeepEqual(g.at, answers) {
		t.Errorf("at = %v, want %v", g.at, answers)
	}
	if !g.start.Equal(sampleStart) || !slices.Equal(g.parts, ordersParts) {
		t.Errorf("grid starts at %s with %v, want %s with %v", stamp(g.start), g.parts, stamp(sampleStart), ordersParts)
	}
	if want := [][2]int{{1, 4}, {2, 4}, {3, 4}, {4, 4}}; !slices.Equal(tenths, want) {
		t.Errorf("tenth got %v, want %v", tenths, want)
	}
}

func TestSampleTellsEachTenth(t *testing.T) {
	calls := 0
	list := func(context.Context, int64) (kadm.ListedOffsets, error) {
		calls++
		return listed(1, 1), nil
	}
	var done []int
	_, err := sample(context.Background(), list, ordersParts, sampleStart, sampleStart.Add(168*time.Hour),
		func(d, of int) {
			if of != 2017 {
				t.Errorf("tenth(%d, %d): want 2017 calls", d, of)
			}
			done = append(done, d)
		})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2017 {
		t.Errorf("%d calls, want 2017", calls)
	}
	if want := []int{202, 404, 606, 807, 1009, 1211, 1412, 1614, 1816, 2017}; !slices.Equal(done, want) {
		t.Errorf("tenth got %v, want %v", done, want)
	}
}

// ends is listed, with each answer the end of the log: no record was that late.
func ends(offsets ...int64) kadm.ListedOffsets {
	l := listed(offsets...)
	for p, o := range l["orders"] {
		o.Timestamp = -1
		l["orders"][p] = o
	}
	return l
}

// A record that arrives between kadm's two requests for one boundary makes that end of the log too
// high, and the next boundary answers with the record itself.
func TestSampleTakesARecordThatArrivedInMidAnswer(t *testing.T) {
	// orders[0] is busy; orders[1] as seen on the lab.
	quiet := func(busy, end int64) kadm.ListedOffsets {
		l := ends(busy, end)
		l["orders"][0] = listed(busy)["orders"][0]
		return l
	}
	answers := []kadm.ListedOffsets{listed(0, 0), quiet(10, 1), quiet(20, 1), quiet(30, 1), quiet(40, 2), listed(50, 1)}
	calls := 0
	list := func(context.Context, int64) (kadm.ListedOffsets, error) {
		calls++
		return answers[calls-1], nil
	}
	g, err := sample(context.Background(), list, ordersParts, sampleStart, sampleStart.Add(25*time.Minute),
		func(int, int) {})
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]int64{{0, 0}, {10, 1}, {20, 1}, {30, 1}, {40, 1}, {50, 1}}; !reflect.DeepEqual(g.at, want) {
		t.Errorf("at = %v, want %v", g.at, want)
	}
}

func TestSampleStops(t *testing.T) {
	boom := errors.New("boom")
	failed := listed(130, 7)
	o := failed["orders"][1]
	o.Err = boom
	failed["orders"][1] = o
	// kadm answers for a topic that is gone under partition -1.
	gone := kadm.ListedOffsets{"orders": {-1: {Topic: "orders", Partition: -1, Err: boom}}}
	first := listed(120, 7)
	// The start isn't in UTC; the errors are.
	start := sampleStart.In(time.FixedZone("", 3600))
	for _, tc := range []struct {
		name    string
		answers []kadm.ListedOffsets // the last one stops the search
		fail    error                // the last call's error
		want    string
		wraps   error
	}{
		{"the call fails", []kadm.ListedOffsets{first, nil}, boom,
			"offsets at 2026-11-30T21:05:00Z: boom", boom},
		{"a partition is missing", []kadm.ListedOffsets{first, listed(130)}, nil,
			"offsets at 2026-11-30T21:05:00Z: no answer for orders[1]", nil},
		{"a partition has an error", []kadm.ListedOffsets{first, failed}, nil,
			"offsets at 2026-11-30T21:05:00Z: orders[1]: boom", boom},
		{"the topic is gone", []kadm.ListedOffsets{first, gone}, nil,
			"offsets at 2026-11-30T21:05:00Z: orders: boom", boom},
		{"a record's offset goes back", []kadm.ListedOffsets{first, listed(90, 7)}, nil,
			"offsets at 2026-11-30T21:05:00Z: orders[0] went back from 120 to 90", nil},
		{"the end of the log goes down", []kadm.ListedOffsets{ends(120, 7), ends(90, 7)}, nil,
			"offsets at 2026-11-30T21:05:00Z: orders[0] went back from 120 to 90", nil},
		{"the end of the log is below a record", []kadm.ListedOffsets{first, ends(90, 7)}, nil,
			"offsets at 2026-11-30T21:05:00Z: orders[0] went back from 120 to 90", nil},
		{"back from the boundary just before", []kadm.ListedOffsets{listed(100, 7), listed(120, 7), listed(110, 7)}, nil,
			"offsets at 2026-11-30T21:10:00Z: orders[0] went back from 120 to 110", nil},
		{"a record below the boundary two before", []kadm.ListedOffsets{listed(100, 7), ends(120, 7), listed(0, 7)}, nil,
			"offsets at 2026-11-30T21:10:00Z: orders[0] went back from 100 to 0", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			list := func(context.Context, int64) (kadm.ListedOffsets, error) {
				calls++
				switch {
				case calls > len(tc.answers):
					return nil, errors.New("one call too many")
				case calls == len(tc.answers):
					return tc.answers[calls-1], tc.fail
				}
				return tc.answers[calls-1], nil
			}
			g, err := sample(context.Background(), list, ordersParts, start, start.Add(15*time.Minute),
				func(int, int) {})
			if err == nil || err.Error() != tc.want {
				t.Errorf("error %v, want %q", err, tc.want)
			}
			if tc.wraps != nil && !errors.Is(err, tc.wraps) {
				t.Errorf("error %v doesn't wrap %v", err, tc.wraps)
			}
			if g != nil {
				t.Errorf("got a grid %v with the error", g.at)
			}
			if calls != len(tc.answers) {
				t.Errorf("%d calls, want it to stop at call %d", calls, len(tc.answers))
			}
		})
	}
}

func TestSampleGivesUpOnACall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		list := func(ctx context.Context, _ int64) (kadm.ListedOffsets, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		began := time.Now()
		// The outer limit only ends the test if sample sets none of its own.
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		_, err := sample(ctx, list, ordersParts, sampleStart, sampleStart.Add(15*time.Minute), func(int, int) {})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("error %v, want context.DeadlineExceeded", err)
		}
		if got := time.Since(began); got != 30*time.Second {
			t.Errorf("gave up after %s, want 30s", got)
		}
	})
}
