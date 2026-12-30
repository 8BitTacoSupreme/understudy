package seedtest

import (
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var from = time.Unix(1_800_000_000, 0)

const span = 20 * time.Second

// checkRecords fails unless records are in the order of their times, spread evenly over the span, without a
// key, and with values that are all different.
func checkRecords(t *testing.T, name string, records []*kgo.Record) {
	t.Helper()
	values := map[string]bool{}
	step := span / time.Duration(max(len(records), 1))
	for i, r := range records {
		// Spread evenly: each within a step of its place.
		if off := r.Timestamp.Sub(from) - span*time.Duration(i)/time.Duration(len(records)); off.Abs() >= step {
			t.Fatalf("%s: record %d is %v after the start, want about %v", name, i, r.Timestamp.Sub(from), span*time.Duration(i)/time.Duration(len(records)))
		}
		if i > 0 && r.Timestamp.Before(records[i-1].Timestamp) || r.Timestamp.Before(from) || !r.Timestamp.Before(from.Add(span)) {
			t.Fatalf("%s: record %d at %v is out of order, or not in the %v from %v", name, i, r.Timestamp, span, from)
		}
		if r.Key != nil {
			t.Fatalf("%s: record %d has a key", name, i)
		}
		if values[string(r.Value)] {
			t.Fatalf("%s: record %d has the value of an earlier one", name, i)
		}
		values[string(r.Value)] = true
	}
}

func TestSame(t *testing.T) {
	records := Same("orders", from, span, 2_000, 1_000)
	checkRecords(t, "same", records)
	if n, bytes := len(records), Bytes(records); n != 2_000 || bytes != 2_000_000 {
		t.Errorf("%d records with %d bytes, want 2000 with 2000000", n, bytes)
	}
	for _, r := range records {
		if r.Topic != "orders" || len(r.Value) != 1_000 {
			t.Fatalf("%d bytes for %q, want 1000 for orders", len(r.Value), r.Topic)
		}
	}
}

func TestMixed(t *testing.T) {
	const n = 28_000
	for _, c := range []struct {
		share float64
		large int
		first int // the first large one's place, half of the way to the next: they are 200 and 66.7 apart
		bytes int64
	}{
		{0.005, 140, 100, 19_586_000},
		{0.015, 420, 34, 53_158_000},
		{0, 0, -1, 2_800_000},
	} {
		records := Mixed("payments", "payments-docs", from, span, n, 100, 120_000, c.share)
		checkRecords(t, "mixed", records)
		if first := slices.IndexFunc(records, func(r *kgo.Record) bool { return r.Topic == "payments-docs" }); first != c.first {
			t.Errorf("share %v: the first large record is number %d, want %d", c.share, first, c.first)
		}
		large, stretch := 0, 0 // stretch is the records since the last large one, or since the start
		for i, r := range records {
			topic, size := "payments", 100
			if len(r.Value) == 120_000 {
				topic, size = "payments-docs", 120_000
				large++
				stretch = 0
			}
			if r.Topic != topic || len(r.Value) != size {
				t.Fatalf("share %v: record %d has %d bytes for %q", c.share, i, len(r.Value), r.Topic)
			}
			if stretch++; c.large > 0 && stretch > n/c.large+1 {
				t.Fatalf("share %v: %d records up to %d without a large one, want them spread evenly", c.share, stretch, i)
			}
		}
		if bytes := Bytes(records); len(records) != n || large != c.large || bytes != c.bytes {
			t.Errorf("share %v: %d records, %d large, %d bytes; want %d, %d, %d", c.share, len(records), large, bytes, n, c.large, c.bytes)
		}
	}
	// One topic can have both.
	for _, r := range Mixed("t", "t", from, span, 10, 100, 200, 0.5) {
		if r.Topic != "t" {
			t.Errorf("a record for %q, want t", r.Topic)
		}
	}
}

func TestBytes(t *testing.T) {
	records := []*kgo.Record{
		{Key: make([]byte, 3), Value: make([]byte, 40)},
		{Value: make([]byte, 500), Headers: []kgo.RecordHeader{{Key: "h", Value: make([]byte, 6_000)}}},
	}
	if got := Bytes(records); got != 543 {
		t.Errorf("%d bytes, want the 543 of the keys and values", got)
	}
}
