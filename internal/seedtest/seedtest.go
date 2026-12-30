// Package seedtest makes records with known sizes, for tests only: a test of the counts of bytes has to
// know how many bytes went in.
package seedtest

import (
	"crypto/rand"
	"math"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Same is n records of size bytes for topic, spread evenly over [from, from+span).
func Same(topic string, from time.Time, span time.Duration, n, size int) []*kgo.Record {
	return Mixed(topic, topic, from, span, n, size, size, 0)
}

// Mixed is n records, spread the same way. A share of them, spread evenly too, has largeSize bytes and
// goes to large, the others have smallSize and go to small. The two topics can be one.
//
// They have no key. Their values are random, so compression can't make them smaller, and no two of them
// are equal unless they have only a few bytes.
func Mixed(small, large string, from time.Time, span time.Duration, n, smallSize, largeSize int, share float64) []*kgo.Record {
	records := make([]*kgo.Record, n)
	larges := int(math.Round(share * float64(n)))
	for i := range records {
		topic, size := small, smallSize
		if (i*larges+n/2)%n < larges { // so often in n, and first after half a stretch
			topic, size = large, largeSize
		}
		value := make([]byte, size)
		_, _ = rand.Read(value) // it never fails
		records[i] = &kgo.Record{Topic: topic, Value: value, Timestamp: from.Add(time.Duration(i) * (span / time.Duration(n)))}
	}
	return records
}

// Bytes is the total of the records' keys and values.
func Bytes(records []*kgo.Record) int64 {
	var n int64
	for _, r := range records {
		n += int64(len(r.Key) + len(r.Value))
	}
	return n
}
