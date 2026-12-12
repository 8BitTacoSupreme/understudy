package replay

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// A record due before the step's end, still waiting when the step ended, was scheduled
// but never sent: it counts as past the step end, so every scheduled record is sent or
// counted. Seen in a lab ladder: 3,035,450 scheduled, 3,035,448 sent, 0 past the end.
// Here the step ends after 10 ms and the record is due in 1 s, an hour before the end.
func TestSendAtCountsARecordTheStepEndedOn(t *testing.T) {
	p := &Producer{stats: NewStats()}
	step, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	now := time.Now()
	p.sendAt(context.Background(), step, now.Add(time.Hour), &kgo.Record{Topic: "src"}, Route{Source: "src", Target: "dst"}, now.Add(time.Second), 0)
	w := p.stats.Window(0, 1<<62)
	if w.Scheduled != 1 || w.Sent != 0 || p.PastStepEnd() != 1 {
		t.Errorf("a record waiting when the step ended: %d scheduled, %d sent, %d past the step end; want 1, 0, 1",
			w.Scheduled, w.Sent, p.PastStepEnd())
	}
}
