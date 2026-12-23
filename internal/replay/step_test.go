package replay

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// noBroker is a replayer with no routes. A call reads no partition, so nothing is fetched
// from its seed (a closed port), and the call runs end to end in a unit test: one pass takes
// under a millisecond, and each pass after it waits out the reader's 2 x fetchMaxWait. The
// window is 10 minutes at 200x: a 3 s pass.
func noBroker() *Replayer {
	return &Replayer{Window: sched(200, true), Source: []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}}
}

// R1, R10, S2: StepWith runs a call under its conditions and returns its start, the passes
// it planned and each event as it ran. A call Check refuses never starts.
func TestStepWithSetsUpTheCall(t *testing.T) {
	burst := []Event{{At: time.Second, Compress: time.Second, Into: 100 * time.Millisecond}}
	for _, c := range []struct {
		name    string
		c       Conditions
		step    time.Duration
		refused string // part of Check's refusal; "" when the call runs
		passes  int
	}{
		{"looped, no conditions", Conditions{}, 2500 * time.Millisecond, "", 1},
		{"looped, a burst: In(2.5s) is 3.4s, past the 3s pass", Conditions{Events: burst}, 2500 * time.Millisecond, "", 2},
		{"once: the 4s step outlasts the 3s pass", Conditions{Once: true}, 4 * time.Second, "lasts 3s, but the step needs 4s", 0},
		{"once, with 1s of jitter: the 4s step fits", Conditions{Once: true, Jitter: Jitter{Max: time.Second}}, 4 * time.Second, "", 1},
	} {
		before := time.Now()
		ran, err := noBroker().StepWith(context.Background(), 200, c.step, c.c)
		after := time.Now()
		if c.refused != "" {
			if err == nil || !strings.Contains(err.Error(), c.refused) || !reflect.DeepEqual(ran, Ran{}) {
				t.Errorf("%s: err %v, ran %+v; want the refusal %q and a zero Ran", c.name, err, ran, c.refused)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if ran.Started.Before(before) || ran.Started.After(after) || ran.Passes != c.passes {
			t.Errorf("%s: started %v, %d passes; want a start within the call, %d passes", c.name, ran.Started, ran.Passes, c.passes)
		}
		var want []Realized
		if c.c.Events != nil {
			at := ran.Started.Add(time.Second).UTC()
			want = []Realized{{Kind: "burst", Start: at, End: at.Add(100 * time.Millisecond)}}
		}
		if !reflect.DeepEqual(ran.Events, want) {
			t.Errorf("%s: events %+v, want %+v", c.name, ran.Events, want)
		}
	}
}

// R1: StepUntil, and so Step, catch-up and broker-loss, take no conditions. The window loops,
// so a 4 s step over the 3 s pass isn't refused.
func TestStepUntilTakesNoConditions(t *testing.T) {
	if err := noBroker().StepUntil(context.Background(), context.Background(), 200, 4*time.Second); err != nil {
		t.Errorf("a looped 4s step at 200x: %v", err)
	}
}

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
