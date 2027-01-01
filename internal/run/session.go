package run

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// session is what the replay modes' tests share, from the first test to the last: the
// replayer (mirror's Replayer or shadow's Tail) and Understudy's producer, the observer that
// reads back what landed, the joiner that matches sends to reads, and the scraper.
type session struct {
	obs   *consume.Observer
	j     *replay.Joiner
	stats *replay.Stats
	prod  *replay.Producer
	rp    replayer
	tail  *replay.Tail // shadow's: rp as a Tail, for its window and its close; nil in mirror
	sc    *scraper
	adm   *kadm.Client               // understudy-lag: the lag samples and each step's end offsets; nil when no group is sampled
	group *replay.Group              // Understudy's own consumer group; nil when it is off
	start map[string]map[int32]int64 // where the observer started on each replayAs partition

	// groupE2E is the group's E2E store, as obs is the observer's; nil when the group is off.
	groupE2E *consume.Observer

	cluster *config.Cluster // the target: the delete command a group left behind names
	out     io.Writer       // the run's progress output: where that note is also printed

	stopObserver context.CancelFunc
	owg          sync.WaitGroup
	oerr         error
}

// replayer is the session's replay: *replay.Replayer in mirror, *replay.Tail in shadow.
type replayer interface {
	stepper
	Step(ctx context.Context, multiple float64, step time.Duration) error
	StepUntil(ctx, until context.Context, multiple float64, step time.Duration) error
	ReaderConnects() int64
}

// newProducer makes the session's producer: a test replaces it to make openSession fail
// after the group started.
var newProducer = replay.NewProducer

// groupStartWait bounds StartGroup: every replayAs partition assigned, every member joined.
const groupStartWait = 60 * time.Second

// openSession is engine.openSession: a test replaces it to run mirror on a session of its own.
var openSession = (*engine).openSession

// openSession starts the observer at the replayAs topics' current end, before anything is
// sent, with Understudy's consumer group committed at that same end, then the producer, the
// replayer and the scraper.
func (e *engine) openSession(ctx context.Context) (*session, error) {
	p := e.replay
	kc, err := kgo.NewClient(slices.Concat(e.conn, []kgo.Opt{kgo.ClientID("understudy-preflight")})...)
	if err != nil {
		return nil, err
	}
	start, err := endOffsets(ctx, kadm.NewClient(kc), e.topics)
	kc.Close()
	if err != nil {
		return nil, err
	}
	s := &session{start: start, cluster: e.cluster, out: e.o.Out}
	// The joiner exists before the group, so a member's hook never sees a nil one.
	s.obs = consume.NewKeyedObserver(func(t string, part int32, off int64, at time.Time) { s.j.Read(t, part, off, at) })
	s.j = replay.NewJoiner(s.obs.RecordE2E)
	if e.cfg.Source.Mode == "shadow" {
		s.j.OrderPerCopy()
	}
	if name := ownGroup(e.cfg, e.r.RunID); name != "" {
		c := e.cfg.Target.Consumers
		s.group, err = replay.StartGroup(ctx, e.conn, name, *c.Members, time.Duration(*c.CommitIntervalMs)*time.Millisecond, start, groupStartWait, s.j.GroupRead)
		if err != nil {
			return nil, err
		}
		// Before keepUp can start timing: the joiner has no group recorder until this.
		s.groupE2E = consume.NewObserver()
		s.j.SetGroupRecorder(s.groupE2E.RecordE2E)
	}
	// fail stops what openSession started, the group last, and returns err.
	fail := func(err error) (*session, error) {
		s.stopObserver()
		s.owg.Wait()
		if s.prod != nil {
			_ = s.prod.Close(10 * time.Second)
		}
		if s.group != nil {
			e.r.Notes = closeGroup(s.group, e.r.Notes, e.cluster, e.o.Out)
		}
		return nil, err
	}
	var octx context.Context
	octx, s.stopObserver = context.WithCancel(context.Background())
	s.owg.Add(1)
	go func() { defer s.owg.Done(); s.oerr = e.readBack(octx, start, s.obs) }()
	s.stats = replay.NewStats()
	s.stats.Reads(s.j, time.Duration(*e.cfg.Thresholds.P99Ms*float64(time.Millisecond)))
	s.prod, err = newProducer(ctx, e.conn, p.approved, e.cfg.Target, s.j, s.stats)
	if err != nil {
		return fail(err)
	}
	s.rp, s.tail = e.newReplayer(s.prod)
	groups := e.lagGroups()
	if s.adm, err = e.lagClient(groups); err != nil {
		return fail(err)
	}
	var lag func(context.Context) map[string]lagSample
	if s.adm != nil {
		lag = lagSampleFunc(s.adm.Lag, groups)
	}
	s.sc = e.startScraper(ctx, gridStart(time.Now()), lag)
	return s, nil
}

// readBack runs the observer o from the offsets in start until ctx ends. It reads what the
// run's own producer sends, so it reads by that producer's batchBytes.
func (e *engine) readBack(ctx context.Context, start map[string]map[int32]int64, o *consume.Observer) error {
	return consume.RunFrom(ctx, e.conn, start, *e.cfg.Target.Producer.BatchBytes, o)
}

// resetGroup moves Understudy's group, when it is on, to topics' current end, so a backlog
// a failed step left doesn't carry into the next step.
func (s *session) resetGroup(ctx context.Context, topics []string) error {
	if s.group == nil {
		return nil
	}
	ends, err := endOffsets(ctx, s.adm, topics)
	if err != nil {
		return err
	}
	return s.group.ResetTo(ctx, ends)
}

// endOffsets lists each partition's end offset (high watermark) of topics.
func endOffsets(ctx context.Context, adm *kadm.Client, topics []string) (map[string]map[int32]int64, error) {
	return listOffsets(ctx, adm.ListEndOffsets, "end", topics)
}

// startOffsets lists each partition's log-start offset of topics: retention has deleted
// everything below it.
func startOffsets(ctx context.Context, adm *kadm.Client, topics []string) (map[string]map[int32]int64, error) {
	return listOffsets(ctx, adm.ListStartOffsets, "log-start", topics)
}

func listOffsets(ctx context.Context, list func(context.Context, ...string) (kadm.ListedOffsets, error), what string,
	topics []string) (map[string]map[int32]int64, error) {
	ends, err := list(ctx, topics...)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("%s offsets of %v: %v", what, topics, err)
	}
	out := map[string]map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if out[o.Topic] == nil {
			out[o.Topic] = map[int32]int64{}
		}
		out[o.Topic][o.Partition] = o.Offset
	})
	return out, nil
}

// close stops the scraper, the producer and shadow's tail, gives the observer a moment to
// read what was acked last, stops it, notes what was too large to send and what the joiner
// couldn't match, and last closes Understudy's group (members leave, then it is deleted).
func (s *session) close(r *Result) {
	s.sc.stop()
	if s.adm != nil {
		s.adm.Close()
	}
	if s.prod != nil {
		if err := s.prod.Close(10 * time.Second); err != nil {
			r.Notes = append(r.Notes, "producer close: "+err.Error())
		}
	}
	if s.tail != nil {
		s.tail.Close()
	}
	for t := time.Now(); time.Since(t) < 5*time.Second; time.Sleep(100 * time.Millisecond) {
		if n, _ := s.j.Pending(); n == 0 {
			break
		}
	}
	s.stopObserver()
	s.owg.Wait()

	// No step swept, and no-loss didn't count: baselineHealth swept last, if it did at all, up to a
	// whole broker-loss ago.
	if r.KeepUp == nil && r.NoLoss == nil {
		stepSweep(s.j, false)
	}
	r.Replay.Foreign, r.Replay.Missed = s.j.Totals()
	r.Replay.Impossible = s.j.Impossible()
	if t := s.stats.TooLarge(); t.Records > 0 {
		r.Replay.TooLarge = &t
		r.Notes = append(r.Notes, tooLargeNote(t))
	}
	if r.Replay.Foreign > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("%d records on the replayAs topics weren't Understudy's: something else writes to them", r.Replay.Foreign))
	}
	if r.Replay.Missed > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("%d acked records were never read by the observer", r.Replay.Missed))
	}
	if s.oerr != nil {
		r.Notes = append(r.Notes, "observer stopped with error: "+s.oerr.Error())
	}
	if s.group != nil {
		r.Notes = closeGroup(s.group, r.Notes, s.cluster, s.out)
	}
}
