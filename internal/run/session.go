package run

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/consume"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// session is what the mirror-mode tests share, from the first test to the last: the
// replayer and Understudy's producer, the observer that reads back what landed, the joiner
// that matches sends to reads, and the scraper.
type session struct {
	obs      *consume.Observer
	j        *replay.Joiner
	stats    *replay.Stats
	prod     *replay.Producer
	rp       *replay.Replayer
	sc       *scraper
	closeLag func()                     // closes the lag sampler's admin client
	start    map[string]map[int32]int64 // where the observer started on each replayAs partition

	stopObserver context.CancelFunc
	owg          sync.WaitGroup
	oerr         error
}

// openSession starts the observer at the replayAs topics' current end, before anything is
// sent, then the producer, the replayer and the scraper.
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
	s := &session{start: start}
	s.obs = consume.NewKeyedObserver(func(t string, part int32, off int64, at time.Time) { s.j.Read(t, part, off, at) })
	s.j = replay.NewJoiner(s.obs.RecordE2E)
	var octx context.Context
	octx, s.stopObserver = context.WithCancel(context.Background())
	s.owg.Add(1)
	go func() { defer s.owg.Done(); s.oerr = consume.RunFrom(octx, e.conn, start, s.obs) }()
	s.stats = replay.NewStats()
	s.prod, err = replay.NewProducer(ctx, e.conn, p.approved, e.cfg.Target, s.j, s.stats)
	if err != nil {
		s.stopObserver()
		s.owg.Wait()
		return nil, err
	}
	s.rp = &replay.Replayer{Source: p.srcConn, Ranges: p.ranges, Routes: p.approved.Routes(), Window: p.window, Producer: s.prod}
	lag, closeLag, err := e.lagSampler(e.lagGroups())
	if err != nil {
		s.stopObserver()
		s.owg.Wait()
		_ = s.prod.Close(10 * time.Second)
		return nil, err
	}
	s.closeLag = closeLag
	s.sc = e.startScraper(ctx, time.Now(), lag)
	return s, nil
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

// close stops the scraper and the producer, gives the observer a moment to read what was
// acked last, stops it, and notes what the joiner couldn't match.
func (s *session) close(r *Result) {
	s.sc.stop()
	s.closeLag()
	if err := s.prod.Close(10 * time.Second); err != nil {
		r.Notes = append(r.Notes, "producer close: "+err.Error())
	}
	for t := time.Now(); time.Since(t) < 5*time.Second; time.Sleep(100 * time.Millisecond) {
		if n, _ := s.j.Pending(); n == 0 {
			break
		}
	}
	s.stopObserver()
	s.owg.Wait()

	r.Replay.Foreign, r.Replay.Missed = s.j.Totals()
	r.Replay.Impossible = s.j.Impossible()
	if r.Replay.Foreign > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("%d records on the replayAs topics weren't Understudy's: something else writes to them", r.Replay.Foreign))
	}
	if r.Replay.Missed > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("%d acked records were never read by the observer", r.Replay.Missed))
	}
	if s.oerr != nil {
		r.Notes = append(r.Notes, "observer stopped with error: "+s.oerr.Error())
	}
}
