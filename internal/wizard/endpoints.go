package wizard

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
	"github.com/8BitTacoSupreme/understudy/internal/scrape"
	"github.com/8BitTacoSupreme/understudy/internal/window"
)

// The errors never repeat the answer: it can hold a password.
var (
	errURLUser  = errors.New("a URL with a user or password in it isn't allowed")
	errEndpoint = errors.New("must be host:port, an http(s) URL or :PORT, comma-separated")
)

// endpoints is the metrics endpoints that an answer names, as the file has them: :PORT stands for
// that port on every broker's host.
func endpoints(answer string, brokers []kadmin.Broker) ([]string, error) {
	var out, urls []string // urls is out as Load has it
	for _, item := range strings.Split(answer, ",") {
		item = strings.TrimSpace(item)
		// user:pw@host:9404 has no scheme and would pass the config's host:port check.
		if strings.Contains(item, "@") {
			return nil, errURLUser
		}
		each := []string{item}
		if port, ok := strings.CutPrefix(item, ":"); ok {
			if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
				return nil, errEndpoint
			}
			each = nil
			for _, b := range brokers {
				each = append(each, net.JoinHostPort(b.Host, port))
			}
		}
		for _, e := range each {
			u, err := config.MetricsURL(e)
			if err != nil {
				return nil, errEndpoint
			}
			p, err := url.Parse(u)
			if err != nil { // a host:port, whose host no URL can hold: MetricsURL parses only a URL
				return nil, errEndpoint
			}
			// user:pw, svc:#pw: Load takes them, and they would be on the screen and in the file.
			if strings.Contains(e, "://") {
				// url.Parse cuts at # and ? before it looks at the port, so a login passes for a host.
				if strings.HasSuffix(p.Host, ":") || strings.Contains(e, "#") || p.Path == "" && p.RawQuery != "" {
					return nil, errEndpoint
				}
			} else if _, err := hostPorts(e); err != nil || p.Host != e {
				return nil, errEndpoint
			}
			// b1:9404 and http://b1:9404/metrics are one endpoint, and a run would count it twice.
			if !slices.Contains(urls, u) {
				out, urls = append(out, e), append(urls, u)
			}
		}
	}
	return out, nil
}

const probeTimeout = 4 * time.Second // a run's, at its default scrape interval

// probed is what one endpoint answered.
type probed struct {
	url    string   // as the file has it
	broker string   // the broker ID it reports, "" if none
	err    string   // why it gave no metrics
	judged []string // missing metrics that every step is judged by
	other  int      // the other missing metrics
}

// is reports whether the endpoint says that it is b.
func (p probed) is(b kadmin.Broker) bool { return p.broker == strconv.Itoa(int(b.ID)) }

// probe scrapes every endpoint once, all at once. Its answers are in eps' order.
func probe(ctx context.Context, hc *http.Client, eps []string) []probed {
	ps := make([]probed, len(eps))
	var wg sync.WaitGroup
	for i, ep := range eps {
		wg.Go(func() {
			u, _ := config.MetricsURL(ep) // endpoints has checked it
			s := scrape.Fetch(ctx, hc, u, probeTimeout, maxBody)
			p := probed{url: ep, err: s.Err}
			if s.Err == "" {
				p.broker = window.BrokerWindow([]*scrape.Snapshot{s}, nil).ID
				_, missing := window.BrokerCoverage(s, nil) // the replay topics may not exist yet
				p.judged = window.Judged(missing)
				p.other = len(missing) - len(p.judged)
			}
			ps[i] = p
		})
	}
	wg.Wait()
	return ps
}

// unreported is the brokers whose ID no endpoint reports.
func unreported(ps []probed, brokers []kadmin.Broker) []kadmin.Broker {
	return slices.DeleteFunc(slices.Clone(brokers), func(b kadmin.Broker) bool {
		return slices.ContainsFunc(ps, func(p probed) bool { return p.is(b) })
	})
}
