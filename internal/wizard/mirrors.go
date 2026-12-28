package wizard

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"time"
)

// maxBody caps one HTTP answer, the REST API's or an exporter's: a run's cap on a scrape.
const maxBody = 32 << 20

const stopped = "STOPPED" // promoted: an ordinary topic again

var statusName = regexp.MustCompile(`^[A-Z_]+$`)

var errNotAList = errors.New("the REST API's answer isn't a list of mirror topics")

type mirror struct{ Link, Source, Status string }

// links is the REST Admin API's answer. A nil *links: nobody looked.
type links struct {
	mirrors map[string]mirror // by the mirror topic's name
	more    bool              // there was a next page, so a topic that isn't here is "not checked"
}

// restClient is the REST API's client. It trusts caFile's certificates, if one is given.
func restClient(caFile string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no PEM certificate", caFile)
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: roots}
	}
	return &http.Client{
		Timeout:   20 * time.Second,
		Transport: transport,
		// A password can't follow a redirect.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

// mirrorList asks for the cluster's mirror topics. base has no trailing slash.
func mirrorList(ctx context.Context, hc *http.Client, base, clusterID, user, password string) (*links, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		base+"/kafka/v3/clusters/"+url.PathEscape(clusterID)+"/links/-/mirrors", nil)
	if err != nil {
		return nil, err
	}
	if user != "" {
		req.SetBasicAuth(user, password)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the REST API answered %s", resp.Status)
	}
	var page struct {
		Metadata struct {
			Next *string `json:"next"`
		} `json:"metadata"`
		Data []struct {
			Link   string `json:"link_name"`
			Topic  string `json:"mirror_topic_name"`
			Source string `json:"source_topic_name"`
			Status string `json:"mirror_status"`
		} `json:"data"`
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, err // cut off, which says nothing about what the answer is
	}
	if json.Unmarshal(body, &page) != nil || page.Data == nil {
		return nil, errNotAList // "data": [] is a list; no data at all isn't
	}
	l := &links{mirrors: map[string]mirror{}, more: page.Metadata.Next != nil}
	for _, m := range page.Data {
		if !statusName.MatchString(m.Status) {
			return nil, errNotAList
		}
		// A topic promoted from one link can be a mirror over another.
		if old, ok := l.mirrors[m.Topic]; !ok || old.Status == stopped {
			l.mirrors[m.Topic] = mirror{m.Link, m.Source, m.Status}
		}
	}
	return l, nil
}

// label is what init says about a topic, and whether it is a mirror.
func label(as []string, l *links, topic string) (text string, isMirror bool) {
	if l != nil {
		m, listed := l.mirrors[topic]
		if listed && m.Status != stopped {
			return fmt.Sprintf("a mirror of %q over link %q (%s)", m.Source, m.Link, m.Status), true
		}
		if listed {
			return fmt.Sprintf("an ordinary topic, promoted from link %q", m.Link), false
		}
	}
	if a, original, ok := mirrorOf(as, topic); ok {
		return fmt.Sprintf("a likely mirror of %q from %q (MirrorMaker 2)", original, a), true
	}
	if l == nil || l.more {
		return "not checked for Cluster Linking", false
	}
	return "not listed as a mirror", false
}
