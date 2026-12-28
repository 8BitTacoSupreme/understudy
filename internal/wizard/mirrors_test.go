package wizard

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// mirrorBody is the shape of the documentation's sample answer. rows are link, mirror topic, status;
// each source topic is its mirror's name after "prod.".
func mirrorBody(next string, rows ...[3]string) string {
	data := make([]string, len(rows))
	for i, r := range rows {
		data[i] = `{"kind":"KafkaMirrorData","metadata":{"self":"https://x/1"},"link_name":"` + r[0] +
			`","mirror_topic_name":"` + r[1] + `","source_topic_name":"prod.` + r[1] + `","num_partitions":3,"mirror_status":"` +
			r[2] + `","state_time_ms":1,"mirror_lags":[{"partition":0,"lag":0,"last_source_fetch_offset":5}]}`
	}
	return `{"kind":"KafkaMirrorDataList","metadata":{"self":"https://x/1","next":` + next + `},"data":[` +
		strings.Join(data, ",") + `]}`
}

func answer(body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) })
}

func serve(t *testing.T, h http.Handler) *httptest.Server {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func list(t *testing.T, base, user, password string) (*links, error) {
	t.Helper()
	hc, err := restClient("")
	if err != nil {
		t.Fatal(err)
	}
	return mirrorList(context.Background(), hc, base, "MkU3", user, password)
}

func TestMirrorList(t *testing.T) {
	rows := [][3]string{
		{"dr", "orders", "ACTIVE"}, {"dr", "audit", "PAUSED"}, {"dr", "old", "STOPPED"},
		{"a", "moved", "STOPPED"}, {"b", "moved", "ACTIVE"},
		{"b", "back", "ACTIVE"}, {"a", "back", "STOPPED"},
	}
	read := func(body string) *links {
		t.Helper()
		srv := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/kafka/v3/clusters/MkU3/links/-/mirrors" {
				http.NotFound(w, r)
				return
			}
			io.WriteString(w, body)
		}))
		l, err := list(t, srv.URL, "", "")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	check := func(as []string, l *links, topic, text string, isMirror bool) {
		t.Helper()
		if got, is := label(as, l, topic); got != text || is != isMirror {
			t.Errorf("label(%s) = %q, %t, want %q, %t", topic, got, is, text, isMirror)
		}
	}
	whole, paged := read(mirrorBody("null", rows...)), read(mirrorBody(`"https://x/2"`, rows...))
	for _, l := range []*links{whole, paged} {
		check(nil, l, "orders", `a mirror of "prod.orders" over link "dr" (ACTIVE)`, true)
		check(nil, l, "audit", `a mirror of "prod.audit" over link "dr" (PAUSED)`, true)
		check(nil, l, "old", `an ordinary topic, promoted from link "dr"`, false)
		check(nil, l, "moved", `a mirror of "prod.moved" over link "b" (ACTIVE)`, true)
		check(nil, l, "back", `a mirror of "prod.back" over link "b" (ACTIVE)`, true)
		check([]string{"east"}, l, "east.orders", `a likely mirror of "orders" from "east" (MirrorMaker 2)`, true)
	}
	check(nil, whole, "other", "not listed as a mirror", false)
	check(nil, paged, "other", "not checked for Cluster Linking", false)
	check(nil, nil, "other", "not checked for Cluster Linking", false)
	check([]string{"east"}, nil, "east.orders", `a likely mirror of "orders" from "east" (MirrorMaker 2)`, true)
	check(nil, read(mirrorBody("null")), "other", "not listed as a mirror", false)
}

func TestMirrorListSendsTheUser(t *testing.T) {
	srv := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != "init" || p != "s3cret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		io.WriteString(w, mirrorBody("null", [3]string{"dr", "orders", "ACTIVE"}))
	}))
	l, err := list(t, srv.URL, "init", "s3cret")
	if err != nil || l == nil || l.mirrors["orders"] != (mirror{"dr", "prod.orders", "ACTIVE"}) {
		t.Errorf("with the user: %+v, %v", l, err)
	}
	l, err = list(t, srv.URL, "", "")
	if want := "the REST API answered 401 Unauthorized"; l != nil || err == nil || err.Error() != want {
		t.Errorf("without a user: %+v, %v, want %q", l, err, want)
	}
}

// A server that repeats, wherever net/http's errors quote an answer, the password or the header it came
// in. The errors are net/http's own when no password was sent.
func TestMirrorListNeverRepeatsThePassword(t *testing.T) {
	const password = "s3cret-7a"
	for _, tc := range []struct{ name, answer, want, without string }{
		{"its status", "HTTP/1.1 403 %s\r\nContent-Length: 0\r\n\r\n", "the REST API answered 403 Forbidden", "the REST API answered 403 Forbidden"},
		{"no HTTP", "%s\r\n\r\n", errNotAList.Error(), "malformed HTTP"},
		{"where it moved to", "HTTP/1.1 302 Found\r\nLocation: http://[%s\r\nContent-Length: 0\r\n\r\n", errNotAList.Error(), "failed to parse Location header"},
		{"its trailer", "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n%s\r\n\r\n", errNotAList.Error(), "malformed MIME header"},
	} {
		srv := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			_, said, _ := r.BasicAuth()
			if r.URL.Query().Has("header") {
				said = r.Header.Get("Authorization")
			}
			fmt.Fprintf(conn, tc.answer, cmp.Or(said, "nobody"))
		}))
		for _, base := range []string{srv.URL, srv.URL + "/?header="} {
			if l, err := list(t, base, "init", password); l != nil || message(err) != tc.want {
				t.Errorf("%s: %+v, %v; want %q", tc.name, l, err, tc.want)
			}
		}
		if l, err := list(t, srv.URL, "", ""); l != nil || !strings.Contains(message(err), tc.without) {
			t.Errorf("%s, no password sent: %+v, %v; want %q", tc.name, l, err, tc.without)
		}
	}

	// No answer at all: the error is net/http's own, and says so.
	wait := make(chan struct{})
	srv := serve(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-wait }))
	defer close(wait)
	hc, err := restClient("")
	if err != nil {
		t.Fatal(err)
	}
	hc.Timeout = 100 * time.Millisecond
	if l, err := mirrorList(context.Background(), hc, srv.URL, "MkU3", "init", password); l != nil || !strings.Contains(message(err), "Client.Timeout exceeded") {
		t.Errorf("no answer in time: %+v, %v; want the timeout", l, err)
	}
}

// A connection that fails, or ends without an answer, quotes nothing, so init says which it was. With
// TLS 1.3 a server's demand for a client certificate comes after the request, so after the password.
func TestMirrorListSaysWhyItGotNoAnswer(t *testing.T) {
	closes := serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}))
	for _, user := range []string{"", "init"} {
		if l, err := list(t, closes.URL, user, "s3cret-7a"); l != nil || !errors.Is(err, io.EOF) {
			t.Errorf("closed without an answer, user %q: %+v, %v; want EOF", user, l, err)
		}
	}

	wants := httptest.NewUnstartedServer(answer(mirrorBody("null")))
	wants.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS13}
	wants.Config.ErrorLog = log.New(io.Discard, "", 0)
	wants.StartTLS()
	t.Cleanup(wants.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: wants.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	hc, err := restClient(ca)
	if err != nil {
		t.Fatal(err)
	}
	for _, user := range []string{"", "init"} {
		l, err := mirrorList(context.Background(), hc, wants.URL, "MkU3", user, "s3cret-7a")
		if l != nil || !strings.Contains(message(err), "tls: certificate required") {
			t.Errorf("a client certificate wanted, user %q: %+v, %v; want the server's alert", user, l, err)
		}
	}
}

// net/http logs what a server sends after its answer, when it keeps the connection.
func TestTheRESTClientLogsNothing(t *testing.T) {
	var logged strings.Builder
	was := log.Writer()
	log.SetOutput(&logged)
	defer log.SetOutput(was)
	closed := make(chan struct{})
	srv := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, password, _ := r.BasicAuth()
		fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"data\":[]}%s", password)
		io.Copy(io.Discard, conn) // until the client closes it, which is after it logs
	}))
	if l, err := list(t, srv.URL, "init", "s3cret-7a"); l == nil || err != nil {
		t.Errorf("%+v, %v; want an empty list", l, err)
	}
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the client keeps the connection")
	}
	log.SetOutput(was)
	if logged.Len() > 0 {
		t.Errorf("logged %d bytes, the password among them: %t; want none", logged.Len(), strings.Contains(logged.String(), "s3cret-7a"))
	}
}

func TestMirrorListRefuses(t *testing.T) {
	var followed atomic.Int32
	good := serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		followed.Add(1)
		io.WriteString(w, mirrorBody("null"))
	}))
	moved := serve(t, http.RedirectHandler(good.URL, http.StatusFound))
	l, err := list(t, moved.URL, "init", "s3cret")
	if want := "the REST API answered 302 Found"; l != nil || err == nil || err.Error() != want {
		t.Errorf("a redirect: %+v, %v, want %q", l, err, want)
	}
	if n := followed.Load(); n != 0 {
		t.Errorf("the redirect's target got %d requests, want none", n)
	}
	for name, body := range map[string]string{
		"a login page":             "<html>",
		"no list":                  `{"kind":"KafkaCluster"}`,
		"a row without its status": `{"data":[{"link_name":"dr","mirror_topic_name":"orders"}]}`,
		"a status that is no name": `{"data":[{"link_name":"dr","mirror_topic_name":"orders","mirror_status":"not ACTIVE"}]}`,
	} {
		l, err := list(t, serve(t, answer(body)).URL, "", "")
		if l != nil || !errors.Is(err, errNotAList) {
			t.Errorf("%s: %+v, %v, want errNotAList", name, l, err)
		}
	}
}

// An answer that stops halfway isn't a wrong URL, so init says what stopped it.
func TestMirrorListCutOff(t *testing.T) {
	body := mirrorBody("null", [3]string{"dr", "orders", "ACTIVE"})
	srv := serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// The server closes the connection short of the length it announced.
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		io.WriteString(w, body[:len(body)/2])
	}))
	for _, user := range []string{"", "init"} {
		l, err := list(t, srv.URL, user, "s3cret")
		if l != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("user %q: %+v, %v, want io.ErrUnexpectedEOF", user, l, err)
		}
	}
}

func TestRestClientTrustsItsCA(t *testing.T) {
	srv := httptest.NewTLSServer(answer(mirrorBody("null")))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	ca, junk := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "junk.pem")
	for path, b := range map[string][]byte{
		ca:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}),
		junk: []byte("not a certificate\n"),
	} {
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		caFile string
		ok     bool
	}{{ca, true}, {"", false}} {
		hc, err := restClient(tc.caFile)
		if err != nil {
			t.Fatal(err)
		}
		l, err := mirrorList(context.Background(), hc, srv.URL, "MkU3", "", "")
		if (err == nil) != tc.ok || (l != nil) != tc.ok {
			t.Errorf("CA file %q: %+v, %v, want a list: %t", tc.caFile, l, err, tc.ok)
		}
	}
	for _, path := range []string{junk, filepath.Join(dir, "none.pem")} {
		if _, err := restClient(path); err == nil {
			t.Errorf("restClient(%s) gave no error", filepath.Base(path))
		}
	}
	hc, err := restClient("")
	if err != nil {
		t.Fatal(err)
	}
	if tr, ok := hc.Transport.(*http.Transport); hc.Timeout != 20*time.Second || !ok || tr.Proxy == nil {
		t.Errorf("timeout %s, transport %T: want 20s and the default transport's proxy setting", hc.Timeout, hc.Transport)
	}
}
