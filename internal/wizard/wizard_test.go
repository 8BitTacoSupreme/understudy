package wizard

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kadmin"
)

// The questions, as a script through a pipe is asked them.
const (
	askBootstrap = "Bootstrap servers of the cluster to test, which will receive the load"
	askProtocol  = "Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL) [SASL_SSL]"
	askMechanism = "SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512) [SCRAM-SHA-512]"
	askUser      = "User name"
	askPassword  = "Environment variable that holds the password, for example UNDERSTUDY_PASSWORD"
	askCA        = "CA file, empty for the system's"
	askCert      = "Client certificate file, empty for none"
	askKey       = "The certificate's key file"
	askApproval  = "May Understudy send load to this cluster? Type yes or its ID to approve it [no]"

	askProduction   = "Is it a production cluster? [yes]"
	askShortName    = "A short name for it"
	askREST         = "Cluster Linking: the brokers' REST Admin API URL, empty to skip"
	askRESTUser     = "REST user name, empty for none"
	askRESTPassword = "Environment variable that holds the REST password, empty to skip the REST check"
)

// writeCert puts a certificate that signs itself in dir, and its key.
func writeCert(t *testing.T, dir, name string) (cert, key string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return writePEM(t, filepath.Join(dir, name+".pem"), "CERTIFICATE", der),
		writePEM(t, filepath.Join(dir, name+"-key.pem"), "PRIVATE KEY", keyDER)
}

func writePEM(t *testing.T, path, kind string, der []byte) string {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Which questions each protocol asks, what the connection is then, and what init connects with.
func TestConnectionQuestions(t *testing.T) {
	dir := t.TempDir()
	ca, _ := writeCert(t, dir, "ca")
	cert, key := writeCert(t, dir, "client")
	for _, tc := range []struct {
		name    string
		answers []string // to 1 to 8
		want    connection
		asked   []string
		sec     config.Security
	}{
		{"PLAINTEXT", []string{"b1:9092, b2:9092", "PLAINTEXT"},
			connection{bootstrap: "b1:9092,b2:9092", protocol: "PLAINTEXT"},
			[]string{askBootstrap, askProtocol},
			config.Security{Protocol: "PLAINTEXT"}},
		{"SSL with a certificate", []string{"b1:9093", "ssl", "~/ca.pem", cert, key},
			connection{bootstrap: "b1:9093", protocol: "SSL", ca: ca, cert: cert, key: key},
			[]string{askBootstrap, askProtocol, askCA, askCert, askKey},
			config.Security{Protocol: "SSL", TLS: &config.TLS{CAFile: ca, CertFile: cert, KeyFile: key}}},
		{"SSL without the CA file", []string{"b1:9093", "SSL", "", cert, "~/client-key.pem"},
			connection{bootstrap: "b1:9093", protocol: "SSL", cert: cert, key: key},
			[]string{askBootstrap, askProtocol, askCA, askCert, askKey},
			config.Security{Protocol: "SSL", TLS: &config.TLS{CertFile: cert, KeyFile: key}}},
		{"SASL_SSL with every default", []string{"b1:9093", "", "", "understudy", "IT_PW", "", ""},
			connection{bootstrap: "b1:9093", protocol: "SASL_SSL", mechanism: "SCRAM-SHA-512", user: "understudy", passwordEnv: "IT_PW"},
			[]string{askBootstrap, askProtocol, askMechanism, askUser, askPassword, askCA, askCert},
			config.Security{Protocol: "SASL_SSL", SASL: &config.SASL{Mechanism: "SCRAM-SHA-512", Username: "understudy", PasswordEnv: "IT_PW"}}},
		{"SASL_PLAINTEXT", []string{"b1:9092", "sasl_plaintext", "plain", "understudy", "IT_PW"},
			connection{bootstrap: "b1:9092", protocol: "SASL_PLAINTEXT", mechanism: "PLAIN", user: "understudy", passwordEnv: "IT_PW"},
			[]string{askBootstrap, askProtocol, askMechanism, askUser, askPassword},
			config.Security{Protocol: "SASL_PLAINTEXT", SASL: &config.SASL{Mechanism: "PLAIN", Username: "understudy", PasswordEnv: "IT_PW"}}},
	} {
		got, before := &config.Cluster{}, ""
		var out *bytes.Buffer
		w, out, errs := script(t, Options{
			Getenv: env(map[string]string{"IT_PW": "s3cret-9f", "HOME": dir}),
			connect: func(_ context.Context, cl *config.Cluster, _ func(string) string) (*cluster, error) {
				got, before = cl, out.String()
				return fakeCluster(), nil
			},
		}, append(tc.answers, "MkU3")...)
		if err := w.connect(context.Background()); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
		// It can take 20 seconds.
		if want := "\nConnecting to " + tc.want.bootstrap + "\n"; !strings.HasSuffix(before, want) {
			t.Errorf("%s: before it connects, stdout ends in %q, want %q", tc.name, before, want)
		}
		if w.conn != tc.want {
			t.Errorf("%s: connection %+v, want %+v", tc.name, w.conn, tc.want)
		}
		if asked := prompts(out); !slices.Equal(asked, append(tc.asked, askApproval)) {
			t.Errorf("%s: asked %q", tc.name, asked)
		}
		// kconn dials Brokers, which only config.Load fills otherwise.
		if got.Bootstrap != tc.want.bootstrap || !slices.Equal(got.Brokers, strings.Split(tc.want.bootstrap, ",")) {
			t.Errorf("%s: connects to %q, seeds %q; want %s", tc.name, got.Bootstrap, got.Brokers, tc.want.bootstrap)
		}
		if !reflect.DeepEqual(got.Security, tc.sec) {
			t.Errorf("%s: connects with %+v, want %+v", tc.name, got.Security, tc.sec)
		}
		c := tc.want
		if want := (page{Bootstrap: c.bootstrap, Protocol: c.protocol, Mechanism: c.mechanism, User: c.user, PasswordEnv: c.passwordEnv,
			CA: c.ca, Cert: c.cert, CertKey: c.key, ClusterID: "MkU3"}); !reflect.DeepEqual(w.page, want) {
			t.Errorf("%s: the file gets %+v, want %+v", tc.name, w.page, want)
		}
		if errs.Len() != 0 {
			t.Errorf("%s: stderr %q, want nothing", tc.name, errs)
		}
		leaked(t, "s3cret-9f", nil, out, errs)
	}
}

// Each file is read at its own question, so a wrong one is asked again there.
func TestFileQuestions(t *testing.T) {
	dir := t.TempDir()
	cert, key := writeCert(t, dir, "client")
	_, other := writeCert(t, dir, "other")
	none := filepath.Join(dir, "none.pem")
	for _, tc := range []struct {
		name, reason string
		answers      []string
	}{
		{"the CA file", "can't be read: open " + none + ": ", []string{none}},
		{"the CA file", "holds no PEM certificate", []string{key}},
		{"the client certificate", "can't be read: open " + none + ": ", []string{"", none}},
		{"the client certificate", "holds no PEM certificate", []string{"", key}},
		{"the certificate's key", "open " + none + ": ", []string{"", cert, none}},
		{"the certificate's key", "tls: private key does not match public key", []string{"", cert, other}},
		{"the certificate's key", "an answer is needed", []string{"", cert, ""}},
	} {
		w, _, _ := script(t, Options{}, append([]string{"b1:9093", "SSL"}, tc.answers...)...)
		err := w.connect(context.Background())
		if want := tc.name + ": " + tc.reason; !strings.HasPrefix(message(err), want) {
			t.Errorf("%q: %v, want %s", tc.answers, err, want)
		}
	}
	t.Chdir(dir)
	w, _, _ := script(t, Options{}, "b1:9093", "SSL", "client.pem", "", "MkU3")
	if err := w.connect(context.Background()); err != nil || !filepath.IsAbs(w.conn.ca) || filepath.Base(w.conn.ca) != "client.pem" {
		t.Errorf("a relative CA file: %q, %v; want its absolute path", w.conn.ca, err)
	}
}

// People type the password where its variable's name belongs. init never repeats it.
func TestAPasswordTypedForItsVariable(t *testing.T) {
	const want = "the password variable: that variable isn't set: export it and start again"
	for _, terminal := range []bool{true, false} {
		w, out, errs := script(t, Options{Terminal: terminal}, "b1:9092", "SASL_PLAINTEXT", "PLAIN", "understudy", "hunter2", "IT_PW")
		err := w.connect(context.Background())
		if message(err) != want {
			t.Errorf("terminal %t: %v, want %s", terminal, err, want)
		}
		leaked(t, "hunter2", err, out, errs)
	}

	// The REST password's variable is asked for again, and what the variables hold is never said.
	srv := serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	w, out, errs := script(t, Options{Terminal: true, Getenv: env(map[string]string{"IT_PW": "s3cret-9f", "REST_PW": "s3cret-7a"})},
		"b1:9092", "SASL_PLAINTEXT", "PLAIN", "understudy", "IT_PW", "yes", "", "bench", "https"+strings.TrimPrefix(srv.URL, "http"), "init", "swordfish", "REST_PW")
	err := errors.Join(w.connect(context.Background()), w.describe(context.Background()))
	if err != nil || w.conn.passwordEnv != "IT_PW" {
		t.Errorf("connection %+v, %v; want IT_PW taken", w.conn, err)
	}
	if !strings.HasPrefix(errs.String(), "that variable isn't set\nThe mirror list can't be read (") {
		t.Errorf("stderr %q, want the variable asked for again, then the REST call's failure", errs)
	}
	for _, secret := range []string{"swordfish", "s3cret-9f", "s3cret-7a"} {
		leaked(t, secret, err, out, errs)
	}
}

func TestApproval(t *testing.T) {
	const notGiven = "the approval: not given"
	const onlyItsID = "the approval: through a pipe only the cluster's ID approves it, and MkU3 is this one's"
	for _, tc := range []struct{ answer, terminal, pipe string }{
		{"yes", "", onlyItsID},
		{"Yes", "", onlyItsID},
		{"MkU3", "", ""},
		{"", notGiven, onlyItsID},
		{"Other", notGiven, onlyItsID},
		{"mku3", notGiven, onlyItsID}, // an ID's case counts
	} {
		for terminal, want := range map[bool]string{true: tc.terminal, false: tc.pipe} {
			w, _, _ := script(t, Options{Terminal: terminal}, "b1:9092", "PLAINTEXT", tc.answer)
			err := w.connect(context.Background())
			if message(err) != want {
				t.Errorf("%q, terminal %t: %v, want %q", tc.answer, terminal, err, want)
			}
			approved := ""
			if want == "" {
				approved = "MkU3"
			}
			if w.page.ClusterID != approved {
				t.Errorf("%q, terminal %t: the file approves %q, want %q", tc.answer, terminal, w.page.ClusterID, approved)
			}
		}
	}
	for _, terminal := range []bool{true, false} {
		noID := fakeCluster()
		noID.id = ""
		w, _, _ := script(t, Options{Terminal: terminal, connect: connectTo(noID)}, "b1:9092", "PLAINTEXT", "yes")
		if err := w.connect(context.Background()); message(err) != "the cluster gives no ID, so there is nothing to approve" {
			t.Errorf("no ID, terminal %t: %v", terminal, err)
		}
	}
}

// What question 9 is asked about.
func TestTheClusterIsShown(t *testing.T) {
	three := fakeCluster()
	three.brokers = []kadmin.Broker{{ID: 1, Host: "b1.example.net", Port: 9092}, {ID: 2, Host: "b2.example.net", Port: 9092}, {ID: 13, Host: "::2", Port: 9092}}
	for i := range 1204 {
		three.topics[fmt.Sprintf("t%d", i)] = topic{partitions: 1, rf: 1}
	}
	three.topics["__consumer_offsets"] = topic{partitions: 50, rf: 3, internal: true}
	one := fakeCluster()
	one.topics["orders"] = topic{partitions: 1, rf: 1}
	for _, tc := range []struct {
		c    *cluster
		want string
	}{
		{three, "Cluster MkU3, 3 brokers, 1,204 topics visible to this user\n" +
			"  broker 1  b1.example.net:9092\n  broker 2  b2.example.net:9092\n  broker 13  [::2]:9092\n"},
		{one, "Cluster MkU3, 1 broker, 1 topic visible to this user\n  broker 1  b1.example.net:9092\n"},
	} {
		w, out, _ := script(t, Options{connect: connectTo(tc.c)}, "b1:9092", "PLAINTEXT", "MkU3")
		if err := w.connect(context.Background()); err != nil || w.c != tc.c {
			t.Errorf("connect: %v", err)
		}
		if !strings.Contains(out.String(), tc.want+askApproval) {
			t.Errorf("stdout %q, want in it, before the approval, %q", out, tc.want)
		}
	}
}

func TestLoopback(t *testing.T) {
	const here = ", which is this machine: the load would go here\n"
	for _, tc := range []struct{ bootstrap, advertised, want string }{
		{"b1:9092", "localhost", "broker 1 says its address is localhost:9092" + here},
		{"b1:9092,b2:9092", "127.0.1.1", "broker 1 says its address is 127.0.1.1:9092" + here},
		{"b1:9092", "::1", "broker 1 says its address is [::1]:9092" + here},
		{"b1:9092", "b1.example.net", ""},
		{"b1:9092", "10.0.0.1", ""},
		{"127.0.0.1:9092", "localhost", ""},
		{"b1:9092,LOCALHOST:9092", "127.0.0.1", ""},
	} {
		c := fakeCluster()
		c.brokers[0].Host = tc.advertised
		w, out, _ := script(t, Options{connect: connectTo(c)}, tc.bootstrap, "PLAINTEXT", "MkU3")
		if err := w.connect(context.Background()); err != nil {
			t.Errorf("connect: %v", err)
		}
		warned := strings.Contains(out.String(), here)
		if warned != (tc.want != "") || !strings.Contains(out.String(), tc.want+askApproval) {
			t.Errorf("%s, advertised %s: stdout %q, want %q before the approval", tc.bootstrap, tc.advertised, out, tc.want)
		}
	}
}

func TestAFailedConnectionStartsAgain(t *testing.T) {
	ca, key := writeCert(t, t.TempDir(), "ca")
	refused := errors.New("b1:9093: unable to dial")
	sasl := []string{"b1:9093", "", "PLAIN", "understudy", "IT_PW", ca, ""}
	try := func(terminal bool, first []string, second ...string) (w *wizard, calls int, out, errs string, err error) {
		t.Helper()
		w, o, e := script(t, Options{Terminal: terminal, Getenv: env(map[string]string{"IT_PW": "s3cret-9f"}),
			connect: func(context.Context, *config.Cluster, func(string) string) (*cluster, error) {
				if calls++; calls == 1 {
					return nil, refused
				}
				return fakeCluster(), nil
			}}, slices.Concat(first, second)...)
		err = w.connect(context.Background())
		leaked(t, "IT_PW", err, o, e)
		leaked(t, "s3cret-9f", err, o, e)
		return w, calls, o.String(), e.String(), err
	}

	w, calls, out, errs, err := try(true, sasl, "", "", "", "", "", "-", "", "yes")
	want := connection{bootstrap: "b1:9093", protocol: "SASL_SSL", mechanism: "PLAIN", user: "understudy", passwordEnv: "IT_PW"}
	if err != nil || calls != 2 || w.conn != want {
		t.Errorf("on a terminal: %+v after %d calls, %v; want %+v after 2", w.conn, calls, err, want)
	}
	if errs != refused.Error()+"\n" {
		t.Errorf("on a terminal: stderr %q, want the error", errs)
	}
	_, again, _ := strings.Cut(out, "Starting again: an empty line keeps an answer\n")
	if want := askBootstrap + " [b1:9093]: " + askProtocol + ": " + strings.Replace(askMechanism, "[SCRAM-SHA-512]", "[PLAIN]", 1) + ": " +
		askUser + " [understudy]: " + askPassword + " [as before]: " + askCA + " [" + ca + "]: " + askCert + ": "; !strings.HasPrefix(again, want) {
		t.Errorf("on a terminal, the second round is %q, want %q", again, want)
	}

	// Nothing of the first round's SASL and TLS answers stays when the second has neither.
	w, _, _, _, err = try(true, sasl, "", "PLAINTEXT", "yes")
	if want := (connection{bootstrap: "b1:9093", protocol: "PLAINTEXT"}); err != nil || w.conn != want {
		t.Errorf("another protocol: %+v, %v; want %+v", w.conn, err, want)
	}

	w, _, _, _, err = try(true, []string{"b1:9093", "SSL", ca, ca, key}, "", "", "", "", "", "yes")
	if want := (connection{bootstrap: "b1:9093", protocol: "SSL", ca: ca, cert: ca, key: key}); err != nil || w.conn != want {
		t.Errorf("every answer kept: %+v, %v; want %+v", w.conn, err, want)
	}

	_, calls, out, _, err = try(false, sasl, "", "", "", "", "", "-", "", "MkU3")
	if !errors.Is(err, refused) || calls != 1 || strings.Contains(out, "Starting again") {
		t.Errorf("through a pipe: %v after %d calls, want the error after 1", err, calls)
	}
}

func TestConnectDials(t *testing.T) {
	var out, errs strings.Builder
	w := newWizard(Options{In: strings.NewReader("127.0.0.1:1\nPLAINTEXT\n"), Out: &out, Err: &errs, Getenv: env(nil)})
	if err := w.connect(context.Background()); !strings.HasPrefix(message(err), "127.0.0.1:1: unable to dial: ") {
		t.Errorf("nothing listens there: %v, want the address and franz-go's error", err)
	}
}

// described is a wizard, connected to fakeCluster with the CA file ca, after questions 10 to 14: what
// it was asked and what it said on stderr. REST_PW is set. Neither its value nor pw-9f may show.
func described(t *testing.T, o Options, ca string, answers ...string) (w *wizard, asked []string, said string, err error) {
	t.Helper()
	o.Getenv = env(map[string]string{"REST_PW": "s3cret-7a"})
	w, out, errs := script(t, o, answers...)
	w.c, w.conn.ca = fakeCluster(), ca
	err = w.describe(context.Background())
	leaked(t, "s3cret-7a", err, out, errs)
	leaked(t, "pw-9f", err, out, errs)
	return w, prompts(out), errs.String(), err
}

func TestDescribe(t *testing.T) {
	var calls atomic.Int32
	status := http.StatusOK
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if u, p, _ := r.BasicAuth(); u != "init" || p != "s3cret-7a" || r.URL.Path != "/kafka/v3/clusters/MkU3/links/-/mirrors" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(status)
		io.WriteString(w, mirrorBody("null", [3]string{"dr", "orders", "ACTIVE"}))
	}))
	t.Cleanup(srv.Close)
	ca := writePEM(t, filepath.Join(t.TempDir(), "ca.pem"), "CERTIFICATE", srv.Certificate().Raw)

	w, asked, said, err := described(t, Options{}, ca, "", "bench", "")
	if err != nil || said != "" || !w.page.Production || w.page.Key != "bench" || w.links != nil {
		t.Errorf("without a URL: %+v, links %v, %q, %v", w.page, w.links, said, err)
	}
	if want := []string{askProduction, askShortName, askREST}; !slices.Equal(asked, want) {
		t.Errorf("without a URL: asked %q, want %q", asked, want)
	}

	w, asked, said, err = described(t, Options{}, ca, "N", "bench", srv.URL+"/", "init", "REST_PW")
	if err != nil || said != "" || w.page.Production || w.links == nil || w.links.mirrors["orders"].Status != "ACTIVE" {
		t.Errorf("with a user: %+v, links %v, %q, %v", w.page, w.links, said, err)
	}
	if want := []string{askProduction, askShortName, askREST, askRESTUser, askRESTPassword}; !slices.Equal(asked, want) {
		t.Errorf("with a user: asked %q, want %q", asked, want)
	}

	calls.Store(0)
	w, _, said, err = described(t, Options{}, ca, "", "bench", "HTTPS"+strings.TrimPrefix(srv.URL, "https"), "init", "")
	if n := calls.Load(); err != nil || said != "" || w.links != nil || n != 0 {
		t.Errorf("no password variable: links %v, %d calls, %q, %v; want no call", w.links, n, said, err)
	}

	status = http.StatusInternalServerError
	w, _, said, err = described(t, Options{}, ca, "", "bench", srv.URL, "init", "REST_PW")
	if want := "The mirror list can't be read (the REST API answered 500 Internal Server Error): Cluster Linking mirrors aren't checked\n"; err != nil || w.links != nil || said != want {
		t.Errorf("a server that fails: links %v, %q, %v; want %q and init goes on", w.links, said, err, want)
	}

	// Without TLS there is no user, so no password question.
	plain := serve(t, answer(mirrorBody("null")))
	w, asked, said, err = described(t, Options{}, "", "", "bench", plain.URL, "")
	if err != nil || said != "" || w.links == nil || len(asked) != 4 || asked[3] != askRESTUser {
		t.Errorf("http without a user: links %v, asked %q, %q, %v", w.links, asked, said, err)
	}
}

func TestBadDescriptions(t *testing.T) {
	const notURL = "must be an http(s) URL"
	for _, tc := range []struct{ name, reason, bad string }{
		{"production", "must be yes or no", "maybe"},
		{"the cluster's short name", "must be 1 to 63 lowercase letters, digits and hyphens, and start with a letter or a digit", "My Cluster"},
		{"the REST URL", "a URL with a user or password in it isn't allowed", "https://u:pw-9f@b1"},
		{"the REST URL", notURL, "b1:8090"},
		{"the REST URL", notURL, "ftp://b1"},
		{"the REST URL", notURL, "https://"},
		{"the REST URL", notURL, "https://:8090"},
		{"the REST URL", notURL, "https://u:pw-9f"},
		{"the REST URL", notURL, "https://b1?password=pw-9f"},
		{"the REST URL", notURL, "https://b1/#pw-9f"},
		{"the REST user", "a user needs an https URL: the password would be sent in the clear", "pw-9f"},
		{"the REST password variable", "that variable isn't set", "pw-9f"},
	} {
		// The https URL refuses the connection. It is never dialled: 14 is empty in the end.
		good := []string{"yes", "bench", "http://127.0.0.1:1", "", ""}
		i := slices.Index([]string{"production", "the cluster's short name", "the REST URL", "the REST user", "the REST password variable"}, tc.name)
		if i == 4 {
			good[2], good[3] = "https://127.0.0.1:1", "init"
		}
		answers := slices.Insert(slices.Clone(good), i, tc.bad)
		w, _, said, err := described(t, Options{Terminal: true}, "", answers...)
		if first, _, _ := strings.Cut(said, "\n"); err != nil || first != tc.reason || !w.page.Production || w.page.Key != "bench" {
			t.Errorf("%s, %q on a terminal: %q, %v, %+v; want %q, and asked again", tc.name, tc.bad, said, err, w.page, tc.reason)
		}
		_, asked, _, err := described(t, Options{}, "", answers...)
		if want := tc.name + ": " + tc.reason; message(err) != want || len(asked) != i+1 {
			t.Errorf("%s, %q through a pipe: %v after %d questions, want %q after %d", tc.name, tc.bad, err, len(asked), want, i+1)
		}
	}
	for answer, want := range map[string]bool{"yes": true, "Y": true, "no": false, "n": false, "NO": false} {
		if w, _, _, err := described(t, Options{}, "", answer, "bench", ""); err != nil || w.page.Production != want {
			t.Errorf("production %q: %t, %v; want %t", answer, w.page.Production, err, want)
		}
	}
}
