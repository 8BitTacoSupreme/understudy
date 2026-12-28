package wizard

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// Options is what init works with.
type Options struct {
	Path     string    // the file to write
	In       io.Reader // the answers, one a line
	Terminal bool      // In is a terminal: a bad answer is asked again
	Out, Err io.Writer
	Getenv   func(string) string
	Now      func() time.Time
	// connect is dial. Tests give a cluster of their own.
	connect func(ctx context.Context, cl *config.Cluster, getenv func(string) string) (*cluster, error)
}

type wizard struct {
	o     Options
	q     *asker
	conn  connection
	c     *cluster
	links *links
	page  page     // what the file gets
	todo  []string // what is left to do, in order

	as      []string           // the MirrorMaker 2 source clusters that the topics' names prove
	sources []string           // the topics to replay
	oldest  kadm.ListedOffsets // their partitions' oldest records
	unread  []string           // those without READ, whose first records can't be checked
}

// Run is `understudy init`. It returns the exit code: 0 when the file is written and nothing is
// left to do, else 1.
func Run(ctx context.Context, o Options) int {
	w := newWizard(o)
	defer func() {
		if w.c != nil { // open after some of connect's errors too
			w.c.close()
		}
	}()
	if err := w.run(ctx); err != nil {
		fmt.Fprintf(w.o.Err, "understudy init: %v\nnothing written\n", err)
		return 1
	}
	if len(w.todo) > 0 {
		return 1
	}
	return 0
}

// run asks the questions, in order, and writes the file. An error means that it wrote none.
func (w *wizard) run(ctx context.Context) error {
	if err := checkPath(w.o.Path); err != nil {
		return err
	}
	for _, step := range []func(context.Context) error{w.connect, w.describe, w.askTopics, w.askTargets, w.askPeak, w.askEndpoints, w.askName} {
		if err := step(ctx); err != nil {
			return err
		}
	}
	return w.finish()
}

func newWizard(o Options) *wizard {
	if o.connect == nil {
		o.connect = dial
	}
	return &wizard{o: o, q: &asker{in: bufio.NewReader(o.In), out: o.Out, err: o.Err, terminal: o.Terminal}}
}

// connection is the answers to questions 1 to 8.
type connection struct{ bootstrap, protocol, mechanism, user, passwordEnv, ca, cert, key string }

// cluster is what kconn connects with. It dials Brokers, which only config.Load fills otherwise.
func (c connection) cluster() *config.Cluster {
	cl := &config.Cluster{Bootstrap: c.bootstrap, Brokers: strings.Split(c.bootstrap, ","), Security: config.Security{Protocol: c.protocol}}
	if c.mechanism != "" {
		cl.Security.SASL = &config.SASL{Mechanism: c.mechanism, Username: c.user, PasswordEnv: c.passwordEnv}
	}
	if c.ca != "" || c.cert != "" {
		cl.Security.TLS = &config.TLS{CAFile: c.ca, CertFile: c.cert, KeyFile: c.key}
	}
	return cl
}

// connect asks questions 1 to 9 and connects between 8 and 9. After an error w.c can be open.
func (w *wizard) connect(ctx context.Context) error {
	for {
		conn, err := w.askConnection(w.conn)
		if err != nil {
			return err
		}
		w.conn = conn
		fmt.Fprintln(w.o.Out, "Connecting to", conn.bootstrap)
		if w.c, err = w.o.connect(ctx, conn.cluster(), w.o.Getenv); err == nil {
			break
		}
		if !w.o.Terminal {
			return err
		}
		fmt.Fprintln(w.o.Err, err)
		fmt.Fprintln(w.o.Out, "Starting again: an empty line keeps an answer")
	}
	if w.c.id == "" {
		return errors.New("the cluster gives no ID, so there is nothing to approve")
	}
	w.show()
	if err := w.approve(); err != nil {
		return err
	}
	c := w.conn
	w.page.Bootstrap, w.page.Protocol = c.bootstrap, c.protocol
	w.page.Mechanism, w.page.User, w.page.PasswordEnv = c.mechanism, c.user, c.passwordEnv
	w.page.CA, w.page.Cert, w.page.CertKey = c.ca, c.cert, c.key
	w.page.ClusterID = w.c.id
	return nil
}

// askConnection asks questions 1 to 8. was is the round before: its answers are the defaults.
func (w *wizard) askConnection(was connection) (connection, error) {
	var c connection
	var err error
	ask := func(to *string, q question) {
		if err == nil {
			*to, err = w.q.ask(q)
		}
	}
	ask(&c.bootstrap, question{name: "the bootstrap servers", text: "Bootstrap servers of the cluster to test, which will receive the load",
		def: was.bootstrap, check: hostPorts})
	ask(&c.protocol, question{name: "the security protocol", text: "Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)",
		def: cmp.Or(was.protocol, "SASL_SSL"), check: oneOf("must be one of the four", "PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")})
	if strings.HasPrefix(c.protocol, "SASL_") {
		ask(&c.mechanism, question{name: "the SASL mechanism", text: "SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)",
			def: cmp.Or(was.mechanism, "SCRAM-SHA-512"), check: oneOf("must be one of the three: no other is built yet", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")})
		ask(&c.user, question{name: "the user name", text: "User name", def: was.user})
		ask(&c.passwordEnv, question{name: "the password variable", text: "Environment variable that holds the password, for example UNDERSTUDY_PASSWORD",
			def: was.passwordEnv, shown: "as before", check: func(v string) (string, error) {
				if w.o.Getenv(v) == "" {
					return "", fatal{errors.New("that variable isn't set: export it and start again")} // a running process can't see a later export
				}
				return v, nil
			}})
	}
	if strings.HasSuffix(c.protocol, "SSL") {
		ask(&c.ca, question{name: "the CA file", text: "CA file, empty for the system's", def: was.ca, none: true, check: w.certFile})
		ask(&c.cert, question{name: "the client certificate", text: "Client certificate file, empty for none", def: was.cert, none: true, check: w.certFile})
		if c.cert != "" {
			ask(&c.key, question{name: "the certificate's key", text: "The certificate's key file", def: was.key, check: func(v string) (string, error) {
				path, err := w.absolute(v)
				if err == nil {
					_, err = tls.LoadX509KeyPair(c.cert, path)
				}
				return path, err
			}})
		}
	}
	return c, err
}

func hostPorts(v string) (string, error) {
	items := strings.Split(v, ",")
	for i, item := range items {
		items[i] = strings.TrimSpace(item)
		host, port, _ := net.SplitHostPort(items[i]) // both empty with an error
		// pw@b1:9092 would reach the file, and user:pw the screen when it can't connect.
		if _, err := strconv.ParseUint(port, 10, 16); err != nil || host == "" || strings.Contains(host, "@") {
			return "", errors.New("must be host:port, comma-separated")
		}
	}
	return strings.Join(items, ","), nil
}

func oneOf(bad string, names ...string) func(string) (string, error) {
	return func(v string) (string, error) {
		if v = strings.ToUpper(v); !slices.Contains(names, v) {
			return "", errors.New(bad)
		}
		return v, nil
	}
}

// absolute is the path as the file has it, so that it means the same to init and to a run.
func (w *wizard) absolute(path string) (string, error) {
	if rest, ok := strings.CutPrefix(path, "~/"); ok {
		path = filepath.Join(w.o.Getenv("HOME"), rest)
	}
	return filepath.Abs(path)
}

func (w *wizard) certFile(v string) (string, error) {
	path, err := w.absolute(v)
	if err != nil {
		return "", err
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("can't be read: %w", err)
	}
	if !x509.NewCertPool().AppendCertsFromPEM(pem) {
		return "", errors.New("holds no PEM certificate")
	}
	return path, nil
}

// show says what question 9 is about to approve.
func (w *wizard) show() {
	visible := 0
	for _, t := range w.c.topics {
		if !t.internal {
			visible++
		}
	}
	fmt.Fprintf(w.o.Out, "Cluster %s, %s, %s visible to this user\n", w.c.id, count(len(w.c.brokers), "broker"), count(visible, "topic"))
	for _, b := range w.c.brokers {
		fmt.Fprintf(w.o.Out, "  broker %d  %s\n", b.ID, address(b.Host, b.Port))
	}
	for _, typed := range strings.Split(w.conn.bootstrap, ",") {
		if host, _, _ := net.SplitHostPort(typed); loopback(host) {
			return
		}
	}
	for _, b := range w.c.brokers {
		if loopback(b.Host) {
			fmt.Fprintf(w.o.Out, "broker %d says its address is %s, which is this machine: the load would go here\n", b.ID, address(b.Host, b.Port))
		}
	}
}

// count is "1 topic" or "1,204 topics".
func count(n int, what string) string {
	if n != 1 {
		what += "s"
	}
	return run.Thousands(int64(n)) + " " + what
}

func address(host string, port int32) string { return net.JoinHostPort(host, strconv.Itoa(int(port))) }

func loopback(host string) bool {
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

// approve is question 9. A script's yes would approve whatever cluster answered.
func (w *wizard) approve() error {
	v, err := w.q.ask(question{name: "the approval", text: "May Understudy send load to this cluster? Type yes or its ID to approve it", def: "no"})
	if err != nil {
		return err
	}
	switch {
	case v == w.c.id, w.o.Terminal && strings.EqualFold(v, "yes"):
		return nil
	case w.o.Terminal:
		return errors.New("the approval: not given")
	}
	return fmt.Errorf("the approval: through a pipe only the cluster's ID approves it, and %s is this one's", w.c.id)
}

// describe asks questions 10 to 14, and the REST Admin API for the mirror topics.
func (w *wizard) describe(ctx context.Context) error {
	v, err := w.q.ask(question{name: "production", text: "Is it a production cluster?", def: "yes", check: func(v string) (string, error) {
		switch strings.ToLower(v) {
		case "yes", "y":
			return "yes", nil
		case "no", "n":
			return "no", nil
		}
		return "", errors.New("must be yes or no")
	}})
	if err != nil {
		return err
	}
	w.page.Production = v == "yes"
	w.page.Key, err = w.q.ask(question{name: "the cluster's short name", text: "A short name for it", check: shortName})
	if err != nil {
		return err
	}

	base, err := w.q.ask(question{name: "the REST URL", text: "Cluster Linking: the brokers' REST Admin API URL, empty to skip", none: true, check: restURL})
	if err != nil || base == "" {
		return err
	}
	user, err := w.q.ask(question{name: "the REST user", text: "REST user name, empty for none", none: true, check: func(v string) (string, error) {
		if !strings.HasPrefix(strings.ToLower(base), "https:") {
			return "", errors.New("a user needs an https URL: the password would be sent in the clear")
		}
		return v, nil
	}})
	if err != nil {
		return err
	}
	password := ""
	if user != "" {
		env, err := w.q.ask(question{name: "the REST password variable", text: "Environment variable that holds the REST password, empty to skip the REST check",
			none: true, check: func(v string) (string, error) {
				if w.o.Getenv(v) == "" {
					return "", errors.New("that variable isn't set")
				}
				return v, nil
			}})
		if err != nil || env == "" {
			return err
		}
		password = w.o.Getenv(env)
	}
	hc, err := restClient(w.conn.ca)
	if err == nil {
		w.links, err = mirrorList(ctx, hc, base, w.c.id, user, password)
	}
	if err != nil {
		fmt.Fprintf(w.o.Err, "The mirror list can't be read (%v): Cluster Linking mirrors aren't checked\n", err)
	}
	return nil
}

// shortName checks what the config takes as a cluster's key or a test's name.
func shortName(v string) (string, error) {
	if !config.ValidName(v) {
		return "", errors.New("must be 1 to 63 lowercase letters, digits and hyphens, and start with a letter or a digit")
	}
	return v, nil
}

func restURL(v string) (string, error) {
	if strings.Contains(v, "@") {
		return "", errURLUser
	}
	u, err := url.Parse(v)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || strings.ContainsAny(v, "?#") {
		return "", errors.New("must be an http(s) URL")
	}
	return strings.TrimSuffix(v, "/"), nil
}
