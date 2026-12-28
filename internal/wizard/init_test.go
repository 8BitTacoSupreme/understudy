package wizard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

const (
	askEndpoints = "The brokers' Prometheus endpoints, comma-separated, or :PORT for that port on every broker, empty for none yet"
	askName      = "A name for this test"

	// Someone with only the binary has none of the repository's files.
	rulesFile  = "https://raw.githubusercontent.com/8BitTacoSupreme/understudy/main/telemetry/kafka-broker-rules.yaml"
	schemaFile = "https://raw.githubusercontent.com/8BitTacoSupreme/understudy/main/schema/understudy.schema.json"
)

// night is the cluster that most of these tests run on: orders is busyNight, and bench.orders is there.
func night() *cluster {
	return clusterOf(map[string]fakeLog{"orders": busyNight(), "bench.orders": {nil, nil}})
}

// overPLAINTEXT is an answer to each question that PLAINTEXT asks: 1, 2, 9 to 12 and 15 to 19.
func overPLAINTEXT(endpoints string) []string {
	return []string{"b1:9092", "PLAINTEXT", "MkU3", "", "bench", "", "orders", "bench.orders", "", endpoints, "month-end"}
}

// but is answers with another one at i.
func but(answers []string, i int, answer string) []string {
	return slices.Replace(slices.Clone(answers), i, i+1, answer)
}

// initRun is what one run of init left behind.
type initRun struct {
	code      int
	out, errs *bytes.Buffer
	path      string
	file      string         // what is at path now, "" for nothing
	config    *config.Config // the file, loaded. nil when Load refuses it
}

// after is stdout after the last question.
func (r initRun) after(question string) string {
	i := strings.LastIndex(r.out.String(), question)
	if i < 0 {
		return ""
	}
	_, rest, _ := strings.Cut(r.out.String()[i:], "\n")
	return rest
}

var lastLine = regexp.MustCompile(`(?:^|\n)wrote (.+); (nothing|1 thing|\d+ things) left to do\n$`)

// initWith is Run on c at noon, with answers one a line. It fails when the exit code, the last line and
// the file don't agree, or when the cluster isn't closed.
func initWith(t *testing.T, o Options, c *cluster, answers ...string) (r initRun) {
	t.Helper()
	r.out, r.errs, r.path = &bytes.Buffer{}, &bytes.Buffer{}, o.Path
	if r.path == "" {
		r.path = filepath.Join(t.TempDir(), "understudy.yaml")
	}
	in := ""
	for _, answer := range answers {
		in += answer + "\n"
	}
	o.Path, o.In, o.Out, o.Err = r.path, strings.NewReader(in), r.out, r.errs
	if o.Getenv == nil {
		o.Getenv = env(nil)
	}
	if o.Now == nil {
		o.Now = func() time.Time { return noon }
	}
	reach := o.connect
	if reach == nil {
		reach = connectTo(c)
	}
	open := 0
	o.connect = func(ctx context.Context, cl *config.Cluster, getenv func(string) string) (*cluster, error) {
		c, err := reach(ctx, cl, getenv)
		if err == nil {
			open++
			c.close = func() { open-- }
		}
		return c, err
	}
	r.code = Run(context.Background(), o)

	if open != 0 {
		t.Errorf("%d clusters opened and not closed, want 0", open)
	}
	b, err := os.ReadFile(r.path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	r.file = string(b)
	var unsupported []string
	if r.file != "" {
		if r.config, err = config.Load(r.path, nil); err == nil {
			unsupported = r.config.Unsupported()
		}
	}
	last := lastLine.FindStringSubmatch(r.out.String())
	nothing := strings.HasSuffix("\n"+r.errs.String(), "\nnothing written\n")
	switch {
	case r.code == 0:
		if last == nil || last[1] != r.path || last[2] != "nothing" || nothing || r.config == nil || len(unsupported) != 0 {
			t.Errorf("exit 0, stdout %q, stderr %q, unsupported %q, Load %v; want a file with nothing left to do", r.out, r.errs, unsupported, err)
		}
	case r.code != 1:
		t.Errorf("exit %d, want 0 or 1", r.code)
	case last != nil:
		if last[1] != r.path || last[2] == "nothing" || nothing || r.file == "" {
			t.Errorf("exit 1, stdout %q, stderr %q, and a file of %d bytes; want a file with something left to do", r.out, r.errs, len(b))
		}
	case !nothing:
		t.Errorf("exit 1, stdout %q, stderr %q; want one of them to say what was written", r.out, r.errs)
	}
	return r
}

// ending is what init says last, on a cluster without a login.
func ending(path string, todo ...string) string {
	s := ""
	for i, line := range todo {
		s += fmt.Sprintf("  %d. %s\n", i+1, line)
	}
	left := "nothing"
	if len(todo) > 0 {
		s = "Left to do before a run can pass:\n" + s
		left = count(len(todo), "thing")
	}
	return s + "A default run takes about 2 hours when every step passes, and up to 5.7.\n" +
		"Next: understudy validate -c " + shellWord(path) + "\n      understudy preflight -c " + shellWord(path) + // TMPDIR can hold a space
		"\nwrote " + path + "; " + left + " left to do\n"
}

func TestInitWritesAFileThatLoads(t *testing.T) {
	metrics := exporter(t, brokerMetrics(t))
	// The file has the day in UTC: in this zone it is December 2 already.
	east := func() time.Time { return noon.In(time.FixedZone("", 13*60*60)) }
	r := initWith(t, Options{Now: east}, night(), overPLAINTEXT(metrics)...)
	if r.code != 0 || r.errs.Len() != 0 {
		t.Fatalf("exit %d, stderr %q; want 0 and nothing", r.code, r.errs)
	}
	if want := []string{askBootstrap, askProtocol, askApproval, askProduction, askShortName, askREST, askTopics, askTarget, askPeak, askEndpoints, askName}; !slices.Equal(prompts(r.out), want) {
		t.Errorf("asked %q, want %q", prompts(r.out), want)
	}
	if got := r.after(askEndpoints); !strings.HasPrefix(got, fmt.Sprintf("%q is broker \"1\".\n%s", metrics, askName)) {
		t.Errorf("after question 18: %q, want only that the endpoint is broker 1", got)
	}
	if got, want := r.after(askName), ending(r.path); got != want {
		t.Errorf("the ending is\n%s\nwant\n%s", got, want)
	}

	if first, _, _ := strings.Cut(r.file, "\n"); first != "# Written by understudy init on 2026-12-01. Edit it as you like: understudy validate checks it." {
		t.Errorf("the file starts with %q", first)
	}
	if want := "\n    # The window is 2026-11-30T21:00:00Z to 2026-11-30T21:20:00Z: 200 records, 0.2/s on average.\n"; !strings.Contains(r.file, want) {
		t.Errorf("no %q in\n%s", want, r.file)
	}
	c := r.config
	cl := c.Clusters["bench"]
	if cl == nil || c.Target.Cluster != "bench" || !slices.Equal(c.Target.AllowClusterIDs, []string{"MkU3"}) || !*cl.Production {
		t.Fatalf("the target is %s of %s, want bench, a production cluster, approved as MkU3", asJSON(c.Target), asJSON(c.Clusters))
	}
	if *c.Source.Window != (config.Window{From: "2026-11-30T21:00:00Z", To: "2026-11-30T21:20:00Z"}) ||
		!slices.Equal(c.Source.Topics, []config.Topic{{Name: "orders", ReplayAs: "bench.orders"}}) {
		t.Errorf("the source is %s", asJSON(c.Source))
	}
	if c.Name != "month-end" || cl.Bootstrap != "b1:9092" || !slices.Equal(cl.Metrics.Prometheus, []string{"http://" + metrics + "/metrics"}) {
		t.Errorf("the test is %q on %s", c.Name, asJSON(cl))
	}
}

// All 19 questions in one run, and what became of each answer.
func TestEveryAnswerReachesTheFile(t *testing.T) {
	dir := t.TempDir()
	cert, key := writeCert(t, dir, "client")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, _ := r.BasicAuth(); u != "init" || p != "s3cret-7a" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		io.WriteString(w, mirrorBody("null", [3]string{"dr", "orders", "ACTIVE"}))
	}))
	t.Cleanup(srv.Close)
	ca := writePEM(t, filepath.Join(dir, "ca.pem"), "CERTIFICATE", srv.Certificate().Raw)
	metrics := exporter(t, brokerMetrics(t))
	r := initWith(t, Options{Getenv: env(map[string]string{"IT_PW": "s3cret-9f", "REST_PW": "s3cret-7a"})}, night(),
		"b1:9093", "SASL_SSL", "SCRAM-SHA-256", "understudy", "IT_PW", ca, cert, key, "MkU3", "no", "bench", srv.URL, "init", "REST_PW",
		"orders", "bench.orders", "2026-11-30T21:05:00Z", metrics, "month-end")
	if r.code != 0 || r.errs.Len() != 0 || len(prompts(r.out)) != 19 {
		t.Fatalf("exit %d after %d questions, stderr %q; want 0 after 19, and nothing", r.code, len(prompts(r.out)), r.errs)
	}
	cl := r.config.Clusters["bench"]
	if cl == nil || cl.Bootstrap != "b1:9093" || *cl.Production || !slices.Equal(cl.Metrics.Prometheus, []string{"http://" + metrics + "/metrics"}) {
		t.Fatalf("the clusters are %s", asJSON(r.config.Clusters))
	}
	if want := (config.Security{Protocol: "SASL_SSL", SASL: &config.SASL{Mechanism: "SCRAM-SHA-256", Username: "understudy", PasswordEnv: "IT_PW"},
		TLS: &config.TLS{CAFile: ca, CertFile: cert, KeyFile: key}}); !reflect.DeepEqual(cl.Security, want) {
		t.Errorf("security %s, want %s", asJSON(cl.Security), asJSON(want))
	}
	if c := r.config; c.Name != "month-end" || c.Target.Cluster != "bench" || !slices.Equal(c.Target.AllowClusterIDs, []string{"MkU3"}) ||
		*c.Source.Window != (config.Window{From: "2026-11-30T21:05:00Z", To: "2026-11-30T21:25:00Z"}) ||
		!slices.Equal(c.Source.Topics, []config.Topic{{Name: "orders", ReplayAs: "bench.orders"}}) {
		t.Errorf("the test is %q, the source %s, the target %s", c.Name, asJSON(c.Source), asJSON(c.Target))
	}
	// The REST answers only show in the label.
	if want := `    - name: "orders"   # a mirror of "prod.orders" over link "dr" (ACTIVE)`; !slices.Contains(strings.Split(r.file, "\n"), want) {
		t.Errorf("no %q in\n%s", want, r.file)
	}
	leaked(t, "s3cret", errors.New(r.file), r.out, r.errs)
}

// The exporter that no step can pass with comes first, then what the questions left, in their order.
func TestInitLeavesThingsToDo(t *testing.T) {
	const group = "give the user READ on consumer groups that start with understudy-"
	broker := exporter(t, brokerMetrics(t))
	blind := exporter(t, brokerMetrics(t, "IsrShrinksPerSec"))
	closed := serve(t, answer(""))
	closed.Close()
	silent := strings.TrimPrefix(closed.URL, "http://")
	lacks := func(ep string) string {
		return fmt.Sprintf("%q lacks ISR shrinks (IsrShrinksPerSec), and every step is judged by it: its exporter must use %s", ep, rulesFile)
	}
	const check = "check the address, and check it from the host that will run the test"
	const checkPathToo = "check the address (an exporter's path is usually /metrics), and check it from the host that will run the test"
	noAnswer := fmt.Sprintf(`"%s" gives no metrics here (Get "http://%[1]s/metrics": dial tcp %[1]s: connect: connection refused): %s`, silent, check)
	wrongPath := "http://" + broker + "/nothing"
	notFound := func(ep, check string) string {
		return fmt.Sprintf("%q gives no metrics here (HTTP 404): %s", ep, check)
	}
	_, port, _ := strings.Cut(strings.TrimPrefix(serve(t, answer("<html>")).URL, "http://"), ":")
	page := "localhost:" + port // init adds /metrics to it, so the path isn't what is wrong
	// A broker of another cluster, or a KRaft controller, which has no partitions and so none of the metrics on them.
	other := exporter(t, strings.Replace(brokerMetrics(t, "UnderReplicatedPartitions", "IsrShrinksPerSec", `name="LeaderCount"`),
		`kafka_server_app_info_starttimems{id="1"}`, `kafka_server_app_info_starttimems{id="7"}`, 1))
	noGroup := func(c *cluster) { c.groups = func(context.Context) (bool, error) { return false, nil } }
	readOnly := func(c *cluster) {
		noGroup(c)
		c.rights = func(context.Context, string) ([]kadm.ACLOperation, error) {
			return []kadm.ACLOperation{kadm.OpDescribe, kadm.OpRead}, nil
		}
	}
	for _, tc := range []struct {
		name              string
		change            func(*cluster)
		target, endpoints string
		todo              []string
	}{
		{"one thing", noGroup, "bench.orders", broker, []string{group}},
		{"no target, no group, no endpoint", noGroup, "bench.new", "", []string{
			`create "bench.new", which doesn't exist or which your user may not see: kafka-topics --bootstrap-server b1:9092 --create --topic bench.new --partitions 2 --replication-factor 3`,
			group, "give metrics.prometheus the brokers' endpoints: validate refuses the file until then"}},
		{"a blind exporter", readOnly, "bench.orders", blind, []string{lacks(blind), `give the user WRITE on topic "bench.orders"`, group}},
		{"a silent endpoint and two blind exporters", readOnly, "bench.orders", silent + "," + blind + ",http://" + blind + "/metrics?again",
			[]string{lacks(blind), lacks("http://" + blind + "/metrics?again"), `give the user WRITE on topic "bench.orders"`, group, noAnswer}},
		{"an address that gives a 404", noGroup, "bench.orders", wrongPath, []string{group, notFound(wrongPath, check)}},
		{"a URL without a path", noGroup, "bench.orders", "http://" + broker, []string{group, notFound("http://"+broker, checkPathToo)}},
		{"a URL that ends in /", noGroup, "bench.orders", "http://" + broker + "/", []string{group, notFound("http://"+broker+"/", checkPathToo)}},
		{"a web page", noGroup, "bench.orders", page, []string{group,
			fmt.Sprintf(`%q gives no metrics here (unsupported content type "text/html; charset=utf-8" (want text/plain)): %s`, page, check)}},
		{"an endpoint of another cluster", noGroup, "bench.orders", broker + "," + other, []string{group,
			fmt.Sprintf(`%q reports the ID "7", and this cluster lists no broker with that ID: check the address`, other)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := night()
			tc.change(c)
			r := initWith(t, Options{}, c, but(overPLAINTEXT(tc.endpoints), 7, tc.target)...)
			if got, want := r.after(askName), ending(r.path, tc.todo...); r.code != 1 || r.errs.Len() != 0 || got != want {
				t.Errorf("exit %d, stderr %q, and the ending is\n%s\nwant 1, nothing and\n%s", r.code, r.errs, got, want)
			}
			// An endpoint that gives no metrics here stays in the file.
			n := 0
			if tc.endpoints != "" {
				n = len(strings.Split(tc.endpoints, ","))
			}
			if r.config == nil || len(r.config.Clusters["bench"].Metrics.Prometheus) != n {
				t.Errorf("want %d endpoints in\n%s", n, r.file)
			}
		})
	}
}

// A script's lines must not shift when the cluster changes.
func TestTheQuestionsDoNotDependOnTheCluster(t *testing.T) {
	odd := clusterOf(map[string]fakeLog{"orders": busyNight(), "bench.orders": {nil, nil}, "east.checkpoints.internal": one(noon),
		"_schemas": one(noon), "secret": one(noon)})
	odd.topics["secret"] = topic{partitions: 1, rf: 1, internal: true}
	unknown := errors.New("boom")
	odd.configs = func(context.Context, string) (map[string]string, error) { return nil, unknown }
	odd.rights = func(context.Context, string) ([]kadm.ACLOperation, error) { return nil, unknown }
	odd.groups = func(context.Context) (bool, error) { return false, unknown }
	answers := overPLAINTEXT(exporter(t, brokerMetrics(t)))
	a, b := initWith(t, Options{}, night(), answers...), initWith(t, Options{}, odd, answers...)
	if a.code != 0 || b.code != 0 || len(prompts(a.out)) != len(answers) || !slices.Equal(prompts(a.out), prompts(b.out)) {
		t.Errorf("exit %d after %q, and %d after %q; want 0 after the same %d questions", a.code, prompts(a.out), b.code, prompts(b.out), len(answers))
	}
}

// What init says about the endpoints, on the screen and beside them in the file.
func TestEndpointNotes(t *testing.T) {
	one := exporter(t, brokerMetrics(t))
	two := exporter(t, strings.Replace(brokerMetrics(t, `name="LeaderCount"`), `kafka_server_app_info_starttimems{id="1"}`, `kafka_server_app_info_starttimems{id="2"}`, 1))
	nameless := exporter(t, brokerMetrics(t, "kafka_server_app_info_starttimems", `name="LeaderCount"`))
	blind := exporter(t, brokerMetrics(t, "UnderReplicatedPartitions", "IsrShrinksPerSec", `name="LeaderCount"`))
	closed := serve(t, answer(""))
	closed.Close()
	c := night()
	for _, id := range []int32{2, 3, 4} {
		b := c.brokers[0]
		b.ID = id
		c.brokers = append(c.brokers, b)
	}
	said := []string{
		`"` + one + `" is broker "1".`,
		`"` + two + `" is broker "2".`,
		`"` + two + `" lacks 1 other metric: its panel will be empty.`,
		`"` + nameless + `" doesn't say which broker it is.`,
		`"` + nameless + `" lacks 2 other metrics: their panels will be empty.`,
		`"` + blind + `" is broker "1".`,
		`"` + blind + `" lacks under-replicated partitions; ISR shrinks (IsrShrinksPerSec), and every step is judged by them: its exporter must use ` + rulesFile,
		`"` + blind + `" lacks 1 other metric: its panel will be empty.`,
	}
	answering := []string{one, two, nameless, blind}
	for _, tc := range []struct {
		name            string
		endpoints, none []string
	}{
		{"all answer", answering, []string{
			"No endpoint reports broker 3: its capacity can't be judged.",
			"No endpoint reports broker 4: its capacity can't be judged."}},
		// The silent one may well report them from the host that runs the test.
		{"one is silent", append(slices.Clone(answering), closed.URL), []string{
			"No endpoint that answers from here reports broker 3.",
			"No endpoint that answers from here reports broker 4."}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := initWith(t, Options{}, c, overPLAINTEXT(strings.Join(tc.endpoints, ","))...)
			want := slices.Concat(said, tc.none)
			if got, _, _ := strings.Cut(r.after(askEndpoints), askName); got != strings.Join(want, "\n")+"\n" {
				t.Errorf("on the screen\n%s\nwant\n%s", got, strings.Join(want, "\n"))
			}
			if inFile := "\n    metrics:\n      # " + strings.Join(want, "\n      # ") + "\n      prometheus:\n"; !strings.Contains(r.file, inFile) {
				t.Errorf("no\n%s\nin\n%s", inFile, r.file)
			}
		})
	}
}

// A run reads the endpoints with the default transport, which takes the proxy settings. So does init.
// It puts its own in http.DefaultTransport, so it can't be parallel.
func TestTheEndpointsAreReadAsARunReadsThem(t *testing.T) {
	was, used := http.DefaultTransport, 0
	http.DefaultTransport = roundTrip(func(r *http.Request) (*http.Response, error) { used++; return was.RoundTrip(r) })
	t.Cleanup(func() { http.DefaultTransport = was })
	r := initWith(t, Options{}, night(), overPLAINTEXT(exporter(t, brokerMetrics(t)))...)
	if r.code != 0 || used != 1 {
		t.Errorf("exit %d, the default transport was used %d times; want 0 and 1", r.code, used)
	}
}

// :PORT is that port on the hosts the brokers advertise.
func TestAPortForEveryBroker(t *testing.T) {
	_, port, _ := strings.Cut(exporter(t, brokerMetrics(t)), ":")
	c := night()
	c.brokers[0].Host = "127.0.0.1"
	r := initWith(t, Options{}, c, overPLAINTEXT(":"+port)...)
	if want := "http://127.0.0.1:" + port + "/metrics"; r.code != 0 || !slices.Equal(r.config.Clusters["bench"].Metrics.Prometheus, []string{want}) {
		t.Errorf("exit %d, want 0 and only %s in\n%s", r.code, want, r.file)
	}
}

// The label is the exporter's word: a newline in it must not end the comment.
func TestMetricsNotes(t *testing.T) {
	metrics := exporter(t, strings.Replace(brokerMetrics(t), `kafka_server_app_info_starttimems{id="1"}`, `kafka_server_app_info_starttimems{id="1\nx"}`, 1))
	r := initWith(t, Options{}, night(), overPLAINTEXT(metrics)...)
	note := `"` + metrics + `" reports the ID "1\nx", and this cluster lists no broker with that ID: check the address`
	if r.code != 1 || !strings.Contains(r.out.String(), "\n"+note+"\n") || !strings.Contains(r.file, "\n      # "+note+"\n") {
		t.Errorf("exit %d, stderr %q, stdout %q; want 1 and %s, there and in\n%s", r.code, r.errs, r.out, note, r.file)
	}
}

func TestBadAnswersToTheLastQuestions(t *testing.T) {
	const form = "must be host:port, an http(s) URL or :PORT, comma-separated"
	const name = "must be 1 to 63 lowercase letters, digits and hyphens, and start with a letter or a digit"
	good := overPLAINTEXT(exporter(t, brokerMetrics(t)))
	for _, tc := range []struct {
		question    int // its place in good
		bad, reason string
	}{
		{9, "b1", form},
		{9, "understudy:pw-9f", form}, // people type a login where an endpoint belongs
		{9, "understudy:pw-9f@b1:9404", "a URL with a user or password in it isn't allowed"},
		{10, "", "an answer is needed"},
		{10, "Month End", name},
		{10, "-month-end", name},
		{10, strings.Repeat("a", 64), name},
	} {
		answers := slices.Insert(slices.Clone(good), tc.question, tc.bad)
		r := initWith(t, Options{Terminal: true}, night(), answers...)
		if r.code != 0 || r.errs.String() != tc.reason+"\n" || r.config.Name != "month-end" {
			t.Errorf("%q on a terminal: exit %d, stderr %q; want %q, asked again, and month-end", tc.bad, r.code, r.errs, tc.reason)
		}
		leaked(t, "pw-9f", errors.New(r.file), r.out, r.errs)

		r = initWith(t, Options{}, night(), answers...)
		asked := []string{"the Prometheus endpoints", "the test's name"}[tc.question-9]
		if want := "understudy init: " + asked + ": " + tc.reason + "\nnothing written\n"; r.code != 1 || r.errs.String() != want || r.file != "" {
			t.Errorf("%q through a pipe: exit %d, stderr %q, file %q; want 1, %q and none", tc.bad, r.code, r.errs, r.file, want)
		}
		leaked(t, "pw-9f", nil, r.out, r.errs)
	}
}

// Every way out before the file is written: exit 1, the reason, `nothing written`, and no file.
func TestInitWritesNothing(t *testing.T) {
	good := overPLAINTEXT("")
	for i, question := range []string{"the bootstrap servers", "the security protocol", "the approval", "production", "the cluster's short name",
		"the REST URL", "the topics to replay", "the topic to replay orders into", "where to look for the peak", "the Prometheus endpoints", "the test's name"} {
		for _, terminal := range []bool{true, false} {
			r := initWith(t, Options{Terminal: terminal}, night(), good[:i]...)
			if want := "understudy init: " + question + ": the input ended here\nnothing written\n"; r.code != 1 || r.errs.String() != want || r.file != "" {
				t.Errorf("input that ends after %d answers, terminal %t: exit %d, stderr %q, file %q; want 1, %q and none", i, terminal, r.code, r.errs, r.file, want)
			}
			// Ctrl-D leaves the cursor after the prompt, and the error gets a line of its own.
			if terminal && !strings.HasSuffix(r.out.String(), "\n") {
				t.Errorf("input that ends after %d answers on a terminal: stdout ends in %q, want a newline", i, r.out)
			}
		}
	}

	inTemplate := regexp.MustCompile(`yaml:\d+:\d+:`) // a line and column, which any edit of it moves
	path := filepath.Join(t.TempDir(), "gone", "understudy.yaml")
	if err := os.Mkdir(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		answers    []string
		change     func(*cluster)
		reach      func(*cluster) (*cluster, error)
		reason     string
	}{
		{"no connection", "", good, nil, func(*cluster) (*cluster, error) { return nil, errors.New("b1:9092: unable to dial") }, "b1:9092: unable to dial"},
		{"no cluster ID", "", good, func(c *cluster) { c.id = "" }, nil, "the cluster gives no ID, so there is nothing to approve"},
		{"another cluster", "", but(good, 2, "Other"), nil, nil, "the approval: through a pipe only the cluster's ID approves it, and MkU3 is this one's"},
		{"a bad name for the cluster", "", but(good, 4, "My Cluster"), nil, nil,
			"the cluster's short name: must be 1 to 63 lowercase letters, digits and hyphens, and start with a letter or a digit"},
		{"a topic that isn't there", "", but(good, 6, "nope"), nil, nil, `the topics to replay: no topic "nope" is visible to this user`},
		{"a topic into itself", "", but(good, 7, "orders"), nil, nil, `the topic to replay orders into: "orders" is one of the topics to replay`},
		{"a failed search", "", good, func(c *cluster) {
			works := c.offsetsAt
			c.offsetsAt = func(ctx context.Context, ms int64, topics ...string) (kadm.ListedOffsets, error) {
				if ms == 0 {
					return works(ctx, ms, topics...) // questions 15 and 16 ask for the oldest records
				}
				return nil, kerr.LeaderNotAvailable
			}
		}, nil, "where to look for the peak: offsets at 2026-11-29T12:00:00Z: " + kerr.LeaderNotAvailable.Error()},
		{"a note that no comment can hold", "", good, func(c *cluster) {
			window := c.window
			c.window = func(ctx context.Context, topics []string, from, to time.Time) (replay.Ranges, []string, error) {
				rs, _, err := window(ctx, topics, from, to)
				return rs, []string{"one\nproduction: false"}, err
			}
		}, nil, `template: understudy.yaml: executing "understudy.yaml" at <c .>: error calling c: a comment can't hold '\n'`},
		// The write comes after the last answer, so the reason is all that is left of them.
		{"a folder that goes away", path, good, nil, func(c *cluster) (*cluster, error) { return c, os.Remove(filepath.Dir(path)) },
			"open " + path + ": no such file or directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := night()
			if tc.change != nil {
				tc.change(c)
			}
			o := Options{Path: tc.path}
			if tc.reach != nil {
				o.connect = func(context.Context, *config.Cluster, func(string) string) (*cluster, error) { return tc.reach(c) }
			}
			r := initWith(t, o, c, tc.answers...)
			said := inTemplate.ReplaceAllString(r.errs.String(), "yaml:")
			if want := "understudy init: " + tc.reason + "\nnothing written\n"; r.code != 1 || said != want || r.file != "" {
				t.Errorf("exit %d, stderr %q, file %q; want 1, %q and none", r.code, said, r.file, want)
			}
		})
	}
}

// A file that someone else makes while init asks is theirs.
func TestInitOverwritesNoFileThatCameLater(t *testing.T) {
	path := filepath.Join(t.TempDir(), "understudy.yaml")
	r := initWith(t, Options{Path: path, connect: func(context.Context, *config.Cluster, func(string) string) (*cluster, error) {
		return night(), os.WriteFile(path, []byte("theirs"), 0o600)
	}}, nil, overPLAINTEXT("")...)
	if want := "understudy init: open " + path + ": file exists\nnothing written\n"; r.code != 1 || r.errs.String() != want || r.file != "theirs" {
		t.Errorf("exit %d, stderr %q, file %q; want 1, %q and theirs", r.code, r.errs, r.file, want)
	}
}

func TestInitRefusesBeforeAsking(t *testing.T) {
	path := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(path, []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := initWith(t, Options{Path: path}, night(), overPLAINTEXT("")...)
	want := "understudy init: " + path + " exists, and init doesn't overwrite a file: move it, or name another with -c\nnothing written\n"
	if r.code != 1 || r.out.Len() != 0 || r.errs.String() != want || r.file != "mine" {
		t.Errorf("exit %d, stdout %q, stderr %q, file %q; want 1, nothing, %q and mine", r.code, r.out, r.errs, r.file, want)
	}
}

func TestAFileThatDoesNotLoadStays(t *testing.T) {
	path := filepath.Join(t.TempDir(), "understudy.yaml")
	w, out, _ := script(t, Options{Path: path, Now: func() time.Time { return noon }})
	w.page = full()
	w.page.Key = "BAD KEY"
	w.todo = []string{"a thing"}
	if err := w.finish(); err != nil {
		t.Errorf("finish: %v; the file is there", err)
	}
	_, refusal := config.Load(path, nil)
	if refusal == nil || errors.Is(refusal, fs.ErrNotExist) {
		t.Fatalf("Load: %v, want the file refused", refusal)
	}
	want := []string{"Load refuses this file (" + refusal.Error() + "): that is a bug in init, please report it", "a thing"}
	if !slices.Equal(w.todo, want) || !strings.HasSuffix(out.String(), "\nwrote "+path+"; 2 things left to do\n") {
		t.Errorf("to do %q, stdout %q; want %q", w.todo, out, want)
	}

	// No real cluster has an ID of one space. Load refuses it, and the exit code says so.
	c := night()
	c.id = " "
	r := initWith(t, Options{Terminal: true}, c, but(overPLAINTEXT(exporter(t, brokerMetrics(t, "IsrShrinksPerSec"))), 2, "yes")...)
	if r.code != 1 || r.config != nil || !strings.Contains(r.out.String(), "Left to do before a run can pass:\n  1. Load refuses this file (") ||
		!strings.HasSuffix(r.out.String(), "; 2 things left to do\n") {
		t.Errorf("exit %d, stdout %q; want 1, and the bug before the exporter", r.code, r.out)
	}
}

// What this build can't run is left to do. The missing endpoints are, too, but question 18 has said so.
func TestWhatThisBuildCannotRunIsLeftToDo(t *testing.T) {
	w, _, _ := script(t, Options{Path: filepath.Join(t.TempDir(), "understudy.yaml"), Now: func() time.Time { return noon }})
	w.page = full()
	w.page.Mechanism, w.page.Metrics, w.page.MetricsNotes = "OAUTHBEARER", nil, nil
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	if len(w.todo) != 1 || !strings.HasPrefix(w.todo[0], "clusters.bench.security.sasl.mechanism: OAUTHBEARER is not built yet") {
		t.Errorf("to do %q, want only the mechanism", w.todo)
	}
}

// A warning about the window reaches the file through Run, and leaves nothing to do.
func TestAWarningReachesTheFile(t *testing.T) {
	c := night()
	read := c.configs
	c.configs = func(ctx context.Context, name string) (map[string]string, error) {
		values, err := read(ctx, name)
		values["cleanup.policy"] = "compact,delete"
		return values, err
	}
	r := initWith(t, Options{}, c, overPLAINTEXT(exporter(t, brokerMetrics(t)))...)
	const warning = `"orders" is compacted: the count is what was written, and less may be left.`
	if r.code != 0 || !strings.Contains(r.out.String(), "\n"+warning+"\n") || !strings.Contains(r.file, "\n    # "+warning+"\n") {
		t.Errorf("exit %d, stdout %q; want 0 and %q, there and in\n%s", r.code, r.out, warning, r.file)
	}
}

// A target that already holds records may be somebody's. After a first run it's normal, so nothing is left to do.
func TestAUsedTargetIsSaidInTheFile(t *testing.T) {
	c := clusterOf(map[string]fakeLog{"orders": busyNight(), "bench.orders": busyNight()})
	r := initWith(t, Options{}, c, overPLAINTEXT(exporter(t, brokerMetrics(t)))...)
	const note = `"bench.orders" already holds records: a run adds its own to them, and whatever reads that topic gets them`
	if r.code != 0 || !strings.Contains(r.out.String(), "\n"+note+"\n") || !strings.Contains(r.file, "\n      replayAs: \"bench.orders\"   # "+note+"\n") {
		t.Errorf("exit %d, stdout %q; want 0 and %q, there and in\n%s", r.code, r.out, note, r.file)
	}
}

// A typed start is written as it is, whether or not its first records can be read.
func TestInitWithAGivenStart(t *testing.T) {
	answers := but(overPLAINTEXT(exporter(t, brokerMetrics(t))), 8, "2026-11-30T21:05:00Z")
	for _, unread := range []bool{false, true} {
		c, said, noted := night(), "", 0
		if unread {
			c.firstRecords = func(context.Context, replay.Ranges) (map[part][]time.Time, error) { return nil, errors.New("boom") }
			said, noted = "The window's first records can't be read: boom\n", 1
		}
		r := initWith(t, Options{}, c, answers...)
		if r.code != 0 || r.errs.String() != said || *r.config.Source.Window != (config.Window{From: "2026-11-30T21:05:00Z", To: "2026-11-30T21:25:00Z"}) {
			t.Errorf("first records unread %t: exit %d, stderr %q, want 0, %q and the 20 minutes from 21:05 in\n%s", unread, r.code, r.errs, said, r.file)
		}
		if n := strings.Count(r.file, "\n    # The window's first records couldn't be read"); n != noted || strings.Contains(r.out.String(), "searched ") {
			t.Errorf("first records unread %t: noted %d times in the file, want %d; stdout %q", unread, n, noted, r.out)
		}
	}
}

// With a login, init can't see every right, so the ending lists what a run needs.
func TestTheEndingListsTheACLs(t *testing.T) {
	dir := t.TempDir()
	ca, _ := writeCert(t, dir, "ca")
	cert, key := writeCert(t, dir, "client")
	const acls = `The ACLs a run needs:
  READ on topic "orders"
  READ on topic "payments"
  READ and WRITE on topic "bench.orders"
  READ and WRITE on topic "bench.payments"
  READ and DELETE on consumer groups that start with understudy-
`
	rest := []string{"MkU3", "no", "bench", "", "orders,payments", "bench.orders", "bench.payments", "", exporter(t, brokerMetrics(t)), "month-end"}
	for _, tc := range []struct {
		name    string
		answers []string // to 1 to 8
		want    string
	}{
		{"PLAINTEXT", []string{"b1:9092", "PLAINTEXT"}, ""},
		{"SSL", []string{"b1:9093", "SSL", ca, ""}, ""},
		{"a client certificate", []string{"b1:9093", "SSL", ca, cert, key}, acls},
		{"SASL", []string{"b1:9093", "SASL_SSL", "PLAIN", "understudy", "IT_PW", ca, ""}, acls},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clusterOf(map[string]fakeLog{"orders": busyNight(), "payments": busyNight(), "bench.orders": {nil, nil}, "bench.payments": {nil, nil}})
			r := initWith(t, Options{Getenv: env(map[string]string{"IT_PW": "s3cret-9f"})}, c, slices.Concat(tc.answers, rest)...)
			if got, want := r.after(askName), tc.want+ending(r.path); r.code != 0 || got != want {
				t.Errorf("exit %d, stderr %q, and the ending is\n%s\nwant 0 and\n%s", r.code, r.errs, got, want)
			}
			// The file has the variable's name, and nothing has what it holds.
			if named := strings.Contains(r.file, `passwordEnv: "IT_PW"`); named != (tc.name == "SASL") {
				t.Errorf("the variable is in the file: %t\n%s", named, r.file)
			}
			leaked(t, "s3cret-9f", errors.New(r.file), r.out, r.errs)
		})
	}
}

// The last lines are to be copied into a shell.
func TestTheCommandsNameTheFile(t *testing.T) {
	metrics := exporter(t, brokerMetrics(t))
	t.Chdir(t.TempDir())
	for path, flag := range map[string]string{
		"understudy.yaml": "",
		"bench-2.yaml":    " -c bench-2.yaml",
		"month end.yaml":  " -c 'month end.yaml'",
		"it's.yaml":       ` -c 'it'\''s.yaml'`,
	} {
		r := initWith(t, Options{Path: path}, night(), overPLAINTEXT(metrics)...)
		want := "\nNext: understudy validate" + flag + "\n      understudy preflight" + flag + "\nwrote " + path + "; nothing left to do\n"
		if r.code != 0 || !strings.HasSuffix(r.out.String(), want) {
			t.Errorf("%s: exit %d, stdout %q; want 0 and %q", path, r.code, r.out, want)
		}
	}
}

// A shell gives back what shellWord was given.
func TestShellWord(t *testing.T) {
	for _, plain := range []string{"understudy.yaml", "/srv/bench_2/month-end.yaml", "größe.yaml"} {
		if got := shellWord(plain); got != plain {
			t.Errorf("shellWord(%q) = %s, want it as it is", plain, got)
		}
	}
	for _, s := range []string{"a b", "it's", "''", "$HOME.yaml", "~/x.yaml", "*", "a?[b]", "`id`", "a;b", "a&b", "a|b", "a>b", "(a)", "{a,b}", `a\b`, `"a"`, "#a", "!a", "=ls", "a\tb"} {
		sh := exec.Command("sh", "-c", "printf '<%s>' "+shellWord(s))
		sh.Dir = t.TempDir() // without quotes, a>b makes a file
		out, err := sh.CombinedOutput()
		if want := "<" + s + ">"; err != nil || string(out) != want || !strings.HasPrefix(shellWord(s), "'") {
			t.Errorf("shellWord(%q) = %s, which a shell reads as %s, %v; want %s, and in quotes", s, shellWord(s), out, err, want)
		}
	}
}
