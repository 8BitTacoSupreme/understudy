//go:build integration

package wizard

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/beevik/ntp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/kconn"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// traffic is perSecond records in each second from minute from to minute to, counted from the peak's start.
type traffic struct{ from, to, perSecond int }

// The planted topics' traffic: 20 minutes at a higher rate, from minute 0.
var (
	goesOn       = []traffic{{-30, 0, 1}, {0, 20, 5}, {20, 60, 1}}
	endsWithPeak = goesOn[:2]
	oneAhead     = []traffic{{-30, 0, 1}, {0, 20, 2}, {20, 100, 1}} // with minute 40's first record stamped minute 70
)

// plant writes all to topic. Record k of a second goes to partition k mod partitions. ahead stamps the
// first record of minute 40 minute 70, which hides the half hour between the two from the search.
//
// Each record has 400 bytes that don't compress. So wherever its batch ends, it takes about 412 to 470 bytes on
// the broker, with its share of the batch's header: the logs' mean stays under 1.2 times the window's, and init
// doesn't warn of larger records at other times.
func plant(t *testing.T, ctx context.Context, cl *kgo.Client, topic string, partitions int, peak time.Time, ahead bool, all []traffic) {
	t.Helper()
	for _, tr := range all {
		for s := tr.from * 60; s < tr.to*60; s++ {
			for k := range tr.perSecond {
				at := peak.Add(time.Duration(s)*time.Second + time.Duration(k)*time.Second/time.Duration(tr.perSecond))
				if ahead && s == 40*60 && k == 0 {
					at = at.Add(30 * time.Minute)
				}
				value := make([]byte, 400)
				rand.Read(value)
				cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: int32(k % partitions), Value: value, Timestamp: at}, func(_ *kgo.Record, err error) {
					if err != nil {
						t.Errorf("seed: %v", err)
					}
				})
			}
		}
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if t.Failed() {
		t.FailNow()
	}
}

// liveClient writes to the partition that each record names, over conn.
func liveClient(t *testing.T, conn connection) *kgo.Client {
	t.Helper()
	opts, err := kconn.Opts(conn.cluster(), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(append(opts, kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the topics' cleanup
	return cl
}

// liveTopics makes topics of a test's own, each with its number of partitions. They keep records for a week.
func liveTopics(t *testing.T, ctx context.Context, cl *kgo.Client, partitions map[string]int32) {
	t.Helper()
	adm := kadm.NewClient(cl)
	for name, n := range partitions {
		configs := map[string]*string{"retention.ms": kadm.StringPtr("604800000")}
		if res, err := adm.CreateTopics(ctx, n, 1, configs, name); err != nil || res.Error() != nil {
			t.Fatalf("create topic %s: %v %v", name, err, res.Error())
		}
		t.Cleanup(func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer ccancel()
			if res, err := adm.DeleteTopics(cctx, name); err != nil || res.Error() != nil {
				t.Errorf("cleanup: deleting %s: %v %v", name, err, res.Error())
			}
		})
	}
	for { // the broker hears of them a little after the controller, and init asks only once
		md, err := adm.Metadata(ctx, slices.Collect(maps.Keys(partitions))...)
		if err != nil {
			t.Fatal(err)
		}
		if md.Topics.Error() == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// liveInit is Run on a real cluster, with answers one a line through a pipe. It ends the test when the
// value of the password variable is in anything that init said or wrote, and shows none of it then.
func liveInit(t *testing.T, ctx context.Context, o Options, passwordEnv string, answers ...string) initRun {
	t.Helper()
	r := initRun{out: &bytes.Buffer{}, errs: &bytes.Buffer{}, path: filepath.Join(t.TempDir(), "understudy.yaml")}
	o.Path, o.In, o.Out, o.Err, o.Getenv = r.path, strings.NewReader(strings.Join(answers, "\n")+"\n"), r.out, r.errs, os.Getenv
	r.code = Run(ctx, o)
	b, err := os.ReadFile(r.path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	r.file = string(b)
	for where, said := range map[string]string{"stdout": r.out.String(), "stderr": r.errs.String(), "the file": r.file} {
		if strings.Contains(said, os.Getenv(passwordEnv)) {
			t.Fatalf("the password is in %s", where)
		}
	}
	if r.file != "" {
		if r.config, err = config.Load(r.path, nil); err != nil {
			t.Fatalf("Load refuses the file: %v\n%s", err, r.file)
		}
	}
	return r
}

var todoLine = regexp.MustCompile(`(?m)^  \d+\. (.*)$`)

// todos is what init left to do.
func (r initRun) todos() []string {
	var all []string
	for _, m := range todoLine.FindAllStringSubmatch(r.out.String(), -1) {
		all = append(all, m[1])
	}
	return all
}

// found checks the window that init searched for, and all that it says about it, on the screen and in
// the file: notes, and after them the pointer to the bytes-in graph.
func (r initRun) found(t *testing.T, from, to string, notes ...string) {
	t.Helper()
	notes = append(slices.Clone(notes), bytesPointerWords)
	if r.config == nil {
		t.Fatalf("no file\n%s%s", r.out, r.errs)
	}
	if w := r.config.Source.Window; w.From != from || w.To != to {
		t.Errorf("the window is %s to %s, want %s to %s", w.From, w.To, from, to)
	}
	said := strings.Join(notes, "\n")
	if !strings.Contains(r.out.String(), "\n"+said+"\n") {
		t.Errorf("stdout\n%s\nwant in it\n%s", r.out, said)
	}
	if want := "  window:\n    # " + strings.Join(notes, "\n    # ") + "\n    from: "; !strings.Contains(r.file, want) {
		t.Errorf("the file\n%s\nwant in it\n%s", r.file, want)
	}
}

// minutes is a peak's minutes as init writes them.
func minutes(peak time.Time) func(int) string {
	return func(m int) string { return stamp(peak.Add(time.Duration(m) * time.Minute)) }
}

// passedOver is what init says about oneAhead's three false peaks: the record stamped minute 70 hides its
// partition from minute 40 on, so the windows from 70, 65 and 60 count 3,000, 2,700 and 2,400 records.
func passedOver(peak time.Time, topic string) []string {
	at := minutes(peak)
	var lines []string
	for _, from := range []int{70, 65, 60} {
		lines = append(lines, fmt.Sprintf("Passed over: the 20 min from %s, because %s[0] starts it with a record stamped %s, and the next older one is stamped %s: "+
			"the search can't see that partition's traffic between the two.", at(from), topic, at(70), stamp(peak.Add(40*time.Minute+time.Second))))
	}
	return lines
}

// Every line about the window is worked out by hand from the planted traffic. The clock stands still at
// the time that the peak is counted from: a slow lab changes nothing.
func TestLiveInitFindsThePlantedPeak(t *testing.T) {
	for _, v := range []string{"UNDERSTUDY_IT_BOOTSTRAP", "UNDERSTUDY_IT_SASL_BOOTSTRAP", "UNDERSTUDY_IT_SASL_CA", "UNDERSTUDY_IT_SASL_PASSWORD"} {
		if os.Getenv(v) == "" {
			t.Fatalf("%s is not set (integration tests never skip; see make it-aio)", v)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	cl := liveClient(t, connection{bootstrap: boot, protocol: "PLAINTEXT"})
	now := time.Now().UTC()
	peak := now.Truncate(bucket).Add(-2 * time.Hour)
	at := minutes(peak)
	suffix := "-" + strconv.FormatInt(now.UnixNano(), 36)
	a, b, c := "understudy-it-init-a"+suffix, "understudy-it-init-b"+suffix, "understudy-it-init-c"+suffix
	liveTopics(t, ctx, cl, map[string]int32{a: 3, a + "-dst": 3, b: 3, b + "-dst": 3, c: 1, c + "-dst": 1})
	plant(t, ctx, cl, a, 3, peak, false, goesOn)
	plant(t, ctx, cl, b, 3, peak, false, endsWithPeak)
	plant(t, ctx, cl, c, 1, peak, true, oneAhead)

	plaintext := []string{boot, "PLAINTEXT"}
	readable := "Readable until about " + at(7*24*60) + ", when retention reaches its start."
	// One record a second goes to partition 0, so the others of three end with the peak.
	notesOfA := []string{
		"The window is " + at(0) + " to " + at(20) + ": 6,000 records, 5.0/s on average.",
		"It is the busiest 20 min by number of records from " + at(-30) + " to " + at(120) + ".",
		"Its busiest 5 min average 5.0/s. The median 20 min of that range average 1.0/s.",
		readable,
		fmt.Sprintf("%q: 2 partitions have records in this window and none after it. If a transaction marker ends one, a run can't finish it.", a),
	}
	for _, tc := range []struct {
		name    string
		connect []string // the answers to questions 1 to 8
		topic   string
		records int64
		notes   []string
	}{
		{"a peak, then quiet", plaintext, a, 6000, notesOfA},
		{"a log that ends with its peak", plaintext, b, 6000, []string{
			"The window is " + at(0) + " to " + at(20) + ": 6,000 records, 5.0/s on average.",
			"It is the busiest 20 min by number of records from " + at(-30) + " to " + at(120) + ".",
			"Its busiest 5 min average 5.0/s. The median 20 min of that range average under 0.1/s.",
			readable,
			fmt.Sprintf("%q: 3 partitions have records in this window and none after it. If a transaction marker ends one, a run can't finish it.", b),
		}},
		{"a record stamped ahead", plaintext, c, 2400, append([]string{
			"The window is " + at(0) + " to " + at(20) + ": 2,400 records, 2.0/s on average.",
			"It is the busiest 20 min by number of records from " + at(-30) + " to " + at(120) + ", apart from what is passed over below.",
			"Its busiest 5 min average 2.0/s. The median 20 min of that range average 1.0/s.",
			readable,
		}, passedOver(peak, c)...)},
		{"over TLS, with a login", []string{os.Getenv("UNDERSTUDY_IT_SASL_BOOTSTRAP"), "SASL_SSL", "SCRAM-SHA-512", "understudy", "UNDERSTUDY_IT_SASL_PASSWORD",
			os.Getenv("UNDERSTUDY_IT_SASL_CA"), ""}, a, 6000, notesOfA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := liveInit(t, ctx, Options{Now: func() time.Time { return now }}, "UNDERSTUDY_IT_SASL_PASSWORD",
				slices.Concat(tc.connect, []string{labID, "no", "lab", "", tc.topic, tc.topic + "-dst", "1", ":9404", "planted-peak"})...)
			if last := "wrote " + r.path + "; nothing left to do\n"; r.code != 0 || r.errs.Len() > 0 || !strings.HasSuffix(r.out.String(), last) {
				t.Fatalf("exit %d, stdout\n%s\nstderr %q; want 0, %q and nothing on stderr", r.code, r.out, r.errs, last)
			}
			r.found(t, at(0), at(20), tc.notes...)

			from, _ := time.Parse(time.RFC3339, r.config.Source.Window.From)
			to, _ := time.Parse(time.RFC3339, r.config.Source.Window.To)
			rs, _, err := replay.WindowOffsets(ctx, kadm.NewClient(cl), []string{tc.topic}, from, to)
			if err != nil || rs.Offsets() != tc.records {
				t.Errorf("the file's window holds %d records, %v; want %d", rs.Offsets(), err, tc.records)
			}
			var said strings.Builder
			_, err = run.Execute(ctx, run.Options{Config: r.config, ConfigPath: r.path, Version: "test", Out: &said, PreflightOnly: true,
				NTPQuery: func(string) (*ntp.Response, error) { return nil, errors.New("ntp disabled in test") }})
			if strings.Contains(said.String()+message(err), os.Getenv("UNDERSTUDY_IT_SASL_PASSWORD")) {
				t.Fatal("the password is in what preflight says")
			}
			if err != nil {
				t.Errorf("preflight on the file: %v\n%s", err, said.String())
			}
		})
	}
}

// MirrorMaker 2's names on a real cluster: only the topic of an alias that is proven is a likely mirror.
func TestLiveInitNamesMirrors(t *testing.T) {
	boot := os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")
	if boot == "" {
		t.Fatal("UNDERSTUDY_IT_BOOTSTRAP is not set (integration tests never skip; see make it-aio)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	conn := connection{bootstrap: boot, protocol: "PLAINTEXT"}
	suffix := "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	east, pay, iot := "understudy-it-init-east"+suffix, "understudy-it-init-pay"+suffix, "understudy-it-init-iot"+suffix
	topics := map[string]int32{east + ".checkpoints.internal": 1, east + ".orders": 1, pay + ".orders": 1, iot + ".heartbeats": 1, iot + ".temps": 1}
	liveTopics(t, ctx, liveClient(t, conn), topics)

	cluster, err := dial(ctx, conn.cluster(), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.close()
	as := aliases(slices.Collect(maps.Keys(cluster.topics)))
	if !slices.Contains(as, east) || slices.Contains(as, pay) || slices.Contains(as, iot) {
		t.Errorf("the source clusters are %q; want %q among them, and neither %q nor %q", as, east, pay, iot)
	}
	for name := range topics {
		if _, visible := cluster.topics[name]; !visible {
			t.Errorf("%s isn't among the cluster's topics", name)
		}
		want := "not checked for Cluster Linking"
		if name == east+".orders" {
			want = fmt.Sprintf(`a likely mirror of "orders" from %q (MirrorMaker 2)`, east)
		}
		if text, isMirror := label(as, nil, name); text != want || isMirror != (name == east+".orders") {
			t.Errorf("%s is %q (a mirror: %t), want %q", name, text, isMirror, want)
		}
	}
}
