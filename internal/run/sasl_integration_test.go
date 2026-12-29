//go:build integration

// An external test package: it writes the report with report.Write, which imports run.
package run_test

// Against the M1 lab (bash lab/aio/up.sh):  make it-aio
//
// A one-step mirror run with every client on the SASL_SSL listener: preflight's admin
// client, the replay reader, the producer and the observer. Known answer: the step offers
// the window's rate, every record sent is acked and read back, and the lab password
// (a random sentinel per lab) appears in nothing the run printed or wrote.

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"html"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/beevik/ntp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/report"
	"github.com/8BitTacoSupreme/understudy/internal/run"
)

func TestLiveMirrorOverSASLSSL(t *testing.T) {
	for _, v := range []string{"UNDERSTUDY_IT_BOOTSTRAP", "UNDERSTUDY_IT_SASL_BOOTSTRAP", "UNDERSTUDY_IT_SASL_CA", "UNDERSTUDY_IT_SASL_PASSWORD"} {
		if os.Getenv(v) == "" {
			t.Fatalf("%s is not set (integration tests never skip; see make it-aio)", v)
		}
	}
	password := os.Getenv("UNDERSTUDY_IT_SASL_PASSWORD")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	// Test setup goes through the PLAINTEXT listener: Understudy itself never changes a cluster.
	cl, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("UNDERSTUDY_IT_BOOTSTRAP")), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close) // registered first, so it runs after the topic cleanup below
	adm := kadm.NewClient(cl)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	src, dst := "understudy-it-sasl-src-"+suffix, "understudy-it-sasl-dst-"+suffix
	if res, err := adm.CreateTopics(ctx, 3, 1, nil, src, dst); err != nil || res.Error() != nil {
		t.Fatalf("create topics: %v %v", err, res.Error())
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer ccancel()
		if res, err := adm.DeleteTopics(cctx, src, dst); err != nil || res.Error() != nil {
			t.Errorf("cleanup: deleting %s, %s: %v %v", src, dst, err, res.Error())
		}
	})
	// The window: 100 records/s for 5 s, an hour ago.
	const rate, window = 100, 5 * time.Second
	from := time.Now().Add(-time.Hour).Truncate(time.Second)
	for i := 0; i < rate*int(window.Seconds()); i++ {
		cl.Produce(ctx, &kgo.Record{Topic: src, Partition: int32(i % 3), Value: []byte(strconv.Itoa(i)),
			Timestamp: from.Add(time.Duration(i) * time.Second / rate)}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("seed: %v", err)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	body := fmt.Sprintf(`version: 1
name: it-sasl
source:
  mode: mirror
  topics:
    - name: %s
      replayAs: %s
  window:
    from: "%s"
    to: "%s"
clusters:
  lab-sasl:
    bootstrap: ${UNDERSTUDY_IT_SASL_BOOTSTRAP}
    production: false
    security:
      protocol: SASL_SSL
      sasl:
        mechanism: SCRAM-SHA-512
        username: understudy
        passwordEnv: UNDERSTUDY_IT_SASL_PASSWORD
      tls:
        caFile: %s
    metrics:
      prometheus: ["localhost:9404"]
      node: ["localhost:9100"]
    placement:
      observer: same-host
target:
  cluster: lab-sasl
  allowClusterIds: ["MkU3OEVBNTcwNTJENDM2Qk"]
tests:
  keepUp:
    multiples: [1]
    refineSteps: 0
  catchUp:
    enabled: false
  noLoss:
    enabled: false
thresholds:
  p99Ms: 500
`, src, dst, from.Format(time.RFC3339), from.Add(window).Format(time.RFC3339), os.Getenv("UNDERSTUDY_IT_SASL_CA"))
	p := filepath.Join(t.TempDir(), "understudy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p, os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	r, err := run.Execute(ctx, run.Options{Config: cfg, ConfigPath: p, Version: "test", Out: &out,
		NTPQuery: func(string) (*ntp.Response, error) { return nil, errors.New("ntp disabled in test") },
		Timing:   run.Timing{Warmup: 2 * time.Second, Step: 10 * time.Second}})
	if err != nil || r.Status != "complete" || len(r.KeepUp.Steps) != 1 {
		t.Fatalf("run: %v, status %q (%s)\n%s", err, r.Status, r.Reason, out.String())
	}
	s := r.KeepUp.Steps[0]
	t.Logf("1x over SASL_SSL: scheduled %d, sent %d, acked %d, failed %d, read %d, E2E p99 %.1f ms, verdict %s",
		s.Send.Scheduled, s.Send.Sent, s.Send.Acked, s.Send.Failed, s.E2E.Records, s.E2E.E2E.P99, s.Verdict.Status)
	// 1x of 100 records/s. A step counts the whole seconds inside its 10 s window: 9 or 10.
	if s.Send.Scheduled < 9*rate*95/100 || s.Send.Scheduled > 10*rate*105/100 || s.Send.Failed != 0 || s.Send.Acked < s.Send.Scheduled*95/100 {
		t.Errorf("1x sends: scheduled %d, acked %d, failed %d; want 900 to 1000 scheduled, all acked", s.Send.Scheduled, s.Send.Acked, s.Send.Failed)
	}
	if s.E2E.Records < s.Send.Acked*95/100 || s.Verdict.Status != "pass" {
		t.Errorf("the observer read %d of %d acked records; verdict %s", s.E2E.Records, s.Send.Acked, s.Verdict.Status)
	}

	dir := t.TempDir()
	if _, err := report.Write(dir, r); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != len(report.Files) {
		t.Fatalf("wrote %d files, want %d: %v", len(files), len(report.Files), err)
	}
	// The sentinel scan must be able to see: the mechanism is in run.json and tunings.csv, and in the
	// tunings.csv inside the page, which holds its files in base64.
	seen := map[string]bool{}
	scan := func(name string, b []byte) {
		if strings.Contains(string(b), password) {
			t.Errorf("%s contains the SASL password", name)
		}
		seen[name] = strings.Contains(string(b), "SCRAM-SHA-512")
	}
	for _, f := range files {
		b, err := os.ReadFile(filepath.Join(dir, f.Name()))
		if err != nil {
			t.Fatal(err)
		}
		scan(f.Name(), b)
		if f.Name() != "report.html" {
			continue
		}
		for _, d := range regexp.MustCompile(`download="([^"]+)" href="data:[^,"]+;base64,([^"]*)"`).FindAllStringSubmatch(string(b), -1) {
			inside, err := base64.StdEncoding.DecodeString(html.UnescapeString(d[2]))
			if err != nil {
				t.Errorf("%s inside the page: %v", d[1], err)
			}
			scan("the page's "+d[1], inside)
		}
	}
	for _, name := range []string{"run.json", "tunings.csv", "the page's tunings.csv"} {
		if !seen[name] {
			t.Errorf("SCRAM-SHA-512 not found in %s: the scan read nothing useful there", name)
		}
	}
	if strings.Contains(out.String(), password) {
		t.Errorf("the run's output contains the SASL password")
	}
}
