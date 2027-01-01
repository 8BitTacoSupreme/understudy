package run

import (
	"context"
	"errors"
	"maps"
	"net"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
)

// limitHook keeps the fetch limit of the client it is given to, before that client does anything.
type limitHook struct{ limit any }

func (h *limitHook) OnNewClient(cl *kgo.Client) { h.limit = cl.OptValue(kgo.FetchMaxPartitionBytes) }

// The observer of a replay reads by the batchBytes of the run's own producer. That openSession
// calls readBack isn't seen here: it needs a cluster.
func TestObserverReadsByTheRunsBatchBytes(t *testing.T) {
	batchBytes := 1_100_000
	cfg := conditionsConfig(t, "", "[1]")
	cfg.Target.Producer.BatchBytes = &batchBytes
	h := &limitHook{}
	e := &engine{cfg: cfg, conn: []kgo.Opt{kgo.WithHooks(h), kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("this test has no network")
	})}}
	done, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.readBack(done, nil, consume.NewObserver()); err != nil {
		t.Errorf("readBack = %v, want nil once the context has ended", err)
	}
	if h.limit != int32(8_800_000) {
		t.Errorf("a fetch takes at most %v bytes of a partition, want 8800000", h.limit)
	}
}

// run.json says what a replay's observer reads at a time, in mirror and in shadow. Observe mode
// has consume.Settings alone: TestExecuteRecordsWhatTheOutputsState. Preflight fails on the empty
// password variable, before any network.
func TestExecuteRecordsTheReplaysFetchLimit(t *testing.T) {
	t.Setenv("UNDERSTUDY_TEST_UNSET_7", "")
	for _, c := range []struct {
		mode       string
		cfg        *config.Config
		batchBytes int
		limit      string
	}{
		{"mirror", conditionsConfig(t, "", "[1]"), 1_100_000, "8800000"},
		{"shadow", shadowConditionsConfig(t, "", "[1]"), 1_100_000, "8800000"},
		{"mirror", conditionsConfig(t, "", "[1]"), 33_554_432, "52428800"}, // what franz-go would use, not 8 x
	} {
		if c.cfg.Source.Mode != c.mode {
			t.Fatalf("the config's mode is %s, want %s", c.cfg.Source.Mode, c.mode)
		}
		c.cfg.Target.Producer.BatchBytes = &c.batchBytes
		c.cfg.Clusters["lab"].Security = config.Security{Protocol: "SASL_PLAINTEXT",
			SASL: &config.SASL{Mechanism: "PLAIN", Username: "u", PasswordEnv: "UNDERSTUDY_TEST_UNSET_7"}}
		r, err := Execute(context.Background(), Options{Config: c.cfg, ConfigPath: "understudy.yaml"})
		if !errors.Is(err, ErrPreflight) || r == nil {
			t.Fatalf("%s: Execute = %v, %v; want a result and ErrPreflight", c.mode, r, err)
		}
		if !strings.Contains(r.Reason, "UNDERSTUDY_TEST_UNSET_7 is not set") {
			t.Errorf("%s: reason %q; want the unset password variable", c.mode, r.Reason)
		}
		want := maps.Clone(consume.Settings)
		want["fetch.max.partition.bytes"] = c.limit + " (FetchMaxPartitionBytes: 8 x target.producer.batchBytes, at least 1048576 and at most 52428800)"
		if !maps.Equal(r.Observer, want) {
			t.Errorf("%s, batchBytes %d: Observer = %v, want %v", c.mode, c.batchBytes, r.Observer, want)
		}
	}
}
