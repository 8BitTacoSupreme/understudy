package consume

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// A replay's observer reads 8 x batchBytes from a partition at a time: 1 MiB up to the default
// batchBytes, and never over franz-go's 50 MiB for a whole fetch, whatever the config says.
func TestMaxPartitionBytes(t *testing.T) {
	for _, c := range []struct {
		batchBytes int
		want       int32
	}{
		{1_024, 1_048_576},
		{131_071, 1_048_576},
		{131_072, 1_048_576},
		{131_073, 1_048_584},
		{200_000, 1_600_000},
		{1_100_000, 8_800_000},
		{6_553_600, 52_428_800},
		{6_553_601, 52_428_800},
		{33_554_432, 52_428_800},
		{2_000_000_000, 52_428_800}, // 8 x this doesn't fit an int32
	} {
		if got := maxPartitionBytes(c.batchBytes); got != c.want {
			t.Errorf("batchBytes %d: %d, want %d", c.batchBytes, got, c.want)
		}
	}
}

// limitHook keeps the fetch limit of the client it is given to, before that client does anything.
type limitHook struct{ limit any }

func (h *limitHook) OnNewClient(cl *kgo.Client) { h.limit = cl.OptValue(kgo.FetchMaxPartitionBytes) }

// The client's own limit, not what the code says of it. Observe mode keeps franz-go's 1 MiB:
// another program produces there, and its batches aren't known. No client here can reach a network.
func TestFetchLimitOfEachMode(t *testing.T) {
	done, cancel := context.WithCancel(context.Background())
	cancel()
	runFrom := func(batchBytes int) func([]kgo.Opt) error {
		return func(conn []kgo.Opt) error {
			return RunFrom(done, conn, map[string]map[int32]int64{"bench.payments": {0: 0}}, batchBytes, NewObserver())
		}
	}
	for _, c := range []struct {
		name string
		run  func(conn []kgo.Opt) error
		want int32
	}{
		{"replay, batchBytes 1024", runFrom(1_024), 1 << 20},
		{"replay, the default batchBytes", runFrom(131_072), 1 << 20},
		{"replay, batchBytes 1100000", runFrom(1_100_000), 8_800_000},
		{"replay, batchBytes 33554432", runFrom(33_554_432), 52_428_800},
		{"observe", func(conn []kgo.Opt) error { return Run(done, conn, []string{"payments"}, NewObserver()) }, 1 << 20},
	} {
		h := &limitHook{}
		conn := []kgo.Opt{kgo.WithHooks(h), kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("this test has no network")
		})}
		if err := c.run(conn); err != nil {
			t.Errorf("%s: %v, want nil once the context has ended", c.name, err)
		}
		if h.limit != c.want {
			t.Errorf("%s: a fetch takes at most %v bytes of a partition, want %d", c.name, h.limit, c.want)
		}
	}
}
