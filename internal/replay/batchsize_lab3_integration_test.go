//go:build integration

package replay

// batchSize against franz-go's own refusal, on the 3-broker lab (make it-lab3).

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// Every value size around a batchBytes of 4,096, with a key, without and with two headers, after
// others on one client, and every seventh size as a client's first record, when it doesn't know
// the produce version yet. None that franz-go refuses gets past batchSize: that one would be
// reported as the cluster's produce error. At most 3 bytes are given away: see batchHeader.
func TestLab3BatchSizeIsFranzGosLimit(t *testing.T) {
	if os.Getenv("UNDERSTUDY_IT_LAB3") == "" {
		t.Skip("UNDERSTUDY_IT_LAB3 is not set: this runs under make it-lab3")
	}
	boot := strings.Split(liveBootstrap(t), ",")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	admin, err := kgo.NewClient(kgo.SeedBrokers(boot...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close) // registered before the topic's delete, so it runs after it
	topic := "understudy-it-batchsize-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	liveTopic(t, ctx, admin, topic, 1, 3)

	idempotent, linger, limit := true, 0, 4096
	p := config.Producer{Acks: "all", Idempotent: &idempotent, Compression: "none", LingerMs: &linger, BatchBytes: &limit}
	client := func() *kgo.Client {
		cl, err := kgo.NewClient(append(producerOpts(p), kgo.SeedBrokers(boot...))...)
		if err != nil {
			t.Fatal(err)
		}
		return cl
	}
	record := func(n int, headers bool) *kgo.Record {
		r := &kgo.Record{Topic: topic, Key: []byte("key"), Value: make([]byte, n)}
		if headers {
			r.Headers = []kgo.RecordHeader{{Key: "a", Value: []byte("bc")}, {Key: strings.Repeat("h", 70), Value: make([]byte, 130)}}
		}
		return r
	}
	var taken, refused int
	// send produces one record alone in its batch, at most 1 MB/s, and checks batchSize's word on it.
	send := func(cl *kgo.Client, n int, headers bool) {
		r := record(n, headers)
		size := batchSize(r)
		err := cl.ProduceSync(ctx, r).FirstErr()
		time.Sleep(5 * time.Millisecond)
		switch {
		case err == nil:
			taken++
			if size > int64(limit)+3 {
				t.Errorf("value of %d B, headers %v: franz-go took it, batchSize says %d of %d", n, headers, size, limit)
			}
		// A broker's refusal has compressed_bytes too; franz-go's own has only the uncompressed.
		case !errors.Is(err, kerr.MessageTooLarge) || strings.Contains(err.Error(), ", compressed_bytes="):
			t.Fatalf("value of %d B, headers %v: %v", n, headers, err)
		default:
			refused++
			if size <= int64(limit) {
				t.Errorf("value of %d B, headers %v: franz-go refused it, batchSize says %d of %d", n, headers, size, limit)
			}
		}
	}
	for _, headers := range []bool{false, true} {
		cl := client()
		send(cl, 1, headers) // after this the client knows the produce version
		for n := 3_700; n <= 4_200; n++ {
			send(cl, n, headers)
		}
		cl.Close()
		for n := 3_700; n <= 4_200; n += 7 {
			first := client()
			send(first, n, headers)
			first.Close()
		}
	}
	if taken == 0 || refused == 0 {
		t.Errorf("%d taken and %d refused: the sizes don't straddle the limit", taken, refused)
	}
	t.Logf("%d taken, %d refused by franz-go", taken, refused)
}
