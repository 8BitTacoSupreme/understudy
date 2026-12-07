package replay

// Generator-ceiling harness (opt-in: set ZZ_SRC, or ZZ_DST for the producer-only test):
// drives Understudy's real replay path (reader -> per-partition senders ->
// Producer -> franz-go) plus the keyed observer and joiner, against zzfake, one step per
// multiple, and prints what each step sent against what it scheduled.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/consume"
)

func zzEnv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func zzCPU() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
}

func TestZZCeiling(t *testing.T) {
	if os.Getenv("ZZ_SRC") == "" {
		t.Skip("scratch ceiling harness: set ZZ_SRC")
	}
	ctx := context.Background()
	srcConn := []kgo.Opt{kgo.SeedBrokers(os.Getenv("ZZ_SRC"))}
	dstConn := []kgo.Opt{kgo.SeedBrokers(zzEnv("ZZ_DST", "127.0.0.1:19191"))}
	srcTopic, dstTopic := zzEnv("ZZ_SRC_TOPIC", "src"), zzEnv("ZZ_DST_TOPIC", "dst")
	parts, _ := strconv.Atoi(zzEnv("ZZ_PARTITIONS", "12"))
	windowSec, _ := strconv.ParseFloat(zzEnv("ZZ_WINDOW_SEC", "10"), 64)
	windowMBps, _ := strconv.ParseFloat(zzEnv("ZZ_WINDOW_MBPS", "20"), 64)
	fromMs, _ := strconv.ParseInt(zzEnv("ZZ_FROM_MS", "1764979200000"), 10, 64)
	stepSec, _ := strconv.Atoi(zzEnv("ZZ_STEP_SEC", "20"))
	warmSec, _ := strconv.Atoi(zzEnv("ZZ_WARM_SEC", "5"))
	var multiples []float64
	for _, s := range strings.Split(zzEnv("ZZ_MULTIPLES", "5,10,25"), ",") {
		m, err := strconv.ParseFloat(s, 64)
		if err != nil {
			t.Fatal(err)
		}
		multiples = append(multiples, m)
	}

	// The target cluster's ID, as Guard would have approved it.
	adm, err := kgo.NewClient(dstConn...)
	if err != nil {
		t.Fatal(err)
	}
	md, err := kadm.NewClient(adm).BrokerMetadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ends, err := kadm.NewClient(adm).ListEndOffsets(ctx, dstTopic)
	adm.Close()
	if err != nil {
		t.Fatal(err)
	}
	start := map[string]map[int32]int64{dstTopic: {}}
	ends.Each(func(o kadm.ListedOffset) { start[o.Topic][o.Partition] = o.Offset })

	// Source ranges: the whole canned window, read through ListEndOffsets like the real one.
	sadm, err := kgo.NewClient(srcConn...)
	if err != nil {
		t.Fatal(err)
	}
	sends, err := kadm.NewClient(sadm).ListEndOffsets(ctx, srcTopic)
	sadm.Close()
	if err != nil {
		t.Fatal(err)
	}
	ranges := Ranges{srcTopic: {}}
	sends.Each(func(o kadm.ListedOffset) { ranges[srcTopic][o.Partition] = Range{Start: 0, End: o.Offset} })

	a := &Approved{clusterID: md.Cluster, routes: []Route{{Source: srcTopic, Target: dstTopic,
		SourcePartitions: parts, TargetPartitions: parts, KeepPartition: true}}}

	var j *Joiner
	obs := consume.NewKeyedObserver(func(tp string, p int32, off int64, at time.Time) { j.Read(tp, p, off, at) })
	j = NewJoiner(obs.RecordE2E)
	octx, stopObs := context.WithCancel(ctx)
	obsDone := make(chan error, 1)
	go func() { obsDone <- consume.RunFrom(octx, dstConn, start, obs) }()

	idem, linger, batch := true, 5, 131072
	tgt := config.Target{Producer: config.Producer{Acks: zzEnv("ZZ_ACKS", "all"), Idempotent: &idem,
		Compression: zzEnv("ZZ_COMPRESSION", "zstd"), LingerMs: &linger, BatchBytes: &batch}, Timestamps: "send"}
	stats := NewStats()
	prod, err := NewProducer(ctx, dstConn, a, tgt, j, stats)
	if err != nil {
		t.Fatal(err)
	}
	rp := &Replayer{Source: srcConn, Ranges: ranges, Routes: a.Routes(),
		Window:   Schedule{From: time.UnixMilli(fromMs), Length: time.Duration(windowSec * float64(time.Second)), Loop: true},
		Producer: prod}

	fmt.Printf("ZZ GOMAXPROCS=%d compression=%s acks=%s window=%gs@%gMB/s partitions=%d step=%ds warm=%ds\n",
		runtime.GOMAXPROCS(0), tgt.Producer.Compression, tgt.Producer.Acks, windowSec, windowMBps, parts, stepSec, warmSec)
	fmt.Printf("ZZ %-6s %8s %9s %9s %7s %10s %10s %8s %8s %8s %6s %6s %s\n", "mult", "want", "sentMBps",
		"sched/s", "sent%", "delayP99", "ackP99", "acked%", "readE2E", "e2eP99", "cores", "kept", "verdict")
	for _, m := range multiples {
		cpu0, t0 := zzCPU(), time.Now()
		if err := rp.Step(ctx, m, time.Duration(stepSec)*time.Second); err != nil {
			t.Fatalf("step %g: %v", m, err)
		}
		// Let the last acks and reads land before reading the window, as the engine does.
		time.Sleep(2 * time.Second)
		j.Sweep(time.Now(), time.Minute)
		cpu1, t1 := zzCPU(), time.Now()
		from, to := t0.Unix()+int64(warmSec), t0.Unix()+int64(stepSec)-1
		w := stats.Window(from, to)
		secs := float64(to - from)
		var e2eN int64
		var e2eP99 float64
		var hs []consume.Second
		for _, s := range obs.Seconds() {
			if s.Unix >= from && s.Unix < to {
				hs = append(hs, s)
				e2eN += s.Records
			}
		}
		if sum := consume.Summarize(hs, from, to); sum.E2E.OK {
			e2eP99 = sum.E2E.P99
		}
		sentOK := float64(w.Sent) >= 0.99*float64(w.Scheduled) && w.Delay.P99 <= 1000
		landed := float64(w.Acked) >= 0.99*float64(w.Scheduled)
		verdict := "kept-schedule"
		if !sentOK {
			verdict = "FELL-BEHIND"
		} else if !landed {
			verdict = "acks-short"
		}
		fmt.Printf("ZZ %-6g %8.0f %9.1f %9.0f %6.1f%% %8.1fms %8.1fms %7.1f%% %8.0f %6.1fms %6.2f %6v %s\n",
			m, m*windowMBps, float64(w.Bytes)/secs/1e6, float64(w.Scheduled)/secs,
			100*float64(w.Sent)/max(1, float64(w.Scheduled)), w.Delay.P99, w.Ack.P99,
			100*float64(w.Acked)/max(1, float64(w.Scheduled)), float64(e2eN)/secs, e2eP99,
			(cpu1-cpu0)/t1.Sub(t0).Seconds(), sentOK, verdict)
		if !sentOK && os.Getenv("ZZ_KEEP_GOING") == "" {
			break
		}
	}
	if err := prod.Close(10 * time.Second); err != nil {
		fmt.Println("ZZ producer close:", err)
	}
	stopObs()
	<-obsDone
	f, mi := j.Totals()
	fmt.Printf("ZZ joiner: foreign %d, missed %d, impossible %d; last produce error: %q\n", f, mi, j.Impossible(), stats.LastError())
}

func zzPayload(r *rand.Rand, n int) []byte {
	var sb strings.Builder
	for sb.Len() < n {
		fmt.Fprintf(&sb, `{"id":"%016x","acct":%d,"amt":%d.%02d,"ccy":"USD","ts":%d,"st":"%s"},`,
			r.Uint64(), r.IntN(1000000), r.IntN(100000), r.IntN(100), 1700000000000+r.Int64N(1e9),
			[]string{"OK", "PENDING", "REJECTED"}[r.IntN(3)])
	}
	return []byte(sb.String()[:n])
}

// TestZZProducerOnly bypasses the reader and the schedule: each partition's goroutine
// hands pre-built records to the real Producer.Send as fast as Send returns, with the
// observer and joiner running, for ZZ_STEP_SEC seconds.
func TestZZProducerOnly(t *testing.T) {
	if os.Getenv("ZZ_DST") == "" {
		t.Skip("scratch: set ZZ_DST")
	}
	ctx := context.Background()
	dstConn := []kgo.Opt{kgo.SeedBrokers(os.Getenv("ZZ_DST"))}
	dstTopic := zzEnv("ZZ_DST_TOPIC", "dst")
	parts, _ := strconv.Atoi(zzEnv("ZZ_PARTITIONS", "12"))
	valB, _ := strconv.Atoi(zzEnv("ZZ_VALUE_BYTES", "4096"))
	stepSec, _ := strconv.Atoi(zzEnv("ZZ_STEP_SEC", "20"))
	warmSec, _ := strconv.Atoi(zzEnv("ZZ_WARM_SEC", "5"))
	adm, err := kgo.NewClient(dstConn...)
	if err != nil {
		t.Fatal(err)
	}
	md, err := kadm.NewClient(adm).BrokerMetadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ends, err := kadm.NewClient(adm).ListEndOffsets(ctx, dstTopic)
	adm.Close()
	if err != nil {
		t.Fatal(err)
	}
	start := map[string]map[int32]int64{dstTopic: {}}
	ends.Each(func(o kadm.ListedOffset) { start[o.Topic][o.Partition] = o.Offset })
	route := Route{Source: "src", Target: dstTopic, SourcePartitions: parts, TargetPartitions: parts, KeepPartition: true}
	a := &Approved{clusterID: md.Cluster, routes: []Route{route}}
	var j *Joiner
	obs := consume.NewKeyedObserver(func(tp string, p int32, off int64, at time.Time) { j.Read(tp, p, off, at) })
	j = NewJoiner(obs.RecordE2E)
	octx, stopObs := context.WithCancel(ctx)
	obsDone := make(chan error, 1)
	go func() { obsDone <- consume.RunFrom(octx, dstConn, start, obs) }()
	idem, linger, batch := true, 5, 131072
	tgt := config.Target{Producer: config.Producer{Acks: "all", Idempotent: &idem,
		Compression: zzEnv("ZZ_COMPRESSION", "zstd"), LingerMs: &linger, BatchBytes: &batch}, Timestamps: "send"}
	stats := NewStats()
	prod, err := NewProducer(ctx, dstConn, a, tgt, j, stats)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	end := t0.Add(time.Duration(stepSec) * time.Second)
	cpu0 := zzCPU()
	done := make(chan struct{})
	for p := 0; p < parts; p++ {
		go func(p int32) {
			defer func() { done <- struct{}{} }()
			r := rand.New(rand.NewPCG(7, uint64(p)))
			pool := make([]*kgo.Record, 256)
			for i := range pool {
				pool[i] = &kgo.Record{Key: []byte(fmt.Sprintf("acct-%010d", r.IntN(1e9))), Value: zzPayload(r, valB), Partition: p}
			}
			for i := 0; time.Now().Before(end); i++ {
				prod.Send(ctx, pool[i%len(pool)], route, time.Now())
			}
		}(int32(p))
	}
	for range parts {
		<-done
	}
	time.Sleep(2 * time.Second)
	cpu1, t1 := zzCPU(), time.Now()
	from, to := t0.Unix()+int64(warmSec), t0.Unix()+int64(stepSec)-1
	w := stats.Window(from, to)
	secs := float64(to - from)
	var read int64
	for _, s := range obs.Seconds() {
		if s.Unix >= from && s.Unix < to {
			read += s.Records
		}
	}
	fmt.Printf("ZZ producer-only GOMAXPROCS=%d compression=%s value=%dB: sent %.1f MB/s, %.0f rec/s, acked %.0f rec/s, ack p99 %.1f ms, observer read %.0f rec/s, cores %.2f\n",
		runtime.GOMAXPROCS(0), tgt.Producer.Compression, valB, float64(w.Bytes)/secs/1e6, float64(w.Sent)/secs,
		float64(w.Acked)/secs, w.Ack.P99, float64(read)/secs, (cpu1-cpu0)/t1.Sub(t0).Seconds())
	if err := prod.Close(10 * time.Second); err != nil {
		fmt.Println("ZZ producer close:", err)
	}
	stopObs()
	<-obsDone
}
