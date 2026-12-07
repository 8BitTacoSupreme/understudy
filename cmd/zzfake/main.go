// zzfake: an in-memory Kafka stand-in for measuring a client's ceiling. Two clusters in
// one process: "src" serves a canned window (read-only, zstd batches with spread
// timestamps), "dst" stores what is produced (ring per partition) and serves it back to
// fetches. Nothing is validated, nothing touches disk; acks are immediate. It exists only
// to be a sink and a source that are not the bottleneck.
package main

import (
	"bufio"
	"encoding/binary"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type batch struct {
	base, last int64
	maxTS      int64
	b          []byte
}

type plog struct {
	mu      sync.Mutex
	batches []batch // [head:] are live
	head    int
	start   int64 // log start offset
	end     int64 // next offset
	bytes   int64 // live bytes
}

type cluster struct {
	id      string
	ports   []int
	topics  map[string][]*plog
	ringCap int64 // per-partition byte cap; 0 = never evict (source)
	notify  chan struct{}
	nmu     sync.Mutex
	inB     atomic.Int64 // produced wire bytes
	outB    atomic.Int64 // fetched wire bytes
	inRecs  atomic.Int64
}

func (c *cluster) wake() {
	c.nmu.Lock()
	close(c.notify)
	c.notify = make(chan struct{})
	c.nmu.Unlock()
}

func (c *cluster) waiter() <-chan struct{} {
	c.nmu.Lock()
	defer c.nmu.Unlock()
	return c.notify
}

func (c *cluster) leader(p int32) int32 { return p % int32(len(c.ports)) }

// ---- canned source -----------------------------------------------------------------

func payload(kind string, r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	switch kind {
	case "random":
		for i := range b {
			b[i] = byte(r.Uint32())
		}
	default: // "json": an event-ish document; repeated field names, random values
		var sb strings.Builder
		for sb.Len() < n {
			fmt.Fprintf(&sb, `{"id":"%016x","acct":%d,"amt":%d.%02d,"ccy":"USD","ts":%d,"st":"%s"},`,
				r.Uint64(), r.IntN(1000000), r.IntN(100000), r.IntN(100), 1700000000000+r.Int64N(1e9),
				[]string{"OK", "PENDING", "REJECTED"}[r.IntN(3)])
		}
		copy(b, sb.String())
	}
	return b
}

func encodeBatch(base int64, ts []int64, keys, vals [][]byte, enc *zstd.Encoder) batch {
	var recs []byte
	for i := range keys {
		r := kmsg.Record{TimestampDelta64: ts[i] - ts[0], OffsetDelta: int32(i), Key: keys[i], Value: vals[i]}
		tmp := r.AppendTo(nil)
		r.Length = int32(len(tmp) - 1) // Length 0 encodes as one varint byte
		recs = r.AppendTo(recs)
	}
	comp := enc.EncodeAll(recs, nil)
	rb := kmsg.RecordBatch{
		FirstOffset: base, Magic: 2, Attributes: 4, LastOffsetDelta: int32(len(keys) - 1),
		FirstTimestamp: ts[0], MaxTimestamp: ts[len(ts)-1], ProducerID: -1, ProducerEpoch: -1,
		FirstSequence: -1, NumRecords: int32(len(keys)), Records: comp,
	}
	b := rb.AppendTo(nil)
	binary.BigEndian.PutUint32(b[8:12], uint32(len(b)-12))
	binary.BigEndian.PutUint32(b[17:21], crc32.Checksum(b[21:], castagnoli))
	return batch{base: base, last: base + int64(len(keys)) - 1, maxTS: ts[len(ts)-1], b: b}
}

// fillSource writes windowSec seconds of traffic at mbps (key+value MB/s, whole topic),
// starting at fromMs, into every partition, in batches of about batchBytes uncompressed.
func fillSource(ps []*plog, kind string, fromMs int64, windowSec, mbps float64, keyB, valB, batchBytes int, seed uint64) (recs int64, raw int64, wire int64) {
	enc, _ := zstd.NewWriter(nil)
	perPart := int(mbps * 1e6 * windowSec / float64(keyB+valB) / float64(len(ps)))
	perBatch := max(1, batchBytes/(keyB+valB))
	spacing := windowSec * 1000 / float64(perPart) // ms between records in a partition
	for pi, pl := range ps {
		r := rand.New(rand.NewPCG(seed, uint64(pi)))
		for i := 0; i < perPart; i += perBatch {
			n := min(perBatch, perPart-i)
			ts := make([]int64, n)
			keys := make([][]byte, n)
			vals := make([][]byte, n)
			for k := range n {
				ts[k] = fromMs + int64(float64(i+k)*spacing)
				keys[k] = []byte(fmt.Sprintf("acct-%010d", r.IntN(1e9)))[:keyB]
				vals[k] = payload(kind, r, valB)
			}
			bt := encodeBatch(int64(i), ts, keys, vals, enc)
			pl.batches = append(pl.batches, bt)
			pl.end = bt.last + 1
			wire += int64(len(bt.b))
		}
		recs += int64(perPart)
	}
	return recs, recs * int64(keyB+valB), wire
}

// ---- request handling --------------------------------------------------------------

var supported = map[int16][2]int16{
	0:  {3, 9},  // Produce (v10+ adds fields we don't need)
	1:  {4, 12}, // Fetch (v13+ uses topic IDs)
	2:  {1, 6},  // ListOffsets
	3:  {1, 9},  // Metadata (v10+ topic IDs)
	18: {0, 3},  // ApiVersions
	22: {0, 4},  // InitProducerID
}

func (c *cluster) serve(nodeID int32, ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go c.conn(nodeID, conn)
	}
}

func (c *cluster) conn(nodeID int32, conn net.Conn) {
	defer conn.Close()
	rd := bufio.NewReaderSize(conn, 1<<20)
	wr := bufio.NewWriterSize(conn, 1<<20)
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(rd, hdr[:]); err != nil {
			return
		}
		buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(rd, buf); err != nil {
			return
		}
		key := int16(binary.BigEndian.Uint16(buf[0:2]))
		ver := int16(binary.BigEndian.Uint16(buf[2:4]))
		corr := binary.BigEndian.Uint32(buf[4:8])
		off := 10
		if cl := int16(binary.BigEndian.Uint16(buf[8:10])); cl > 0 {
			off += int(cl)
		}
		req := kmsg.RequestForKey(key)
		if req == nil {
			log.Printf("node %d: unknown api key %d", nodeID, key)
			return
		}
		req.SetVersion(ver)
		if req.IsFlexible() {
			off = skipTags(buf, off)
		}
		if err := req.ReadFrom(buf[off:]); err != nil {
			log.Printf("node %d: decode key %d v%d: %v", nodeID, key, ver, err)
			return
		}
		resp := c.handle(nodeID, req)
		if resp == nil {
			log.Printf("node %d: unhandled api key %d v%d", nodeID, key, ver)
			return
		}
		out := make([]byte, 8, 64)
		binary.BigEndian.PutUint32(out[4:8], corr)
		if resp.IsFlexible() && key != 18 {
			out = append(out, 0)
		}
		out = resp.AppendTo(out)
		binary.BigEndian.PutUint32(out[0:4], uint32(len(out)-4))
		if _, err := wr.Write(out); err != nil {
			return
		}
		if rd.Buffered() == 0 {
			if err := wr.Flush(); err != nil {
				return
			}
		}
	}
}

func skipTags(b []byte, off int) int {
	n, w := binary.Uvarint(b[off:])
	off += w
	for range n {
		_, w = binary.Uvarint(b[off:])
		off += w
		sz, w2 := binary.Uvarint(b[off:])
		off += w2 + int(sz)
	}
	return off
}

func (c *cluster) handle(nodeID int32, req kmsg.Request) kmsg.Response {
	switch r := req.(type) {
	case *kmsg.ApiVersionsRequest:
		resp := kmsg.NewPtrApiVersionsResponse()
		resp.SetVersion(r.Version)
		keys := make([]int16, 0, len(supported))
		for k := range supported {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		for _, k := range keys {
			v := supported[k]
			ak := kmsg.NewApiVersionsResponseApiKey()
			ak.ApiKey, ak.MinVersion, ak.MaxVersion = k, v[0], v[1]
			resp.ApiKeys = append(resp.ApiKeys, ak)
		}
		return resp
	case *kmsg.MetadataRequest:
		resp := kmsg.NewPtrMetadataResponse()
		resp.SetVersion(r.Version)
		for i, p := range c.ports {
			b := kmsg.NewMetadataResponseBroker()
			b.NodeID, b.Host, b.Port = int32(i), "127.0.0.1", int32(p)
			resp.Brokers = append(resp.Brokers, b)
		}
		id := c.id
		resp.ClusterID = &id
		resp.ControllerID = 0
		var names []string
		if r.Topics == nil {
			for t := range c.topics {
				names = append(names, t)
			}
		} else {
			for _, t := range r.Topics {
				names = append(names, *t.Topic)
			}
		}
		for _, name := range names {
			t := kmsg.NewMetadataResponseTopic()
			n := name
			t.Topic = &n
			ps, ok := c.topics[name]
			if !ok {
				t.ErrorCode = 3
			}
			for p := range ps {
				mp := kmsg.NewMetadataResponseTopicPartition()
				mp.Partition, mp.Leader, mp.LeaderEpoch = int32(p), c.leader(int32(p)), 0
				mp.Replicas, mp.ISR = []int32{mp.Leader}, []int32{mp.Leader}
				t.Partitions = append(t.Partitions, mp)
			}
			resp.Topics = append(resp.Topics, t)
		}
		return resp
	case *kmsg.InitProducerIDRequest:
		resp := kmsg.NewPtrInitProducerIDResponse()
		resp.SetVersion(r.Version)
		resp.ProducerID, resp.ProducerEpoch = rand.Int64N(1<<40), 0
		return resp
	case *kmsg.ListOffsetsRequest:
		resp := kmsg.NewPtrListOffsetsResponse()
		resp.SetVersion(r.Version)
		for _, t := range r.Topics {
			rt := kmsg.NewListOffsetsResponseTopic()
			rt.Topic = t.Topic
			for _, p := range t.Partitions {
				rp := kmsg.NewListOffsetsResponseTopicPartition()
				rp.Partition = p.Partition
				ps := c.topics[t.Topic]
				if int(p.Partition) >= len(ps) {
					rp.ErrorCode = 3
				} else {
					pl := ps[p.Partition]
					pl.mu.Lock()
					switch p.Timestamp {
					case -2:
						rp.Offset = pl.start
					default: // latest, and (unused here) timestamps
						rp.Offset = pl.end
					}
					pl.mu.Unlock()
					rp.Timestamp = -1
				}
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp
	case *kmsg.ProduceRequest:
		resp := kmsg.NewPtrProduceResponse()
		resp.SetVersion(r.Version)
		for _, t := range r.Topics {
			rt := kmsg.NewProduceResponseTopic()
			rt.Topic = t.Topic
			for _, p := range t.Partitions {
				rp := kmsg.NewProduceResponseTopicPartition()
				rp.Partition = p.Partition
				ps := c.topics[t.Topic]
				if int(p.Partition) >= len(ps) {
					rp.ErrorCode = 3
				} else {
					rp.BaseOffset, rp.LogStartOffset = c.append(ps[p.Partition], p.Records)
				}
				rp.LogAppendTime = -1
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		c.wake()
		return resp
	case *kmsg.FetchRequest:
		return c.fetch(r)
	}
	return nil
}

// append assigns offsets to the batches in recs (patching baseOffset, which the CRC
// doesn't cover) and keeps them, evicting the oldest past ringCap.
func (c *cluster) append(pl *plog, recs []byte) (base, start int64) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	base = pl.end
	for len(recs) >= 61 {
		n := 12 + int(binary.BigEndian.Uint32(recs[8:12]))
		b := recs[:n]
		recs = recs[n:]
		lod := int64(binary.BigEndian.Uint32(b[23:27]))
		maxTS := int64(binary.BigEndian.Uint64(b[35:43]))
		binary.BigEndian.PutUint64(b[0:8], uint64(pl.end))
		pl.batches = append(pl.batches, batch{base: pl.end, last: pl.end + lod, maxTS: maxTS, b: b})
		pl.end += lod + 1
		pl.bytes += int64(n)
		c.inB.Add(int64(n))
		c.inRecs.Add(lod + 1)
	}
	for c.ringCap > 0 && pl.bytes > c.ringCap && pl.head < len(pl.batches)-1 {
		pl.bytes -= int64(len(pl.batches[pl.head].b))
		pl.batches[pl.head] = batch{}
		pl.head++
		pl.start = pl.batches[pl.head].base
	}
	if pl.head > 4096 && pl.head > len(pl.batches)/2 {
		pl.batches = append([]batch(nil), pl.batches[pl.head:]...)
		pl.head = 0
	}
	return base, pl.start
}

func (c *cluster) fetch(r *kmsg.FetchRequest) kmsg.Response {
	deadline := time.Now().Add(time.Duration(r.MaxWaitMillis) * time.Millisecond)
	for {
		w := c.waiter()
		resp, got := c.fetchOnce(r)
		if got >= int(r.MinBytes) || got > 0 || !time.Now().Before(deadline) {
			return resp
		}
		t := time.NewTimer(time.Until(deadline))
		select {
		case <-w:
		case <-t.C:
		}
		t.Stop()
	}
}

func (c *cluster) fetchOnce(r *kmsg.FetchRequest) (*kmsg.FetchResponse, int) {
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(r.Version)
	total := 0
	maxBytes := int(r.MaxBytes)
	if maxBytes <= 0 {
		maxBytes = 50 << 20
	}
	for _, t := range r.Topics {
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic = t.Topic
		ps := c.topics[t.Topic]
		for _, p := range t.Partitions {
			rp := kmsg.NewFetchResponseTopicPartition()
			rp.Partition = p.Partition
			if int(p.Partition) >= len(ps) {
				rp.ErrorCode = 3
				rt.Partitions = append(rt.Partitions, rp)
				continue
			}
			pl := ps[p.Partition]
			pl.mu.Lock()
			rp.HighWatermark, rp.LastStableOffset, rp.LogStartOffset = pl.end, pl.end, pl.start
			switch {
			case p.FetchOffset < pl.start || p.FetchOffset > pl.end:
				rp.ErrorCode = 1 // OFFSET_OUT_OF_RANGE
			case p.FetchOffset < pl.end && total < maxBytes:
				live := pl.batches[pl.head:]
				i := sort.Search(len(live), func(i int) bool { return live[i].last >= p.FetchOffset })
				var out []byte
				for ; i < len(live); i++ {
					if len(out) > 0 && (len(out)+len(live[i].b) > int(p.PartitionMaxBytes) || total+len(out)+len(live[i].b) > maxBytes) {
						break
					}
					out = append(out, live[i].b...)
				}
				rp.RecordBatches = out
				total += len(out)
			}
			pl.mu.Unlock()
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	c.outB.Add(int64(total))
	return resp, total
}

// ---- main --------------------------------------------------------------------------

func listen(c *cluster) {
	for i, p := range c.ports {
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		if err != nil {
			log.Fatal(err)
		}
		go c.serve(int32(i), ln)
	}
}

func cpuSec() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
}

func main() {
	srcPort := flag.Int("src-port", 19091, "first source broker port")
	dstPort := flag.Int("dst-port", 19191, "first target broker port")
	parts := flag.Int("partitions", 12, "partitions per topic")
	pairs := flag.Int("pairs", 1, "topic pairs: src,dst then src2,dst2 ...")
	kind := flag.String("payload", "json", "json or random")
	windowSec := flag.Float64("window-sec", 10, "recorded window length")
	mbps := flag.Float64("window-mbps", 20, "recorded rate, key+value MB/s per source topic")
	valB := flag.Int("value-bytes", 1024, "value size")
	keyB := flag.Int("key-bytes", 16, "key size")
	fromMs := flag.Int64("from-ms", 1764979200000, "window start, ms")
	ringMB := flag.Int64("ring-mb", 256, "target bytes kept per partition")
	brokers := flag.Int("brokers", 3, "brokers per cluster")
	flag.Parse()

	mk := func(id string, first int, ring int64) *cluster {
		ports := make([]int, *brokers)
		for i := range ports {
			ports[i] = first + i
		}
		return &cluster{id: id, ports: ports, topics: map[string][]*plog{}, ringCap: ring, notify: make(chan struct{})}
	}
	src, dst := mk("zzfake-src", *srcPort, 0), mk("zzfake-dst", *dstPort, *ringMB<<20)
	for i := 0; i < *pairs; i++ {
		sfx := ""
		if i > 0 {
			sfx = fmt.Sprint(i + 1)
		}
		sp, dp := make([]*plog, *parts), make([]*plog, *parts)
		for p := range sp {
			sp[p], dp[p] = &plog{}, &plog{}
		}
		recs, raw, wire := fillSource(sp, *kind, *fromMs, *windowSec, *mbps, *keyB, *valB, 131072, uint64(i+1))
		src.topics["src"+sfx], dst.topics["dst"+sfx] = sp, dp
		log.Printf("source topic src%s: %d partitions, %d records, %.1f MB raw, %.1f MB on the wire (zstd %.2fx)",
			sfx, *parts, recs, float64(raw)/1e6, float64(wire)/1e6, float64(raw)/float64(wire))
	}
	listen(src)
	listen(dst)
	fmt.Fprintf(os.Stderr, "READY src=127.0.0.1:%d dst=127.0.0.1:%d\n", *srcPort, *dstPort)
	lastCPU, lastT := cpuSec(), time.Now()
	var lastIn, lastOut, lastRecs, lastSrcOut int64
	for range time.Tick(time.Second) {
		cpu, now := cpuSec(), time.Now()
		in, out, recs, sout := dst.inB.Load(), dst.outB.Load(), dst.inRecs.Load(), src.outB.Load()
		dt := now.Sub(lastT).Seconds()
		if in != lastIn || sout != lastSrcOut {
			log.Printf("fake: cpu %.2f cores | dst produce %.1f MB/s wire, %.0f rec/s | dst fetch %.1f MB/s | src fetch %.1f MB/s",
				(cpu-lastCPU)/dt, float64(in-lastIn)/dt/1e6, float64(recs-lastRecs)/dt, float64(out-lastOut)/dt/1e6, float64(sout-lastSrcOut)/dt/1e6)
		}
		lastCPU, lastT, lastIn, lastOut, lastRecs, lastSrcOut = cpu, now, in, out, recs, sout
	}
}
