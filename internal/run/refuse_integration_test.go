//go:build integration

package run

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// refuser stands between Understudy's producer and the brokers, and answers for one topic as a broker does
// that is short of in-sync replicas: it takes the topic's batches out of each produce request, sends the rest
// on, and adds NOT_ENOUGH_REPLICAS for them to the response. The producer tries again, as it does with a real
// one. Once the refusal is over, the topic's batches go through. The cluster itself isn't touched.
type refuser struct {
	topic string
	id    [16]byte      // the topic's: from produce version 13 on a request has it in place of the name
	hold  time.Duration // how long it refuses, from the first produce request on; below 0: always

	mu      sync.Mutex
	until   time.Time // zero before the first produce request
	refused int       // batches, each time they were sent
}

// refuses reports whether the topic's batches are held back now. The first call starts the clock.
func (r *refuser) refuses() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if r.until.IsZero() {
		r.until = now.Add(r.hold)
	}
	return r.hold < 0 || now.Before(r.until)
}

// batches is how many batches were refused so far.
func (r *refuser) batches() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refused
}

// dial is the producer's kgo.Dialer: a connection to host with r in the middle of it.
func (r *refuser) dial(ctx context.Context, network, host string) (net.Conn, error) {
	broker, err := (&net.Dialer{}).DialContext(ctx, network, host)
	if err != nil {
		return nil, err
	}
	client, inside := net.Pipe()
	c := &refusedConn{r: r, cuts: map[int32]cut{}}
	pass := func(from, to net.Conn, edit func([]byte) ([]byte, error)) {
		defer broker.Close()
		defer inside.Close()
		for {
			f, err := readFrame(from)
			if err == nil {
				f, err = edit(f)
			}
			if err == nil {
				err = writeFrame(to, f)
			}
			if err != nil {
				return // the producer sees a closed connection
			}
		}
	}
	go pass(inside, broker, c.request)
	go pass(broker, inside, c.response)
	return client, nil
}

// refusedConn is one connection of the producer's through r.
type refusedConn struct {
	r    *refuser
	mu   sync.Mutex
	cuts map[int32]cut // by correlation ID
}

// cut is what was taken out of one produce request.
type cut struct {
	version    int16
	partitions []int32
}

// request is the frame f without the batches that r refuses.
func (c *refusedConn) request(f []byte) ([]byte, error) {
	key, version, id := binary.BigEndian.Uint16(f), int16(binary.BigEndian.Uint16(f[2:])), int32(binary.BigEndian.Uint32(f[4:]))
	if key != 0 || !c.r.refuses() { // 0 is Produce
		return f, nil
	}
	req := &kmsg.ProduceRequest{Version: version}
	header := 8 + 2 + int(max(0, int16(binary.BigEndian.Uint16(f[8:])))) // the client ID is a nullable string
	if req.IsFlexible() {
		header++ // no tags
	}
	if err := req.ReadFrom(f[header:]); err != nil {
		return nil, err
	}
	var keep []kmsg.ProduceRequestTopic
	var refused []int32
	for _, t := range req.Topics {
		if t.Topic != c.r.topic && t.TopicID != c.r.id {
			keep = append(keep, t)
			continue
		}
		for _, p := range t.Partitions {
			refused = append(refused, p.Partition)
		}
	}
	if len(refused) == 0 {
		return f, nil
	}
	c.mu.Lock()
	c.cuts[id] = cut{version, refused}
	c.mu.Unlock()
	c.r.mu.Lock()
	c.r.refused += len(refused)
	c.r.mu.Unlock()
	req.Topics = keep
	return req.AppendTo(f[:header:header]), nil
}

// response is the frame f with an answer for the batches that its request lost.
func (c *refusedConn) response(f []byte) ([]byte, error) {
	id := int32(binary.BigEndian.Uint32(f))
	c.mu.Lock()
	lost, ok := c.cuts[id]
	delete(c.cuts, id)
	c.mu.Unlock()
	if !ok {
		return f, nil
	}
	resp := &kmsg.ProduceResponse{Version: lost.version}
	header := 4
	if resp.IsFlexible() {
		header++ // no tags
	}
	if err := resp.ReadFrom(f[header:]); err != nil {
		return nil, err
	}
	t := kmsg.NewProduceResponseTopic()
	t.Topic, t.TopicID = c.r.topic, c.r.id
	for _, p := range lost.partitions {
		answer := kmsg.NewProduceResponseTopicPartition()
		answer.Partition, answer.ErrorCode, answer.BaseOffset = p, kerr.NotEnoughReplicas.Code, -1
		t.Partitions = append(t.Partitions, answer)
	}
	resp.Topics = append(resp.Topics, t)
	return resp.AppendTo(f[:header:header]), nil
}

// readFrame reads one request or response, without its length.
func readFrame(r io.Reader) ([]byte, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, err
	}
	f := make([]byte, binary.BigEndian.Uint32(n[:]))
	_, err := io.ReadFull(r, f)
	return f, err
}

func writeFrame(w io.Writer, f []byte) error {
	_, err := w.Write(append(binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(f)), uint32(len(f))), f...))
	return err
}
