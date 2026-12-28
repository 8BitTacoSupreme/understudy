package wizard

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

func TestGroupRights(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		may  bool
		want error
	}{
		{"an answer", nil, true, nil},
		{"refused at FindCoordinator", &kadm.ShardErrors{Errs: []kadm.ShardError{{Err: kerr.GroupAuthorizationFailed}}}, false, nil},
		{"refused at DescribeGroups", &kadm.AuthError{Err: kerr.GroupAuthorizationFailed}, false, nil},
		{"no coordinator", &kadm.ShardErrors{Errs: []kadm.ShardError{{Err: kerr.CoordinatorNotAvailable}}}, false, kerr.CoordinatorNotAvailable},
	} {
		if may, err := mayUseGroups(tc.err); may != tc.may || !errors.Is(err, tc.want) {
			t.Errorf("%s: %t, %v; want %t, %v", tc.name, may, err, tc.may, tc.want)
		}
	}
}

// fakeBroker listens as a broker does, and gives its address. It answers ApiVersions, a SASL
// handshake, and with answer whatever else it is asked. It wants init's client ID.
func fakeBroker(t *testing.T, answer func(kmsg.Request) kmsg.Response) (host string, port int32) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	reply := func(req kmsg.Request) kmsg.Response {
		switch req := req.(type) {
		case *kmsg.ApiVersionsRequest:
			resp := req.ResponseKind().(*kmsg.ApiVersionsResponse)
			for key, most := range map[kmsg.Key]int16{kmsg.ApiVersions: 4, kmsg.Metadata: 7, kmsg.SASLHandshake: 1, kmsg.SASLAuthenticate: 1} {
				resp.ApiKeys = append(resp.ApiKeys, kmsg.ApiVersionsResponseApiKey{ApiKey: key.Int16(), MaxVersion: most})
			}
			return resp
		case *kmsg.SASLHandshakeRequest:
			return req.ResponseKind()
		}
		return answer(req)
	}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				for answerOne(t, conn, reply) == nil {
				}
			}()
		}
	}()
	addr := l.Addr().(*net.TCPAddr)
	return "127.0.0.1", int32(addr.Port)
}

// answerOne reads one request and writes its response: a size, a header and the body.
func answerOne(t *testing.T, conn net.Conn, reply func(kmsg.Request) kmsg.Response) error {
	var size [4]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		return err
	}
	b := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(conn, b); err != nil {
		return err
	}
	req := kmsg.RequestForKey(int16(binary.BigEndian.Uint16(b)))
	req.SetVersion(int16(binary.BigEndian.Uint16(b[2:])))
	n := 10 + binary.BigEndian.Uint16(b[8:])
	id, client, body := b[4:8], string(b[10:n]), b[n:]
	if client != "understudy-init" {
		t.Errorf("a request from client %q, want understudy-init", client)
	}
	if req.IsFlexible() {
		body = body[1:] // no tags
	}
	if err := req.ReadFrom(body); err != nil {
		return err
	}
	resp := reply(req).AppendTo(id[:4:4])
	_, err := conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(resp))), resp...))
	return err
}

// metadata is the answer of the cluster MkU3: its brokers, orders with two partitions on three
// brokers each, and an internal topic.
func metadata(brokers ...kmsg.MetadataResponseBroker) func(kmsg.Request) kmsg.Response {
	return func(req kmsg.Request) kmsg.Response {
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		resp.ClusterID, resp.Brokers = kmsg.StringPtr("MkU3"), brokers
		resp.Topics = []kmsg.MetadataResponseTopic{
			{Topic: kmsg.StringPtr("orders"), Partitions: []kmsg.MetadataResponseTopicPartition{
				{Partition: 0, Leader: 1, Replicas: []int32{1, 2, 3}}, {Partition: 1, Leader: 1, Replicas: []int32{1, 2, 3}}}},
			{Topic: kmsg.StringPtr("__consumer_offsets"), IsInternal: true, Partitions: []kmsg.MetadataResponseTopicPartition{
				{Partition: 0, Leader: 1, Replicas: []int32{1}}}},
		}
		return resp
	}
}

func dialTo(host string, port int32, sec config.Security, password string) (*cluster, error) {
	at := address(host, port)
	return dial(context.Background(), &config.Cluster{Bootstrap: at, Brokers: []string{at}, Security: sec},
		env(map[string]string{"IT_PW": password}))
}

func TestDial(t *testing.T) {
	plaintext := config.Security{Protocol: "PLAINTEXT"}
	self := kmsg.MetadataResponseBroker{NodeID: 1}
	host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response { return metadata(self)(req) })
	self.Host, self.Port = host, port
	c, err := dialTo(host, port, plaintext, "")
	if err != nil {
		t.Errorf("dial: %v", err)
	} else {
		defer c.close()
		if c.id != "MkU3" || len(c.brokers) != 1 || c.brokers[0].ID != 1 || c.brokers[0].Host != host || c.brokers[0].Port != port {
			t.Errorf("cluster %q, brokers %+v; want MkU3 and broker 1", c.id, c.brokers)
		}
		if len(c.topics) != 2 || c.topics["orders"] != (topic{partitions: 2, rf: 3}) ||
			c.topics["__consumer_offsets"] != (topic{partitions: 1, rf: 1, internal: true}) {
			t.Errorf("topics %+v", c.topics)
		}
	}

	// Broker 3 is listed, and nothing listens there.
	host, port = fakeBroker(t, func(req kmsg.Request) kmsg.Response {
		return metadata(self, kmsg.MetadataResponseBroker{NodeID: 3, Host: "127.0.0.1", Port: 1})(req)
	})
	if _, err := dialTo(host, port, plaintext, ""); !strings.HasPrefix(message(err), "broker 3 (127.0.0.1:1) didn't answer: ") {
		t.Errorf("a broker that refuses: %v, want it named", err)
	}
	if _, err := dialTo("127.0.0.1", 1, plaintext, ""); !strings.HasPrefix(message(err), "127.0.0.1:1: unable to dial: ") {
		t.Errorf("nothing listens: %v, want the address and why", err)
	}
}

// PLAIN sends the password, and the broker puts what it got in its own message. SCRAM doesn't send it,
// so there the broker's message is shown.
func TestDialNeverRepeatsThePassword(t *testing.T) {
	for _, tc := range []struct {
		mechanism string
		code      *kerr.Error
		second    bool   // the bootstrap broker lets the user in, and broker 3 doesn't
		want      string // after the address
	}{
		{"PLAIN", kerr.SaslAuthenticationFailed, false, kerr.SaslAuthenticationFailed.Error()},
		{"PLAIN", kerr.IllegalSaslState, false, kerr.IllegalSaslState.Error()},
		{"PLAIN", kerr.SaslAuthenticationFailed, true, kerr.SaslAuthenticationFailed.Error()},
		{"SCRAM-SHA-512", kerr.SaslAuthenticationFailed, false, kerr.SaslAuthenticationFailed.Error() + ": this user is locked: "},
	} {
		got := make(chan string, 100)
		host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
			auth := req.(*kmsg.SASLAuthenticateRequest)
			got <- string(auth.SASLAuthBytes)
			resp := auth.ResponseKind().(*kmsg.SASLAuthenticateResponse)
			resp.ErrorCode, resp.ErrorMessage = tc.code.Code, kmsg.StringPtr("this user is locked: "+string(auth.SASLAuthBytes))
			return resp
		})
		want := address(host, port) + ": " + tc.want
		if tc.second {
			third := kmsg.MetadataResponseBroker{NodeID: 3, Host: host, Port: port}
			want = "broker 3 (" + address(host, port) + ") didn't answer: " + tc.want
			host, port = fakeBroker(t, func(req kmsg.Request) kmsg.Response {
				if auth, ok := req.(*kmsg.SASLAuthenticateRequest); ok {
					return auth.ResponseKind()
				}
				return metadata(third)(req)
			})
		}
		sec := config.Security{Protocol: "SASL_PLAINTEXT", SASL: &config.SASL{Mechanism: tc.mechanism, Username: "understudy", PasswordEnv: "IT_PW"}}
		_, err := dialTo(host, port, sec, "s3cret-9f")
		if len(got) == 0 {
			t.Fatalf("%s: %v, and the broker was sent nothing", tc.mechanism, err)
		}
		if sent := strings.Contains(<-got, "s3cret-9f"); sent != (tc.mechanism == "PLAIN") {
			t.Errorf("%s: the password was sent: %t", tc.mechanism, sent)
		}
		if strings.Contains(message(err), "s3cret-9f") {
			t.Errorf("%s, second broker %t: the password is in the error", tc.mechanism, tc.second)
		} else if !strings.HasPrefix(message(err), want) {
			t.Errorf("%s: %v, want %q", tc.mechanism, err, want)
		}
	}
}

// Partition 0's offset 13, the last of its range, is gone from a compacted log, so the record after 11
// is one behind the range. Partition 1 has more records than init needs.
func TestTakeFirstRecords(t *testing.T) {
	at := func(offset int64) time.Time { return sampleStart.Add(time.Duration(offset) * time.Second) }
	records := func(p int32, from, to int64) (recs []*kgo.Record) {
		for o := from; o < to; o++ {
			recs = append(recs, &kgo.Record{Topic: "orders", Partition: p, Offset: o, Timestamp: at(o)})
		}
		return recs
	}
	f := few{map[part]replay.Range{ordersParts[0]: {Start: 10, End: 14}, ordersParts[1]: {Start: 0, End: 1000}}, map[part][]time.Time{}}
	if done := f.take(slices.Concat(records(0, 10, 12), records(1, 0, 40))); len(done) != 0 || len(f.left) != 2 {
		t.Errorf("after the first poll %v are done, %v left; want none and both", done, f.left)
	}
	done := f.take(slices.Concat(records(0, 14, 16), records(1, 40, 150)))
	if want := map[string][]int32{"orders": {0, 1}}; !reflect.DeepEqual(done, want) || len(f.left) != 0 {
		t.Errorf("after the second %v are done, %v left; want %v and none", done, f.left, want)
	}
	if got := f.first[ordersParts[0]]; !slices.Equal(got, []time.Time{at(10), at(11)}) {
		t.Errorf("partition 0: %v, want offsets 10 and 11", got)
	}
	if got := f.first[ordersParts[1]]; len(got) != 100 || got[0] != at(0) || got[99] != at(99) {
		t.Errorf("partition 1: %d records, want offsets 0 to 99", len(got))
	}
}
