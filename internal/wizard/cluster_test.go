package wizard

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/8BitTacoSupreme/understudy/internal/config"
	"github.com/8BitTacoSupreme/understudy/internal/replay"
)

// A broker says whether the user may use the group before it says anything else about it. It is asked
// without a look for the group's coordinator, because that look makes it create __consumer_offsets.
func TestGroupRights(t *testing.T) {
	for _, tc := range []struct {
		code error // what the broker answers for the group
		may  bool
	}{
		{nil, true},
		{kerr.GroupAuthorizationFailed, false},
		{kerr.NotCoordinator, true},  // cp-server 8.4.1, before the cluster has its first group
		{kerr.GroupIDNotFound, true}, // and after it
	} {
		var looks atomic.Int32
		self := kmsg.MetadataResponseBroker{NodeID: 1}
		host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
			switch req := req.(type) {
			case *kmsg.FindCoordinatorRequest:
				looks.Add(1)
				resp := req.ResponseKind().(*kmsg.FindCoordinatorResponse)
				resp.NodeID, resp.Host, resp.Port = 1, self.Host, self.Port
				return resp
			case *kmsg.DescribeGroupsRequest:
				resp := req.ResponseKind().(*kmsg.DescribeGroupsResponse)
				for _, name := range req.Groups {
					g := kmsg.NewDescribeGroupsResponseGroup()
					g.Group = name
					if code, ok := errors.AsType[*kerr.Error](tc.code); ok {
						g.ErrorCode = code.Code
					}
					resp.Groups = append(resp.Groups, g)
				}
				return resp
			}
			return metadata(self)(req)
		})
		self.Host, self.Port = host, port
		c, err := dialTo(host, port, config.Security{Protocol: "PLAINTEXT"}, "")
		if err != nil {
			t.Fatal(err)
		}
		defer c.close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if may, err := c.groups(ctx); may != tc.may || err != nil || looks.Load() > 0 {
			t.Errorf("%v: %t, %v, after %d looks for a coordinator; want %t, and no look", tc.code, may, err, looks.Load(), tc.may)
		}
	}
}

// fakeBroker listens as a broker does, and gives its address. It answers ApiVersions, a SASL
// handshake, and with answer whatever else it is asked: with nil it closes the connection. It wants
// init's client ID. listOffsets is the latest version of that request it knows, 7 when it isn't given.
func fakeBroker(t *testing.T, answer func(kmsg.Request) kmsg.Response, listOffsets ...int16) (host string, port int32) {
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
			for key, most := range map[kmsg.Key]int16{kmsg.ApiVersions: 4, kmsg.Metadata: 7, kmsg.SASLHandshake: 1, kmsg.SASLAuthenticate: 1,
				kmsg.Fetch: 11, kmsg.FindCoordinator: 2, kmsg.DescribeLogDirs: 4,
				kmsg.ListOffsets: append(listOffsets, 7)[0], kmsg.OffsetForLeaderEpoch: 3, kmsg.DescribeGroups: 4, kmsg.DescribeConfigs: 3} {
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
	answer := reply(req)
	if answer == nil {
		return io.EOF
	}
	header := id[:4:4]
	if answer.IsFlexible() && answer.Key() != kmsg.ApiVersions.Int16() {
		header = append(header, 0) // no tags
	}
	resp := answer.AppendTo(header)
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

// A log's size is its largest replica's, on whichever broker that is. One that may not be asked leaves
// its own out. Broker 3 has a replica of each log too, and is gone.
func TestLogSizes(t *testing.T) {
	logs := func(dir string, sizes ...int64) kmsg.DescribeLogDirsResponseDir {
		d := kmsg.DescribeLogDirsResponseDir{Dir: dir, Topics: []kmsg.DescribeLogDirsResponseDirTopic{{Topic: "orders"}}}
		for p, size := range sizes {
			d.Topics[0].Partitions = append(d.Topics[0].Partitions, kmsg.DescribeLogDirsResponseDirTopicPartition{Partition: int32(p), Size: size})
		}
		return d
	}
	orders := func(sizes ...int64) map[part]int64 {
		all := map[part]int64{}
		for p, size := range sizes {
			all[part{"orders", int32(p)}] = size
		}
		return all
	}
	for _, tc := range []struct {
		name    string
		refuses []int32
		want    map[part]int64
	}{
		{"both answer", nil, orders(300, 900)},
		{"one refuses", []int32{2}, orders(100, 900)},
		{"both refuse", []int32{1, 2}, orders()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var asked atomic.Int32
			first, second := kmsg.MetadataResponseBroker{NodeID: 1}, kmsg.MetadataResponseBroker{NodeID: 2}
			answers := func(id int32, dirs ...kmsg.DescribeLogDirsResponseDir) func(kmsg.Request) kmsg.Response {
				return func(req kmsg.Request) kmsg.Response {
					ask, ok := req.(*kmsg.DescribeLogDirsRequest)
					if !ok {
						return metadata(first, second)(req)
					}
					if len(ask.Topics) != 1 || ask.Topics[0].Topic != "orders" || len(ask.Topics[0].Partitions) != 2 {
						t.Errorf("asked for the logs of %+v, want orders' two only", ask.Topics)
					}
					asked.Add(1)
					resp := ask.ResponseKind().(*kmsg.DescribeLogDirsResponse)
					if slices.Contains(tc.refuses, id) {
						resp.ErrorCode = kerr.ClusterAuthorizationFailed.Code
						return resp
					}
					resp.Dirs = dirs
					return resp
				}
			}
			first.Host, first.Port = fakeBroker(t, answers(1, logs("/a", 100, 900), logs("/b", 40))) // on its way from /a to /b
			second.Host, second.Port = fakeBroker(t, answers(2, logs("/a", 300, 200)))
			c, err := dialTo(first.Host, first.Port, config.Security{Protocol: "PLAINTEXT"}, "")
			if err != nil {
				t.Fatal(err)
			}
			defer c.close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if got := c.sizes(ctx, "orders"); !maps.Equal(got, tc.want) || ctx.Err() != nil || asked.Load() != 2 {
				t.Errorf("%v, %v, after %d questions; want %v after 2", got, ctx.Err(), asked.Load(), tc.want)
			}
		})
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

	host, port = fakeBroker(t, metadata())
	if _, err := dialTo(host, port, plaintext, ""); message(err) != address(host, port)+": the cluster lists no broker" {
		t.Errorf("no broker is listed: %v, want the address and that none is", err)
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

	// Broker 3 lets init in, and closes the connection at the question for its cluster.
	third := kmsg.MetadataResponseBroker{NodeID: 3}
	third.Host, third.Port = fakeBroker(t, func(kmsg.Request) kmsg.Response { return nil })
	host, port = fakeBroker(t, metadata(third))
	if _, err := dialTo(host, port, plaintext, ""); !strings.HasPrefix(message(err), "broker 3 ("+address(third.Host, third.Port)+") didn't answer: ") {
		t.Errorf("a broker that doesn't say its cluster: %v, want it named", err)
	}
}

// A test cluster cloned from production can still advertise production's address, and the load would go there.
func TestDialRefusesABrokerOfAnotherCluster(t *testing.T) {
	self, prod := kmsg.MetadataResponseBroker{NodeID: 1}, kmsg.MetadataResponseBroker{NodeID: 2}
	prod.Host, prod.Port = fakeBroker(t, func(req kmsg.Request) kmsg.Response {
		resp := metadata(prod)(req).(*kmsg.MetadataResponse)
		resp.ClusterID = kmsg.StringPtr("PROD")
		return resp
	})
	host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response { return metadata(self, prod)(req) })
	self.Host, self.Port = host, port
	want := "broker 2 (" + address(prod.Host, prod.Port) + `) is in cluster "PROD", but ` + address(host, port) + ` is in "MkU3": ` +
		"the broker's advertised address leads to another cluster"
	for range 10 { // a question to any broker, and not to each, would find it now and then
		if _, err := dialTo(host, port, config.Security{Protocol: "PLAINTEXT"}, ""); message(err) != want {
			t.Fatalf("%v, want %q", err, want)
		}
	}
}

// A listed broker is asked for no topic, and one that states no cluster is let through.
func TestDialAsksEachBrokerForNoTopic(t *testing.T) {
	self, other := kmsg.MetadataResponseBroker{NodeID: 1}, kmsg.MetadataResponseBroker{NodeID: 2}
	other.Host, other.Port = fakeBroker(t, func(req kmsg.Request) kmsg.Response {
		if md := req.(*kmsg.MetadataRequest); md.Topics == nil {
			t.Error("a listed broker is asked for every topic")
		}
		resp := metadata(other)(req).(*kmsg.MetadataResponse)
		resp.ClusterID = nil
		return resp
	})
	host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response { return metadata(self, other)(req) })
	self.Host, self.Port = host, port
	c, err := dialTo(host, port, config.Security{Protocol: "PLAINTEXT"}, "")
	if err != nil {
		t.Fatalf("a broker that states no cluster: %v, want none", err)
	}
	c.close()
}

// Question 9 shows the cluster's ID and its brokers' hosts, so neither may hold an escape sequence.
func TestDialRefusesWhatCannotBePrinted(t *testing.T) {
	const hostile = "A\x1b[2J\nCluster B"
	for _, tc := range []struct{ id, host, want string }{
		{hostile, "127.0.0.1", `the cluster's ID, "A\x1b[2J\nCluster B", holds a character that can't be printed`},
		{"MkU3", hostile, `the host of broker 1, "A\x1b[2J\nCluster B", holds a character that can't be printed`},
	} {
		host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
			resp := metadata(kmsg.MetadataResponseBroker{NodeID: 1, Host: tc.host, Port: 1})(req).(*kmsg.MetadataResponse)
			resp.ClusterID = kmsg.StringPtr(tc.id)
			return resp
		})
		if _, err := dialTo(host, port, config.Security{Protocol: "PLAINTEXT"}, ""); message(err) != address(host, port)+": "+tc.want {
			t.Errorf("%q, want %q", message(err), tc.want)
		}
	}
}

// Behind a firewall that drops packets nothing answers at all. Here the caller's own deadline ends the wait.
func TestDialWithoutAnAnswer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	host, port := fakeBroker(t, func(kmsg.Request) kmsg.Response { <-ctx.Done(); return nil })
	at := address(host, port)
	_, err := dial(ctx, &config.Cluster{Bootstrap: at, Brokers: []string{at}, Security: config.Security{Protocol: "PLAINTEXT"}}, env(nil))
	if want := at + ": no answer in 20 s: is that port open from here?"; message(err) != want {
		t.Errorf("%v, want %q", err, want)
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
			want = "broker 3 (" + address(host, port) + ") didn't answer: ApiVersions to broker 3: " + tc.want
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

// A later call logs in again, because an idle connection is closed. Here the broker lets the user in
// until it is asked for what a row names. It then closes the connection, and at the next login it
// refuses, and quotes what it got.
func TestLaterCallsNeverRepeatThePassword(t *testing.T) {
	for _, tc := range []struct {
		name  string
		until kmsg.Key
		call  func(ctx context.Context, c *cluster) error
	}{
		{"offsetsAt", kmsg.ListOffsets, func(ctx context.Context, c *cluster) error { _, err := c.offsetsAt(ctx, 0, "orders"); return err }},
		{"starts", kmsg.ListOffsets, func(ctx context.Context, c *cluster) error { _, err := c.starts(ctx, "orders"); return err }},
		{"ends", kmsg.ListOffsets, func(ctx context.Context, c *cluster) error { _, err := c.ends(ctx, "orders"); return err }},
		{"newest", kmsg.ListOffsets, func(ctx context.Context, c *cluster) error { _, err := c.newest(ctx, "orders"); return err }},
		{"configs", kmsg.DescribeConfigs, func(ctx context.Context, c *cluster) error { _, err := c.configs(ctx, "orders"); return err }},
		{"rights", kmsg.Metadata, func(ctx context.Context, c *cluster) error { _, err := c.rights(ctx, "orders"); return err }},
		{"groups", kmsg.DescribeGroups, func(ctx context.Context, c *cluster) error { _, err := c.groups(ctx); return err }},
		// Its leader changes after one record, so the client asks for the epoch's end.
		{"firstRecords", kmsg.OffsetForLeaderEpoch, func(ctx context.Context, c *cluster) error {
			_, err := c.firstRecords(ctx, replay.Ranges{"orders": {0: {Start: 0, End: 5}}})
			return err
		}},
		{"window", kmsg.ListOffsets, func(ctx context.Context, c *cluster) error {
			_, _, err := c.window(ctx, []string{"orders"}, sampleStart, sampleStart.Add(time.Hour))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var dialed, refuse, quoted atomic.Bool
			self := kmsg.MetadataResponseBroker{NodeID: 1}
			host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
				if auth, ok := req.(*kmsg.SASLAuthenticateRequest); ok {
					resp := auth.ResponseKind().(*kmsg.SASLAuthenticateResponse)
					if refuse.Load() {
						resp.ErrorCode, resp.ErrorMessage = kerr.SaslAuthenticationFailed.Code, kmsg.StringPtr("this user is locked: "+string(auth.SASLAuthBytes))
						quoted.Store(strings.Contains(*resp.ErrorMessage, "s3cret-9f"))
					}
					return resp
				}
				if dialed.Load() && req.Key() == tc.until.Int16() {
					refuse.Store(true)
				}
				if refuse.Load() {
					return nil
				}
				switch req := req.(type) {
				case *kmsg.FetchRequest:
					return fetched(req)
				}
				return metadata(self)(req)
			})
			self.Host, self.Port = host, port
			sec := config.Security{Protocol: "SASL_PLAINTEXT", SASL: &config.SASL{Mechanism: "PLAIN", Username: "understudy", PasswordEnv: "IT_PW"}}
			c, err := dialTo(host, port, sec, "s3cret-9f")
			if err != nil {
				t.Fatal(err)
			}
			defer c.close()
			dialed.Store(true)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			err = tc.call(ctx, c)
			if !quoted.Load() {
				t.Fatal("the broker never quoted the password")
			}
			if strings.Contains(message(err), "s3cret-9f") {
				t.Error("the password is in the error")
			} else if !errors.Is(err, kerr.SaslAuthenticationFailed) {
				t.Errorf("%v, want %v", err, kerr.SaslAuthenticationFailed)
			}
		})
	}
}

// With PLAIN, an error that has nothing to do with the login still says what failed, and where.
func TestPLAINErrorsSayWhereTheyFailed(t *testing.T) {
	self := kmsg.MetadataResponseBroker{NodeID: 1}
	host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
		switch req := req.(type) {
		case *kmsg.SASLAuthenticateRequest:
			return req.ResponseKind()
		case *kmsg.FetchRequest:
			p := kmsg.NewFetchResponseTopicPartition()
			p.ErrorCode = kerr.OffsetOutOfRange.Code
			resp := req.ResponseKind().(*kmsg.FetchResponse)
			resp.Topics = []kmsg.FetchResponseTopic{{Topic: "orders", Partitions: []kmsg.FetchResponseTopicPartition{p}}}
			return resp
		}
		return metadata(self)(req)
	})
	self.Host, self.Port = host, port
	sec := config.Security{Protocol: "SASL_PLAINTEXT", SASL: &config.SASL{Mechanism: "PLAIN", Username: "understudy", PasswordEnv: "IT_PW"}}
	c, err := dialTo(host, port, sec, "s3cret-9f")
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err = c.firstRecords(ctx, replay.Ranges{"orders": {0: {Start: 0, End: 5}}})
	want := "reading the first records: orders[0]: " + kerr.OffsetOutOfRange.Error()
	if message(err) != want || !errors.Is(err, kerr.OffsetOutOfRange) {
		t.Errorf("%v, want %q", err, want)
	}
}

// ownText is an error that wraps another and says it in words of its own.
type ownText struct {
	text string
	err  error
}

func (e ownText) Error() string { return e.text }
func (e ownText) Unwrap() error { return e.err }

// A broker's message follows its code's text. Without that text there is no telling where the
// message is, so only the code is left.
func TestWithoutMessage(t *testing.T) {
	const password = "s3cret-9f"
	code := kerr.SaslAuthenticationFailed
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"a text of its own", ownText{"locked: " + password, code}, code.Error()},
		{"the message holds the code's text", fmt.Errorf("a step: %w: %s: %s", code, code.Error(), password), "a step: " + code.Error()},
		{"not from a broker", io.ErrClosedPipe, io.ErrClosedPipe.Error()},
	} {
		got := withoutMessage(tc.err)
		if strings.Contains(message(got), password) {
			t.Errorf("%s: the password is in the error", tc.name)
		} else if message(got) != tc.want || !errors.Is(got, errors.Unwrap(tc.err)) && !errors.Is(got, tc.err) {
			t.Errorf("%s: %v, want %q", tc.name, got, tc.want)
		}
	}
}

// A window that was only partly read is no window.
func TestReadFirstRunsOutOfTime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	first, err := readFirst(ctx, []kgo.Opt{kgo.SeedBrokers("127.0.0.1:1")}, replay.Ranges{"orders": {0: {Start: 0, End: 5}}}, nil)
	if want := "reading the first records: no answer in 20 s"; first != nil || message(err) != want {
		t.Errorf("%v, %v; want %q", first, err, want)
	}
}

// A broker sends a batch above the partition's limit only for the first partition of an answer. With
// batches of 200 KB, one answer must be enough for both partitions here: at a round trip each, a window
// on hundreds of partitions can't be checked in 20 s.
func TestReadFirstTakesLargeBatches(t *testing.T) {
	batch := batchOf(2, make([]byte, 100<<10))
	var answers atomic.Int32 // with records in them
	self := kmsg.MetadataResponseBroker{NodeID: 1}
	host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
		fetch, ok := req.(*kmsg.FetchRequest)
		if !ok {
			return metadata(self)(req)
		}
		resp := req.ResponseKind().(*kmsg.FetchResponse)
		sent := false
		for _, topic := range fetch.Topics {
			answer := kmsg.FetchResponseTopic{Topic: topic.Topic}
			for _, asked := range topic.Partitions {
				p := kmsg.NewFetchResponseTopicPartition()
				p.Partition, p.HighWatermark = asked.Partition, 2
				if asked.FetchOffset == 0 && (!sent || len(batch) <= int(asked.PartitionMaxBytes)) {
					p.RecordBatches, sent = batch, true
				}
				answer.Partitions = append(answer.Partitions, p)
			}
			resp.Topics = append(resp.Topics, answer)
		}
		if sent {
			answers.Add(1)
		}
		return resp
	})
	self.Host, self.Port = host, port
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	first, err := readFirst(ctx, []kgo.Opt{kgo.SeedBrokers(address(host, port)), kgo.ClientID("understudy-init")},
		replay.Ranges{"orders": {0: {Start: 0, End: 2}, 1: {Start: 0, End: 2}}}, nil)
	if err != nil || len(first[ordersParts[0]]) != 2 || len(first[ordersParts[1]]) != 2 {
		t.Fatalf("%v, %v; want two records of each partition", first, err)
	}
	if n := answers.Load(); n != 1 {
		t.Errorf("both partitions' records took %d answers, want 1", n)
	}
}

// What a range's first records take on the broker: the whole batches that hold them, compressed as they are,
// each with its header. One answer holds more: the batches behind the range, or behind the first hundred
// records. A transaction's marker counts as the record that it is for the log's offsets and size, and has
// no time. A batch that compaction has emptied holds none.
func TestReadFirstMeasuresWhatIsStored(t *testing.T) {
	const gzipped, control = 1, 1 << 5 // a batch's attributes
	at := func(offset uint64, batch []byte) []byte {
		binary.BigEndian.PutUint64(batch, offset)
		return batch
	}
	documents := func(attributes ...int16) []byte { return batchOf(50, make([]byte, 10<<10), attributes...) }
	small, marker := batchOf(50, []byte("plain")), at(51, batchOf(1, []byte("commit"), control))
	large, packed := documents(), at(50, documents(gzipped))
	document := batchOf(1, make([]byte, 100<<10))
	if len(packed) > len(large)/10 {
		t.Fatalf("the compressed batch takes %d bytes, and the other %d", len(packed), len(large))
	}
	for _, tc := range []struct {
		name  string
		log   []byte // orders[0]'s
		r     replay.Range
		times int
		want  stored
	}{
		{"from the middle of a batch, and larger records behind the range", slices.Concat(small, at(50, documents())),
			replay.Range{Start: 10, End: 50}, 40, stored{int64(len(small)), 50}},
		// 51 offsets and 51 records, so that what the client reads again, if it does, isn't counted twice.
		{"an empty batch and a marker", slices.Concat(small, at(50, batchOf(0, nil)), marker),
			replay.Range{Start: 1, End: 52}, 49, stored{int64(len(small) + len(marker)), 51}},
		// One time checks nothing, so it isn't given, but the window's mean needs the record's size.
		{"a range of one record", slices.Concat(document, at(1, documents())),
			replay.Range{Start: 0, End: 1}, 0, stored{int64(len(document)), 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			self := kmsg.MetadataResponseBroker{NodeID: 1}
			host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
				fetch, ok := req.(*kmsg.FetchRequest)
				if !ok {
					return metadata(self)(req)
				}
				resp := req.ResponseKind().(*kmsg.FetchResponse)
				for _, topic := range fetch.Topics {
					answer := kmsg.FetchResponseTopic{Topic: topic.Topic}
					for _, asked := range topic.Partitions {
						p := kmsg.NewFetchResponseTopicPartition()
						p.Partition, p.HighWatermark = asked.Partition, 150
						switch {
						case asked.Partition == 0 && asked.FetchOffset == tc.r.Start:
							p.RecordBatches = tc.log
						case asked.Partition == 1 && asked.FetchOffset == 0:
							p.RecordBatches = slices.Concat(large, packed, at(100, documents()))
						}
						answer.Partitions = append(answer.Partitions, p)
					}
					resp.Topics = append(resp.Topics, answer)
				}
				return resp
			})
			self.Host, self.Port = host, port
			c, err := dialTo(host, port, config.Security{Protocol: "PLAINTEXT"}, "")
			if err != nil {
				t.Fatal(err)
			}
			defer c.close()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			ranges := replay.Ranges{"orders": {0: tc.r, 1: {Start: 0, End: 150}}}
			read := func(what string, firstRecords stamps) {
				defer func() {
					if p := recover(); p != nil {
						t.Errorf("%s: %v", what, p)
					}
				}()
				first, err := firstRecords(ctx, ranges)
				if err != nil || len(first[ordersParts[0]]) != tc.times || len(first[ordersParts[1]]) != 100 {
					t.Errorf("%s: the times of %d and %d records, %v; want %d and 100", what, len(first[ordersParts[0]]), len(first[ordersParts[1]]), err, tc.times)
				}
			}
			read("the cluster", c.firstRecords)
			want := map[readAt]stored{{ordersParts[0], tc.r}: tc.want, {ordersParts[1], ranges["orders"][1]}: {int64(len(large) + len(packed)), 100}}
			if !maps.Equal(c.heads, want) {
				t.Errorf("stored: %#v, want %#v", c.heads, want) // %v would leave the ranges out
			}
			read("with nowhere to keep it", func(ctx context.Context, rs replay.Ranges) (map[part][]time.Time, error) {
				return readFirst(ctx, []kgo.Opt{kgo.SeedBrokers(address(host, port)), kgo.ClientID("understudy-init")}, rs, nil)
			})
		})
	}
}

// The client reads from every broker at once, and each calls the hook. Without its lock the runtime ends the
// test, by "concurrent map writes" or the like: no assertion does. The map has its full size from the start,
// because one that grows under such writes can leave a lookup that never ends.
func TestBrokersMeasureAtOnce(t *testing.T) {
	const brokers, each, batchesOfOne = 8, 500, 4
	all := map[int32]replay.Range{}
	for p := range int32(brokers * each) {
		all[p] = replay.Range{Start: 0, End: 100}
	}
	sum := &batches{of: replay.Ranges{"orders": all}, read: make(map[part]stored, len(all))}
	start, wg := make(chan struct{}), sync.WaitGroup{}
	for b := range int32(brokers) {
		wg.Go(func() {
			<-start
			for range batchesOfOne {
				for p := b * each; p < (b+1)*each; p++ {
					sum.OnFetchBatchRead(kgo.BrokerMetadata{NodeID: b}, "orders", p, kgo.FetchBatchMetrics{NumRecords: 10, CompressedBytes: int(p)})
				}
			}
		})
	}
	close(start)
	wg.Wait()
	if len(sum.read) != brokers*each {
		t.Errorf("%d partitions measured, want %d", len(sum.read), brokers*each)
	}
	for p := range all {
		if got, want := sum.read[part{"orders", p}], (stored{batchesOfOne * (int64(p) + 61), batchesOfOne * 10}); got != want {
			t.Errorf("orders[%d] holds %+v, want %+v", p, got, want)
		}
	}
}

// A broker older than Kafka 3.0 isn't asked for a topic's newest time: it may answer with something else.
func TestAnOlderBrokersNewestTime(t *testing.T) {
	for _, tc := range []struct {
		listOffsets int16 // the latest version the broker knows
		want        string
		asked       int32
	}{
		{6, "broker 1 can't say a topic's newest time: it needs Kafka 3.0", 0},
		{7, "", 1},
	} {
		var asked atomic.Int32
		self := kmsg.MetadataResponseBroker{NodeID: 1}
		host, port := fakeBroker(t, func(req kmsg.Request) kmsg.Response {
			ask, ok := req.(*kmsg.ListOffsetsRequest)
			if !ok {
				return metadata(self)(req)
			}
			asked.Add(1)
			resp := ask.ResponseKind().(*kmsg.ListOffsetsResponse)
			for _, topic := range ask.Topics {
				answer := kmsg.ListOffsetsResponseTopic{Topic: topic.Topic}
				for _, p := range topic.Partitions {
					answer.Partitions = append(answer.Partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: p.Partition, Offset: 4, Timestamp: 5})
				}
				resp.Topics = append(resp.Topics, answer)
			}
			return resp
		}, tc.listOffsets)
		self.Host, self.Port = host, port
		c, err := dialTo(host, port, config.Security{Protocol: "PLAINTEXT"}, "")
		if err != nil {
			t.Fatal(err)
		}
		defer c.close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err = c.newest(ctx, "orders"); message(err) != tc.want || min(asked.Load(), 1) != tc.asked {
			t.Errorf("ListOffsets %d: error %v after %d requests; want %q and %d", tc.listOffsets, err, asked.Load(), tc.want, tc.asked)
		}
	}
}

// batchOf is a batch of n records with this value. With attributes that say so, they are gzipped.
func batchOf(n int, value []byte, attributes ...int16) []byte {
	batch := kmsg.RecordBatch{Magic: 2, ProducerID: -1, NumRecords: int32(n), LastOffsetDelta: int32(max(n-1, 0)), Attributes: append(attributes, 0)[0]}
	for i := range n {
		r := kmsg.Record{OffsetDelta: int32(i), Value: value}
		r.Length = int32(len(r.AppendTo(nil)) - 1) // without itself, a byte while it is 0
		batch.Records = r.AppendTo(batch.Records)
	}
	if batch.Attributes&7 == 1 {
		var packed bytes.Buffer
		w := gzip.NewWriter(&packed)
		w.Write(batch.Records) // a Buffer takes everything
		w.Close()
		batch.Records = packed.Bytes()
	}
	batch.Length = int32(len(batch.AppendTo(nil)) - 12)
	batch.CRC = int32(crc32.Checksum(batch.AppendTo(nil)[21:], crc32.MakeTable(crc32.Castagnoli)))
	return batch.AppendTo(nil)
}

// fetched is one record at offset 0 of orders[0], and past it the news that the leader has changed.
func fetched(req *kmsg.FetchRequest) kmsg.Response {
	p := kmsg.NewFetchResponseTopicPartition()
	if req.Topics[0].Partitions[0].FetchOffset > 0 {
		p.ErrorCode = kerr.FencedLeaderEpoch.Code
	} else {
		p.HighWatermark, p.RecordBatches = 5, batchOf(1, nil)
	}
	resp := req.ResponseKind().(*kmsg.FetchResponse)
	resp.Topics = []kmsg.FetchResponseTopic{{Topic: "orders", Partitions: []kmsg.FetchResponseTopicPartition{p}}}
	return resp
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
