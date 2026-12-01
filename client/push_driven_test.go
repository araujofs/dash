package client

import (
	"context"
	"dash/message"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type pushFixture struct {
	client            *Client
	session           *controlConnection
	peer              net.Conn
	destination       *net.UDPConn
	table             message.RouteTable
	cursor            message.MetadataCursor
	gets, pings, subs atomic.Int32
	ignorePing        atomic.Bool
}

func newPushFixture(t *testing.T) *pushFixture {
	t.Helper()
	f := &pushFixture{client: New("publisher", nil), cursor: message.MetadataCursor{Origin: 1, Generation: "test", Revision: 1}}
	var err error
	f.destination, err = net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	f.client.UDPConn, err = net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	local, peer := net.Pipe()
	f.peer = peer
	f.session = newControlConnection(local, func(batch message.RouteBatch) error { return f.client.acceptRouteBatch("broker", local, batch) }, f.client.notify)
	f.session.address = "broker"
	f.session.clientID = 7
	f.client.sessions["broker"] = f.session
	f.client.seeds["broker"] = true
	f.table = message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{{LogicalID: "orders", Name: "orders", BrokerID: 1, HomeBrokerID: 1, TopicID: 1, TCPAddr: "broker", UDPAddr: f.destination.LocalAddr().String()}}, Brokers: []message.BrokerEndpoint{{ID: 1, TCPAddr: "broker", Available: true}}})
	if err := f.client.acceptRouteBatch("broker", local, message.RouteBatch{Snapshot: true, Cursor: f.cursor, Table: f.table}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			req, err := message.ReadControlMessage(peer)
			if err != nil {
				return
			}
			payload := []byte{0}
			switch req.Operation {
			case message.PING:
				f.pings.Add(1)
				if f.ignorePing.Load() {
					continue
				}
			case message.SUB:
				f.subs.Add(1)
			case message.GET_META:
				f.gets.Add(1)
				data := (message.RouteBatch{Snapshot: true, Cursor: f.cursor, Table: f.table}).Encode()
				payload = (message.RoutePage{Version: message.RouteBatchID(data), Data: data, Done: true}).Encode()
			}
			if message.WriteControlMessage(peer, message.NewControlMessage(req.Operation, req.Topic, payload)) != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { f.session.close(); peer.Close(); f.destination.Close(); f.client.UDPConn.Close(); <-done })
	return f
}

func TestHealthyPublicationAndMaintenanceDoNotQueryMetadata(t *testing.T) {
	f := newPushFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for i := range 10 {
		if err := f.client.maintain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := f.client.Publish(ctx, "orders", strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	f.destination.SetReadDeadline(time.Now().Add(time.Second))
	for i := range 10 {
		data := make([]byte, 4096)
		n, _, err := f.destination.ReadFromUDP(data)
		if err != nil {
			t.Fatal(err)
		}
		msg, err := message.DecodeDataMessage(data[:n])
		if err != nil || msg.Payload != strconv.Itoa(i) {
			t.Fatalf("publication: %+v %v", msg, err)
		}
	}
	f.client.checkHealth(ctx)
	if f.gets.Load() != 0 || f.pings.Load() != 1 {
		t.Fatalf("healthy path used GET_META: gets=%d pings=%d", f.gets.Load(), f.pings.Load())
	}
}

func TestPushedRouteRestoresSubscriptionWithoutMetadataQuery(t *testing.T) {
	f := newPushFixture(t)
	if err := f.client.Subscribe(t.Context(), "orders"); err != nil {
		t.Fatal(err)
	}
	moved := f.table.Routes[0]
	moved.TopicID++
	table := message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{moved}, Brokers: f.table.Brokers})
	next := f.cursor
	next.Revision++
	if err := f.client.acceptRouteBatch("broker", f.session.conn, message.RouteBatch{After: f.cursor.Revision, Cursor: next, Table: table}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-f.client.wake:
	default:
		t.Fatal("catalog push did not wake recovery")
	}
	if err := f.client.maintain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.gets.Load() != 0 || f.subs.Load() != 2 || !f.client.SubscriptionReady("orders") {
		t.Fatalf("push recovery: gets=%d subs=%d", f.gets.Load(), f.subs.Load())
	}
}

func TestHealthProbeDetectsSilentFailureWithoutMetadataQuery(t *testing.T) {
	f := newPushFixture(t)
	f.client.Timeout = 30 * time.Millisecond
	f.ignorePing.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	f.client.checkHealth(ctx)
	if !f.session.closed() {
		t.Fatal("unresponsive control connection was retained")
	}
	if _, err := f.client.Resolve("orders"); err == nil {
		t.Fatal("unresponsive hosting remained selectable")
	}
	if f.gets.Load() != 0 || f.pings.Load() != 1 {
		t.Fatal("failure detection queried metadata")
	}
}

func TestPublicationDoesNotWaitForUnrelatedBroker(t *testing.T) {
	f := newPushFixture(t)
	local, peer := net.Pipe()
	defer peer.Close()
	// The second broker's connection is open but never reads or replies.
	session := newControlConnection(local, nil, f.client.notify)
	defer session.close()
	session.address = "other"
	f.client.sessions["other"] = session
	f.client.seeds["other"] = true
	table := message.NormalizeRoutes(message.RouteTable{Brokers: []message.BrokerEndpoint{{ID: 2, TCPAddr: "other"}}})
	if err := f.client.acceptRouteBatch("other", local, message.RouteBatch{Snapshot: true, Cursor: message.MetadataCursor{Origin: 2, Generation: "other", Revision: 1}, Table: table}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := f.client.Publish(ctx, "orders", "healthy-destination"); err != nil {
		t.Fatal("publication depended on the unrelated control connection", err)
	}
	f.destination.SetReadDeadline(time.Now().Add(time.Second))
	data := make([]byte, 4096)
	n, _, err := f.destination.ReadFromUDP(data)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := message.DecodeDataMessage(data[:n])
	if err != nil || msg.Payload != "healthy-destination" {
		t.Fatalf("delivery: %+v %v", msg, err)
	}
	if f.gets.Load() != 0 {
		t.Fatal("publication queried metadata")
	}
}
