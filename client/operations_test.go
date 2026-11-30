package client

import (
	"dash/message"
	"net"
	"testing"
)

const testBrokerAddr = "broker-a:9000"

var testTopicRoute = message.TopicRoute{
	LogicalID: "orders-key", Name: "orders", BrokerID: 1, TopicID: 7, TCPAddr: testBrokerAddr,
}

func clientWithTestRoute() *Client {
	c := New("client", []string{testBrokerAddr})
	c.acceptRoutes(message.RouteTable{
		Version: "routes-v1",
		Routes:  []message.TopicRoute{testTopicRoute},
		Brokers: []message.BrokerEndpoint{{ID: 1, TCPAddr: testBrokerAddr, Available: true}},
	})
	return c
}

// attachTestBroker uses production framing and the cursor/batch protocol.
// GET_META snapshots the fixture or returns an empty batch at the same cursor.
func attachTestBroker(t *testing.T, c *Client, address string, reply []byte) <-chan *message.ControlMessage {
	t.Helper()
	local, peer := net.Pipe()
	session := newControlConnection(local, func(batch message.RouteBatch) error { return c.acceptRouteBatch(address, local, batch) }, nil)
	session.address = address
	c.sessions[address] = session

	requests := make(chan *message.ControlMessage, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer peer.Close()
		for {
			request, err := message.ReadControlMessage(peer)
			if err != nil {
				return
			}
			payload := reply
			if request.Operation == message.GET_META {
				cursor, err := message.DecodeMetadataCursor(request.Payload)
				if err != nil {
					return
				}
				c.mu.RLock()
				table := message.RouteTable{Brokers: append([]message.BrokerEndpoint(nil), c.brokers...)}
				for _, route := range c.routes {
					table.Routes = append(table.Routes, route)
				}
				c.mu.RUnlock()
				table = message.NormalizeRoutes(table)
				origin := uint16(1)
				for _, broker := range table.Brokers {
					if broker.TCPAddr == address {
						origin = broker.ID
					}
				}
				position := message.MetadataCursor{Origin: origin, Generation: "test-" + address, Revision: 1}
				batch := message.RouteBatch{Cursor: position, Snapshot: true, Table: table}
				if cursor == position {
					batch.Snapshot = false
					batch.After = cursor.Revision
					batch.Table = message.RouteTable{Version: table.Version}
				}
				data := batch.Encode()
				for offset := 0; offset < len(data); {
					end := min(len(data), offset+128)
					page := message.RoutePage{Version: message.RouteBatchID(data), Offset: uint64(offset), Data: data[offset:end], Done: end == len(data)}
					if err := message.WriteControlMessage(peer, message.NewControlMessage(message.GET_META, 0, page.Encode())); err != nil {
						return
					}
					offset = end
				}
				continue
			} else {
				select {
				case requests <- request:
				case <-session.done:
					return
				}
			}
			response := message.NewControlMessage(request.Operation, request.Topic, payload)
			if err := message.WriteControlMessage(peer, response); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		session.close()
		<-done
	})
	return requests
}

func checkBrokerRequest(t *testing.T, requests <-chan *message.ControlMessage, op message.Operation, topic uint16, payload string) {
	t.Helper()
	select {
	case req := <-requests:
		if req.Operation != op || req.Topic != topic || string(req.Payload) != payload {
			t.Fatalf("request = %+v, want operation %d, topic %d and payload %q", req, op, topic, payload)
		}
	default:
		t.Fatalf("broker did not receive operation %d", op)
	}
}

func checkOperationError(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if err == nil || err.Error() != want {
		t.Fatalf("error = %v, want %q", err, want)
	}
}

func TestCreateTopic(t *testing.T) {
	for _, test := range []struct {
		name    string
		reply   []byte
		wantKey string
		wantErr string
	}{
		{name: "accepted", reply: append([]byte{0, 0, 7}, "orders-key"...), wantKey: "orders-key"},
		{name: "rejected", reply: append([]byte{1}, "topic already exists"...), wantErr: "topic already exists"},
		{name: "invalid reply", reply: []byte{0, 0, 7}, wantErr: "invalid ADD response"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := clientWithTestRoute()
			requests := attachTestBroker(t, c, testBrokerAddr, test.reply)
			key, err := c.CreateTopic(t.Context(), "orders")
			checkOperationError(t, err, test.wantErr)
			if key != test.wantKey {
				t.Fatalf("logical ID = %q, want %q", key, test.wantKey)
			}
			checkBrokerRequest(t, requests, message.ADD, 0, "orders")
		})
	}
}

func TestTopicAndSubscriptionOperations(t *testing.T) {
	tests := []struct {
		name string
		op   message.Operation
	}{
		{name: "delete", op: message.DEL},
		{name: "subscribe", op: message.SUB},
		{name: "unsubscribe", op: message.UNSUB},
	}
	results := []struct {
		name  string
		reply []byte
		err   string
	}{
		{name: "accepted", reply: []byte{0}},
		{name: "rejected", reply: append([]byte{1}, "rejected by broker"...), err: "rejected by broker"},
	}
	for _, test := range tests {
		for _, result := range results {
			t.Run(test.name+"/"+result.name, func(t *testing.T) {
				c := clientWithTestRoute()
				requests := attachTestBroker(t, c, testBrokerAddr, result.reply)
				key := testTopicRoute.LogicalID
				wantErr := result.err
				var err error
				switch test.op {
				case message.DEL:
					err = c.DeleteTopic(t.Context(), key)
				case message.SUB:
					err = c.Subscribe(t.Context(), key)
					if result.err != "" {
						wantErr = "subscription pending recovery"
					}
					if ready := c.SubscriptionReady(key); ready != (result.err == "") {
						t.Fatalf("subscription ready = %t after %s SUB", ready, result.name)
					}
				case message.UNSUB:
					c.desired[key] = testTopicRoute.Name
					c.bindings[key] = subscriptionBinding{session: c.sessions[testBrokerAddr], topic: testTopicRoute.TopicID}
					err = c.Unsubscribe(t.Context(), key)
					if _, wanted := c.desired[key]; wanted || c.SubscriptionReady(key) {
						t.Fatal("unsubscribed topic is still wanted or ready")
					}
					if err := c.Recover(t.Context()); err != nil {
						t.Fatalf("recover after unsubscribe: %v", err)
					}
				}
				checkOperationError(t, err, wantErr)
				checkBrokerRequest(t, requests, test.op, testTopicRoute.TopicID, key)
				select {
				case req := <-requests:
					t.Fatalf("unexpected extra request: %+v", req)
				default:
				}
			})
		}
	}
}

func TestUnsubscribeByNameWhileRouteIsUnavailable(t *testing.T) {
	c := clientWithTestRoute()
	requests := attachTestBroker(t, c, testBrokerAddr, []byte{0})
	if err := c.Subscribe(t.Context(), testTopicRoute.Name); err != nil {
		t.Fatal(err)
	}
	checkBrokerRequest(t, requests, message.SUB, testTopicRoute.TopicID, testTopicRoute.LogicalID)

	base := c.MetadataCursor()
	next := base
	next.Revision++
	empty := message.NormalizeRoutes(message.RouteTable{Brokers: c.brokers})
	if err := c.acceptRouteBatch(testBrokerAddr, nil, message.RouteBatch{
		Cursor: next, After: base.Revision,
		RemovedRoutes: []string{testTopicRoute.LogicalID},
		Table:         message.RouteTable{Version: empty.Version},
	}); err != nil {
		t.Fatal(err)
	}

	if err := c.Unsubscribe(t.Context(), testTopicRoute.Name); err != nil {
		t.Fatal(err)
	}
	checkBrokerRequest(t, requests, message.UNSUB, testTopicRoute.TopicID, testTopicRoute.LogicalID)
	if _, wanted := c.desired[testTopicRoute.LogicalID]; wanted {
		t.Fatal("unsubscribed topic is still wanted")
	}

	restored := next
	restored.Revision++
	table := message.NormalizeRoutes(message.RouteTable{
		Brokers: empty.Brokers, Routes: []message.TopicRoute{testTopicRoute},
	})
	if err := c.acceptRouteBatch(testBrokerAddr, nil, message.RouteBatch{
		Cursor: restored, After: next.Revision, Table: table,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case req := <-requests:
		t.Fatalf("unexpected request after the route returned: %+v", req)
	default:
	}
}

func TestRecoverMovesSubscriptionUsingLogicalID(t *testing.T) {
	c := clientWithTestRoute()
	requests := attachTestBroker(t, c, testBrokerAddr, []byte{0})
	key := testTopicRoute.LogicalID
	if err := c.Subscribe(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	checkBrokerRequest(t, requests, message.SUB, testTopicRoute.TopicID, key)

	moved := testTopicRoute
	moved.TopicID++
	c.acceptRoutes(message.NormalizeRoutes(message.RouteTable{
		Routes:  []message.TopicRoute{moved},
		Brokers: []message.BrokerEndpoint{{ID: 1, TCPAddr: testBrokerAddr, Available: true}},
	}))
	if err := c.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkBrokerRequest(t, requests, message.UNSUB, testTopicRoute.TopicID, key)
	checkBrokerRequest(t, requests, message.SUB, moved.TopicID, key)
	if !c.SubscriptionReady(key) {
		t.Fatal("subscription was not restored on the new route")
	}
}

func TestUnsubscribeRejectsAmbiguousTopicNames(t *testing.T) {
	second := testTopicRoute
	second.LogicalID, second.BrokerID, second.TCPAddr = "other-orders", 2, "broker-b:9000"
	for _, test := range []struct {
		name   string
		routes []message.TopicRoute
	}{
		{name: "both routes active", routes: []message.TopicRoute{testTopicRoute, second}},
		{name: "subscribed route temporarily unavailable", routes: []message.TopicRoute{second}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := clientWithTestRoute()
			c.desired[testTopicRoute.LogicalID] = testTopicRoute.Name
			c.acceptRoutes(message.RouteTable{Routes: test.routes})

			if err := c.Unsubscribe(t.Context(), testTopicRoute.Name); err != errAmbiguousTopicName {
				t.Fatalf("Unsubscribe returned %v, want %v", err, errAmbiguousTopicName)
			}
			if _, wanted := c.desired[testTopicRoute.LogicalID]; !wanted {
				t.Fatal("ambiguous unsubscribe changed the subscription")
			}
			if err := c.Unsubscribe(t.Context(), testTopicRoute.LogicalID); err != nil {
				t.Fatalf("unsubscribe by logical ID: %v", err)
			}
			if _, wanted := c.desired[testTopicRoute.LogicalID]; wanted {
				t.Fatal("unsubscribe by logical ID did not cancel the subscription")
			}
		})
	}
}
