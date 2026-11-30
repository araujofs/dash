package client

import (
	"dash/message"
	"fmt"
	"slices"
	"testing"
)

func TestCreateTopicSelectsBroker(t *testing.T) {
	for _, test := range []struct {
		name          string
		hostedBy      []uint16
		available     []uint16
		unreachable   uint16
		wantBroker    uint16
		wantRejection bool
	}{
		{name: "empty broker", hostedBy: []uint16{1, 1, 2}, available: []uint16{1, 2, 3}, wantBroker: 3},
		{name: "tie by broker ID", hostedBy: []uint16{1}, available: []uint16{1, 2, 3}, wantBroker: 2},
		{name: "unavailable broker", hostedBy: []uint16{1, 1, 2}, available: []uint16{1, 2}, wantBroker: 2},
		{name: "connection failure", hostedBy: []uint16{1, 1, 2}, available: []uint16{1, 2, 3}, unreachable: 3, wantBroker: 2},
		{name: "no available broker"},
		{name: "ADD rejected", hostedBy: []uint16{1, 1, 2}, available: []uint16{1, 2, 3}, wantBroker: 3, wantRejection: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := New("publisher", []string{testBrokerAddr})
			addresses := map[uint16]string{1: testBrokerAddr, 2: "broker-b:9000", 3: "broker-c:9000"}
			observed := make(map[uint16]<-chan *message.ControlMessage, len(addresses))
			table := message.RouteTable{Version: "routes-v1"}
			for _, id := range []uint16{3, 1, 2} {
				address := addresses[id]
				table.Brokers = append(table.Brokers, message.BrokerEndpoint{
					ID: id, TCPAddr: address, Available: slices.Contains(test.available, id),
				})
				if id == test.unreachable {
					continue
				}
				reply := append([]byte{0, 0, 4}, "new-topic-key"...)
				if id == test.wantBroker && test.wantRejection {
					reply = append([]byte{1}, "topic already exists"...)
				}
				observed[id] = attachTestBroker(t, c, address, reply)
			}
			for i, id := range test.hostedBy {
				table.Routes = append(table.Routes, message.TopicRoute{
					LogicalID: fmt.Sprintf("existing-topic-%d", i), Name: fmt.Sprintf("existing-topic-%d", i), BrokerID: id, TopicID: uint16(i + 1), TCPAddr: addresses[id], HomeBrokerID: id,
				})
			}
			c.acceptRoutes(table)

			key, err := c.CreateTopic(t.Context(), "new-topic")
			switch {
			case test.wantBroker == 0:
				checkOperationError(t, err, "no broker available to create topic")
			case test.wantRejection:
				checkOperationError(t, err, "topic already exists")
			default:
				checkOperationError(t, err, "")
				if key != "new-topic-key" {
					t.Fatalf("logical ID = %q, want new-topic-key", key)
				}
			}

			for id, requests := range observed {
				if id == test.wantBroker {
					checkBrokerRequest(t, requests, message.ADD, 0, "new-topic")
				}
				select {
				case request := <-requests:
					t.Fatalf("unexpected request to broker %d: %+v", id, request)
				default:
				}
			}
		})
	}
}
