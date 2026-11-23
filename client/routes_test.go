package client

import (
	"dash/message"
	"slices"
	"testing"
)

func TestAcceptRoutesReplacesBrokerEndpoints(t *testing.T) {
	c := clientWithTestRoute()
	table := message.RouteTable{
		Version: "routes-v2",
		Brokers: []message.BrokerEndpoint{
			{ID: 2, TCPAddr: "broker-b:9000", Available: true},
			{ID: 3, TCPAddr: "broker-c:9000", Available: false},
		},
	}
	want := slices.Clone(table.Brokers)
	c.acceptRoutes(table)
	table.Brokers[0].TCPAddr = "changed-after-update:9000"

	if c.version != "routes-v2" || len(c.Routes()) != 0 {
		t.Fatalf("metadata version = %q, routes = %v", c.version, c.Routes())
	}
	if !slices.Equal(c.brokers, want) {
		t.Fatalf("broker endpoints = %+v, want %+v", c.brokers, want)
	}
	for _, broker := range want {
		if !c.seeds[broker.TCPAddr] {
			t.Errorf("broker %q was not learned from metadata", broker.TCPAddr)
		}
	}
}
