package server

import (
	"context"
	dashclient "dash/client"
	"dash/message"
	"net"
	"slices"
	"testing"
	"time"
)

func TestClientDistributesNewTopicsAcrossBrokers(t *testing.T) {
	const brokerCount = 3
	var brokers [brokerCount]*Server
	var listeners [brokerCount]net.Listener
	for i := range brokers {
		brokers[i] = rpcTestServer(t, uint16(i+1))
		listeners[i] = rpcTestListener(t, "127.0.0.1:0")
	}
	for i, broker := range brokers {
		peers := make([]PeerConfig, 0, brokerCount-1)
		for j, listener := range listeners {
			if i != j {
				peers = append(peers, PeerConfig{ID: brokers[j].Id, RPCAddr: listener.Addr().String()})
			}
		}
		runFailoverNode(t, broker, listeners[i], peers)
	}

	bootstrap := brokers[0]
	awaitRPC(t, func() bool {
		for _, broker := range brokers[1:] {
			status := remoteStatus(bootstrap, broker.Id)
			if !status.Synced || status.Metadata.TCPAddr != broker.TcpAddr.String() {
				return false
			}
		}
		return true
	})

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	seeds := []string{bootstrap.TcpAddr.String()}
	publisher := dashclient.New("publisher", seeds)
	if err := publisher.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { publisher.Close() })

	var routes []message.TopicRoute
	for i, name := range []string{"orders", "payments", "shipments"} {
		key, err := publisher.CreateTopic(ctx, name)
		if err != nil {
			t.Fatalf("create topic %q: %v", name, err)
		}
		awaitRPC(t, func() bool {
			for _, broker := range brokers {
				if !slices.ContainsFunc(broker.RoutingTable().Routes, func(route message.TopicRoute) bool {
					return route.LogicalID == key
				}) {
					return false
				}
			}
			_, err := publisher.Resolve(key)
			return err == nil
		})
		route, err := publisher.Resolve(key)
		if err != nil || route.BrokerID != brokers[i].Id {
			t.Fatalf("route for %q = %+v, %v; want broker %d", name, route, err, brokers[i].Id)
		}
		routes = append(routes, route)
	}

	subscriber := dashclient.New("subscriber", seeds)
	if err := subscriber.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { subscriber.Close() })

	for _, route := range routes {
		if err := subscriber.Subscribe(ctx, route.LogicalID); err != nil {
			t.Fatalf("subscribe to %q: %v", route.Name, err)
		}
		if err := publisher.Publish(ctx, route.LogicalID, route.Name); err != nil {
			t.Fatalf("publish to %q: %v", route.Name, err)
		}
		receiveCtx, stop := context.WithTimeout(ctx, time.Second)
		msg, err := subscriber.Receive(receiveCtx)
		stop()
		if err != nil {
			t.Fatalf("receive from %q: %v", route.Name, err)
		}
		if msg.Topic != route.TopicID || msg.Payload != route.Name || msg.Name != publisher.Name {
			t.Fatalf("unexpected delivery from %q: %+v", route.Name, msg)
		}
	}
}

func TestCreationAndCatalogPushDoNotWaitForRPCPropagation(t *testing.T) {
	var nodes [3]*Server
	var listeners [3]net.Listener
	for i := range nodes {
		nodes[i] = rpcTestServer(t, uint16(i+1))
		listeners[i] = rpcTestListener(t, "127.0.0.1:0")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var stops []func()
	for i, node := range nodes {
		for _, serve := range []func(context.Context) error{node.ListenTCP, node.ListenUDP} {
			done := make(chan error, 1)
			go func(serve func(context.Context) error) { done <- serve(ctx) }(serve)
			t.Cleanup(func() { cancel(); node.Close(); <-done })
		}
		var peers []PeerConfig
		for j, l := range listeners {
			if i != j {
				peers = append(peers, PeerConfig{ID: uint16(j + 1), RPCAddr: l.Addr().String()})
			}
		}
		stops = append(stops, startRPC(t, node, listeners[i], peers, 20*time.Millisecond))
	}
	awaitRPC(t, func() bool { return remoteStatus(nodes[0], 2).Synced && remoteStatus(nodes[0], 3).Synced })
	publisher := dashclient.New("direct", []string{nodes[0].TcpAddr.String()})
	observer := dashclient.New("observer", []string{nodes[0].TcpAddr.String()})
	for _, c := range []*dashclient.Client{publisher, observer} {
		c.Timeout = 200 * time.Millisecond
		c.RetryInterval = 25 * time.Millisecond
		if err := c.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
	}
	if len(publisher.MetadataCursors()) != 3 || len(observer.MetadataCursors()) != 3 {
		t.Fatal("client did not discover and synchronize all three origins")
	}
	for _, stop := range stops {
		stop()
	}
	for i, name := range []string{"orders", "payments", "shipments"} {
		key, err := publisher.CreateTopic(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		route, err := publisher.Resolve(key)
		if err != nil || route.BrokerID != uint16(i+1) {
			t.Fatalf("creation was not immediately usable: %+v %v", route, err)
		}
		if err := publisher.Subscribe(ctx, key); err != nil {
			t.Fatal("immediate subscription failed", err)
		}
		if err := publisher.Publish(ctx, key, name); err != nil {
			t.Fatal(err)
		}
		receiveCtx, stop := context.WithTimeout(ctx, time.Second)
		msg, err := publisher.Receive(receiveCtx)
		stop()
		if err != nil || msg.LogicalID != key || msg.Payload != name {
			t.Fatalf("immediate delivery: %+v %v", msg, err)
		}
		awaitRPC(t, func() bool { _, err := observer.Resolve(key); return err == nil })
		if i > 0 {
			for _, r := range nodes[0].RoutingTable().Routes {
				if r.LogicalID == key {
					t.Fatal("test unexpectedly relied on RPC propagation")
				}
			}
		}
	}
}
