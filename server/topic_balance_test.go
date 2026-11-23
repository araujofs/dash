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
