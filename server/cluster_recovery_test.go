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

func TestPersistentThreeBrokerRecoveryWithLiveClients(t *testing.T) {
	var nodes [3]*Server
	var listeners [3]net.Listener
	var dirs, rpcAddresses [3]string
	var ports [3]int
	var stops [3]func()
	for i := range nodes {
		dirs[i] = t.TempDir()
		nodes[i] = persistentTestServer(t, uint16(i+1), 0, dirs[i])
		ports[i] = nodes[i].TcpAddr.Port
		listeners[i] = rpcTestListener(t, "127.0.0.1:0")
		rpcAddresses[i] = listeners[i].Addr().String()
	}
	peers := func(index int) []PeerConfig {
		var result []PeerConfig
		for j, address := range rpcAddresses {
			if j != index {
				result = append(result, PeerConfig{ID: uint16(j + 1), RPCAddr: address})
			}
		}
		return result
	}
	for i := range nodes {
		stops[i] = runFailoverNode(t, nodes[i], listeners[i], peers(i))
	}
	awaitRPC(t, func() bool {
		for i, node := range nodes {
			for j := range nodes {
				if i != j && !remoteStatus(node, uint16(j+1)).Synced {
					return false
				}
			}
		}
		return true
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	publisher := dashclient.New("publisher", []string{nodes[0].TcpAddr.String()})
	subscriber := dashclient.New("subscriber", []string{nodes[0].TcpAddr.String()})
	for _, c := range []*dashclient.Client{publisher, subscriber} {
		c.Timeout = 150 * time.Millisecond
		c.RetryInterval = 20 * time.Millisecond
		if err := c.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
	}
	key, err := publisher.CreateTopic(ctx, "orders")
	if err != nil {
		t.Fatal(err)
	}
	// A second home verifies that recovery does not move every topic to broker 1.
	if err := nodes[2].AddTopic("payments", &Client{Name: "publisher"}); err != nil {
		t.Fatal(err)
	}
	nodes[2].mu.RLock()
	second := nodes[2].Topics["payments"].LogicalID
	nodes[2].mu.RUnlock()
	if err := nodes[2].AddTopic("deleted-while-home-offline", &Client{Name: "publisher"}); err != nil {
		t.Fatal(err)
	}
	nodes[2].mu.RLock()
	deleted := nodes[2].Topics["deleted-while-home-offline"].LogicalID
	nodes[2].mu.RUnlock()
	awaitRPC(t, func() bool {
		for _, node := range nodes {
			state, _ := node.metadata.Snapshot()
			for _, logical := range []string{key, second, deleted} {
				if !slices.ContainsFunc(state.KnownTopics, func(topic TopicMetadata) bool { return topic.LogicalID == logical }) {
					return false
				}
			}
		}
		return len(subscriber.Routes()) == 3 && len(publisher.Routes()) == 3
	})
	for _, logical := range []string{key, second} {
		if err := subscriber.Subscribe(ctx, logical); err != nil {
			t.Fatal(err)
		}
	}
	deliver := func(logical, payload string) {
		t.Helper()
		if err := publisher.Publish(ctx, logical, payload); err != nil {
			t.Fatal(err)
		}
		receiveCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		msg, err := subscriber.Receive(receiveCtx)
		if err != nil || msg.Payload != payload || msg.Name != "publisher" {
			t.Fatalf("delivery after recovery: %+v, %v", msg, err)
		}
	}
	deliver(key, "before-failure")
	stops[0]()
	awaitRPC(t, func() bool {
		a, err := subscriber.Resolve(key)
		b, otherErr := publisher.Resolve(key)
		return err == nil && otherErr == nil && a.BrokerID != 1 && a.BrokerID == b.BrokerID && subscriber.SubscriptionReady(key)
	})
	deliver(key, "during-failover")
	if err := publisher.DeleteTopic(ctx, deleted); err != nil {
		t.Fatal(err)
	}
	awaitRPC(t, func() bool {
		for _, node := range nodes[1:] {
			state, _ := node.metadata.Snapshot()
			if !slices.ContainsFunc(state.RemovedTopics, func(topic TopicMetadata) bool { return topic.LogicalID == deleted }) {
				return false
			}
		}
		return true
	})
	before := subscriber.MetadataCursor()
	stops[1]()
	stops[2]()
	// Restart out of order. Broker 1's disk predates the deletion; the other
	// copies must teach it that tombstone before the cluster has converged.
	for _, i := range []int{2, 1, 0} {
		nodes[i] = persistentTestServer(t, uint16(i+1), ports[i], dirs[i])
		listeners[i] = rpcTestListener(t, rpcAddresses[i])
		stops[i] = runFailoverNode(t, nodes[i], listeners[i], peers(i))
	}
	awaitRPC(t, func() bool {
		for _, node := range nodes {
			table := node.RoutingTable()
			if len(table.Routes) != 2 {
				return false
			}
			if !slices.ContainsFunc(table.Routes, func(route message.TopicRoute) bool {
				return route.LogicalID == key && route.BrokerID == 1 && route.HomeBrokerID == 1 && route.OwnerName == "publisher"
			}) {
				return false
			}
			if !slices.ContainsFunc(table.Routes, func(route message.TopicRoute) bool { return route.LogicalID == second && route.BrokerID == 3 }) {
				return false
			}
			state, _ := node.metadata.Snapshot()
			if !slices.ContainsFunc(state.RemovedTopics, func(topic TopicMetadata) bool { return topic.LogicalID == deleted }) {
				return false
			}
		}
		// Agreement on an old backup route is not enough: the backup can
		// already have released its hosting claim during return to home.
		expected := make(map[string]message.TopicRoute)
		for _, route := range nodes[0].RoutingTable().Routes {
			expected[route.LogicalID] = route
		}
		for _, logical := range []string{key, second} {
			a, err := publisher.Resolve(logical)
			b, otherErr := subscriber.Resolve(logical)
			if err != nil || otherErr != nil || a != expected[logical] || b != expected[logical] || !subscriber.SubscriptionReady(logical) {
				return false
			}
		}
		return len(subscriber.Routes()) == 2 && subscriber.MetadataCursor().Valid() && !subscriber.MetadataCursor().SameHistory(before)
	})
	deliver(key, "after-cluster-restart")
	deliver(second, "other-home-after-restart")
	// Deleted identities stay gone even after the stale broker learned and saved
	// their tombstones and is independently restarted once more.
	stops[0]()
	nodes[0] = persistentTestServer(t, 1, ports[0], dirs[0])
	state, _ := nodes[0].metadata.Snapshot()
	if !slices.ContainsFunc(state.RemovedTopics, func(topic TopicMetadata) bool { return topic.LogicalID == deleted }) {
		t.Fatal("learned tombstone was not saved on the stale broker")
	}
}
