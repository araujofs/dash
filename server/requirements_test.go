package server

import (
	"context"
	dashclient "dash/client"
	"dash/consts"
	"dash/message"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// This is a functional availability check, not a latency benchmark. It exercises
// real TCP/RPC/UDP sockets and keeps the same application clients throughout.
func TestAvailabilitySingleSurvivorServesAllOriginalTopics(t *testing.T) {
	var nodes [3]*Server
	var listeners [3]net.Listener
	var stops [3]func()
	var keys [3]string
	for i := range nodes {
		nodes[i] = rpcTestServer(t, uint16(i+1))
		name := fmt.Sprintf("original-broker-%d", i+1)
		if err := nodes[i].AddTopic(name, &Client{Name: "availability-publisher"}); err != nil {
			t.Fatal(err)
		}
		keys[i] = nodes[i].Topics[name].LogicalID
		listeners[i] = rpcTestListener(t, "127.0.0.1:0")
	}
	for i, node := range nodes {
		var peers []PeerConfig
		for j, listener := range listeners {
			if i != j {
				peers = append(peers, PeerConfig{ID: uint16(j + 1), RPCAddr: listener.Addr().String()})
			}
		}
		stops[i] = runFailoverNode(t, node, listeners[i], peers)
	}
	awaitRPC(t, func() bool {
		for _, node := range nodes {
			if len(node.RoutingTable().Routes) != len(keys) {
				return false
			}
		}
		return true
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	seeds := []string{nodes[0].TcpAddr.String(), nodes[1].TcpAddr.String(), nodes[2].TcpAddr.String()}
	publisher := dashclient.New("availability-publisher", seeds)
	subscriber := dashclient.New("availability-subscriber", seeds)
	for _, c := range []*dashclient.Client{publisher, subscriber} {
		c.Timeout = 200 * time.Millisecond
		c.RetryInterval = 20 * time.Millisecond
		c.HealthInterval = 50 * time.Millisecond
		if err := c.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
	}
	for _, key := range keys {
		if err := subscriber.Subscribe(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	deliver := func(key, payload string) {
		t.Helper()
		if err := publisher.Publish(ctx, key, payload); err != nil {
			t.Fatalf("publish %s: %v", payload, err)
		}
		receiveCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		msg, err := subscriber.Receive(receiveCtx)
		if err != nil || msg.Payload != payload || msg.LogicalID != key || msg.Name != publisher.Name {
			t.Fatalf("expected delivery %s on %s; got %+v, %v", payload, key, msg, err)
		}
	}
	for i, key := range keys {
		deliver(key, fmt.Sprintf("before-failure-%d", i))
	}
	stops[0]()
	stops[1]()
	awaitRPC(t, func() bool {
		for _, key := range keys {
			a, err := publisher.Resolve(key)
			b, otherErr := subscriber.Resolve(key)
			if err != nil || otherErr != nil || a.BrokerID != 3 || b.BrokerID != 3 || !subscriber.SubscriptionReady(key) {
				return false
			}
		}
		return true
	})
	for i, key := range keys {
		deliver(key, fmt.Sprintf("single-survivor-%d", i))
	}
	key, err := publisher.CreateTopic(ctx, "created-without-majority")
	if err != nil {
		t.Fatal(err)
	}
	awaitRPC(t, func() bool { _, err := subscriber.Resolve(key); return err == nil })
	if err := subscriber.Subscribe(ctx, key); err != nil {
		t.Fatal(err)
	}
	deliver(key, "new-topic-with-one-broker")
	t.Log("Two brokers stopped: three original LogicalIDs delivered through B3; a new topic was created and delivered without reconnecting the application clients.")
}

// A test-only UDP relay discards exactly one in four publications. TCP control
// remains intact. This makes loss reproducible without changing the protocol or
// relying on accidental host overload. Production code is not instrumented.
func TestBestEffortControlledPacketLossDoesNotReplayAfterRecovery(t *testing.T) {
	s := rpcTestServer(t, 1)
	relay := udpSocket(t)
	target := s.UdpConfig[0].udpAddr
	for _, channel := range s.UdpConfig {
		channel.udpAddr = relay.LocalAddr().(*net.UDPAddr)
	}
	const sent = 40
	seen := make(chan string, sent+1)
	relayErrors := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		packet := make([]byte, consts.MAX_SEND_MESSAGE_SIZE)
		for {
			n, _, err := relay.ReadFromUDP(packet)
			if err != nil {
				return
			}
			msg, err := message.DecodeDataMessage(packet[:n])
			if err != nil {
				relayErrors <- err
				return
			}
			seen <- msg.Payload
			if strings.HasPrefix(msg.Payload, "probe-") {
				index, err := strconv.Atoi(strings.TrimPrefix(msg.Payload, "probe-"))
				if err != nil {
					relayErrors <- err
					return
				}
				if index%4 == 0 {
					continue
				}
			}
			if _, err := relay.WriteToUDP(packet[:n], target); err != nil {
				relayErrors <- err
				return
			}
		}
	}()
	t.Cleanup(func() { relay.Close(); <-done })
	runFailoverNode(t, s, rpcTestListener(t, "127.0.0.1:0"), nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	publisher := dashclient.New("best-effort-publisher", []string{s.TcpAddr.String()})
	subscriber := dashclient.New("best-effort-subscriber", []string{s.TcpAddr.String()})
	for _, c := range []*dashclient.Client{publisher, subscriber} {
		if err := c.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
	}
	key, err := publisher.CreateTopic(ctx, "controlled-loss")
	if err != nil {
		t.Fatal(err)
	}
	awaitRPC(t, func() bool { _, err := subscriber.Resolve(key); return err == nil })
	if err := subscriber.Subscribe(ctx, key); err != nil {
		t.Fatal(err)
	}
	for i := range sent {
		if err := publisher.Publish(ctx, key, fmt.Sprintf("probe-%d", i)); err != nil {
			t.Fatalf("local UDP send %d failed: %v", i, err)
		}
	}
	observed := make(map[string]bool)
	for range sent {
		select {
		case payload := <-seen:
			if observed[payload] {
				t.Fatalf("publication retransmitted: %s", payload)
			}
			observed[payload] = true
		case err := <-relayErrors:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal("relay did not observe all publications")
		}
	}
	received := make(map[string]bool)
	for range sent - sent/4 {
		receiveCtx, stop := context.WithTimeout(ctx, time.Second)
		msg, err := subscriber.Receive(receiveCtx)
		stop()
		if err != nil {
			t.Fatal(err)
		}
		if received[msg.Payload] || !observed[msg.Payload] || msg.LogicalID != key {
			t.Fatalf("unexpected or duplicate delivery: %+v", msg)
		}
		received[msg.Payload] = true
	}
	for i := range sent {
		if got, want := received[fmt.Sprintf("probe-%d", i)], i%4 != 0; got != want {
			t.Fatalf("probe-%d delivered=%v; want %v", i, got, want)
		}
	}
	for _, c := range []*dashclient.Client{publisher, subscriber} {
		if err := c.Recover(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := publisher.Publish(ctx, key, "after-metadata-recovery"); err != nil {
		t.Fatal(err)
	}
	receiveCtx, stop := context.WithTimeout(ctx, time.Second)
	msg, err := subscriber.Receive(receiveCtx)
	stop()
	if err != nil || msg.Payload != "after-metadata-recovery" {
		t.Fatalf("fresh message after recovery: %+v, %v", msg, err)
	}
	quietCtx, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	defer stop()
	if msg, err := subscriber.Receive(quietCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected no replay in observation window; got %+v, %v", msg, err)
	}
	t.Log("40 successful local sends; 10 packets deliberately discarded; exactly 30 original deliveries; metadata recovery delivered a fresh message without replay in a 200 ms observation window.")
}
