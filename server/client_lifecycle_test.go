package server

import (
	dashclient "dash/client"
	"testing"
)

func TestClientReconnectsAfterClose(t *testing.T) {
	broker := rpcTestServer(t, 1)
	runFailoverNode(t, broker, rpcTestListener(t, "127.0.0.1:0"), nil)
	c := dashclient.New("subscriber", []string{broker.TcpAddr.String()})
	t.Cleanup(func() { c.Close() })
	ctx := t.Context()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	key, err := c.CreateTopic(ctx, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Subscribe(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c.SubscriptionReady(key) {
		t.Fatal("subscription remained ready after closing the client")
	}
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("connect after Close: %v", err)
	}
	if !c.SubscriptionReady(key) {
		t.Fatal("reopened client did not restore the subscription")
	}
}
