package client

import (
	"context"
	"dash/message"
	"errors"
	"net"
	"testing"
	"time"
)

func newUDPReceiver(t *testing.T) *Client {
	t.Helper()
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { udp.Close() })
	c := New("subscriber", nil)
	c.UDPConn = udp
	return c
}

func TestReceiveHonorsShortDeadline(t *testing.T) {
	c := newUDPReceiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Receive(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Receive returned %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed >= 150*time.Millisecond {
		t.Fatalf("Receive took %s with a 10ms deadline", elapsed)
	}
}

func TestReceiveCancellationIsIsolated(t *testing.T) {
	c := newUDPReceiver(t)
	gate := make(chan struct{}, 1)
	c.receiveGate = gate
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	firstDone := make(chan error, 1)
	go func() {
		_, err := c.Receive(firstCtx)
		firstDone <- err
	}()
	readyTimeout := time.NewTimer(time.Second)
	defer readyTimeout.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for len(gate) == 0 {
		select {
		case <-readyTimeout.C:
			t.Fatal("first reader did not start")
		case <-ticker.C:
		}
	}

	waitCtx, cancelWait := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancelWait()
	if _, err := c.Receive(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting Receive returned %v, want deadline exceeded", err)
	}
	select {
	case err := <-firstDone:
		t.Fatalf("waiting reader interrupted the active reader: %v", err)
	default:
	}
	cancelFirst()
	select {
	case err := <-firstDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("active reader returned %v, want cancellation", err)
		}
	case <-time.After(150 * time.Millisecond):
		t.Fatal("canceling the active reader did not interrupt its UDP read")
	}

	sender, err := net.DialUDP("udp4", nil, c.UDPConn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	want := message.NewMessage(message.FORWARDING, 7, 1, "next message")
	want.LogicalID = "orders-key"
	if _, err := sender.Write(want.Encode()); err != nil {
		t.Fatal(err)
	}
	nextCtx, cancelNext := context.WithTimeout(t.Context(), time.Second)
	defer cancelNext()
	got, err := c.Receive(nextCtx)
	if err != nil || *got != *want {
		t.Fatalf("Receive after cancellation = %+v, %v, want %+v", got, err, want)
	}
}
