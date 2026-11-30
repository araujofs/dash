package main

import (
	"bytes"
	"context"
	"dash/server"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestConsoleSessionPublishesReceivesAndDeletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	broker, err := server.NewPersistentServer(1, 0, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	done := make(chan error, 1)
	go func() { done <- broker.Run(ctx, server.RPCConfig{ListenAddr: "127.0.0.1:0"}) }()
	defer func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	var out bytes.Buffer
	input := "create orders\nsub orders\nready orders\npub orders hello world\nwait 100ms\nunsub orders\ndel orders\nroutes\nquit\n"
	if err := run(ctx, []string{"--name", "alice", "--seeds", broker.TcpAddr.String()}, strings.NewReader(input), &out); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&out)
	events := map[string]bool{}
	for {
		var record struct {
			Event string          `json:"event"`
			Error string          `json:"error"`
			Data  json.RawMessage `json:"data"`
		}
		if err := decoder.Decode(&record); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatal(err)
		}
		if record.Error != "" {
			t.Fatalf("command %s: %s", record.Event, record.Error)
		}
		events[record.Event] = true
		if record.Event == "message" {
			var msg struct {
				LogicalID string
				Payload   string
			}
			if err := json.Unmarshal(record.Data, &msg); err != nil {
				t.Fatal(err)
			}
			if msg.Payload != "hello world" || msg.LogicalID == "" {
				t.Fatalf("invalid delivery: %+v", msg)
			}
		}
		if record.Event == "ready" && string(record.Data) != "true" {
			t.Fatalf("subscription not ready: %s", record.Data)
		}
		if record.Event == "routes" && string(record.Data) != "[]" && string(record.Data) != "null" {
			t.Fatalf("deleted route persisted: %s", record.Data)
		}
	}
	for _, event := range []string{"connected", "create", "sub", "ready", "pub", "message", "unsub", "del", "routes"} {
		if !events[event] {
			t.Errorf("missing %s", event)
		}
	}
}
