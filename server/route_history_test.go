package server

import (
	"context"
	"dash/consts"
	"dash/message"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestClientRouteHistory(t *testing.T) {
	s := rpcTestServer(t, 1)
	s.RouteSync = RouteSyncConfig{HistoryEvents: 2, HistoryBytes: 1024 * 1024}
	owner := &Client{Name: "owner"}
	for i := range 20 {
		if err := s.AddTopic(fmt.Sprint(i), owner); err != nil {
			t.Fatal(err)
		}
	}
	base := s.RouteChanges(message.MetadataCursor{})
	table, cursor, err := message.ApplyRouteBatch(message.RouteTable{}, message.MetadataCursor{}, base)
	if err != nil || !base.Snapshot {
		t.Fatalf("initial snapshot: %v", err)
	}
	if err := s.AddTopic("new", owner); err != nil {
		t.Fatal(err)
	}
	delta := s.RouteChanges(cursor)
	if delta.Snapshot || len(delta.Table.Routes) != 1 || len(delta.Table.Brokers) != 0 || len(delta.Encode()) >= len(base.Encode()) {
		t.Fatal("small change resent the whole table")
	}
	if same := s.RouteChanges(cursor); !reflect.DeepEqual(same, delta) {
		t.Fatal("reading history advanced its revision")
	}
	table, next, err := message.ApplyRouteBatch(table, cursor, delta)
	if err != nil || !reflect.DeepEqual(table, s.LocalCatalog()) {
		t.Fatalf("delta differs from full table: %v", err)
	}
	if err := s.RemoveTopic("new", owner); err != nil {
		t.Fatal(err)
	}
	deletion := s.RouteChanges(next)
	if deletion.Snapshot || len(deletion.RemovedRoutes) != 1 || len(deletion.Table.Deleted) != 1 {
		t.Fatal("missing removal delta")
	}
	caughtUp, caughtCursor, err := message.ApplyRouteBatch(base.Table, cursor, s.RouteChanges(cursor))
	if err != nil || caughtCursor != deletion.Cursor || !reflect.DeepEqual(caughtUp, s.LocalCatalog()) {
		t.Fatal("retained backlog did not catch up in one batch", err)
	}
	if err := s.AddTopic("another", owner); err != nil {
		t.Fatal(err)
	}
	s.RouteChanges(deletion.Cursor)
	if expired := s.RouteChanges(cursor); !expired.Snapshot {
		t.Fatal("expired cursor did not get a snapshot")
	}
	other := next
	other.Origin = 2
	if !s.RouteChanges(other).Snapshot {
		t.Fatal("another origin's cursor was accepted")
	}
}

func TestRouteTransferPagesAndResume(t *testing.T) {
	s := rpcTestServer(t, 1)
	for i := range 12 {
		if err := s.AddTopic(fmt.Sprint(i)+strings.Repeat("x", 100), &Client{Name: "owner"}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.ListenTCP(ctx) }()
	t.Cleanup(func() { cancel(); s.Close(); <-done })
	connect := func() net.Conn {
		conn, err := net.Dial("tcp", s.TcpAddr.String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		conn.SetDeadline(time.Now().Add(3 * time.Second))
		if err := message.WriteControlMessage(conn, message.NewControlMessage(message.IDENTIFY, 0, []byte("wire-client"))); err != nil {
			t.Fatal(err)
		}
		if _, err := message.ReadControlMessage(conn); err != nil {
			t.Fatal(err)
		}
		return conn
	}
	conn := connect()
	readBatch := func() (message.Operation, message.RouteBatch, int) {
		var data []byte
		var version string
		pages := 0
		var op message.Operation
		for {
			msg, err := message.ReadControlMessage(conn)
			if err != nil {
				t.Fatal(err)
			}
			if len(msg.Payload) > consts.MAX_CONTROL_PAYLOAD_SIZE {
				t.Fatal("oversized control payload")
			}
			page, err := message.DecodeRoutePage(msg.Payload)
			if err != nil {
				t.Fatal(err)
			}
			if pages == 0 {
				version, op = page.Version, msg.Operation
			}
			if page.Version != version || page.Offset != uint64(len(data)) || msg.Operation != op {
				t.Fatal("interleaved or incomplete batch")
			}
			data = append(data, page.Data...)
			pages++
			if page.Done {
				break
			}
		}
		if message.RouteBatchID(data) != version {
			t.Fatal("batch checksum mismatch")
		}
		batch, err := message.DecodeRouteBatch(data)
		if err != nil {
			t.Fatal(err)
		}
		return op, batch, pages
	}
	if err := message.WriteControlMessage(conn, message.NewControlMessage(message.GET_META, 0, nil)); err != nil {
		t.Fatal(err)
	}
	_, base, pages := readBatch()
	if !base.Snapshot || pages < 2 {
		t.Fatal("snapshot was not paginated")
	}
	if err := s.AddTopic("pushed", &Client{Name: "owner"}); err != nil {
		t.Fatal(err)
	}
	op, delta, _ := readBatch()
	if op != message.UPD_META || delta.Snapshot || delta.After != base.Cursor.Revision || len(delta.Table.Routes) != 1 {
		t.Fatal("push was not incremental")
	}
	if err := message.WriteControlMessage(conn, message.NewControlMessage(message.UPD_META, 0, delta.Cursor.Encode())); err != nil {
		t.Fatal(err)
	}
	// Re-requesting an older valid cursor exercises the same incremental protocol.
	if err := message.WriteControlMessage(conn, message.NewControlMessage(message.GET_META, 0, base.Cursor.Encode())); err != nil {
		t.Fatal(err)
	}
	op, resumed, _ := readBatch()
	if op != message.GET_META || !reflect.DeepEqual(delta, resumed) {
		t.Fatal("cursor resumption lost the retained delta")
	}
}
