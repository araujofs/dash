package client

import (
	"dash/message"
	"errors"
	"fmt"
	"net"
	"reflect"
	"testing"
	"time"
)

func TestMetadataAssemblyOverlapAndGapRecovery(t *testing.T) {
	c := New("client", []string{"broker"})
	local, remote := net.Pipe()
	t.Cleanup(func() { remote.Close() })
	applied := make(chan error, 1)
	session := newControlConnection(local, func(batch message.RouteBatch) error {
		err := c.acceptRouteBatch("broker", nil, batch)
		applied <- err
		return err
	}, nil)
	t.Cleanup(session.close)
	remote.SetDeadline(time.Now().Add(3 * time.Second))
	table := message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{{LogicalID: "a", BrokerID: 1, TopicID: 2}}, Brokers: []message.BrokerEndpoint{{ID: 1, TCPAddr: "broker", Available: true}}})
	batch := message.RouteBatch{Snapshot: true, Cursor: message.MetadataCursor{Origin: 1, Generation: "g", Revision: 1}, Table: table}
	data := batch.Encode()
	send := func(op message.Operation, data []byte, offset int, fragment []byte, done bool) {
		t.Helper()
		page := message.RoutePage{Version: message.RouteBatchID(data), Offset: uint64(offset), Data: fragment, Done: done}
		if err := message.WriteControlMessage(remote, message.NewControlMessage(op, 0, page.Encode())); err != nil {
			t.Fatal(err)
		}
	}
	waitApplied := func() {
		t.Helper()
		select {
		case err := <-applied:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("route batch not applied")
		}
	}
	middle := len(data) / 2
	send(message.GET_META, data, 0, data[:middle], false)
	if c.MetadataCursor().Valid() || len(c.Routes()) != 0 {
		t.Fatal("partial batch became visible")
	}
	send(message.GET_META, data, middle, data[middle:], true)
	waitApplied()

	requestDone := make(chan error, 1)
	go func() {
		_, err := c.request(t.Context(), session, message.GET_META, 0, batch.Cursor.Encode())
		requestDone <- err
	}()
	request, err := message.ReadControlMessage(remote)
	if err != nil || request.Operation != message.GET_META {
		t.Fatalf("expected GET_META request, got %+v, %v", request, err)
	}
	if from, err := message.DecodeMetadataCursor(request.Payload); err != nil || from != batch.Cursor {
		t.Fatalf("GET_META cursor = %+v, %v, want %+v", from, err, batch.Cursor)
	}

	moved := table.Routes[0]
	moved.TopicID++
	updated := message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{moved}, Brokers: table.Brokers})
	pushCursor := batch.Cursor
	pushCursor.Revision++
	data = (message.RouteBatch{After: batch.Cursor.Revision, Cursor: pushCursor, Table: message.RouteTable{Version: updated.Version, Routes: updated.Routes}}).Encode()
	send(message.UPD_META, data, 0, data, true)
	waitApplied()
	ack, err := message.ReadControlMessage(remote)
	if err != nil || ack.Operation != message.UPD_META || c.MetadataCursor() != pushCursor {
		t.Fatalf("push was not acknowledged at revision %d: %+v, %v", pushCursor.Revision, ack, err)
	}

	added := message.TopicRoute{LogicalID: "b", BrokerID: 1, TopicID: 4}
	final := message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{moved, added}, Brokers: table.Brokers})
	finalCursor := pushCursor
	finalCursor.Revision++
	data = (message.RouteBatch{After: batch.Cursor.Revision, Cursor: finalCursor, Table: message.RouteTable{Version: final.Version, Routes: final.Routes}}).Encode()
	send(message.GET_META, data, 0, data, true)
	waitApplied()
	if err := <-requestDone; err != nil {
		t.Fatalf("overlapping GET_META response closed the request: %v", err)
	}
	if c.MetadataCursor() != finalCursor || !reflect.DeepEqual(c.Routes(), final.Routes) {
		t.Fatal("overlapping GET_META response did not install the final routes")
	}
	before := c.Routes()
	bad := batch
	bad.Snapshot = false
	bad.After = 8
	bad.Cursor.Revision = 9
	bad.Table = message.RouteTable{Version: final.Version}
	data = bad.Encode()
	send(message.GET_META, data, 0, data, true)
	select {
	case <-session.done:
	case <-time.After(time.Second):
		t.Fatal("gap did not trigger reconnection")
	}
	if c.MetadataCursor().Valid() || !reflect.DeepEqual(before, c.Routes()) {
		t.Fatal("gap corrupted the table or retained an unusable cursor")
	}
}

func TestIndependentCatalogSources(t *testing.T) {
	c := New("client", nil)
	for _, id := range []uint16{2, 1} {
		address := fmt.Sprintf("broker-%d", id)
		table := message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{{LogicalID: address, BrokerID: id, TopicID: 1, HomeBrokerID: id}}, Brokers: []message.BrokerEndpoint{{ID: id, TCPAddr: address}}})
		if err := c.acceptRouteBatch(address, nil, message.RouteBatch{Snapshot: true, Cursor: message.MetadataCursor{Origin: id, Generation: address, Revision: 1}, Table: table}); err != nil {
			t.Fatal(err)
		}
	}
	if len(c.Routes()) != 2 || len(c.MetadataCursors()) != 2 {
		t.Fatal("catalogs overwrote each other")
	}
}

func TestReplacedConnectionCannotRestoreAnOldGeneration(t *testing.T) {
	c := New("client", nil)
	old, oldPeer := net.Pipe()
	defer old.Close()
	defer oldPeer.Close()
	current, currentPeer := net.Pipe()
	defer current.Close()
	defer currentPeer.Close()
	c.sessions["broker"] = &controlConnection{conn: current}
	batch := message.RouteBatch{Snapshot: true, Cursor: message.MetadataCursor{Origin: 1, Generation: "new", Revision: 1}, Table: message.NormalizeRoutes(message.RouteTable{})}
	if err := c.acceptRouteBatch("broker", current, batch); err != nil {
		t.Fatal(err)
	}
	batch.Cursor.Generation = "old"
	if err := c.acceptRouteBatch("broker", old, batch); !errors.Is(err, errInactiveMetadataSource) {
		t.Fatal("replaced connection was allowed to update metadata")
	}
	if c.MetadataCursor().Generation != "new" {
		t.Fatal("late notification restored an old journal generation")
	}
}

func TestCatalogCompositionIsIndependentOfArrivalOrder(t *testing.T) {
	key := "shared"
	home := message.TopicRoute{LogicalID: key, Name: "orders", BrokerID: 2, TopicID: 8, HomeBrokerID: 2, TCPAddr: "b2"}
	backup := home
	backup.BrokerID = 3
	backup.TopicID = 12
	backup.TCPAddr = "b3"
	for _, order := range [][]message.TopicRoute{{home, backup}, {backup, home}} {
		c := New("client", nil)
		apply := func(address string, id uint16, revision uint64, routes []message.TopicRoute, deleted []string) {
			t.Helper()
			table := message.NormalizeRoutes(message.RouteTable{Routes: routes, Deleted: deleted, Brokers: []message.BrokerEndpoint{{ID: id, TCPAddr: address}}})
			if err := c.acceptRouteBatch(address, nil, message.RouteBatch{Snapshot: true, Cursor: message.MetadataCursor{Origin: id, Generation: address, Revision: revision}, Table: table}); err != nil {
				t.Fatal(err)
			}
		}
		for _, route := range order {
			apply(route.TCPAddr, route.BrokerID, 1, []message.TopicRoute{route}, nil)
		}
		if r, err := c.Resolve(key); err != nil || r != home {
			t.Fatal("arrival order overrode home preference", r, err)
		}
		// Releasing a backup is not deleting the logical topic.
		apply("b3", 3, 2, nil, nil)
		if r, err := c.Resolve(key); err != nil || r != home {
			t.Fatal("hosting removal deleted home", r, err)
		}
		apply("b3", 3, 3, nil, []string{key})
		if _, err := c.Resolve(key); err == nil {
			t.Fatal("tombstone did not suppress old hosting")
		}
		// A later snapshot from another origin cannot resurrect a known deletion.
		apply("b2", 2, 2, []message.TopicRoute{home}, nil)
		if _, err := c.Resolve(key); err == nil {
			t.Fatal("late snapshot resurrected topic")
		}
	}
}

func TestCatalogFailureAndGapAreIsolatedToOrigin(t *testing.T) {
	c := New("client", nil)
	var homePeer net.Conn
	for _, id := range []uint16{2, 3} {
		address := fmt.Sprintf("b%d", id)
		local, peer := net.Pipe()
		defer peer.Close()
		session := newControlConnection(local, nil, c.notify)
		defer session.close()
		c.sessions[address] = session
		route := message.TopicRoute{LogicalID: "key", BrokerID: id, TopicID: id, HomeBrokerID: 2}
		table := message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{route}})
		if err := c.acceptRouteBatch(address, local, message.RouteBatch{Snapshot: true, Cursor: message.MetadataCursor{Origin: id, Generation: address, Revision: 1}, Table: table}); err != nil {
			t.Fatal(err)
		}
		if id == 2 {
			homePeer = peer
		}
	}
	homePeer.Close()
	deadline := time.After(time.Second)
	for {
		r, err := c.Resolve("key")
		if err == nil && r.BrokerID == 3 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("closed origin remained selected")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	before := c.MetadataCursors()[3]
	bad := message.RouteBatch{Cursor: message.MetadataCursor{Origin: 2, Generation: "b2", Revision: 9}, After: 8, Table: message.RouteTable{Version: "invalid"}}
	if err := c.acceptRouteBatch("b2", nil, bad); err == nil {
		t.Fatal("gap accepted")
	}
	if c.MetadataCursors()[3] != before {
		t.Fatal("gap reset another origin")
	}
}
