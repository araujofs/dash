package client

import (
	"dash/message"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"
)

func TestMetadataAssemblyAndGapRecovery(t *testing.T) {
	c := New("client", []string{"broker"})
	c.metadataSource = "broker"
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
	send := func(data []byte, offset int, fragment []byte, done bool) {
		t.Helper()
		page := message.RoutePage{Version: message.RouteBatchID(data), Offset: uint64(offset), Data: fragment, Done: done}
		if err := message.WriteControlMessage(remote, message.NewControlMessage(message.GET_META, 0, page.Encode())); err != nil {
			t.Fatal(err)
		}
	}
	middle := len(data) / 2
	send(data, 0, data[:middle], false)
	if c.MetadataCursor().Valid() || len(c.Routes()) != 0 {
		t.Fatal("partial batch became visible")
	}
	send(data, middle, data[middle:], true)
	select {
	case err := <-applied:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("snapshot not applied")
	}
	before := c.Routes()
	bad := batch
	bad.Snapshot = false
	bad.After = 8
	bad.Cursor.Revision = 9
	data = bad.Encode()
	send(data, 0, data, true)
	select {
	case <-session.done:
	case <-time.After(time.Second):
		t.Fatal("gap did not trigger reconnection")
	}
	if c.MetadataCursor().Valid() || !reflect.DeepEqual(before, c.Routes()) {
		t.Fatal("gap corrupted the table or retained an unusable cursor")
	}
}

func TestInactiveMetadataSourceCannotOverwriteRoutes(t *testing.T) {
	c := New("client", nil)
	c.metadataSource = "active"
	batch := message.RouteBatch{Snapshot: true, Cursor: message.MetadataCursor{Origin: 1, Generation: "a", Revision: 1}, Table: message.NormalizeRoutes(message.RouteTable{})}
	if err := c.acceptRouteBatch("active", nil, batch); err != nil {
		t.Fatal(err)
	}
	before := c.MetadataCursor()
	batch.Cursor = message.MetadataCursor{Origin: 2, Generation: "b", Revision: 100}
	batch.Table = message.NormalizeRoutes(message.RouteTable{Routes: []message.TopicRoute{{LogicalID: "stale", BrokerID: 2, TopicID: 4}}})
	if err := c.acceptRouteBatch("inactive", nil, batch); !errors.Is(err, errInactiveMetadataSource) {
		t.Fatal(err)
	}
	if c.MetadataCursor() != before || len(c.Routes()) != 0 {
		t.Fatal("inactive source overwrote active history")
	}
}

func TestReplacedConnectionCannotRestoreAnOldGeneration(t *testing.T) {
	c := New("client", nil)
	c.metadataSource = "broker"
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
