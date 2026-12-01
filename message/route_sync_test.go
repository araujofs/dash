package message

import (
	"bytes"
	"reflect"
	"testing"
)

func TestCursorWireContract(t *testing.T) {
	cursor := MetadataCursor{Origin: 2, Generation: "g", Revision: 40}
	want := []byte{8, 2, 18, 1, 'g', 24, 40}
	if !bytes.Equal(cursor.Encode(), want) {
		t.Fatalf("cursor wire: %v", cursor.Encode())
	}
	got, err := DecodeMetadataCursor(want)
	if err != nil || got != cursor {
		t.Fatalf("cursor decoding: %+v %v", got, err)
	}
	for _, invalid := range [][]byte{{8, 2}, {18, 1, 'g'}, {8, 128}, {10, 1, 2}, {8, 2, 18, 1, 'g', 24, 0}} {
		if _, err := DecodeMetadataCursor(invalid); err == nil {
			t.Fatalf("invalid cursor accepted: %v", invalid)
		}
	}
}

func TestPackedBrokerRemovals(t *testing.T) {
	batch := RouteBatch{Cursor: MetadataCursor{Origin: 1, Generation: "g", Revision: 2}, After: 1, Table: RouteTable{Version: "v"}, RemovedBrokers: []uint16{1, 3}}
	packed := batch.Encode()
	if !bytes.HasSuffix(packed, []byte{50, 2, 1, 3}) {
		t.Fatalf("proto3 repeated scalar is not packed: %v", packed)
	}
	for _, encoded := range [][]byte{packed, append(append([]byte(nil), packed[:len(packed)-4]...), 48, 1, 48, 3)} {
		decoded, err := DecodeRouteBatch(encoded)
		if err != nil || !reflect.DeepEqual(decoded.RemovedBrokers, batch.RemovedBrokers) {
			t.Fatalf("packed/unpacked removals: %+v %v", decoded, err)
		}
	}
}

func TestRouteBatchContinuityAndAtomicity(t *testing.T) {
	base := NormalizeRoutes(RouteTable{Routes: []TopicRoute{{LogicalID: "a", Name: "orders", BrokerID: 1, TopicID: 1}}, Brokers: []BrokerEndpoint{{ID: 1, Available: true}}})
	cursor := MetadataCursor{Origin: 1, Generation: "g", Revision: 1}
	snapshot := RouteBatch{Cursor: cursor, Snapshot: true, Table: base}
	decoded, err := DecodeRouteBatch(snapshot.Encode())
	if err != nil {
		t.Fatal(err)
	}
	table, current, err := ApplyRouteBatch(RouteTable{}, MetadataCursor{}, decoded)
	if err != nil || !reflect.DeepEqual(table, base) {
		t.Fatal("snapshot failed:", err)
	}
	final := NormalizeRoutes(RouteTable{Routes: []TopicRoute{{LogicalID: "b", Name: "payments", BrokerID: 2, TopicID: 8}}, Brokers: []BrokerEndpoint{{ID: 2, Available: true}}})
	delta := RouteBatch{Cursor: MetadataCursor{Origin: 1, Generation: "g", Revision: 2}, After: 1, Table: final, RemovedRoutes: []string{"a"}, RemovedBrokers: []uint16{1}}
	decoded, err = DecodeRouteBatch(delta.Encode())
	if err != nil {
		t.Fatal(err)
	}
	next, applied, err := ApplyRouteBatch(table, current, decoded)
	if err != nil || !reflect.DeepEqual(next, final) {
		t.Fatal("delta failed:", err)
	}
	if duplicate, position, err := ApplyRouteBatch(next, applied, decoded); err != nil || position != applied || !reflect.DeepEqual(duplicate, next) {
		t.Fatal("duplicate changed state")
	}
	for _, name := range []string{"gap", "generation", "origin", "checksum"} {
		t.Run(name, func(t *testing.T) {
			bad := delta
			switch name {
			case "gap":
				bad.After = 0
			case "generation":
				bad.Cursor.Generation = "other"
			case "origin":
				bad.Cursor.Origin = 2
			case "checksum":
				bad.Table.Version = "wrong"
			}
			got, position, err := ApplyRouteBatch(table, current, bad)
			if err == nil || position != current || !reflect.DeepEqual(got, table) {
				t.Fatal("invalid batch changed visible state")
			}
		})
	}

	brokenSnapshot := snapshot
	brokenSnapshot.Cursor.Generation = "broken-restart"
	brokenSnapshot.Table.Version = "wrong"
	if got, position, err := ApplyRouteBatch(next, applied, brokenSnapshot); err == nil || position != applied || !reflect.DeepEqual(got, next) {
		t.Fatal("invalid snapshot did not preserve prior state")
	}
	newGeneration := snapshot
	newGeneration.Cursor.Generation = "restart"
	if _, position, err := ApplyRouteBatch(next, applied, newGeneration); err != nil || position.Generation != "restart" {
		t.Fatal("fresh generation snapshot failed")
	}
}

func TestCreationCursorAndTombstoneWireContracts(t *testing.T) {
	created := TopicCreated{TopicID: 8, LogicalID: "orders", Cursor: MetadataCursor{Origin: 2, Generation: "g", Revision: 26}}
	got, err := DecodeTopicCreated(created.Encode())
	if err != nil || got != created {
		t.Fatalf("creation descriptor: %+v %v", got, err)
	}
	for _, data := range [][]byte{nil, {8, 0}, {8, 8, 18, 1, 'x'}} {
		if _, err := DecodeTopicCreated(data); err == nil {
			t.Fatal("incomplete creation accepted")
		}
	}
	table := NormalizeRoutes(RouteTable{Deleted: []string{"deleted"}})
	decoded, err := DecodeRouteTable(table.Encode())
	if err != nil || !reflect.DeepEqual(decoded, table) {
		t.Fatalf("tombstone round trip: %+v %v", decoded, err)
	}
	base := NormalizeRoutes(RouteTable{})
	from := MetadataCursor{Origin: 2, Generation: "g", Revision: 1}
	to := from
	to.Revision++
	batch := RouteBatch{Cursor: to, After: 1, Table: table}
	applied, _, err := ApplyRouteBatch(base, from, batch)
	if err != nil || !reflect.DeepEqual(applied, table) {
		t.Fatal("tombstone delta lost", err)
	}
}
