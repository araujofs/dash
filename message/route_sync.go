package message

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

// MetadataCursor is scoped to a broker and one lifetime of its journal.
// Revision counts committed changes, never page offsets or global cluster time.
type MetadataCursor struct {
	Origin     uint16
	Generation string
	Revision   uint64
}

func (c MetadataCursor) Valid() bool { return c.Origin != 0 && c.Generation != "" && c.Revision != 0 }
func (c MetadataCursor) SameHistory(other MetadataCursor) bool {
	return c.Origin == other.Origin && c.Generation == other.Generation
}
func (c MetadataCursor) Encode() []byte {
	if !c.Valid() {
		return nil
	}
	b := protoUint(nil, 1, uint64(c.Origin))
	b = protoBytes(b, 2, []byte(c.Generation))
	return protoUint(b, 3, c.Revision)
}
func DecodeMetadataCursor(data []byte) (MetadataCursor, error) {
	var c MetadataCursor
	err := parseProto(data, func(f protoField) error {
		switch f.number {
		case 1:
			if f.wire != 0 || f.value > 65535 {
				return fmt.Errorf("invalid cursor origin")
			}
			c.Origin = uint16(f.value)
		case 2:
			if f.wire != 2 {
				return fmt.Errorf("invalid cursor generation")
			}
			c.Generation = string(f.data)
		case 3:
			if f.wire != 0 {
				return fmt.Errorf("invalid cursor revision")
			}
			c.Revision = f.value
		}
		return nil
	})
	if err == nil && len(data) > 0 && !c.Valid() {
		err = fmt.Errorf("incomplete metadata cursor")
	}
	return c, err
}

// RouteBatch contains a full table or a delta pinned to (After, Cursor.Revision].
// For deltas, Table holds only changed routes/brokers and the final content hash.
type RouteBatch struct {
	Cursor         MetadataCursor
	After          uint64
	Snapshot       bool
	Table          RouteTable
	RemovedRoutes  []string
	RemovedBrokers []uint16
}

func (b RouteBatch) Encode() []byte {
	data := protoBytes(nil, 1, b.Cursor.Encode())
	data = protoUint(data, 2, b.After)
	if b.Snapshot {
		data = protoUint(data, 3, 1)
	}
	data = protoBytes(data, 4, b.Table.Encode())
	for _, key := range b.RemovedRoutes {
		data = protoBytes(data, 5, []byte(key))
	}
	if len(b.RemovedBrokers) > 0 {
		var packed []byte
		for _, id := range b.RemovedBrokers {
			packed = binary.AppendUvarint(packed, uint64(id))
		}
		data = protoBytes(data, 6, packed)
	}
	return data
}

func RouteBatchID(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:16])
}

func DecodeRouteBatch(data []byte) (RouteBatch, error) {
	var b RouteBatch
	err := parseProto(data, func(f protoField) (err error) {
		switch f.number {
		case 1, 4, 5:
			if f.wire != 2 {
				return fmt.Errorf("invalid route batch field")
			}
			switch f.number {
			case 1:
				b.Cursor, err = DecodeMetadataCursor(f.data)
			case 4:
				b.Table, err = DecodeRouteTable(f.data)
			case 5:
				b.RemovedRoutes = append(b.RemovedRoutes, string(f.data))
			}
		case 6:
			// Proto3 packs repeated scalar fields; also accept unpacked peers.
			appendID := func(value uint64) error {
				if value == 0 || value > 65535 {
					return fmt.Errorf("invalid removed broker")
				}
				b.RemovedBrokers = append(b.RemovedBrokers, uint16(value))
				return nil
			}
			if f.wire == 0 {
				return appendID(f.value)
			}
			if f.wire != 2 {
				return fmt.Errorf("invalid removed brokers")
			}
			packed := f.data
			for len(packed) > 0 {
				value, n := binary.Uvarint(packed)
				if n <= 0 {
					return fmt.Errorf("invalid packed broker ID")
				}
				if err := appendID(value); err != nil {
					return err
				}
				packed = packed[n:]
			}
		case 2, 3:
			if f.wire != 0 {
				return fmt.Errorf("invalid route batch number")
			}
			switch f.number {
			case 2:
				b.After = f.value
			case 3:
				b.Snapshot = f.value != 0
			}
		}
		return err
	})
	if err == nil && (!b.Cursor.Valid() || b.After > b.Cursor.Revision || b.Table.Version == "") {
		err = fmt.Errorf("invalid route batch cursor or version")
	}
	return b, err
}

// NormalizeRoutes also defines the stable content hash, independent of cursors.
func NormalizeRoutes(t RouteTable) RouteTable {
	t.Routes = slices.Clone(t.Routes)
	t.Brokers = slices.Clone(t.Brokers)
	t.Deleted = slices.Clone(t.Deleted)
	slices.Sort(t.Deleted)
	t.Deleted = slices.Compact(t.Deleted)
	slices.SortFunc(t.Routes, func(a, b TopicRoute) int { return strings.Compare(a.LogicalID, b.LogicalID) })
	slices.SortFunc(t.Brokers, func(a, b BrokerEndpoint) int { return int(a.ID) - int(b.ID) })
	t.Version = ""
	hash := sha256.Sum256(t.Encode())
	t.Version = hex.EncodeToString(hash[:8])
	return t
}

// ApplyRouteBatch is atomic: the caller keeps its table/cursor on any error.
// A delta from the same history can overlap the current revision because it
// sets and removes entries by key. Gaps require a fresh snapshot.
func ApplyRouteBatch(table RouteTable, cursor MetadataCursor, b RouteBatch) (RouteTable, MetadataCursor, error) {
	original := table
	invalid := func() (RouteTable, MetadataCursor, error) {
		return original, cursor, fmt.Errorf("route history gap or invalid batch")
	}
	if !b.Cursor.Valid() || b.After > b.Cursor.Revision {
		return invalid()
	}
	if cursor.Valid() && cursor.SameHistory(b.Cursor) && b.Cursor.Revision <= cursor.Revision {
		return table, cursor, nil
	}
	if b.Snapshot {
		if b.After != 0 || len(b.RemovedRoutes) != 0 || len(b.RemovedBrokers) != 0 {
			return invalid()
		}
		table = RouteTable{}
	} else if !cursor.Valid() || !cursor.SameHistory(b.Cursor) || b.After == 0 || b.After > cursor.Revision {
		return invalid()
	}
	routes, brokers := make(map[string]TopicRoute), make(map[uint16]BrokerEndpoint)
	for _, r := range table.Routes {
		routes[r.LogicalID] = r
	}
	for _, endpoint := range table.Brokers {
		brokers[endpoint.ID] = endpoint
	}
	for _, id := range b.RemovedRoutes {
		delete(routes, id)
	}
	for _, id := range b.RemovedBrokers {
		delete(brokers, id)
	}
	for _, r := range b.Table.Routes {
		if r.LogicalID == "" || r.BrokerID == 0 || r.TopicID == 0 {
			return invalid()
		}
		routes[r.LogicalID] = r
	}
	for _, endpoint := range b.Table.Brokers {
		if endpoint.ID == 0 {
			return invalid()
		}
		brokers[endpoint.ID] = endpoint
	}
	var next RouteTable
	next.Deleted = append(slices.Clone(table.Deleted), b.Table.Deleted...)
	for _, r := range routes {
		next.Routes = append(next.Routes, r)
	}
	for _, endpoint := range brokers {
		next.Brokers = append(next.Brokers, endpoint)
	}
	next = NormalizeRoutes(next)
	if next.Version != b.Table.Version {
		return invalid()
	}
	return next, b.Cursor, nil
}
