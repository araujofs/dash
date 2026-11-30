package server

import (
	"crypto/rand"
	"dash/message"
	"slices"
	"strings"
	"sync"
)

type routeRecord struct {
	batch message.RouteBatch
	size  int
}

type routeHistory struct {
	mu                  sync.Mutex
	cursor              message.MetadataCursor
	table               message.RouteTable
	records             []routeRecord
	bytes               int
	maxEvents, maxBytes int
}

// RouteSyncConfig controls the bounded client journal; set before serving.
type RouteSyncConfig struct{ HistoryEvents, HistoryBytes int }

func routeDifference(before, after message.RouteTable) message.RouteBatch {
	b := message.RouteBatch{Table: message.RouteTable{Version: after.Version}}
	routes, brokers := make(map[string]message.TopicRoute), make(map[uint16]message.BrokerEndpoint)
	for _, r := range before.Routes {
		routes[r.LogicalID] = r
	}
	for _, endpoint := range before.Brokers {
		brokers[endpoint.ID] = endpoint
	}
	for _, r := range after.Routes {
		if old, ok := routes[r.LogicalID]; !ok || old != r {
			b.Table.Routes = append(b.Table.Routes, r)
		}
		delete(routes, r.LogicalID)
	}
	for _, endpoint := range after.Brokers {
		if old, ok := brokers[endpoint.ID]; !ok || old != endpoint {
			b.Table.Brokers = append(b.Table.Brokers, endpoint)
		}
		delete(brokers, endpoint.ID)
	}
	for key := range routes {
		b.RemovedRoutes = append(b.RemovedRoutes, key)
	}
	for id := range brokers {
		b.RemovedBrokers = append(b.RemovedBrokers, id)
	}
	slices.Sort(b.RemovedRoutes)
	slices.Sort(b.RemovedBrokers)
	return b
}

// RouteChanges serializes table sampling so a delayed reader cannot roll the
// journal back. A batch pins its immutable bytes while newer changes arrive.
func (s *Server) RouteChanges(from message.MetadataCursor) message.RouteBatch {
	h := &s.routeHistory
	h.mu.Lock()
	defer h.mu.Unlock()
	table := s.RoutingTable()
	if !h.cursor.Valid() {
		h.cursor = message.MetadataCursor{Origin: s.Id, Generation: rand.Text(), Revision: 1}
		h.table = table
		h.maxEvents, h.maxBytes = s.RouteSync.HistoryEvents, s.RouteSync.HistoryBytes
		if h.maxEvents <= 0 {
			h.maxEvents = 4096
		}
		if h.maxBytes <= 0 {
			h.maxBytes = 4 * 1024 * 1024
		}
	} else if h.table.Version != table.Version {
		batch := routeDifference(h.table, table)
		batch.After = h.cursor.Revision
		h.cursor.Revision++
		batch.Cursor = h.cursor
		record := routeRecord{batch: batch, size: len(batch.Encode())}
		h.records = append(h.records, record)
		h.bytes += record.size
		h.table = table
		for len(h.records) > h.maxEvents || h.bytes > h.maxBytes {
			h.bytes -= h.records[0].size
			h.records[0] = routeRecord{}
			h.records = h.records[1:]
		}
	}
	if from.Valid() && from.SameHistory(h.cursor) && from.Revision <= h.cursor.Revision {
		if from.Revision == h.cursor.Revision {
			return message.RouteBatch{Cursor: h.cursor, After: from.Revision, Table: message.RouteTable{Version: h.table.Version}}
		}
		for i, record := range h.records {
			if record.batch.After != from.Revision {
				continue
			}
			// Coalesce the entire retained suffix so one request catches up.
			batch := message.RouteBatch{Cursor: h.cursor, After: from.Revision, Table: message.RouteTable{Version: h.table.Version}}
			routes, brokers := make(map[string]message.TopicRoute), make(map[uint16]message.BrokerEndpoint)
			removedRoutes, removedBrokers := make(map[string]bool), make(map[uint16]bool)
			for _, entry := range h.records[i:] {
				for _, r := range entry.batch.Table.Routes {
					routes[r.LogicalID] = r
					delete(removedRoutes, r.LogicalID)
				}
				for _, id := range entry.batch.RemovedRoutes {
					delete(routes, id)
					removedRoutes[id] = true
				}
				for _, b := range entry.batch.Table.Brokers {
					brokers[b.ID] = b
					delete(removedBrokers, b.ID)
				}
				for _, id := range entry.batch.RemovedBrokers {
					delete(brokers, id)
					removedBrokers[id] = true
				}
			}
			for _, r := range routes {
				batch.Table.Routes = append(batch.Table.Routes, r)
			}
			for _, b := range brokers {
				batch.Table.Brokers = append(batch.Table.Brokers, b)
			}
			for id := range removedRoutes {
				batch.RemovedRoutes = append(batch.RemovedRoutes, id)
			}
			for id := range removedBrokers {
				batch.RemovedBrokers = append(batch.RemovedBrokers, id)
			}
			slices.SortFunc(batch.Table.Routes, func(a, b message.TopicRoute) int { return strings.Compare(a.LogicalID, b.LogicalID) })
			slices.SortFunc(batch.Table.Brokers, func(a, b message.BrokerEndpoint) int { return int(a.ID) - int(b.ID) })
			slices.Sort(batch.RemovedRoutes)
			slices.Sort(batch.RemovedBrokers)
			return batch
		}
	}
	return message.RouteBatch{Cursor: h.cursor, Snapshot: true, Table: h.table}
}
