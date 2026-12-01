package client

import (
	"context"
	"dash/message"
	"fmt"
	"net"
	"slices"
	"sync"
)

type brokerCatalog struct {
	table      message.RouteTable
	cursor     message.MetadataCursor
	connection net.Conn
}

// MetadataCursors returns independent applied positions, not a global revision.
func (c *Client) MetadataCursors() map[uint16]message.MetadataCursor {
	c.mu.RLock()
	defer c.mu.RUnlock()
	result := make(map[uint16]message.MetadataCursor)
	for _, catalog := range c.catalogs {
		if catalog.cursor.Valid() {
			result[catalog.cursor.Origin] = catalog.cursor
		}
	}
	return result
}

// MetadataCursor is retained for source compatibility. With several catalogs it
// reports the lowest origin ID. Use MetadataCursors for synchronization status.
func (c *Client) MetadataCursor() message.MetadataCursor {
	cursors := c.MetadataCursors()
	var result message.MetadataCursor
	for id, cursor := range cursors {
		if result.Origin == 0 || id < result.Origin {
			result = cursor
		}
	}
	return result
}

func (c *Client) acceptRouteBatch(source string, conn net.Conn, batch message.RouteBatch) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn != nil && (c.sessions[source] == nil || c.sessions[source].conn != conn) {
		return errInactiveMetadataSource
	}
	old := c.catalogs[source]
	if old.cursor.Origin != 0 && old.cursor.Origin != batch.Cursor.Origin {
		return fmt.Errorf("catalog origin changed for %s", source)
	}
	for address, catalog := range c.catalogs {
		if address != source && catalog.cursor.Origin == batch.Cursor.Origin {
			return fmt.Errorf("duplicate catalog origin")
		}
	}
	for _, route := range batch.Table.Routes {
		if route.BrokerID != batch.Cursor.Origin {
			return fmt.Errorf("foreign hosting claim in local catalog")
		}
	}
	table, cursor, err := message.ApplyRouteBatch(old.table, old.cursor, batch)
	if err != nil {
		old.cursor = message.MetadataCursor{}
		c.catalogs[source] = old
		return err
	}
	c.catalogs[source] = brokerCatalog{table: table, cursor: cursor, connection: conn}
	for _, key := range table.Deleted {
		c.deleted[key] = true
	}
	for _, endpoint := range table.Brokers {
		if endpoint.TCPAddr != "" {
			c.seeds[endpoint.TCPAddr] = true
		}
	}
	c.rebuildRoutesLocked()
	if cursor != old.cursor {
		c.signalRecovery()
	}
	return nil
}

// Caller holds c.mu. Retain every origin's facts, but select only hosting
// claims from a catalog applied on that origin's current live connection.
func (c *Client) rebuildRoutesLocked() {
	if len(c.catalogs) == 0 {
		return
	}
	endpoints := make(map[uint16]message.BrokerEndpoint)
	available := make(map[uint16]bool)
	for address, catalog := range c.catalogs {
		for _, endpoint := range catalog.table.Brokers {
			old, exists := endpoints[endpoint.ID]
			if !exists || endpoint.TCPAddr < old.TCPAddr {
				endpoints[endpoint.ID] = endpoint
			}
		}
		session := c.sessions[address]
		live := catalog.cursor.Valid() && (catalog.connection == nil || session != nil && session.conn == catalog.connection && !session.closed())
		if live {
			available[catalog.cursor.Origin] = true
			endpoints[catalog.cursor.Origin] = message.BrokerEndpoint{ID: catalog.cursor.Origin, TCPAddr: address, Available: true}
		}
	}
	// Authoritative self endpoints take precedence over discovery hints,
	// independent of map iteration order or delayed peer information.
	for address, catalog := range c.catalogs {
		if available[catalog.cursor.Origin] {
			endpoints[catalog.cursor.Origin] = message.BrokerEndpoint{ID: catalog.cursor.Origin, TCPAddr: address, Available: true}
		}
	}
	c.brokers = nil
	for id, endpoint := range endpoints {
		endpoint.Available = available[id]
		c.brokers = append(c.brokers, endpoint)
	}
	slices.SortFunc(c.brokers, func(a, b message.BrokerEndpoint) int { return int(a.ID) - int(b.ID) })
	claims := make(map[string][]message.TopicRoute)
	for _, catalog := range c.catalogs {
		if !available[catalog.cursor.Origin] {
			continue
		}
		for _, route := range catalog.table.Routes {
			if !c.deleted[route.LogicalID] {
				claims[route.LogicalID] = append(claims[route.LogicalID], route)
			}
		}
	}
	c.routes = make(map[string]message.TopicRoute)
	for key, options := range claims {
		candidates := make([]uint16, 0, len(options))
		for _, route := range options {
			candidates = append(candidates, route.BrokerID)
		}
		winner := message.TopicDestination(key, options[0].HomeBrokerID, candidates)
		for _, route := range options {
			if route.BrokerID == winner {
				c.routes[key] = route
				break
			}
		}
	}
}

// Caller holds c.mu, at least for reading.
func (c *Client) catalogReadyLocked(address string) bool {
	catalog := c.catalogs[address]
	session := c.sessions[address]
	return catalog.cursor.Valid() && session != nil && !session.closed() && catalog.connection == session.conn
}

func (c *Client) signalRecovery() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// PING detects blackholed control connections without re-fetching catalogs.
func (c *Client) checkHealth(ctx context.Context) {
	c.mu.RLock()
	var sessions []*controlConnection
	for address, session := range c.sessions {
		if c.catalogReadyLocked(address) {
			sessions = append(sessions, session)
		}
	}
	c.mu.RUnlock()
	var wg sync.WaitGroup
	for _, session := range sessions {
		wg.Add(1)
		go func(session *controlConnection) {
			defer wg.Done()
			reply, err := c.request(ctx, session, message.PING, 0, nil)
			if err == nil {
				err = responseError(reply)
			}
			if err != nil {
				session.close()
			}
		}(session)
	}
	wg.Wait()
}
