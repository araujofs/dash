package client

import (
	"cmp"
	"context"
	"dash/consts"
	"dash/message"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"
)

type Broker struct {
	ID      uint16
	TCPAddr string
	UDPAddr string
}
type broker = Broker
type subscriptionBinding struct {
	session *controlConnection
	topic   uint16
}

var errAmbiguousTopicName = errors.New("ambiguous topic name, use LogicalID")

// Client tracks logical topics and reconnects directly to their current owner.
// UDP sends are best effort; reconnection never replays publications.
type Client struct {
	Name           string
	Bootstrap      Broker
	UDPConn        *net.UDPConn
	RetryInterval  time.Duration
	HealthInterval time.Duration // PING frequency; metadata stays push-driven.
	Timeout        time.Duration
	mu             sync.RWMutex
	lifecycleMu    sync.Mutex
	closing        bool
	connectMu      sync.Mutex
	reconcileMu    sync.Mutex
	sessions       map[string]*controlConnection
	seeds          map[string]bool
	routes         map[string]message.TopicRoute
	version        string
	brokers        []message.BrokerEndpoint
	catalogs       map[string]brokerCatalog
	deleted        map[string]bool
	desired        map[string]string
	bindings       map[string]subscriptionBinding
	receiveGate    chan struct{}
	wake           chan struct{}
	cancel         context.CancelFunc
	done           chan struct{}
}

func NewClient(name string, bootstrap Broker) *Client {
	c := New(name, []string{bootstrap.TCPAddr})
	c.Bootstrap = bootstrap
	return c
}
func New(name string, seeds []string) *Client {
	c := &Client{Name: name, RetryInterval: 250 * time.Millisecond, HealthInterval: 2 * time.Second, Timeout: 2 * time.Second, sessions: make(map[string]*controlConnection), seeds: make(map[string]bool), routes: make(map[string]message.TopicRoute), desired: make(map[string]string), catalogs: make(map[string]brokerCatalog), deleted: make(map[string]bool), bindings: make(map[string]subscriptionBinding), wake: make(chan struct{}, 1)}
	for _, addr := range seeds {
		if addr != "" {
			c.seeds[addr] = true
		}
	}
	if len(seeds) > 0 {
		c.Bootstrap.TCPAddr = seeds[0]
	}
	return c
}
func (c *Client) notify() {
	c.mu.Lock()
	c.rebuildRoutesLocked()
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Client) orderAddresses(addresses []string) {
	slices.SortFunc(addresses, func(a, b string) int {
		if a == b {
			return 0
		}
		if a == c.Bootstrap.TCPAddr {
			return -1
		}
		if b == c.Bootstrap.TCPAddr {
			return 1
		}
		if a < b {
			return -1
		}
		return 1
	})
}
func (c *Client) acceptRoutes(table message.RouteTable) {
	c.mu.Lock()
	c.version = table.Version
	c.brokers = slices.Clone(table.Brokers)
	c.routes = make(map[string]message.TopicRoute, len(table.Routes))
	for _, r := range table.Routes {
		c.routes[r.LogicalID] = r
		if r.TCPAddr != "" {
			c.seeds[r.TCPAddr] = true
		}
	}
	for _, b := range table.Brokers {
		if b.TCPAddr != "" {
			c.seeds[b.TCPAddr] = true
		}
	}
	c.mu.Unlock()
}

func (c *Client) Connect(ctx context.Context) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	c.mu.Lock()
	if c.cancel != nil {
		c.mu.Unlock()
		return fmt.Errorf("client already connected")
	}
	c.mu.Unlock()
	udp, err := net.ListenUDP("udp", &net.UDPAddr{})
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	c.UDPConn = udp
	c.closing = false
	c.cancel = cancel
	c.done = make(chan struct{})
	done := c.done
	c.mu.Unlock()
	if err := c.Recover(runCtx); err != nil {
		cancel()
		c.finishConnection(done)
		return err
	}
	go func() {
		defer c.finishConnection(done)
		interval := c.RetryInterval
		if interval <= 0 {
			interval = 250 * time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		healthInterval := c.HealthInterval
		if healthInterval <= 0 {
			healthInterval = 2 * time.Second
		}
		healthTicker := time.NewTicker(healthInterval)
		defer healthTicker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
			case <-c.wake:
			case <-healthTicker.C:
				c.checkHealth(runCtx)
			}
			if runCtx.Err() == nil {
				_ = c.maintain(runCtx)
			}
		}
	}()
	return nil
}

func (c *Client) finishConnection(done chan struct{}) {
	c.closeResources()
	c.mu.Lock()
	c.cancel, c.done = nil, nil
	close(done)
	c.mu.Unlock()
}

func (c *Client) closeResources() {
	c.mu.Lock()
	c.closing = true
	sessions := c.sessions
	c.sessions = make(map[string]*controlConnection)
	clear(c.bindings)
	udp := c.UDPConn
	c.UDPConn = nil
	c.mu.Unlock()
	for _, s := range sessions {
		s.close()
	}
	if udp != nil {
		udp.Close()
	}
}
func (c *Client) Close() error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	c.mu.RLock()
	cancel, done := c.cancel, c.done
	c.mu.RUnlock()
	if cancel != nil {
		cancel()
		c.closeResources()
		<-done
	}
	return nil
}
func (c *Client) connection(ctx context.Context, address string) (*controlConnection, error) {
	c.mu.RLock()
	ready := c.sessions[address]
	closingNow := c.closing
	c.mu.RUnlock()
	if !closingNow && ready != nil && !ready.closed() {
		return ready, nil
	}
	c.connectMu.Lock()
	defer c.connectMu.Unlock()
	c.mu.RLock()
	existing, udp, closing := c.sessions[address], c.UDPConn, c.closing
	c.mu.RUnlock()
	if closing {
		return nil, fmt.Errorf("client closed")
	}
	if existing != nil && !existing.closed() {
		return existing, nil
	}
	if udp == nil {
		return nil, fmt.Errorf("client is not connected")
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(callCtx, "tcp", address)
	if err != nil {
		return nil, err
	}
	s := newControlConnection(conn, func(batch message.RouteBatch) error { return c.acceptRouteBatch(address, conn, batch) }, c.notify)
	s.address = address
	reply, err := s.request(callCtx, message.NewControlMessage(message.IDENTIFY, 0, []byte(c.Name)))
	if err == nil {
		err = responseError(reply)
		if err == nil {
			if len(reply.Payload) != 9 {
				err = fmt.Errorf("invalid IDENTIFY response")
			} else {
				s.clientID = binary.BigEndian.Uint64(reply.Payload[1:])
			}
		}
	}
	if err != nil {
		s.close()
		return nil, err
	}
	port := udp.LocalAddr().(*net.UDPAddr).Port
	reply, err = s.request(callCtx, message.NewControlMessage(message.REGISTER_UDP, 0, binary.BigEndian.AppendUint16(nil, uint16(port))))
	if err == nil {
		err = responseError(reply)
	}
	if err != nil {
		s.close()
		return nil, err
	}
	c.mu.Lock()
	if c.closing || c.UDPConn != udp {
		c.mu.Unlock()
		s.close()
		return nil, fmt.Errorf("client closed")
	}
	c.sessions[address] = s
	c.mu.Unlock()
	return s, nil
}
func responseError(reply *message.ControlMessage) error {
	if reply == nil || len(reply.Payload) == 0 {
		return fmt.Errorf("empty response")
	}
	if reply.Payload[0] != 0 {
		return fmt.Errorf("%s", reply.Payload[1:])
	}
	return nil
}
func (c *Client) request(ctx context.Context, s *controlConnection, op message.Operation, topic uint16, payload []byte) (*message.ControlMessage, error) {
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return s.request(callCtx, message.NewControlMessage(op, topic, payload))
}
func (c *Client) syncCatalog(ctx context.Context, session *controlConnection) error {
	c.mu.RLock()
	cursor := c.catalogs[session.address].cursor
	c.mu.RUnlock()
	_, err := c.request(ctx, session, message.GET_META, 0, cursor.Encode())
	return err
}

func (c *Client) refresh(ctx context.Context, force bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	visited := make(map[string]bool)
	success := false
	var last error = fmt.Errorf("no brokers configured")
	for {
		c.mu.RLock()
		var addresses []string
		for address := range c.seeds {
			if visited[address] {
				continue
			}
			if !force && c.catalogReadyLocked(address) {
				visited[address] = true
				success = true
				continue
			}
			addresses = append(addresses, address)
		}
		c.mu.RUnlock()
		if len(addresses) == 0 {
			break
		}
		c.orderAddresses(addresses)
		// Each origin owns a separate request stream and cursor. One failed
		// origin must not prevent applying catalogs from reachable origins.
		var wg sync.WaitGroup
		var resultMu sync.Mutex
		for _, address := range addresses {
			visited[address] = true
			wg.Add(1)
			go func(address string) {
				defer wg.Done()
				session, err := c.connection(ctx, address)
				if err == nil {
					err = c.syncCatalog(ctx, session)
				}
				resultMu.Lock()
				defer resultMu.Unlock()
				if err == nil {
					success = true
				} else {
					last = err
				}
			}(address)
		}
		wg.Wait()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	c.mu.Lock()
	c.rebuildRoutesLocked()
	c.mu.Unlock()
	if success {
		return nil
	}
	return last
}

// Recover restores routing and subscriptions using each destination's client ID.
func (c *Client) Recover(ctx context.Context) error {
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()
	if err := c.refresh(ctx, true); err != nil {
		return err
	}
	return c.restoreSubscriptions(ctx)
}

// maintain repairs only missing sessions/catalogs; healthy origins push changes.
func (c *Client) maintain(ctx context.Context) error {
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()
	if err := c.refresh(ctx, false); err != nil {
		return err
	}
	return c.restoreSubscriptions(ctx)
}

// Caller holds reconcileMu, independently of whether metadata was queried.
func (c *Client) restoreSubscriptions(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.RLock()
	keys := make([]string, 0, len(c.desired))
	for key := range c.desired {
		keys = append(keys, key)
	}
	c.mu.RUnlock()
	for _, key := range keys {
		c.mu.RLock()
		r, ok := c.routes[key]
		old, bound := c.bindings[key]
		c.mu.RUnlock()
		if !ok {
			continue
		}
		s, err := c.connection(ctx, r.TCPAddr)
		if err != nil {
			continue
		}
		if bound && old.session == s && old.topic == r.TopicID && !s.closed() {
			continue
		}
		if bound && !old.session.closed() {
			_, _ = c.request(ctx, old.session, message.UNSUB, old.topic, []byte(key))
		}
		reply, err := c.request(ctx, s, message.SUB, r.TopicID, []byte(key))
		if err == nil {
			err = responseError(reply)
		}
		if err != nil {
			continue
		}
		c.mu.Lock()
		if _, wanted := c.desired[key]; wanted {
			c.bindings[key] = subscriptionBinding{s, r.TopicID}
		}
		c.mu.Unlock()
	}
	return nil
}
func (c *Client) Resolve(topic string) (message.TopicRoute, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if r, ok := c.routes[topic]; ok {
		return r, nil
	}
	found, err := c.routeByNameLocked(topic)
	if err == nil && found.LogicalID == "" {
		err = fmt.Errorf("no route available for topic %s", topic)
	}
	return found, err
}

func (c *Client) routeByNameLocked(name string) (message.TopicRoute, error) {
	var found message.TopicRoute
	for _, r := range c.routes {
		if r.Name == name {
			if found.LogicalID != "" {
				return found, errAmbiguousTopicName
			}
			found = r
		}
	}
	return found, nil
}
func (c *Client) Routes() []message.TopicRoute {
	c.mu.RLock()
	defer c.mu.RUnlock()
	routes := make([]message.TopicRoute, 0, len(c.routes))
	for _, r := range c.routes {
		routes = append(routes, r)
	}
	slices.SortFunc(routes, func(a, b message.TopicRoute) int {
		if a.LogicalID < b.LogicalID {
			return -1
		}
		if a.LogicalID > b.LogicalID {
			return 1
		}
		return 0
	})
	return routes
}
func (c *Client) Subscribe(ctx context.Context, topic string) error {
	if err := c.maintain(ctx); err != nil {
		return err
	}
	r, err := c.Resolve(topic)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.desired[r.LogicalID] = r.Name
	c.mu.Unlock()
	if err := c.maintain(ctx); err != nil {
		return err
	}
	if !c.SubscriptionReady(r.LogicalID) {
		return fmt.Errorf("subscription pending recovery")
	}
	return nil
}

func (c *Client) SubscriptionReady(topic string) bool {
	r, err := c.Resolve(topic)
	if err != nil {
		return false
	}
	c.mu.RLock()
	binding, ok := c.bindings[r.LogicalID]
	c.mu.RUnlock()
	return ok && !binding.session.closed() && binding.session.address == r.TCPAddr && binding.topic == r.TopicID
}
func (c *Client) Unsubscribe(ctx context.Context, topic string) error {
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()
	c.mu.Lock()
	key, err := c.subscriptionKeyLocked(topic)
	if err != nil {
		c.mu.Unlock()
		return err
	}
	delete(c.desired, key)
	binding, ok := c.bindings[key]
	delete(c.bindings, key)
	c.mu.Unlock()
	if ok && !binding.session.closed() {
		reply, err := c.request(ctx, binding.session, message.UNSUB, binding.topic, []byte(key))
		if err != nil {
			return err
		}
		return responseError(reply)
	}
	return nil
}

func (c *Client) subscriptionKeyLocked(topic string) (string, error) {
	if _, wanted := c.desired[topic]; wanted {
		return topic, nil
	}
	if _, routed := c.routes[topic]; routed {
		return topic, nil
	}
	route, err := c.routeByNameLocked(topic)
	if err != nil {
		return "", err
	}
	key := route.LogicalID
	for id, name := range c.desired {
		if name == topic {
			if key != "" && key != id {
				return "", errAmbiguousTopicName
			}
			key = id
		}
	}
	if key == "" {
		return topic, nil
	}
	return key, nil
}

func (c *Client) Publish(ctx context.Context, topic, payload string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := c.Resolve(topic)
	if err != nil && !errors.Is(err, errAmbiguousTopicName) {
		if recoveryErr := c.Recover(ctx); recoveryErr != nil {
			return recoveryErr
		}
		r, err = c.Resolve(topic)
	}
	if err != nil {
		return err
	}
	s, err := c.connection(ctx, r.TCPAddr)
	if err != nil {
		return err
	}
	addr, err := net.ResolveUDPAddr("udp", r.UDPAddr)
	if err != nil {
		return err
	}
	c.mu.RLock()
	udp := c.UDPConn
	c.mu.RUnlock()
	if udp == nil {
		return fmt.Errorf("UDP socket is not connected")
	}
	msg := message.NewMessage(message.SEND, r.TopicID, s.clientID, payload)
	msg.LogicalID = r.LogicalID
	packet := msg.Encode()
	if packet == nil {
		return fmt.Errorf("invalid topic logical ID")
	}
	_, err = udp.WriteToUDP(packet, addr)
	return err
}
func (c *Client) Receive(ctx context.Context) (*message.DataMessage, error) {
	c.mu.Lock()
	udp := c.UDPConn
	if c.receiveGate == nil {
		c.receiveGate = make(chan struct{}, 1)
	}
	gate := c.receiveGate
	c.mu.Unlock()
	if udp == nil {
		return nil, fmt.Errorf("UDP socket is not connected")
	}
	// A socket read deadline affects every reader. Only its current owner may change it.
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := udp.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = udp.SetReadDeadline(time.Now())
		close(interrupted)
	})
	defer func() {
		if !stop() {
			<-interrupted
		}
		_ = udp.SetReadDeadline(time.Time{})
	}()

	data := make([]byte, consts.MAX_DATA_MESSAGE_SIZE)
	for {
		n, _, err := udp.ReadFromUDP(data)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			return nil, err
		}
		msg, err := message.DecodeDataMessage(data[:n])
		if err == nil && msg.Operation == message.FORWARDING {
			return msg, nil
		}
	}
}
func (c *Client) topicCreationBrokers() []message.BrokerEndpoint {
	c.mu.RLock()
	brokers := make([]message.BrokerEndpoint, 0, len(c.brokers))
	for _, broker := range c.brokers {
		if broker.Available && broker.TCPAddr != "" {
			brokers = append(brokers, broker)
		}
	}
	topicCounts := make(map[uint16]int, len(brokers))
	for _, route := range c.routes {
		topicCounts[route.BrokerID]++
	}
	c.mu.RUnlock()

	slices.SortFunc(brokers, func(a, b message.BrokerEndpoint) int {
		if byCount := cmp.Compare(topicCounts[a.ID], topicCounts[b.ID]); byCount != 0 {
			return byCount
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return brokers
}

func (c *Client) topicCreationSession(ctx context.Context) (*controlConnection, error) {
	lastErr := fmt.Errorf("no broker available to create topic")
	for _, broker := range c.topicCreationBrokers() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		session, err := c.connection(ctx, broker.TCPAddr)
		if err == nil {
			return session, nil
		}
		lastErr = fmt.Errorf("connect to broker %d to create topic: %w", broker.ID, err)
	}
	return nil, lastErr
}

func (c *Client) CreateTopic(ctx context.Context, name string) (string, error) {
	if err := c.Recover(ctx); err != nil {
		return "", err
	}
	s, err := c.topicCreationSession(ctx)
	if err != nil {
		return "", err
	}
	// A failed reply can follow a successful ADD, so send it to only one broker.
	reply, err := c.request(ctx, s, message.ADD, 0, []byte(name))
	if err == nil {
		err = responseError(reply)
	}
	if err != nil {
		return "", err
	}
	created, err := message.DecodeTopicCreated(reply.Payload[1:])
	if err != nil {
		return "", fmt.Errorf("invalid ADD response")
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	readyCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		if err := c.syncCatalog(readyCtx, s); err != nil {
			return created.LogicalID, fmt.Errorf("topic %s created but catalog not ready: %w", created.LogicalID, err)
		}
		c.mu.RLock()
		position := c.catalogs[s.address].cursor
		route, ok := c.routes[created.LogicalID]
		c.mu.RUnlock()
		if position.SameHistory(created.Cursor) && position.Revision >= created.Cursor.Revision && ok && route.BrokerID == created.Cursor.Origin {
			return created.LogicalID, nil
		}
		select {
		case <-readyCtx.Done():
			return created.LogicalID, fmt.Errorf("topic %s created but catalog not ready: %w", created.LogicalID, readyCtx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
func (c *Client) DeleteTopic(ctx context.Context, topic string) error {
	r, err := c.Resolve(topic)
	if err != nil {
		return err
	}
	s, err := c.connection(ctx, r.TCPAddr)
	if err != nil {
		return err
	}
	reply, err := c.request(ctx, s, message.DEL, r.TopicID, []byte(r.LogicalID))
	if err != nil {
		return err
	}
	if err = responseError(reply); err != nil {
		return err
	}
	return c.Recover(ctx)
}
