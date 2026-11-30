package server

import (
	"dash/consts"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
)

type UdpInfo struct {
	udpAddr *net.UDPAddr
	udpConn *net.UDPConn
	clients []*Client
}

type Server struct {
	Id              uint16
	Clients         map[string]*Client
	clientsByID     map[uint64]*Client
	Topics          map[string]*Topic
	topicsByID      map[uint16]*Topic
	topicsByLogical map[string]*Topic
	TcpAddr         *net.TCPAddr
	TcpListener     *net.TCPListener
	TopicSeq        *IDSequence[uint16]
	ClientSeq       *IDSequence[uint64]
	UdpConfig       []*UdpInfo
	mu              sync.RWMutex
	udpListening    bool
	metadata        *MetadataStore
	rpcState        *brokerRuntime
	rpcRunning      bool
	tcpRunning      bool
	RouteSync       RouteSyncConfig // Configure before starting services.
	routeHistory    routeHistory
}

// NewServer creates a server with a nonzero ID that must be unique in the cluster.
func NewServer(id uint16, tcpPort int) (*Server, error) {
	if id == 0 {
		return nil, fmt.Errorf("server ID must be nonzero")
	}

	udpConfig := [consts.UDP_PORTS]*UdpInfo{}
	ready := false
	defer func() {
		if !ready {
			for _, channel := range udpConfig {
				if channel != nil {
					channel.udpConn.Close()
				}
			}
		}
	}()
	loopback := "127.0.0.1"

	for i := range consts.UDP_PORTS {
		udpAddr, err := net.ResolveUDPAddr("udp", loopback+":0")
		if err != nil {
			return nil, err
		}

		udpConn, err := net.ListenUDP("udp", udpAddr)
		if err != nil {
			return nil, err
		}

		port := udpConn.LocalAddr().(*net.UDPAddr).Port
		udpAddr.Port = port

		udpConfig[i] = &UdpInfo{
			udpAddr: udpAddr,
			udpConn: udpConn,
			clients: []*Client{},
		}
	}

	tcpAddr, err := net.ResolveTCPAddr("tcp", loopback+":"+strconv.Itoa(tcpPort))
	if err != nil {
		return nil, err
	}

	tcpLis, err := net.ListenTCP("tcp", tcpAddr)
	if err != nil {
		return nil, err
	}

	if tcpPort == 0 {
		port := tcpLis.Addr().(*net.TCPAddr).Port
		tcpAddr.Port = port
	}

	ready = true
	return &Server{
		Id:              id,
		UdpConfig:       udpConfig[:],
		TcpAddr:         tcpAddr,
		TcpListener:     tcpLis,
		Clients:         map[string]*Client{},
		clientsByID:     map[uint64]*Client{},
		Topics:          map[string]*Topic{},
		topicsByID:      map[uint16]*Topic{},
		topicsByLogical: map[string]*Topic{},
		TopicSeq:        NewIDSequence(uint16(consts.MAX_TOPICS - 1)),
		ClientSeq:       NewIDSequence(^uint64(0)),
	}, nil
}

func (s *Server) AddClient(client *Client) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if client == nil {
		return fmt.Errorf("client must not be nil")
	}

	if client.Name == "" {
		return fmt.Errorf("client name must not be empty")
	}
	if len(client.Name) > consts.MAX_CLIENT_NAME_SIZE {
		return fmt.Errorf("client name exceeds %d bytes", consts.MAX_CLIENT_NAME_SIZE)
	}

	if _, exists := s.Clients[client.Name]; exists {
		return fmt.Errorf("client named %s already exists", client.Name)
	}

	if s.ClientSeq == nil {
		s.ClientSeq = NewIDSequence(^uint64(0))
	}
	id, err := s.ClientSeq.Next()
	if err != nil {
		return err
	}

	if s.Clients == nil {
		s.Clients = make(map[string]*Client)
	}
	if s.clientsByID == nil {
		s.clientsByID = make(map[uint64]*Client)
	}
	client.Id = id
	client.mu.Lock()
	client.server = s
	client.mu.Unlock()
	s.Clients[client.Name] = client
	s.clientsByID[id] = client
	return nil
}

func (s *Server) RemoveClient(name string) error {
	return s.removeClient(name, nil)
}

func (s *Server) removeClient(name string, expected *Client) error {
	s.mu.Lock()
	client, exists := s.Clients[name]
	if !exists || expected != nil && client != expected {
		s.mu.Unlock()
		return fmt.Errorf("client named %s does not exist", name)
	}

	delete(s.Clients, name)
	delete(s.clientsByID, client.Id)
	s.ClientSeq.Release(client.Id)
	for _, topic := range s.Topics {
		topic.Clients = slices.DeleteFunc(topic.Clients, func(c *Client) bool { return c == client })
		if topic.Owner == client {
			topic.Owner = nil
		}
	}
	s.mu.Unlock()
	client.mu.Lock()
	cancel, done := client.udpCancel, client.udpDone
	client.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
	if client.TcpConn != nil {
		client.TcpConn.Close()
	}
	return nil
}

func (s *Server) AddTopic(name string, client *Client) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.Topics[name]
	if exists {
		return fmt.Errorf("topic named %s already exists", name)
	}

	if s.TopicSeq == nil {
		s.TopicSeq = NewIDSequence(uint16(consts.MAX_TOPICS - 1))
	}
	id, err := s.TopicSeq.Next()
	if err != nil {
		return err
	}

	if s.Topics == nil {
		s.Topics = make(map[string]*Topic)
	}
	if s.topicsByID == nil {
		s.topicsByID = make(map[uint16]*Topic)
	}
	metadata := s.metadataLocked()
	topic := newTopic(id, name, client)
	topic.HomeBrokerID = s.Id
	if s.topicsByLogical == nil {
		s.topicsByLogical = make(map[string]*Topic)
	}
	if err := metadata.UpsertTopic(topic.metadata()); err != nil {
		s.TopicSeq.Release(id)
		return err
	}
	s.topicsByLogical[topic.LogicalID] = topic
	s.Topics[name] = topic
	s.topicsByID[id] = topic
	s.notifyMetadataLocked()
	return nil
}

func (s *Server) RemoveTopic(name string, client *Client) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	topic, exists := s.Topics[name]
	if !exists {
		return fmt.Errorf("topic named %s does not exist", name)
	}
	return s.removeTopicLocked(name, topic, client)
}

func (s *Server) removeTopicByID(id uint16, logicalID string, client *Client) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	topic := s.topicsByID[id]
	if topic == nil || topic.LogicalID != logicalID {
		return fmt.Errorf("topic does not exist or has moved")
	}
	return s.removeTopicLocked(topic.indexName, topic, client)
}

func (s *Server) removeTopicLocked(name string, topic *Topic, client *Client) error {
	if client != topic.Owner && (client == nil || client.Name != topic.OwnerName) {
		if client == nil {
			return fmt.Errorf("missing client")
		}
		return fmt.Errorf("topic named %s does not belong to client %s", name, client.Name)
	}

	metadata := s.metadataLocked()
	if err := metadata.RemoveTopic(topic.Id); err != nil {
		return err
	}
	delete(s.Topics, name)
	delete(s.topicsByID, topic.Id)
	delete(s.topicsByLogical, topic.LogicalID)
	s.TopicSeq.Release(topic.Id)
	s.notifyMetadataLocked()
	return nil
}

func (s *Server) AddClientToTopic(topicName, clientName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	topic, exists := s.Topics[topicName]
	if !exists {
		return fmt.Errorf("topic named %s does not exist", topicName)
	}
	client, exists := s.Clients[clientName]
	if !exists {
		return fmt.Errorf("client named %s does not exist", clientName)
	}
	for _, subscriber := range topic.Clients {
		if subscriber == client {
			return fmt.Errorf("client named %s is already subscribed to topic %s", clientName, topicName)
		}
	}
	topic.Clients = append(topic.Clients, client)
	return nil
}

func (s *Server) RemoveClientFromTopic(topicName, clientName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	topic, exists := s.Topics[topicName]
	if !exists {
		return fmt.Errorf("topic named %s does not exist", topicName)
	}
	client, exists := s.Clients[clientName]
	if !exists {
		return fmt.Errorf("client named %s does not exist", clientName)
	}
	for i, subscriber := range topic.Clients {
		if subscriber == client {
			topic.Clients = slices.Delete(topic.Clients, i, i+1)
			return nil
		}
	}
	return fmt.Errorf("client named %s is not subscribed to topic %s", clientName, topicName)
}
