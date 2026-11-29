package message

import (
	"dash/consts"
	"encoding/binary"
	"fmt"
	"unicode/utf8"
)

// TODO: Add Protobuf support.
type DataMessage struct {
	Operation Operation
	Topic     uint16
	ClientID  uint64
	Name      string // Only carried by FORWARDING; populated from the server's client registry.
	LogicalID string // Only carried by FORWARDING; identifies the topic across brokers.
	Payload   string
}

func NewMessage(operation Operation, topic uint16, clientID uint64, payload string) *DataMessage {
	return &DataMessage{
		Operation: operation,
		Topic:     topic,
		ClientID:  clientID,
		Payload:   payload,
	}
}

func DecodeDataMessage(bytes []byte) (*DataMessage, error) {
	if len(bytes) < consts.HEADERS_SIZE {
		return nil, fmt.Errorf("incomplete data message")
	}
	operation, err := NewOperation(bytes[0])
	if err != nil {
		return nil, err
	}

	topic := binary.BigEndian.Uint16(bytes[1:3])
	clientID := binary.BigEndian.Uint64(bytes[3:11])

	payloadStart := consts.HEADERS_SIZE
	var name, logicalID string
	if operation == FORWARDING {
		if len(bytes) < consts.FORWARDING_HEADERS_SIZE {
			return nil, fmt.Errorf("incomplete forwarding header")
		}
		nameEnd := consts.FORWARDING_HEADERS_SIZE + int(bytes[consts.HEADERS_SIZE])
		payloadStart = nameEnd + int(bytes[consts.HEADERS_SIZE+1])
		if len(bytes) < payloadStart {
			return nil, fmt.Errorf("incomplete client name or topic logical ID in forwarding message")
		}
		id := bytes[nameEnd:payloadStart]
		if len(id) == 0 || !utf8.Valid(id) {
			return nil, fmt.Errorf("invalid topic logical ID in forwarding message")
		}
		name = string(bytes[consts.FORWARDING_HEADERS_SIZE:nameEnd])
		logicalID = string(id)
	}
	payloadEnd := min(len(bytes), payloadStart+consts.MAX_DATA_PAYLOAD_SIZE)
	msg := NewMessage(operation, topic, clientID, string(bytes[payloadStart:payloadEnd]))
	msg.Name = name
	msg.LogicalID = logicalID
	return msg, nil
}

// Encode returns nil when a FORWARDING message has an invalid logical topic ID.
func (d DataMessage) Encode() []byte {
	headersSize := consts.HEADERS_SIZE
	nameSize := 0
	if d.Operation == FORWARDING {
		if d.LogicalID == "" || len(d.LogicalID) > consts.MAX_LOGICAL_ID_SIZE || !utf8.ValidString(d.LogicalID) {
			return nil
		}
		nameSize = min(len(d.Name), consts.MAX_CLIENT_NAME_SIZE)
		headersSize = consts.FORWARDING_HEADERS_SIZE + nameSize + len(d.LogicalID)
	}
	payloadSize := min(len(d.Payload), consts.MAX_DATA_PAYLOAD_SIZE)
	bytes := make([]byte, headersSize+payloadSize)

	bytes[0] = byte(d.Operation)
	binary.BigEndian.PutUint16(bytes[1:3], d.Topic)
	binary.BigEndian.PutUint64(bytes[3:11], d.ClientID)
	if d.Operation == FORWARDING {
		bytes[consts.HEADERS_SIZE] = byte(nameSize)
		bytes[consts.HEADERS_SIZE+1] = byte(len(d.LogicalID))
		nameEnd := consts.FORWARDING_HEADERS_SIZE + nameSize
		copy(bytes[consts.FORWARDING_HEADERS_SIZE:nameEnd], d.Name)
		copy(bytes[nameEnd:headersSize], d.LogicalID)
	}

	// The destination slice limits the number of payload bytes copied.
	copy(bytes[headersSize:], d.Payload)

	return bytes
}
