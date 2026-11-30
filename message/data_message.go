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
	LogicalID string // Identifies the topic across brokers in SEND and FORWARDING.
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

func dataHeaderSize(operation Operation) int {
	switch operation {
	case SEND:
		return consts.SEND_HEADERS_SIZE
	case FORWARDING:
		return consts.FORWARDING_HEADERS_SIZE
	default:
		return consts.HEADERS_SIZE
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

	headerSize := dataHeaderSize(operation)
	payloadStart := headerSize
	var name, logicalID string
	if headerSize > consts.HEADERS_SIZE {
		if len(bytes) < headerSize {
			return nil, fmt.Errorf("incomplete data message header")
		}
		logicalIDStart := headerSize
		if operation == FORWARDING {
			logicalIDStart += int(bytes[consts.HEADERS_SIZE])
		}
		payloadStart = logicalIDStart + int(bytes[headerSize-1])
		if len(bytes) < payloadStart {
			return nil, fmt.Errorf("incomplete name or topic logical ID in data message")
		}
		id := bytes[logicalIDStart:payloadStart]
		if len(id) == 0 || !utf8.Valid(id) {
			return nil, fmt.Errorf("invalid topic logical ID in data message")
		}
		name = string(bytes[headerSize:logicalIDStart])
		logicalID = string(id)
	}
	payloadEnd := min(len(bytes), payloadStart+consts.MAX_DATA_PAYLOAD_SIZE)
	msg := NewMessage(operation, topic, clientID, string(bytes[payloadStart:payloadEnd]))
	msg.Name = name
	msg.LogicalID = logicalID
	return msg, nil
}

// Encode returns nil when SEND or FORWARDING has an invalid logical topic ID.
func (d DataMessage) Encode() []byte {
	headerSize := dataHeaderSize(d.Operation)
	logicalIDSize := 0
	if headerSize > consts.HEADERS_SIZE {
		logicalIDSize = len(d.LogicalID)
		if logicalIDSize == 0 || logicalIDSize > consts.MAX_LOGICAL_ID_SIZE || !utf8.ValidString(d.LogicalID) {
			return nil
		}
	}
	nameSize := 0
	if d.Operation == FORWARDING {
		nameSize = min(len(d.Name), consts.MAX_CLIENT_NAME_SIZE)
	}
	logicalIDStart := headerSize + nameSize
	payloadStart := logicalIDStart + logicalIDSize
	payloadSize := min(len(d.Payload), consts.MAX_DATA_PAYLOAD_SIZE)
	bytes := make([]byte, payloadStart+payloadSize)

	bytes[0] = byte(d.Operation)
	binary.BigEndian.PutUint16(bytes[1:3], d.Topic)
	binary.BigEndian.PutUint64(bytes[3:11], d.ClientID)
	if d.Operation == FORWARDING {
		bytes[consts.HEADERS_SIZE] = byte(nameSize)
		copy(bytes[headerSize:logicalIDStart], d.Name)
	}
	if logicalIDSize > 0 {
		bytes[headerSize-1] = byte(logicalIDSize)
		copy(bytes[logicalIDStart:payloadStart], d.LogicalID)
	}

	// The destination slice limits the number of payload bytes copied.
	copy(bytes[payloadStart:], d.Payload)

	return bytes
}
