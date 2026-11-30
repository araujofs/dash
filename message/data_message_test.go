package message

import (
	"bytes"
	"dash/consts"
	"strings"
	"testing"
)

func TestDataMessageRoundTrip(t *testing.T) {
	logicalID := strings.Repeat("i", consts.MAX_LOGICAL_ID_SIZE)
	for _, operation := range []Operation{SEND, FORWARDING} {
		for _, clientID := range []uint64{0, 1, ^uint64(0)} {
			for _, name := range []string{"", "alice", "Zoë", strings.Repeat("n", consts.MAX_CLIENT_NAME_SIZE)} {
				for _, payload := range []string{"", "hello", "\x03bob\x00data", strings.Repeat("a", 2048), strings.Repeat("a", 2049)} {
					original := NewMessage(operation, 42, clientID, payload)
					original.Name = name
					original.LogicalID = logicalID
					encoded := original.Encode()
					decoded, err := DecodeDataMessage(encoded)
					if err != nil {
						t.Fatal(err)
					}
					headersSize, wantName := 12+len(logicalID), ""
					if operation == FORWARDING {
						headersSize = 13 + len(name) + len(logicalID)
						wantName = name
					}
					want := payload[:min(len(payload), 2048)]
					if decoded.Operation != operation || decoded.Topic != 42 || decoded.ClientID != clientID || decoded.Name != wantName || decoded.LogicalID != logicalID || decoded.Payload != want {
						t.Fatalf("unexpected decoded message: %+v", decoded)
					}
					if len(encoded) != headersSize+len(want) {
						t.Fatal("encoded packet length does not match headers and payload")
					}
				}
			}
		}
	}
}

func TestDecodeDataMessageTruncatesOversizedPayload(t *testing.T) {
	for _, operation := range []Operation{SEND, FORWARDING} {
		msg := NewMessage(operation, 42, 1, strings.Repeat("x", 2048))
		msg.Name = strings.Repeat("n", 255)
		msg.LogicalID = "orders-key"
		packet := append(msg.Encode(), []byte("excess")...)
		decoded, err := DecodeDataMessage(packet)
		if err != nil {
			t.Fatal(err)
		}
		if decoded.Payload != msg.Payload {
			t.Fatal("decoder did not preserve exactly 2048 payload bytes")
		}
	}
}

func TestDataMessageHeaderLayout(t *testing.T) {
	for _, tt := range []struct {
		operation Operation
		want      []byte
	}{
		{SEND, []byte{byte(SEND), 0x12, 0x34, 1, 2, 3, 4, 5, 6, 7, 8, 3, 'k', 'e', 'y', 'h', 'i'}},
		{FORWARDING, []byte{byte(FORWARDING), 0x12, 0x34, 1, 2, 3, 4, 5, 6, 7, 8, 3, 3, 'b', 'o', 'b', 'k', 'e', 'y', 'h', 'i'}},
	} {
		msg := NewMessage(tt.operation, 0x1234, 0x0102030405060708, "hi")
		msg.Name = "bob"
		msg.LogicalID = "key"
		if encoded := msg.Encode(); !bytes.Equal(encoded, tt.want) {
			t.Fatalf("encoded bytes = %v, want %v", encoded, tt.want)
		}
	}
}

func TestDecodeIncompleteDataHeader(t *testing.T) {
	for _, operation := range []Operation{SEND, FORWARDING} {
		msg := NewMessage(operation, 1, 42, "")
		msg.Name = "abc"
		msg.LogicalID = "orders-key"
		encoded := msg.Encode()
		for size := consts.HEADERS_SIZE; size < len(encoded); size++ {
			if _, err := DecodeDataMessage(encoded[:size]); err == nil {
				t.Fatalf("operation %d accepted an incomplete header of %d bytes", operation, size)
			}
		}
	}
}

func TestDataMessageRequiresValidLogicalID(t *testing.T) {
	for _, operation := range []Operation{SEND, FORWARDING} {
		msg := NewMessage(operation, 1, 42, "")
		for _, invalid := range []string{"", "\xff", strings.Repeat("i", consts.MAX_LOGICAL_ID_SIZE+1)} {
			msg.LogicalID = invalid
			if packet := msg.Encode(); packet != nil {
				t.Fatalf("operation %d encoded an invalid logical ID %q", operation, invalid)
			}
		}

		msg.LogicalID = "a"
		packet := msg.Encode()
		idStart := len(packet) - 1
		packet[idStart] = 0xff
		if _, err := DecodeDataMessage(packet); err == nil {
			t.Fatalf("operation %d decoded a logical ID with invalid UTF-8", operation)
		}
		packet[idStart-1] = 0
		if _, err := DecodeDataMessage(packet[:idStart]); err == nil {
			t.Fatalf("operation %d decoded a message without a logical ID", operation)
		}
	}
}

func TestDecodeShortDataMessage(t *testing.T) {
	for size := range consts.HEADERS_SIZE {
		if _, err := DecodeDataMessage(make([]byte, size)); err == nil {
			t.Fatalf("expected an error for %d bytes", size)
		}
	}
}
