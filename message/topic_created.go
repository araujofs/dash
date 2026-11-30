package message

import "fmt"

// TopicCreated binds an ADD acknowledgment to the client's catalog journal.
type TopicCreated struct {
	TopicID   uint16
	LogicalID string
	Cursor    MetadataCursor
}

func (r TopicCreated) Encode() []byte {
	b := protoUint(nil, 1, uint64(r.TopicID))
	b = protoBytes(b, 2, []byte(r.LogicalID))
	return protoBytes(b, 3, r.Cursor.Encode())
}
func DecodeTopicCreated(data []byte) (TopicCreated, error) {
	var r TopicCreated
	err := parseProto(data, func(f protoField) (err error) {
		switch f.number {
		case 1:
			if f.wire != 0 || f.value > 65535 {
				return fmt.Errorf("invalid ADD topic ID")
			}
			r.TopicID = uint16(f.value)
		case 2:
			if f.wire != 2 {
				return fmt.Errorf("invalid ADD logical ID")
			}
			r.LogicalID = string(f.data)
		case 3:
			if f.wire != 2 {
				return fmt.Errorf("invalid ADD cursor")
			}
			r.Cursor, err = DecodeMetadataCursor(f.data)
		}
		return err
	})
	if err == nil && (r.TopicID == 0 || r.LogicalID == "" || !r.Cursor.Valid()) {
		err = fmt.Errorf("invalid ADD response")
	}
	return r, err
}
