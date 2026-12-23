package protocol_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/segmentio/kafka-go/protocol"
	_ "github.com/segmentio/kafka-go/protocol/apiversions"
)

func putInt32(b []byte, v int32) []byte {
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, uint32(v))
	return append(b, buf...)
}

// A broker response that declares an ApiVersions array length far larger
// than the bytes actually remaining in the message must be rejected
// instead of being used directly as an allocation size.
func TestReadResponseRejectsOversizedArrayLength(t *testing.T) {
	var body []byte
	body = putInt32(body, 0)          // correlation ID
	body = append(body, 0, 0)         // ErrorCode int16 = 0
	body = putInt32(body, 2000000000) // declared ApiKeys array length

	var buf bytes.Buffer
	buf.Write(putInt32(nil, int32(len(body))))
	buf.Write(body)

	_, _, err := protocol.ReadResponse(&buf, protocol.ApiVersions, 0)
	if err == nil {
		t.Fatal("expected ReadResponse to reject an oversized declared array length, got no error")
	}
}
