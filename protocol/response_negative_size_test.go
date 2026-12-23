package protocol_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/segmentio/kafka-go/protocol"
	_ "github.com/segmentio/kafka-go/protocol/apiversions"
)

// A response whose declared size is negative must be rejected before it is
// used to size any further reads.
func TestReadResponseRejectsNegativeSize(t *testing.T) {
	var buf bytes.Buffer
	var negativeSize int32 = -1
	sizeBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(sizeBytes, uint32(negativeSize)) // declared response size
	buf.Write(sizeBytes)

	_, _, err := protocol.ReadResponse(&buf, protocol.ApiVersions, 0)
	if err == nil {
		t.Fatal("expected ReadResponse to reject a negative declared size, got no error")
	}
}
