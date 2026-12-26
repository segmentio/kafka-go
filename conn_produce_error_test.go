package kafka

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// fakeBroker serves a minimal Kafka wire protocol over a pipe: it answers
// ApiVersions requests with a broker supporting Produce up to
// maxProduceVersion, and replies to each Produce request with payload returned
// by handleProduce.
func fakeBroker(t *testing.T, maxProduceVersion int16, handleProduce func() []byte) (net.Conn, func()) {
	t.Helper()

	client, server := net.Pipe()
	done := make(chan struct{})

	go func() {
		defer close(done)
		r := bufio.NewReader(server)
		for {
			var size int32
			if err := binary.Read(r, binary.BigEndian, &size); err != nil {
				return
			}
			body := make([]byte, size)
			if _, err := io.ReadFull(r, body); err != nil {
				return
			}

			apiKey := int16(binary.BigEndian.Uint16(body[0:2]))
			correlationID := int32(binary.BigEndian.Uint32(body[4:8]))

			var payload []byte
			switch apiKey {
			case int16(apiVersions):
				// error_code=0, one entry for Produce with version 0..max.
				var out bytes.Buffer
				_ = binary.Write(&out, binary.BigEndian, int16(0))
				_ = binary.Write(&out, binary.BigEndian, int32(1))
				_ = binary.Write(&out, binary.BigEndian, int16(produce))
				_ = binary.Write(&out, binary.BigEndian, int16(0))
				_ = binary.Write(&out, binary.BigEndian, maxProduceVersion)
				payload = out.Bytes()
			case int16(produce):
				payload = handleProduce()
			default:
				return
			}

			var out bytes.Buffer
			_ = binary.Write(&out, binary.BigEndian, int32(len(payload)+4))
			_ = binary.Write(&out, binary.BigEndian, correlationID)
			out.Write(payload)
			if _, err := server.Write(out.Bytes()); err != nil {
				return
			}
		}
	}()

	return client, func() {
		_ = client.Close()
		_ = server.Close()
		<-done
	}
}

// produceResponseV2Body encodes the Produce v2 response body, which starts
// right after the correlation id.
func produceResponseV2Body(errorCode int16, offset int64, throttle int32) []byte {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, int32(1)) // topic array length
	_ = binary.Write(&body, binary.BigEndian, int16(1)) // topic name length
	body.WriteString("t")
	_ = binary.Write(&body, binary.BigEndian, int32(1))  // partition array length
	_ = binary.Write(&body, binary.BigEndian, int32(0))  // partition
	_ = binary.Write(&body, binary.BigEndian, errorCode) // error code
	_ = binary.Write(&body, binary.BigEndian, offset)    // offset
	_ = binary.Write(&body, binary.BigEndian, int64(0))  // timestamp
	_ = binary.Write(&body, binary.BigEndian, throttle)  // throttle_time_ms
	return body.Bytes()
}

// produceResponseV7Body encodes the Produce v7 response body, which carries an
// extra start_offset after the timestamp.
func produceResponseV7Body(errorCode int16, offset int64, throttle int32) []byte {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, int32(1)) // topic array length
	_ = binary.Write(&body, binary.BigEndian, int16(1)) // topic name length
	body.WriteString("t")
	_ = binary.Write(&body, binary.BigEndian, int32(1)) // partition array length
	_ = binary.Write(&body, binary.BigEndian, int32(0)) // partition
	_ = binary.Write(&body, binary.BigEndian, errorCode)
	_ = binary.Write(&body, binary.BigEndian, offset)
	_ = binary.Write(&body, binary.BigEndian, int64(0)) // timestamp
	_ = binary.Write(&body, binary.BigEndian, int64(0)) // start_offset
	_ = binary.Write(&body, binary.BigEndian, throttle)
	return body.Bytes()
}

// TestConnProduceErrorConsumesThrottleTime verifies that a Produce error does
// not leave the trailing throttle_time_ms unread in the connection buffer,
// which would desynchronize the stream for the next operation.
func TestConnProduceErrorConsumesThrottleTime(t *testing.T) {
	tests := []struct {
		name        string
		maxVersion  int16
		errorBody   func(int16, int64, int32) []byte
		successBody func(int16, int64, int32) []byte
	}{
		{
			name:        "v2",
			maxVersion:  2,
			errorBody:   produceResponseV2Body,
			successBody: produceResponseV2Body,
		},
		{
			name:        "v7",
			maxVersion:  7,
			errorBody:   produceResponseV7Body,
			successBody: produceResponseV7Body,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			server, closeServer := fakeBroker(t, tc.maxVersion, func() []byte {
				calls++
				if calls == 1 {
					return tc.errorBody(int16(NotLeaderForPartition), -1, 123)
				}
				return tc.successBody(0, 42, 0)
			})
			defer closeServer()

			conn := NewConn(server, "t", 0)
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

			if _, err := conn.WriteMessages(Message{Value: []byte("first")}); !errors.Is(err, NotLeaderForPartition) {
				t.Fatalf("expected NotLeaderForPartition, got %v", err)
			}

			n, partition, offset, _, err := conn.WriteCompressedMessagesAt(nil, Message{Value: []byte("second")})
			if err != nil {
				t.Fatalf("second write on the same connection failed: %v", err)
			}
			if n != len("second") {
				t.Errorf("unexpected byte count: got %d, want %d", n, len("second"))
			}
			if partition != 0 {
				t.Errorf("unexpected partition: got %d, want 0", partition)
			}
			if offset != 42 {
				t.Errorf("unexpected offset: got %d, want 42", offset)
			}
		})
	}
}
