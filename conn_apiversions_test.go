package kafka

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

// serveApiVersionsResponse reads one request from the server side of a pipe and
// replies with an ApiVersions v0 response whose array length is arrSize,
// followed by the given raw entries.
func serveApiVersionsResponse(t *testing.T, server net.Conn, arrSize int32, entries []byte) {
	t.Helper()
	go func() {
		var hdr [4]byte
		if _, err := io.ReadFull(server, hdr[:]); err != nil {
			return
		}
		req := make([]byte, binary.BigEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(server, req); err != nil {
			return
		}
		correlationID := req[4:8] // api key (2) + api version (2)

		body := make([]byte, 0, 10+len(entries))
		body = append(body, correlationID...)
		body = append(body, 0, 0) // error code
		body = binary.BigEndian.AppendUint32(body, uint32(arrSize))
		body = append(body, entries...)

		resp := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
		resp = append(resp, body...)
		_, _ = server.Write(resp)
	}()
}

func TestConnApiVersionsInvalidArrayLength(t *testing.T) {
	tests := []struct {
		name    string
		arrSize int32
	}{
		{name: "negative", arrSize: -1},
		{name: "min int32", arrSize: -1 << 31},
		{name: "larger than response", arrSize: 1<<31 - 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()

			serveApiVersionsResponse(t, server, test.arrSize, nil)

			conn := NewConn(client, "", 0)
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

			versions, err := conn.ApiVersions()
			if test.arrSize < 0 {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(versions) != 0 {
					t.Fatalf("expected no versions, got %v", versions)
				}
			} else if err == nil {
				t.Fatal("expected an error for an array length larger than the response")
			}
		})
	}
}

func TestConnApiVersionsValidArray(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	entry := []byte{0, 18, 0, 0, 0, 3} // ApiVersions, min 0, max 3
	serveApiVersionsResponse(t, server, 1, entry)

	conn := NewConn(client, "", 0)
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	versions, err := conn.ApiVersions()
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0] != (ApiVersion{ApiKey: 18, MinVersion: 0, MaxVersion: 3}) {
		t.Fatalf("unexpected versions: %+v", versions)
	}
}
