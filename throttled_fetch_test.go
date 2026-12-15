package kafka

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestThrottledFetchHeader(t *testing.T) {
	// Fetch v10 body with no error, session or topics.
	body := make([]byte, 14)
	binary.BigEndian.PutUint32(body, 100)
	check := func(data []byte) error {
		throttle, _, remain, _, err := readFetchResponseHeaderV10(bufio.NewReader(bytes.NewReader(data)), len(data))
		if err == nil && (throttle != 100 || remain != 0) {
			t.Fatalf("throttle=%d remain=%d", throttle, remain)
		}
		return err
	}
	if err := check(body); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < len(body); n++ {
		if check(body[:n]) == nil {
			t.Fatalf("accepted %d-byte header", n)
		}
	}
	if check(append(body, 0)) == nil {
		t.Fatal("accepted trailing byte")
	}
	body[13] = 2
	if check(body) == nil {
		t.Fatal("accepted multiple topics")
	}
	body[13] = 0
	body[5] = byte(OffsetOutOfRange)
	if err := check(body); !errors.Is(err, OffsetOutOfRange) {
		t.Fatalf("broker error: %v", err)
	}
	body[5] = 0
	binary.BigEndian.PutUint32(body, 0)
	if check(body) == nil {
		t.Fatal("accepted empty response without throttling")
	}
}

func TestReaderThrottledFetch(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	server.SetDeadline(time.Now().Add(5 * time.Second))
	conn := NewConn(client, "topic", 0)
	defer conn.Close()
	conn.apiVersions.Store(apiVersionMap{fetch: {MaxVersion: 10}})
	conn.offset = 42
	go func() {
		for _, delay := range []uint32{20, 60000} {
			var size uint32
			if binary.Read(server, binary.BigEndian, &size) != nil {
				return
			}
			request := make([]byte, size)
			if _, err := io.ReadFull(server, request); err != nil {
				return
			}
			response := make([]byte, 22)
			binary.BigEndian.PutUint32(response, 18)
			copy(response[4:8], request[4:8]) // correlation ID
			binary.BigEndian.PutUint32(response[8:], delay)
			if _, err := server.Write(response); err != nil {
				return
			}
		}
	}()
	r := reader{
		stats:            &readerStats{},
		maxWait:          2 * time.Second,
		readBatchTimeout: time.Second,
		maxBytes:         1024,
	}
	start := time.Now()
	offset, err := r.read(context.Background(), 42, conn)
	if !errors.Is(err, io.EOF) || offset != 42 || time.Since(start) < 20*time.Millisecond {
		t.Fatalf("first fetch: offset=%d err=%v elapsed=%s", offset, err, time.Since(start))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	offset, err = r.read(ctx, 42, conn)
	if !errors.Is(err, context.Canceled) || offset != 42 {
		t.Fatalf("second fetch: offset=%d err=%v", offset, err)
	}
	if got, _ := conn.Offset(); got != 42 {
		t.Fatalf("connection advanced to %d", got)
	}
}
