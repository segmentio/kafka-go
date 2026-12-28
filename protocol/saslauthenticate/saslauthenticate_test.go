package saslauthenticate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReadRespInvalidLength(t *testing.T) {
	for _, test := range []struct {
		name string
		size uint32
	}{
		{name: "negative", size: 0xFFFFFFFF},
		{name: "min int32", size: 0x80000000},
		{name: "just over cap", size: maxSaslAuthResponseSize + 1},
		{name: "oversized", size: 200 << 20},
		{name: "max int32", size: 0x7FFFFFFF},
	} {
		t.Run(test.name, func(t *testing.T) {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], test.size)
			_, err := (&Request{}).readResp(bytes.NewReader(b[:]))
			if err == nil {
				t.Fatal("expected an error for invalid response length, got nil")
			}
			if errors.Is(err, io.EOF) {
				t.Fatal("response length was not validated before reading the payload")
			}
			if !strings.Contains(err.Error(), "invalid SASL authenticate response length") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestReadRespValidLength(t *testing.T) {
	for _, test := range []struct {
		name    string
		payload []byte
	}{
		{name: "empty", payload: nil},
		{name: "ok", payload: []byte("ok")},
	} {
		t.Run(test.name, func(t *testing.T) {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], uint32(len(test.payload)))
			resp, err := (&Request{}).readResp(bytes.NewReader(append(b[:], test.payload...)))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got := resp.(*Response).AuthBytes
			if !bytes.Equal(got, test.payload) {
				t.Fatalf("got payload %q, want %q", got, test.payload)
			}
		})
	}
}
