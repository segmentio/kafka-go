package protocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// Length-prefixed payloads must never allocate more than the response
// frame contains, even when a peer advertises an enormous length.
func TestDecoderRejectsPayloadLengthBeyondFrame(t *testing.T) {
	tests := []struct {
		name string
		wire []byte
		read func(*decoder) []byte
	}{
		{
			name: "ordinary bytes",
			wire: []byte{0x7f, 0xff, 0xff, 0xff},
			read: (*decoder).readBytes,
		},
		{
			name: "compact bytes",
			wire: []byte{0x81, 0x80, 0x80, 0x80, 0x08},
			read: (*decoder).readCompactBytes,
		},
		{
			name: "varint bytes",
			wire: []byte{0x80, 0x80, 0x80, 0x80, 0x08},
			read: (*decoder).readVarBytes,
		},
		{
			name: "truncated bytes",
			wire: []byte{0, 0, 0, 2, 'a'},
			read: (*decoder).readBytes,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := &decoder{reader: bytes.NewReader(tt.wire), remain: len(tt.wire)}
			if got := tt.read(d); len(got) != 0 {
				t.Fatalf("read returned %d bytes, want none", len(got))
			}
			if !errors.Is(d.err, io.ErrUnexpectedEOF) {
				t.Fatalf("read error = %v, want io.ErrUnexpectedEOF", d.err)
			}
		})
	}
}

func TestDecoderRejectsNegativeReadLength(t *testing.T) {
	d := &decoder{reader: bytes.NewReader(nil)}
	if got := d.read(-1); got != nil {
		t.Fatalf("read(-1) = %v, want nil", got)
	}
	if !errors.Is(d.err, io.ErrUnexpectedEOF) {
		t.Fatalf("read(-1) error = %v, want io.ErrUnexpectedEOF", d.err)
	}
}

func TestDecoderReadsPayloadWithinFrame(t *testing.T) {
	wire := []byte{0, 0, 0, 3, 'a', 'b', 'c'}
	d := &decoder{reader: bytes.NewReader(wire), remain: len(wire)}
	if got := string(d.readBytes()); got != "abc" {
		t.Fatalf("readBytes = %q, want abc", got)
	}
	if d.err != nil || d.remain != 0 {
		t.Fatalf("decoder state: err = %v, remaining = %d", d.err, d.remain)
	}
}
