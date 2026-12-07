package zstd

import (
	"bytes"
	"io"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestCodecWindowSize(t *testing.T) {
	const window = 256 << 10
	input := bytes.Repeat([]byte("kafka message\n"), 1<<16)
	defaultCodec := &Codec{}
	customCodec := &Codec{WindowSize: window}

	roundTrip := func(t *testing.T, codec *Codec, wantWindow uint64) uint64 {
		t.Helper()
		var dst bytes.Buffer
		enc := codec.NewWriter(&dst)
		if _, err := enc.Write(input); err != nil {
			t.Fatal(err)
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		var h zstd.Header
		if err := h.Decode(dst.Bytes()); err != nil {
			t.Fatal(err)
		}
		if wantWindow != 0 && h.WindowSize != wantWindow {
			t.Fatalf("window size = %d, want %d", h.WindowSize, wantWindow)
		}
		dec := defaultCodec.NewReader(&dst)
		defer dec.Close()
		got, err := io.ReadAll(dec)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, input) {
			t.Fatal("decoded bytes differ from input")
		}
		return h.WindowSize
	}

	if got := roundTrip(t, defaultCodec, 0); got <= window {
		t.Fatalf("default window = %d, expected it to be larger than the custom window", got)
	}
	// Reusing the codec should keep its window when it reuses an encoder.
	for i := 0; i < 2; i++ {
		roundTrip(t, customCodec, window)
	}
}

func TestCodecRejectsInvalidWindowSize(t *testing.T) {
	codec := &Codec{WindowSize: 12345}
	w := codec.NewWriter(io.Discard)
	if _, err := w.Write([]byte("message")); err == nil {
		t.Fatal("Write succeeded with a non-power-of-two window size")
	}
	if err := w.Close(); err == nil {
		t.Fatal("Close succeeded with a non-power-of-two window size")
	}
}
