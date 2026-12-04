package fskitwire_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/majorcontext/motte/fskitwire"
)

func TestFrameRoundTrip(t *testing.T) {
	t.Parallel()
	for _, body := range [][]byte{nil, []byte("payload")} {
		var buf bytes.Buffer
		if err := fskitwire.WriteFrame(&buf, []byte(`{"id":7}`), body); err != nil {
			t.Fatal(err)
		}
		h, b, err := fskitwire.ReadFrame(&buf)
		if err != nil || string(h) != `{"id":7}` || !bytes.Equal(b, body) {
			t.Fatalf("read %q %q, %v, want the header and body %q", h, b, err, body)
		}
	}
}

func frame(total, hlen uint32, rest []byte) *bytes.Reader {
	b := binary.BigEndian.AppendUint32(nil, total)
	return bytes.NewReader(append(binary.BigEndian.AppendUint32(b, hlen), rest...))
}

func TestFrameLimits(t *testing.T) {
	t.Parallel()
	hdr := bytes.Repeat([]byte("h"), 8)
	var sink bytes.Buffer
	if err := fskitwire.WriteFrame(&sink, hdr, make([]byte, fskitwire.MaxBody+1)); !errors.Is(err, fskitwire.ErrBodyTooLarge) || sink.Len() != 0 {
		t.Fatalf("a body over 8 MiB: %v, wrote %d bytes", err, sink.Len())
	}
	if err := fskitwire.WriteFrame(&sink, make([]byte, fskitwire.MaxFrame), nil); !errors.Is(err, fskitwire.ErrFrameTooLarge) || sink.Len() != 0 {
		t.Fatalf("a frame over 9 MiB: %v, wrote %d bytes", err, sink.Len())
	}
	if err := fskitwire.WriteFrame(&sink, hdr, make([]byte, fskitwire.MaxBody)); err != nil {
		t.Fatalf("a body of exactly 8 MiB: %v", err)
	}
	if _, _, err := fskitwire.ReadFrame(frame(fskitwire.MaxFrame-3, 0, nil)); !errors.Is(err, fskitwire.ErrFrameTooLarge) {
		t.Fatalf("a read of a frame of 9 MiB and a byte: %v", err)
	}
	if _, _, err := fskitwire.ReadFrame(frame(4+2, 3, make([]byte, 2))); !errors.Is(err, fskitwire.ErrMalformed) {
		t.Fatalf("a header longer than its frame: %v", err)
	}
	if _, _, err := fskitwire.ReadFrame(frame(3, 0, nil)); !errors.Is(err, fskitwire.ErrMalformed) {
		t.Fatalf("a frame without room for hlen: %v", err)
	}
	over := append([]byte("xx"), make([]byte, fskitwire.MaxBody+1)...)
	if h, b, err := fskitwire.ReadFrame(frame(uint32(4+len(over)), 2, over)); !errors.Is(err, fskitwire.ErrBodyTooLarge) || string(h) != "xx" || b != nil {
		t.Fatalf("a body over 8 MiB: header %q, body %d bytes, %v; want the header and the error", h, len(b), err)
	}
}
