// Package fskitwire is the protocol between motte-vfsd and the Swift module of the FSKit transport: the frame
// codec, the requests and answers, and the error names. It is the one definition; the daemon, the Go test client
// and the fixtures of testdata/fskit use it.
package fskitwire

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
)

const (
	Proto = 1
	// MaxFrame is the size of a whole frame, the four bytes of total included.
	MaxFrame = 9 << 20
	MaxBody  = 8 << 20
)

var (
	ErrFrameTooLarge = errors.New("fskitwire: frame over 9 MiB")
	ErrBodyTooLarge  = errors.New("fskitwire: body over 8 MiB")
	ErrMalformed     = errors.New("fskitwire: malformed frame")
)

// WriteFrame writes one frame. It writes nothing when a limit fails.
func WriteFrame(w io.Writer, header, body []byte) error {
	switch {
	case len(body) > MaxBody:
		return ErrBodyTooLarge
	case 8+len(header)+len(body) > MaxFrame:
		return ErrFrameTooLarge
	}
	var prefix [8]byte
	binary.BigEndian.PutUint32(prefix[:4], uint32(4+len(header)+len(body)))
	binary.BigEndian.PutUint32(prefix[4:], uint32(len(header)))
	_, err := (&net.Buffers{prefix[:], header, body}).WriteTo(w)
	return err
}

// ReadFrame reads one frame. A frame over the limit is refused after four bytes, and the stream is no longer in
// step. A body over the limit is read whole and refused with its header, so the stream stays in step.
func ReadFrame(r io.Reader) (header, body []byte, err error) {
	var n [4]byte
	if _, err = io.ReadFull(r, n[:]); err != nil {
		return nil, nil, err
	}
	total := binary.BigEndian.Uint32(n[:])
	switch {
	case uint64(total)+4 > MaxFrame:
		return nil, nil, ErrFrameTooLarge
	case total < 4:
		return nil, nil, ErrMalformed
	}
	buf := make([]byte, total)
	if _, err = io.ReadFull(r, buf); err != nil {
		return nil, nil, io.ErrUnexpectedEOF
	}
	hlen := binary.BigEndian.Uint32(buf)
	if uint64(hlen) > uint64(total)-4 {
		return nil, nil, ErrMalformed
	}
	header, body = buf[4:4+hlen], buf[4+hlen:]
	if len(body) > MaxBody {
		return header, nil, ErrBodyTooLarge
	}
	return header, body, nil
}
