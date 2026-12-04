package api

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// BlobStreamType is the content type of the answer of POST /v1/vcs/blobs/stream.
const BlobStreamType = "application/vnd.motte.blobs"

// The tags of the frames of a blob stream (see Blob stream in docs/architecture.md).
const (
	FrameBlob  byte = 1
	FrameEnd   byte = 2
	FrameError byte = 3
)

const MaxFrameBlob = 16 << 20

type BlobFrame struct {
	Tag  byte
	SHA  [20]byte
	Data []byte
	Err  Error
}

func WriteBlobFrame(w io.Writer, sha [20]byte, data []byte) error {
	var head [25]byte
	head[0] = FrameBlob
	copy(head[1:], sha[:])
	binary.BigEndian.PutUint32(head[21:], uint32(len(data)))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func WriteEndFrame(w io.Writer) error {
	_, err := w.Write([]byte{FrameEnd})
	return err
}

func WriteErrorFrame(w io.Writer, e Error) error {
	raw, err := json.Marshal(ErrorBody{Error: e})
	if err != nil {
		return err
	}
	head := [5]byte{FrameError}
	binary.BigEndian.PutUint32(head[1:], uint32(len(raw)))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}

// ReadBlobFrame reads the next frame. A stream that ends between frames is io.ErrUnexpectedEOF.
func ReadBlobFrame(r *bufio.Reader) (BlobFrame, error) {
	var f BlobFrame
	tag, err := r.ReadByte()
	if err != nil {
		return f, noEOF(err)
	}
	f.Tag = tag
	switch tag {
	case FrameEnd:
		return f, nil
	case FrameBlob:
		var head [24]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return f, noEOF(err)
		}
		copy(f.SHA[:], head[:20])
		n := binary.BigEndian.Uint32(head[20:])
		if n > MaxFrameBlob {
			return f, fmt.Errorf("api: a blob frame of %d bytes", n)
		}
		var buf bytes.Buffer
		buf.Grow(int(min(n, 64<<10)))
		if _, err := io.CopyN(&buf, r, int64(n)); err != nil {
			return f, noEOF(err)
		}
		f.Data = buf.Bytes()
		return f, nil
	case FrameError:
		var head [4]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return f, noEOF(err)
		}
		n := binary.BigEndian.Uint32(head[:])
		if n > 1<<16 {
			return f, fmt.Errorf("api: an error frame of %d bytes", n)
		}
		raw := make([]byte, n)
		if _, err := io.ReadFull(r, raw); err != nil {
			return f, noEOF(err)
		}
		var body ErrorBody
		if err := json.Unmarshal(raw, &body); err != nil {
			return f, err
		}
		f.Err = body.Error
		return f, nil
	}
	return f, fmt.Errorf("api: a blob stream frame with tag %d", tag)
}

func noEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
