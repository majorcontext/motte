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

// HistoryPackType is the content type of the answer of GET /v1/vcs/history-pack/{commit}.
const HistoryPackType = "application/vnd.motte.history-pack"

// The tags of the frames of a history pack. The end and error frames are those of a blob stream.
const (
	FrameHistoryWindow byte = 4
	FrameHistoryPack   byte = 5
	FrameHistoryLarge  byte = 6
)

// A reader refuses a frame over the bound of its tag, and a client refuses an answer whose pack frames hold more than
// MaxHistoryPacks bytes: the service bounds an answer at 64 MiB of object bytes, which deflate or copy into at most
// a sixty-fourth more.
const (
	MaxHistoryPacks       = 96 << 20
	MaxHistoryPackFrame   = 32 << 20
	MaxHistoryWindowFrame = 1 << 20
	MaxHistoryLargeFrame  = 8 << 20
	MaxHistoryErrorFrame  = 64 << 10
)

// HistoryWindow is the first frame of a history pack: the commits of the window, newest first.
type HistoryWindow struct {
	V          int      `json:"v"`
	Commits    []string `json:"commits"`
	Since      string   `json:"since,omitempty"`
	SinceFound bool     `json:"since_found"`
	Complete   bool     `json:"complete"`
}

// HistoryLargeBlob is a blob of the window that the packs leave out because of its size.
type HistoryLargeBlob struct {
	SHA  string `json:"sha"`
	Size int64  `json:"size"`
}

type HistoryLarge struct {
	Large []HistoryLargeBlob `json:"large"`
}

func WriteHistoryFrame(w io.Writer, tag byte, data []byte) error {
	head := [5]byte{tag}
	binary.BigEndian.PutUint32(head[1:], uint32(len(data)))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

// HistoryFrame is one frame of a history pack. Data holds the bytes of a window, pack or large frame, and Err the error
// of an error frame.
type HistoryFrame struct {
	Tag  byte
	Data []byte
	Err  Error
}

// ErrFrame means that a frame of a stream has no known tag, passes the bound of its tag, holds no valid JSON or is out
// of order. The other side sent it so: no repeat of the read helps, as it can after a cut.
var ErrFrame = errors.New("api: a frame of the stream is malformed")

// ReadHistoryFrame reads the next frame of a history pack. A stream that ends between frames is io.ErrUnexpectedEOF.
func ReadHistoryFrame(r *bufio.Reader) (HistoryFrame, error) {
	var f HistoryFrame
	tag, err := r.ReadByte()
	if err != nil {
		return f, noEOF(err)
	}
	f.Tag = tag
	var limit uint32
	switch tag {
	case FrameEnd:
		return f, nil
	case FrameHistoryWindow, FrameCopyChain:
		limit = MaxHistoryWindowFrame
	case FrameHistoryPack:
		limit = MaxHistoryPackFrame
	case FrameHistoryLarge:
		limit = MaxHistoryLargeFrame
	case FrameError:
		limit = MaxHistoryErrorFrame
	default:
		return f, fmt.Errorf("%w: tag %d", ErrFrame, tag)
	}
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return f, noEOF(err)
	}
	n := binary.BigEndian.Uint32(head[:])
	if n > limit {
		return f, fmt.Errorf("%w: tag %d of %d bytes", ErrFrame, tag, n)
	}
	var buf bytes.Buffer
	buf.Grow(int(min(n, 64<<10)))
	if _, err := io.CopyN(&buf, r, int64(n)); err != nil {
		return f, noEOF(err)
	}
	f.Data = buf.Bytes()
	if tag == FrameError {
		var body ErrorBody
		if err := json.Unmarshal(f.Data, &body); err != nil {
			return f, fmt.Errorf("%w: %w", ErrFrame, err)
		}
		f.Data, f.Err = nil, body.Error
	}
	return f, nil
}
