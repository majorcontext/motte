package layerchunk

import (
	"io"

	"github.com/klauspost/compress/zstd"
)

// source keeps the error of the reader below, so that a failure to read is not taken for a bad chunk. It gives at most
// left bytes: a frame can have any number of empty blocks, so the plain size alone does not bound its length.
type source struct {
	r    io.Reader
	left int64
	err  error
}

func (s *source) Read(p []byte) (int, error) {
	if s.left == 0 && len(p) > 0 {
		// The end of a chunk of the full length shows only in one more read.
		n, err := s.r.Read(make([]byte, 1))
		if n > 0 {
			return 0, invalid("more bytes than its plain size needs")
		}
		if err != nil && err != io.EOF {
			s.err = err
		}
		return 0, err
	}
	n, err := s.r.Read(p[:min(int64(len(p)), s.left)])
	s.left -= int64(n)
	if err != nil && err != io.EOF {
		s.err = err
	}
	return n, err
}

func (s *source) fault(format string, a ...any) error {
	if s.err != nil {
		return s.err
	}
	return invalid(format, a...)
}

// frame passes the bytes of exactly one zstd frame. A zstd decoder goes on with the next frame and skips frames that are
// marked so, so frame follows the block headers and fails when anything comes after the last block.
type frame struct {
	src *source
	// ready is what was read ahead of the decoder: the header of the frame or of a block.
	ready []byte
	// body is what is left of a block, or of the checksum after the last one.
	body     int
	checksum int
	last     bool
}

func newFrame(src *source, plain uint64) (*frame, error) {
	b := make([]byte, zstd.HeaderMaxSize)
	if _, err := io.ReadFull(src, b[:5]); err != nil {
		return nil, src.fault("the frame header: %v", err)
	}
	flags := b[4]
	if flags&3 != 0 {
		return nil, invalid("a frame with a dictionary")
	}
	size := 5 + [4]int{0, 2, 4, 8}[flags>>6]
	if single := flags&(1<<5) != 0; !single || flags>>6 == 0 {
		size++
	}
	b = b[:size]
	if _, err := io.ReadFull(src, b[5:]); err != nil {
		return nil, src.fault("the frame header: %v", err)
	}
	var h zstd.Header
	if err := h.Decode(b); err != nil {
		return nil, invalid("the frame header: %v", err)
	}
	window := h.WindowSize
	if h.SingleSegment {
		window = h.FrameContentSize
	}
	// An encoder that streams has no place for a content size under 256 bytes, which Reader checks at the end anyway.
	sized := h.HasFCS && h.FrameContentSize == plain || !h.HasFCS && plain < 256
	if h.Skippable || h.HeaderSize != size || !sized || window > MaxWindow {
		return nil, invalid("a frame of another kind")
	}
	f := &frame{src: src, ready: b}
	if h.HasCheckSum {
		f.checksum = 4
	}
	return f, nil
}

func (f *frame) Read(p []byte) (int, error) {
	for len(p) > 0 {
		switch {
		case len(f.ready) > 0:
			n := copy(p, f.ready)
			f.ready = f.ready[n:]
			return n, nil
		case f.body > 0:
			n, err := f.src.Read(p[:min(len(p), f.body)])
			f.body -= n
			if err == io.EOF && f.body > 0 {
				err = io.ErrUnexpectedEOF
			}
			if n > 0 || err != nil {
				return n, err
			}
		case f.last && f.checksum > 0:
			f.body, f.checksum = f.checksum, 0
		case f.last:
			var more [1]byte
			if n, err := io.ReadFull(f.src, more[:]); n == 0 {
				return 0, err
			}
			return 0, invalid("bytes after the frame")
		default:
			if err := f.nextBlock(); err != nil {
				return 0, err
			}
		}
	}
	return 0, nil
}

func (f *frame) nextBlock() error {
	b := make([]byte, 3)
	if _, err := io.ReadFull(f.src, b); err != nil {
		return io.ErrUnexpectedEOF
	}
	h := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
	f.ready, f.last, f.body = b, h&1 == 1, h>>3
	if rle := h>>1&3 == 1; rle {
		f.body = 1
	}
	return nil
}
