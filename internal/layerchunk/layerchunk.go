// Package layerchunk is the format of a chunk of a workspace layer: the contents of many small files, each named by its
// git name, in one zstd frame. A chunk holds no path, mode or link: the tree of the layer has them.
package layerchunk

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/zstd"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	// Version is the version of the format that Write makes and Reader reads.
	Version = 1
	// MaxBlob is the largest blob of a chunk. A larger file is read alone, when something opens it.
	MaxBlob = 256 << 10
	// MaxBlobs is the most blobs of a chunk.
	MaxBlobs = 1 << 16
	// MaxPlain is the most bytes that the frame of a chunk decodes to, its table included.
	MaxPlain = 128 << 20
	// MaxStored is the longest chunk.
	MaxStored = headLen + MaxPlain + MaxPlain/slackPart + slack
	// MaxWindow is the largest window of the frame, which bounds the memory of a decoder.
	MaxWindow = 8 << 20

	headLen  = 20
	entryLen = 24
	magic    = "MLCK"
	domain   = "motte-layer-chunk-v1\x00"

	// A frame of bytes that do not compress is a little longer than they are: 3 bytes for each block, and its header.
	slackPart = 1 << 10
	slack     = 4 << 10
)

// ErrInvalid is a chunk that breaks a rule of the format, or whose content does not have its names.
var ErrInvalid = errors.New("layerchunk: invalid chunk")

// ErrChanged is a blob that Write got with other bytes than its name and size say.
var ErrChanged = errors.New("layerchunk: a blob does not have its name")

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// Blob is the git name and the size of one content.
type Blob struct {
	SHA  gitpack.SHA
	Size int64
}

// table returns the table of blobs and the size of the plain bytes of their chunk.
func table(blobs []Blob) ([]byte, int64, error) {
	if len(blobs) == 0 || len(blobs) > MaxBlobs {
		return nil, 0, invalid("%d blobs", len(blobs))
	}
	seen := make(map[gitpack.SHA]struct{}, len(blobs))
	tab := make([]byte, 0, len(blobs)*entryLen)
	plain := int64(len(blobs)) * entryLen
	for _, b := range blobs {
		if b.Size < 0 || b.Size > MaxBlob {
			return nil, 0, invalid("a blob of %d bytes", b.Size)
		}
		if _, dup := seen[b.SHA]; dup {
			return nil, 0, invalid("a name that occurs twice")
		}
		seen[b.SHA] = struct{}{}
		tab = append(tab, b.SHA[:]...)
		tab = binary.BigEndian.AppendUint32(tab, uint32(b.Size))
		plain += b.Size
	}
	if plain > MaxPlain {
		return nil, 0, invalid("%d plain bytes", plain)
	}
	return tab, plain, nil
}

func name(tab []byte) string {
	h := sha256.New()
	_, _ = io.WriteString(h, domain)
	_, _ = h.Write(tab)
	return hex.EncodeToString(h.Sum(nil))
}

// Name returns the name of the chunk that holds blobs in this order. It depends on the names and the sizes only, so two
// writers of the same contents make the same name, whatever their compressor does.
func Name(blobs []Blob) (string, error) {
	tab, _, err := table(blobs)
	if err != nil {
		return "", err
	}
	return name(tab), nil
}

// Write writes the chunk of blobs to w. It calls data once for each blob, in order, and uses the answer until the next
// call. It returns ErrChanged when the answer is not the blob.
func Write(w io.Writer, blobs []Blob, data func(i int) ([]byte, error)) error {
	tab, plain, err := table(blobs)
	if err != nil {
		return err
	}
	head := make([]byte, 0, headLen)
	head = append(head, magic...)
	head = binary.BigEndian.AppendUint32(head, Version)
	head = binary.BigEndian.AppendUint32(head, uint32(len(blobs)))
	head = binary.BigEndian.AppendUint64(head, uint64(plain))
	if _, err := w.Write(head); err != nil {
		return err
	}
	z, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return err
	}
	z.ResetContentSize(w, plain)
	if _, err := z.Write(tab); err != nil {
		return err
	}
	names := gitpack.Names(gitpack.NewDetector)
	for i, b := range blobs {
		d, err := data(i)
		if err != nil {
			return err
		}
		if int64(len(d)) != b.Size {
			return ErrChanged
		}
		if got, err := names.Of(gitpack.Blob, d); err != nil || got != b.SHA {
			return ErrChanged
		}
		if _, err := z.Write(d); err != nil {
			return err
		}
	}
	return z.Close()
}

// Reader reads one chunk. Open has read its head, so its size is known before anything is decoded.
type Reader struct {
	// Blobs is the number of blobs, and Plain the bytes that the frame decodes to.
	Blobs int
	Plain int64
	src   *source
}

// Open reads the head of the chunk of r and checks it against the limits.
func Open(r io.Reader) (*Reader, error) {
	src := &source{r: r, left: headLen}
	var head [headLen]byte
	if _, err := io.ReadFull(src, head[:]); err != nil {
		return nil, src.fault("the head: %v", err)
	}
	if string(head[:4]) != magic || binary.BigEndian.Uint32(head[4:]) != Version {
		return nil, invalid("another format or version")
	}
	blobs, plain := binary.BigEndian.Uint32(head[8:]), binary.BigEndian.Uint64(head[12:])
	if blobs == 0 || blobs > MaxBlobs || plain > MaxPlain || uint64(blobs)*entryLen > plain {
		return nil, invalid("%d blobs in %d plain bytes", blobs, plain)
	}
	src.left = int64(plain) + int64(plain)/slackPart + slack
	return &Reader{Blobs: int(blobs), Plain: int64(plain), src: src}, nil
}

// Each decodes the chunk to its end and calls blob for each content after it checked its name; blob may use the bytes
// only until it returns. want is the name of the chunk. A failure to read is returned as it is, an error of blob too,
// and every other failure is ErrInvalid. The caller must drop what blob got when it cannot use a part of a chunk.
func (r *Reader) Each(want string, blob func(Blob, []byte) error) error {
	return r.EachOf(want, func([]Blob) error { return nil }, blob)
}

// EachOf is Each that first calls begin with every blob of the chunk, before it decodes a content. An error of begin ends
// the read and is returned as it is.
func (r *Reader) EachOf(want string, begin func([]Blob) error, blob func(Blob, []byte) error) error {
	fr, err := newFrame(r.src, uint64(r.Plain))
	if err != nil {
		return err
	}
	z, err := zstd.NewReader(fr, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxWindow(MaxWindow), zstd.WithDecoderMaxMemory(MaxPlain))
	if err != nil {
		return r.src.fault("the frame: %v", err)
	}
	defer z.Close()
	tab := make([]byte, r.Blobs*entryLen)
	if _, err := io.ReadFull(z, tab); err != nil {
		return r.src.fault("the table: %v", err)
	}
	if name(tab) != want {
		return invalid("another name")
	}
	blobs := make([]Blob, r.Blobs)
	for i := range blobs {
		e := tab[i*entryLen:]
		blobs[i] = Blob{SHA: gitpack.SHA(e[:20]), Size: int64(binary.BigEndian.Uint32(e[20:]))}
	}
	if _, plain, err := table(blobs); err != nil {
		return err
	} else if plain != r.Plain {
		return invalid("the sizes make %d plain bytes and not %d", plain, r.Plain)
	}
	if err := begin(blobs); err != nil {
		return err
	}
	names := gitpack.Names(gitpack.NewDetector)
	buf := make([]byte, MaxBlob)
	for _, b := range blobs {
		d := buf[:b.Size]
		if _, err := io.ReadFull(z, d); err != nil {
			return r.src.fault("a blob: %v", err)
		}
		if got, err := names.Of(gitpack.Blob, d); err != nil {
			return invalid("%v", err)
		} else if got != b.SHA {
			return invalid("a blob does not have its name")
		}
		if err := blob(b, d); err != nil {
			return err
		}
	}
	// The decoder takes some read errors after the frame for its end.
	if n, err := io.ReadFull(z, buf[:1]); n != 0 || err != io.EOF || r.src.err != nil {
		return r.src.fault("the end: %v", err)
	}
	return nil
}
