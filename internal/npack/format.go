package npack

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	Version     = 1
	HeaderSize  = 16
	EntrySize   = 80
	FenceSize   = 64
	TrailerSize = 112
	PageEntries = 128
	ChunkSize   = 1 << 20
	MaxLogical  = 1 << 40
)

var Magic = [8]byte{'M', 'O', 'T', 'T', 'E', 'N', 'P', 0}

var (
	ErrCorrupt  = errors.New("npack: the file is damaged")
	ErrNotFound = errors.New("npack: object not found")
	ErrDelta    = errors.New("npack: the file has a delta record, which this reader does not support")
	ErrLocation = errors.New("npack: a commit location does not give its commit")
	ErrCoverage = errors.New("npack: the graph does not account for every commit of the file")
)

type Rep uint8

const (
	Raw Rep = iota
	Zstd
	Concat
	Delta
)

type Entry struct {
	OID     gitpack.SHA
	Offset  uint64
	Stored  uint64
	Logical uint64
	Kind    gitpack.Type
	Rep     Rep
	Sum     [32]byte
	// Located is never written: a located entry has no record sum.
	Located bool
}
type Info struct {
	Length        int64
	SHA256        [32]byte
	TrailerSHA256 [32]byte
	Objects       int
	FilterLen     int64
	GraphLen      int64
}

type fence struct {
	first gitpack.SHA
	off   uint64
	count uint32
	sum   [32]byte
}

type trailer struct {
	dirOff, dirLen, objects, length uint64
	filterOff, filterLen            uint64
	graphOff, graphLen              uint64
	dirSum                          [32]byte
}

var le = binary.LittleEndian

func header() []byte {
	b := make([]byte, HeaderSize)
	copy(b, Magic[:])
	le.PutUint32(b[8:], Version)
	return b
}

func chunkCount(logical uint64) uint64 { return (logical + ChunkSize - 1) / ChunkSize }

func (e *Entry) put(b []byte) {
	copy(b, e.OID[:])
	le.PutUint64(b[20:], e.Offset)
	le.PutUint64(b[28:], e.Stored)
	le.PutUint64(b[36:], e.Logical)
	b[44], b[45], b[46], b[47] = byte(e.Kind), byte(e.Rep), 0, 0
	copy(b[48:], e.Sum[:])
}
func parseEntry(b []byte, limit uint64) (Entry, error) {
	var e Entry
	copy(e.OID[:], b)
	e.Offset, e.Stored, e.Logical = le.Uint64(b[20:]), le.Uint64(b[28:]), le.Uint64(b[36:])
	e.Kind, e.Rep = gitpack.Type(b[44]), Rep(b[45])
	copy(e.Sum[:], b[48:])
	if b[46] != 0 || b[47] != 0 {
		return e, ErrCorrupt
	}
	return e, checkEntry(e, limit)
}

func checkEntry(e Entry, limit uint64) error {
	if e.Kind < gitpack.Commit || e.Kind > gitpack.Tag {
		return ErrCorrupt
	}
	if e.Offset < HeaderSize || e.Offset > limit || e.Stored > limit-e.Offset {
		return ErrCorrupt
	}
	switch e.Rep {
	case Raw:
		if e.Logical > ChunkSize || e.Stored != e.Logical {
			return ErrCorrupt
		}
	case Zstd:
		if e.Logical > ChunkSize || e.Stored == 0 || e.Stored > e.Logical {
			return ErrCorrupt
		}
	case Concat:
		if e.Logical <= ChunkSize || e.Logical > MaxLogical || e.Stored != 20*chunkCount(e.Logical) {
			return ErrCorrupt
		}
	case Delta:
		return ErrDelta
	default:
		return ErrCorrupt
	}
	return nil
}

func (f *fence) put(b []byte) {
	copy(b, f.first[:])
	le.PutUint64(b[20:], f.off)
	le.PutUint32(b[28:], f.count)
	copy(b[32:], f.sum[:])
}

func parseFence(b []byte) fence {
	var f fence
	copy(f.first[:], b)
	f.off, f.count = le.Uint64(b[20:]), le.Uint32(b[28:])
	copy(f.sum[:], b[32:])
	return f
}

func (t *trailer) put() []byte {
	b := make([]byte, TrailerSize)
	copy(b, Magic[:])
	le.PutUint32(b[8:], Version)
	le.PutUint64(b[16:], t.dirOff)
	le.PutUint64(b[24:], t.dirLen)
	le.PutUint64(b[32:], t.objects)
	le.PutUint64(b[40:], t.length)
	copy(b[48:], t.dirSum[:])
	le.PutUint64(b[80:], t.filterOff)
	le.PutUint64(b[88:], t.filterLen)
	le.PutUint64(b[96:], t.graphOff)
	le.PutUint64(b[104:], t.graphLen)
	return b
}

func parseTrailer(b []byte, length uint64) (trailer, error) {
	var t trailer
	if !bytes.Equal(b[:8], Magic[:]) || le.Uint32(b[8:]) != Version || le.Uint32(b[12:]) != 0 {
		return t, ErrCorrupt
	}
	t.dirOff, t.dirLen, t.objects, t.length = le.Uint64(b[16:]), le.Uint64(b[24:]), le.Uint64(b[32:]), le.Uint64(b[40:])
	copy(t.dirSum[:], b[48:])
	t.filterOff, t.filterLen = le.Uint64(b[80:]), le.Uint64(b[88:])
	t.graphOff, t.graphLen = le.Uint64(b[96:]), le.Uint64(b[104:])
	if !region(t.filterOff, t.filterLen, t.dirOff) || !region(t.graphOff, t.graphLen, t.dirOff) {
		return t, ErrCorrupt
	}
	if t.length != length || t.dirLen%FenceSize != 0 || t.dirOff < HeaderSize || t.dirOff > length-TrailerSize ||
		t.dirLen != length-TrailerSize-t.dirOff || t.objects > t.dirLen/FenceSize*PageEntries {
		return t, ErrCorrupt
	}
	return t, nil
}

func region(off, n, end uint64) bool {
	return n == 0 && off == 0 || n != 0 && off >= HeaderSize && off <= end && n <= end-off
}

func sum256(b []byte) [32]byte { return sha256.Sum256(b) }
