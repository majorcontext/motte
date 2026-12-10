package nodeid

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"syscall"
)

const (
	logMagic = "MVNL"
	// Scheme is the version of the id encoding and of the log format.
	Scheme = 1
	// MaxRecord bounds the payload of a record: three uvarints.
	maxRecord = 3 * binary.MaxVarintLen64
	// MaxSalt bounds the inode salt in the header.
	maxSalt = 4096
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Header identifies the connection and the tree that a log belongs to.
type Header struct {
	Key  [16]byte
	Base [20]byte
	Salt string
}

func (h Header) marshal() []byte {
	b := append([]byte(logMagic), 0, 0)
	binary.LittleEndian.PutUint16(b[len(logMagic):], Scheme)
	b = append(b, h.Key[:]...)
	b = append(b, h.Base[:]...)
	b = binary.AppendUvarint(b, uint64(len(h.Salt)))
	b = append(b, h.Salt...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func readHeader(data []byte, r *bytes.Reader) (Header, error) {
	var h Header
	magic := make([]byte, len(logMagic)+2)
	if _, err := io.ReadFull(r, magic); err != nil || string(magic[:len(logMagic)]) != logMagic {
		return h, errors.New("nodeid: not a node log")
	}
	if v := binary.LittleEndian.Uint16(magic[len(logMagic):]); v != Scheme {
		return h, fmt.Errorf("nodeid: node log scheme %d, want %d", v, Scheme)
	}
	if _, err := io.ReadFull(r, h.Key[:]); err != nil {
		return h, errors.New("nodeid: short node log header")
	}
	if _, err := io.ReadFull(r, h.Base[:]); err != nil {
		return h, errors.New("nodeid: short node log header")
	}
	n, err := binary.ReadUvarint(r)
	if err != nil || n > maxSalt || n > uint64(r.Len()) {
		return h, errors.New("nodeid: bad node log header")
	}
	salt := make([]byte, n)
	_, _ = io.ReadFull(r, salt)
	h.Salt = string(salt)
	body := len(data) - r.Len()
	var sum [4]byte
	if _, err := io.ReadFull(r, sum[:]); err != nil {
		return h, errors.New("nodeid: short node log header")
	}
	if crc32.Checksum(data[:body], crcTable) != binary.LittleEndian.Uint32(sum[:]) {
		return h, errors.New("nodeid: node log header checksum mismatch")
	}
	return h, nil
}

func frame(dst []byte, r Record) []byte {
	var p [maxRecord]byte
	n := binary.PutUvarint(p[:], r.Slot)
	n += binary.PutUvarint(p[n:], r.Parent)
	n += binary.PutUvarint(p[n:], uint64(r.Index))
	dst = binary.AppendUvarint(dst, uint64(n))
	dst = append(dst, p[:n]...)
	return binary.LittleEndian.AppendUint32(dst, crc32.Checksum(p[:n], crcTable))
}

// MemLog keeps the records of a Table in memory.
type MemLog struct {
	mu   sync.Mutex
	recs []Record
	err  error
}

func (l *MemLog) Append(recs []Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	l.recs = append(l.recs, recs...)
	return nil
}

// Records returns a copy of the records appended so far.
func (l *MemLog) Records() []Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Record(nil), l.recs...)
}

// Fail makes every later Append return err. A nil err stops the failure.
func (l *MemLog) Fail(err error) {
	l.mu.Lock()
	l.err = err
	l.mu.Unlock()
}

// FileLog appends records to a file through a shared mapping, so the bytes are in the page cache when Append returns,
// before the caller hands an id to the kernel: a crash of the process loses nothing, and a crash of the kernel ends the
// FUSE connection with it. It never calls fsync. The file grows in steps and ends in zero bytes, which Replay reads as
// the end of the log; Close cuts the file to its records. A failure to grow the file makes every later Append fail, so
// a log is never extended past a gap.
type FileLog struct {
	mu   sync.Mutex
	f    *os.File
	data []byte
	size int
	err  error
}

const growBytes = 1 << 20

// CreateFileLog creates the log at path, which must not exist, and writes its header.
func CreateFileLog(path string, h Header) (*FileLog, error) {
	if len(h.Salt) > maxSalt {
		return nil, errors.New("nodeid: inode salt too long")
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	l := &FileLog{f: f}
	if err := l.growLocked(len(h.marshal())); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	l.size = copy(l.data, h.marshal())
	return l, nil
}

func (l *FileLog) growLocked(need int) error {
	if l.data != nil {
		if err := syscall.Munmap(l.data); err != nil {
			return err
		}
		l.data = nil
	}
	n := (need/growBytes + 1) * growBytes
	if err := reserve(l.f, int64(n)); err != nil {
		return err
	}
	data, err := syscall.Mmap(int(l.f.Fd()), 0, n, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return err
	}
	l.data = data
	return nil
}

func (l *FileLog) Append(recs []Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return os.ErrClosed
	}
	if l.err != nil {
		return l.err
	}
	var scratch [3 * binary.MaxVarintLen64 * 8]byte
	buf := scratch[:0]
	for _, r := range recs {
		buf = frame(buf, r)
	}
	if l.size+len(buf) > len(l.data) {
		if err := l.growLocked(l.size + len(buf)); err != nil {
			l.err = err
			return err
		}
	}
	l.size += copy(l.data[l.size:], buf)
	return nil
}

// Close cuts the file to its records and closes it.
func (l *FileLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	var err error
	if l.data != nil {
		err = syscall.Munmap(l.data)
		l.data = nil
	}
	if terr := l.f.Truncate(int64(l.size)); err == nil {
		err = terr
	}
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	l.f = nil
	return err
}

// ReplayError says where and why a replay stopped before the end of the log.
type ReplayError struct {
	Offset int64
	Reason string
}

func (e *ReplayError) Error() string {
	return fmt.Sprintf("nodeid: node log stops at offset %d: %s", e.Offset, e.Reason)
}

// Replay rebuilds the table of a log. It returns the table of the records before the first damaged one with a
// *ReplayError that names it, or a nil error when the log is whole.
func Replay(data []byte) (Header, *Table, error) {
	h, t, _, err := replay(data)
	return h, t, err
}

func replay(data []byte) (Header, *Table, int64, error) {
	r := bytes.NewReader(data)
	h, err := readHeader(data, r)
	if err != nil {
		return h, nil, 0, err
	}
	t := NewTable(nil)
	off := func() int64 { return int64(len(data) - r.Len()) }
	for r.Len() > 0 {
		at := off()
		if rest := data[at:]; rest[0] == 0 && allZero(rest) {
			return h, t, at, nil
		}
		n, err := binary.ReadUvarint(r)
		if err != nil || n == 0 || n > maxRecord || n+4 > uint64(r.Len()) {
			return h, t, at, &ReplayError{at, "torn or oversized record"}
		}
		p := make([]byte, n+4)
		_, _ = io.ReadFull(r, p)
		if crc32.Checksum(p[:n], crcTable) != binary.LittleEndian.Uint32(p[n:]) {
			return h, t, at, &ReplayError{at, "checksum mismatch"}
		}
		pr := bytes.NewReader(p[:n])
		var v [3]uint64
		for i := range v {
			if v[i], err = binary.ReadUvarint(pr); err != nil {
				return h, t, at, &ReplayError{at, "bad payload"}
			}
		}
		if v[0] != uint64(t.Len())+2 || v[2] > MaxIndex {
			return h, t, at, &ReplayError{at, "slot out of sequence"}
		}
		var got [1]uint64
		if err := t.Slots([]Key{{v[1], uint32(v[2])}}, got[:]); err != nil {
			return h, t, at, &ReplayError{at, "unknown parent"}
		}
		if got[0] != v[0] {
			return h, t, at, &ReplayError{at, "duplicate directory"}
		}
	}
	return h, t, int64(len(data)), nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// Size is the number of bytes that the log holds: the header and every record appended so far.
func (l *FileLog) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return int64(l.size)
}

// Release gives the file up without cutting it, and returns the size that it holds. The next owner opens the file
// with OpenFileLog at that size. A later Append or Close of this log changes nothing in the file.
func (l *FileLog) Release() (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return 0, os.ErrClosed
	}
	var err error
	if l.data != nil {
		err = syscall.Munmap(l.data)
		l.data = nil
	}
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	l.f = nil
	return int64(l.size), err
}

// OpenFileLog takes over the log at path from the owner that released it at boundary. The header must equal want and
// the records up to boundary must replay whole and end exactly there; anything after boundary is cleared, because the
// previous owner no longer writes. The returned table has the log attached, so the next allocation is appended.
func OpenFileLog(path string, want Header, boundary int64) (*FileLog, *Table, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, nil, err
	}
	fail := func(err error) (*FileLog, *Table, error) {
		_ = f.Close()
		return nil, nil, err
	}
	st, err := f.Stat()
	if err != nil {
		return fail(err)
	}
	if boundary <= 0 || boundary > st.Size() {
		return fail(fmt.Errorf("nodeid: boundary %d is outside the node log of %d bytes", boundary, st.Size()))
	}
	l := &FileLog{f: f}
	data, err := syscall.Mmap(int(f.Fd()), 0, int(st.Size()), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return fail(err)
	}
	l.data = data
	h, t, end, err := replay(data[:boundary])
	if err != nil {
		_ = syscall.Munmap(data)
		return fail(err)
	}
	if h != want {
		_ = syscall.Munmap(data)
		return fail(errors.New("nodeid: the node log belongs to another connection or tree"))
	}
	if end != boundary {
		_ = syscall.Munmap(data)
		return fail(fmt.Errorf("nodeid: the node log ends at %d, not at the boundary %d", end, boundary))
	}
	clear(data[boundary:])
	l.size = int(boundary)
	t.SetLog(l)
	return l, t, nil
}
