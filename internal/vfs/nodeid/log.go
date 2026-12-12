package nodeid

import (
	"bytes"
	"context"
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
	head Header
}

const growBytes = 1 << 20

// ErrLogHeld says that another process holds the lock of the log file.
var ErrLogHeld = errors.New("nodeid: another process holds the node log")

// CreateFileLog creates the log at path and writes its header. The log holds an exclusive lock on the file for as long
// as any duplicate of File is open, so a process that receives that descriptor keeps it. A file that exists and is not
// locked belongs to a process that ended; CreateFileLog replaces its content. A locked file is refused with ErrLogHeld
// and kept.
func CreateFileLog(path string, h Header) (*FileLog, error) {
	if len(h.Salt) > maxSalt {
		return nil, errors.New("nodeid: inode salt too long")
	}
	created := true
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL|syscall.O_CLOEXEC, 0o600)
	if errors.Is(err, os.ErrExist) {
		created = false
		f, err = os.OpenFile(path, os.O_RDWR|syscall.O_CLOEXEC, 0o600)
	}
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s", ErrLogHeld, path)
		}
		return nil, err
	}
	fi, ferr := f.Stat()
	pi, perr := os.Stat(path)
	if ferr != nil || perr != nil || !os.SameFile(fi, pi) {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %s was replaced while it was locked", ErrLogHeld, path)
	}
	fail := func(err error) (*FileLog, error) {
		if created {
			_ = os.Remove(path)
		}
		_ = f.Close()
		return nil, err
	}
	if err := f.Truncate(0); err != nil {
		return fail(err)
	}
	l := &FileLog{f: f, head: h}
	if err := l.growLocked(len(h.marshal())); err != nil {
		return fail(err)
	}
	l.size = copy(l.data, h.marshal())
	return l, nil
}

// File returns the file of the log, or nil after Close or Release. A duplicate of it carries the lock of the log. The
// caller must not close it.
func (l *FileLog) File() *os.File {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.f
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

// Release unmaps and closes the file and leaves it as it is, for a log that a process opened and then refused to take
// over, which another process still appends to.
func (l *FileLog) Release() error {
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
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	l.f = nil
	return err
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
	h, t, _, err := replay(context.Background(), data)
	return h, t, err
}

func replay(ctx context.Context, data []byte) (Header, *Table, int, error) {
	r := bytes.NewReader(data)
	h, err := readHeader(data, r)
	if err != nil {
		return h, nil, 0, err
	}
	t := NewTable(nil)
	end, err := extend(ctx, t, data, len(data)-r.Len())
	return h, t, end, err
}

// ReplayTo is Replay that also returns the offset where the whole records end.
func ReplayTo(data []byte) (Header, *Table, int, error) { return replay(context.Background(), data) }

// Extend replays the records of data from offset from into t, which holds the records before from, and returns the
// offset where the whole records end. It stops at the first damaged record with a *ReplayError, as Replay does.
func Extend(t *Table, data []byte, from int) (int, error) {
	return extend(context.Background(), t, data, from)
}

// extend checks ctx every 1024 records, so a replay of a long log ends soon after the context does.
func extend(ctx context.Context, t *Table, data []byte, from int) (int, error) {
	if from < 0 || from > len(data) {
		return from, &ReplayError{int64(from), "offset outside the log"}
	}
	r := bytes.NewReader(data[from:])
	off := func() int { return len(data) - r.Len() }
	for n := 0; r.Len() > 0; n++ {
		at := off()
		if n%1024 == 0 && ctx.Err() != nil {
			return at, context.Cause(ctx)
		}
		if rest := data[at:]; rest[0] == 0 && allZero(rest) {
			return at, nil
		}
		n, err := binary.ReadUvarint(r)
		if err != nil || n == 0 || n > maxRecord || n+4 > uint64(r.Len()) {
			return at, &ReplayError{int64(at), "torn or oversized record"}
		}
		p := make([]byte, n+4)
		_, _ = io.ReadFull(r, p)
		if crc32.Checksum(p[:n], crcTable) != binary.LittleEndian.Uint32(p[n:]) {
			return at, &ReplayError{int64(at), "checksum mismatch"}
		}
		pr := bytes.NewReader(p[:n])
		var v [3]uint64
		for i := range v {
			if v[i], err = binary.ReadUvarint(pr); err != nil {
				return at, &ReplayError{int64(at), "bad payload"}
			}
		}
		if v[0] != uint64(t.Len())+2 || v[2] > MaxIndex {
			return at, &ReplayError{int64(at), "slot out of sequence"}
		}
		var got [1]uint64
		if err := t.Slots([]Key{{v[1], uint32(v[2])}}, got[:]); err != nil {
			return at, &ReplayError{int64(at), "unknown parent"}
		}
		if got[0] != v[0] {
			return at, &ReplayError{int64(at), "duplicate directory"}
		}
	}
	return len(data), nil
}

// OpenFileLog takes over the log that f holds: it replays the whole records, refuses a damaged log, and continues the
// log after the last whole record. The returned table appends its new directories to the log. f must be open for
// reading and writing.
func OpenFileLog(f *os.File) (*FileLog, Header, *Table, error) {
	return OpenFileLogCtx(context.Background(), f)
}

// OpenFileLogCtx is OpenFileLog that stops the replay with the cause of ctx when ctx ends.
func OpenFileLogCtx(ctx context.Context, f *os.File) (*FileLog, Header, *Table, error) {
	data, err := readAll(ctx, f)
	if err != nil {
		return nil, Header{}, nil, err
	}
	h, t, end, err := replay(ctx, data)
	if err != nil {
		return nil, h, nil, err
	}
	l := &FileLog{f: f, size: end, head: h}
	if err := l.growLocked(end); err != nil {
		return nil, h, nil, err
	}
	t.log = l
	return l, h, t, nil
}

// OpenFileLogFrom is OpenFileLog for a process that replayed the log before, up to offset from, into t. It replays only
// the records after from. It refuses a log whose header is not h, which the earlier replay saw.
func OpenFileLogFrom(f *os.File, h Header, t *Table, from int) (*FileLog, *Table, error) {
	return OpenFileLogFromCtx(context.Background(), f, h, t, from)
}

// OpenFileLogFromCtx is OpenFileLogFrom that stops the replay with the cause of ctx when ctx ends.
func OpenFileLogFromCtx(ctx context.Context, f *os.File, h Header, t *Table, from int) (*FileLog, *Table, error) {
	data, err := readAll(ctx, f)
	if err != nil {
		return nil, nil, err
	}
	got, err := readHeader(data, bytes.NewReader(data))
	if err != nil {
		return nil, nil, err
	}
	if got != h {
		return nil, nil, errors.New("nodeid: the log is not the one that was replayed before")
	}
	end, err := extend(ctx, t, data, from)
	if err != nil {
		return nil, nil, err
	}
	l := &FileLog{f: f, size: end, head: h}
	if err := l.growLocked(end); err != nil {
		return nil, nil, err
	}
	t.log = l
	return l, t, nil
}

func (l *FileLog) Header() Header { return l.head }

// Position returns the number of bytes that the whole records of the log take, header included.
func (l *FileLog) Position() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

const readChunk = 1 << 20

// readAll reads f from its start in chunks of readChunk and checks ctx between them.
func readAll(ctx context.Context, f *os.File) ([]byte, error) {
	var data []byte
	buf := make([]byte, readChunk)
	for off := int64(0); ; {
		if err := ctx.Err(); err != nil {
			return nil, context.Cause(ctx)
		}
		n, err := f.ReadAt(buf, off)
		data = append(data, buf[:n]...)
		off += int64(n)
		if errors.Is(err, io.EOF) {
			return data, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
