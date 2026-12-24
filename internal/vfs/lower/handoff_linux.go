//go:build linux

package lower

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"net"
	"os"
	"sort"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

const (
	handoffBlobMagic   = "MVHB"
	handoffBlobVersion = 1
	maxHandoffBlob     = 16 << 20
	handoffChunk       = 64 << 10
	handoffWireMagic   = "MVHW"
)

var (
	ErrHandoffState    = errors.New("vfs: the handoff state is not valid")
	ErrHandoffTooLarge = errors.New("vfs: the handoff state is too large")
	ErrHandoffNoLog    = errors.New("vfs: a handoff needs a node log")
	ErrHandoffLog      = errors.New("vfs: the handoff state does not belong to this node log")
)

var handoffCRC = crc32.MakeTable(crc32.Castagnoli)

type handoffFile struct {
	Fh, ID uint64
}

// handoffState is what a new process needs besides the node log and the device to serve the connection that an old
// process served. The node table is not in it: the log is the table, and Records and End say how far the log goes.
// Directory handles are not in it either: a request at a cookie on a handle that the bridge does not know reads from
// that cookie, and the listing does not change.
type handoffState struct {
	Key     [16]byte
	Base    [20]byte
	Records uint64
	End     uint64
	Profile fuse.Profile
	NextFh  uint64
	Files   []handoffFile
}

func (s *handoffState) marshal() ([]byte, error) {
	b := append([]byte(handoffBlobMagic), 0, 0)
	binary.LittleEndian.PutUint16(b[len(handoffBlobMagic):], handoffBlobVersion)
	b = append(b, s.Key[:]...)
	b = append(b, s.Base[:]...)
	b = binary.AppendUvarint(b, s.Records)
	b = binary.AppendUvarint(b, s.End)
	b = binary.AppendUvarint(b, s.NextFh)
	for _, p := range [][]byte{s.Profile.KernelRequest, s.Profile.Reply} {
		b = binary.AppendUvarint(b, uint64(len(p)))
		b = append(b, p...)
	}
	b = binary.AppendUvarint(b, uint64(s.Profile.MaxWrite))
	b = binary.AppendUvarint(b, uint64(s.Profile.PageSize))
	b = binary.AppendUvarint(b, uint64(len(s.Files)))
	for _, f := range s.Files {
		b = binary.AppendUvarint(b, f.Fh)
		b = binary.AppendUvarint(b, f.ID)
		if len(b) > maxHandoffBlob {
			return nil, fmt.Errorf("%w: %d handles", ErrHandoffTooLarge, len(s.Files))
		}
	}
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, handoffCRC))
	if len(b) > maxHandoffBlob {
		return nil, fmt.Errorf("%w: %d bytes", ErrHandoffTooLarge, len(b))
	}
	return b, nil
}

type blobReader struct {
	b   []byte
	err error
}

func (r *blobReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = ErrHandoffState
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *blobReader) bytes(n uint64) []byte {
	if n > uint64(len(r.b)) {
		r.err = ErrHandoffState
		return nil
	}
	p := bytes.Clone(r.b[:n])
	r.b = r.b[n:]
	return p
}

func parseHandoffState(p []byte) (*handoffState, error) {
	head := len(handoffBlobMagic) + 2
	if len(p) < head+4 || len(p) > maxHandoffBlob || string(p[:len(handoffBlobMagic)]) != handoffBlobMagic {
		return nil, fmt.Errorf("%w: not a handoff state", ErrHandoffState)
	}
	if v := binary.LittleEndian.Uint16(p[len(handoffBlobMagic):]); v != handoffBlobVersion {
		return nil, fmt.Errorf("%w: version %d, want %d", ErrHandoffState, v, handoffBlobVersion)
	}
	body := len(p) - 4
	if crc32.Checksum(p[:body], handoffCRC) != binary.LittleEndian.Uint32(p[body:]) {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrHandoffState)
	}
	r := &blobReader{b: p[head:body]}
	s := &handoffState{}
	copy(s.Key[:], r.bytes(16))
	copy(s.Base[:], r.bytes(20))
	s.Records, s.End, s.NextFh = r.uvarint(), r.uvarint(), r.uvarint()
	s.Profile.KernelRequest = r.bytes(r.uvarint())
	s.Profile.Reply = r.bytes(r.uvarint())
	s.Profile.MaxWrite = int(r.uvarint())
	s.Profile.PageSize = int(r.uvarint())
	n := r.uvarint()
	if r.err == nil && n > uint64(len(r.b)/2) {
		r.err = ErrHandoffState
	}
	for i := uint64(0); i < n && r.err == nil; i++ {
		s.Files = append(s.Files, handoffFile{Fh: r.uvarint(), ID: r.uvarint()})
	}
	if r.err != nil || len(r.b) != 0 {
		return nil, fmt.Errorf("%w: truncated or with trailing bytes", ErrHandoffState)
	}
	return s, nil
}

// snapshot records the state of the bridge for a handoff. The caller has drained the server, so no request changes the
// table, the handles or the log while it runs.
func (b *rawFS) snapshot(prof fuse.Profile) (*handoffState, error) {
	if b.logf == nil {
		return nil, ErrHandoffNoLog
	}
	h := b.logf.Header()
	s := &handoffState{Key: h.Key, Base: h.Base, Records: uint64(b.tbl.Len()), End: uint64(b.logf.Position()), Profile: prof}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handles(s)
	return s, nil
}

func (b *rawFS) handles(s *handoffState) {
	s.NextFh = b.nextFh
	for fh, f := range b.files {
		s.Files = append(s.Files, handoffFile{Fh: fh, ID: f.id})
	}
	sort.Slice(s.Files, func(i, j int) bool { return s.Files[i].Fh < s.Files[j].Fh })
}

// PreReplay is a node log that a process replayed before the handoff, so that adoption replays only the records after
// the end that it knows.
type PreReplay struct {
	h   nodeid.Header
	t   *nodeid.Table
	end int
}

// PreReplayLog replays the log at path. The old process may still append to it: adoption replays what came after.
func PreReplayLog(path string) (*PreReplay, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	h, t, end, err := nodeid.ReplayTo(data)
	if err != nil {
		return nil, err
	}
	return &PreReplay{h: h, t: t, end: end}, nil
}

// adoptNodeLog replays the log that f holds and checks that it is the log that s was made from, up to the record
// that the old process had written: a log of another connection or one that ends early is refused. It takes f: on every
// error it has closed f, and on success the returned log owns it.
func adoptNodeLog(f *os.File, s *handoffState, pre *PreReplay) (*nodeid.FileLog, *nodeid.Table, error) {
	return adoptNodeLogCtx(context.Background(), f, s, pre)
}

// adoptNodeLogCtx is adoptNodeLog whose replay stops with ctx.
func adoptNodeLogCtx(ctx context.Context, f *os.File, s *handoffState, pre *PreReplay) (*nodeid.FileLog, *nodeid.Table, error) {
	var l *nodeid.FileLog
	var h nodeid.Header
	var t *nodeid.Table
	var err error
	if pre != nil && pre.h.Key == s.Key && pre.h.Base == s.Base {
		h = pre.h
		l, t, err = nodeid.OpenFileLogFromCtx(ctx, f, pre.h, pre.t, pre.end)
	} else {
		l, h, t, err = nodeid.OpenFileLogCtx(ctx, f)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrHandoffLog, errors.Join(err, f.Close()))
	}
	if h.Key != s.Key || h.Base != s.Base || uint64(t.Len()) != s.Records || uint64(l.Position()) != s.End {
		_ = l.Release()
		return nil, nil, fmt.Errorf("%w: the log has %d records ending at %d, the state expects %d ending at %d", ErrHandoffLog, t.Len(), l.Position(), s.Records, s.End)
	}
	return l, t, nil
}

// restore makes the bridge continue the one that s was made from. tbl and log come from adoptNodeLog. ctx must outlive
// the service, because the directories that the table names are found again from their trees when a request first uses
// them.
func (b *rawFS) restore(s *handoffState, tbl *nodeid.Table, log *nodeid.FileLog) error {
	if err := s.checkFiles(tbl); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tbl, b.logf, b.moved, b.nextFh = tbl, log, true, s.NextFh
	b.files = make(map[uint64]*openFile, len(s.Files))
	for _, f := range s.Files {
		b.files[f.Fh] = &openFile{id: f.ID, restored: true}
	}
	return nil
}

func (s *handoffState) checkFiles(tbl *nodeid.Table) error {
	limit := uint64(tbl.Len()) + 1
	seen := make(map[uint64]bool, len(s.Files))
	for _, f := range s.Files {
		if seen[f.Fh] {
			return fmt.Errorf("%w: handle %d twice", ErrHandoffState, f.Fh)
		}
		seen[f.Fh] = true
		ref, err := nodeid.Decode(nodeid.ID(f.ID))
		slot := ref.Parent
		if ref.Dir {
			slot = ref.Slot
		}
		if err != nil || slot > limit || f.Fh == 0 || f.Fh > s.NextFh {
			return fmt.Errorf("%w: handle %d names node %d", ErrHandoffState, f.Fh, f.ID)
		}
	}
	return nil
}

// sendHandoff writes the descriptors and the state to c: one message that carries the descriptors, the length and the
// checksum of the state, then the state in chunks, because a message is limited by the socket buffer.
func sendHandoff(c *net.UnixConn, fds []int, blob []byte) error {
	if len(blob) > maxHandoffBlob {
		return ErrHandoffTooLarge
	}
	head := append([]byte(handoffWireMagic), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	binary.LittleEndian.PutUint64(head[4:], uint64(len(blob)))
	binary.LittleEndian.PutUint32(head[12:], crc32.Checksum(blob, handoffCRC))
	if _, _, err := c.WriteMsgUnix(head, syscall.UnixRights(fds...), nil); err != nil {
		return err
	}
	for off := 0; off < len(blob); off += handoffChunk {
		if _, err := c.Write(blob[off:min(off+handoffChunk, len(blob))]); err != nil {
			return err
		}
	}
	return nil
}

// recvHandoff reads what sendHandoff wrote. It closes the descriptors it received when it returns an error.
func recvHandoff(c *net.UnixConn, leastFDs, mostFDs int) (files []*os.File, blob []byte, err error) {
	head := make([]byte, 16)
	oob := make([]byte, syscall.CmsgSpace(4*mostFDs))
	n, oobn, flags, _, err := c.ReadMsgUnix(head, oob)
	if err != nil {
		return nil, nil, err
	}
	var fds []int
	if msgs, perr := syscall.ParseSocketControlMessage(oob[:oobn]); perr == nil {
		for _, m := range msgs {
			if got, uerr := syscall.ParseUnixRights(&m); uerr == nil {
				fds = append(fds, got...)
			}
		}
	}
	defer func() {
		if err != nil {
			for _, fd := range fds {
				_ = unix.Close(fd)
			}
			files, blob = nil, nil
		}
	}()
	if flags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 || n != len(head) || string(head[:4]) != handoffWireMagic || len(fds) < leastFDs || len(fds) > mostFDs {
		return nil, nil, fmt.Errorf("%w: the first message carries %d descriptors and %d bytes", ErrHandoffState, len(fds), n)
	}
	total := binary.LittleEndian.Uint64(head[4:])
	if total > maxHandoffBlob {
		return nil, nil, ErrHandoffTooLarge
	}
	blob = make([]byte, 0, total)
	chunk := make([]byte, handoffChunk+1)
	for uint64(len(blob)) < total {
		m, rerr := c.Read(chunk)
		if rerr != nil || m == 0 || m > handoffChunk || uint64(len(blob))+uint64(m) > total {
			return nil, nil, fmt.Errorf("%w: a chunk of %d bytes after %d of %d: %v", ErrHandoffState, m, len(blob), total, rerr)
		}
		blob = append(blob, chunk[:m]...)
	}
	if crc32.Checksum(blob, handoffCRC) != binary.LittleEndian.Uint32(head[12:]) {
		return nil, nil, fmt.Errorf("%w: checksum mismatch", ErrHandoffState)
	}
	for _, fd := range fds {
		unix.CloseOnExec(fd)
		files = append(files, os.NewFile(uintptr(fd), "handoff"))
	}
	return files, blob, nil
}
