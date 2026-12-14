package nfs

import (
	"context"
	"encoding/binary"
	"net"
	"os"
	"syscall"

	billy "github.com/go-git/go-billy/v5"
	gonfs "github.com/willscott/go-nfs"
)

const (
	authSys = 1

	mountProgram = 100005
)

// handler gives out handles of 16 bytes: the ID of the export, then the file ID of the node. The table finds the
// current path of a file ID, so a handle outlives the process, a rename and a copy-up. It serves one user: a call
// that does not carry the user ID of the daemon gets an authentication error.
type handler struct {
	fs   *FS
	fsid [8]byte
	uid  uint32
}

var (
	_ gonfs.Handler    = (*handler)(nil)
	_ gonfs.Authorizer = (*handler)(nil)
)

func (h *handler) Mount(context.Context, net.Conn, gonfs.MountRequest) (gonfs.MountStatus, billy.Filesystem, []gonfs.AuthFlavor) {
	return gonfs.MountStatusOk, h.fs, []gonfs.AuthFlavor{gonfs.AuthFlavorUnix}
}

// Authorize accepts the mount protocol and the null procedure with any credential, because mount(8) calls the mount
// protocol as root. It accepts every other call only with an AUTH_SYS credential of the daemon's user. AUTH_SYS is
// an unchecked claim, so this keeps the kernel of another user from mounting the export and stops no local process
// that speaks RPC. The source port tells nothing on macOS: any process can bind a reserved port, and the client of
// a user mount does not use one.
func (h *handler) Authorize(_ net.Addr, prog, proc, flavor uint32, cred []byte) error {
	switch {
	case proc == 0 || prog == mountProgram:
		return nil
	case flavor == authSys && sysUID(cred) == int64(h.uid):
		return nil
	}
	return os.ErrPermission
}

// sysUID returns the user ID of an AUTH_SYS body (stamp, machine name, uid, gid, gids), or -1 when it is short.
func sysUID(b []byte) int64 {
	if len(b) < 8 {
		return -1
	}
	off := 8 + (int(binary.BigEndian.Uint32(b[4:8]))+3)&^3
	if off < 8 || len(b) < off+4 {
		return -1
	}
	return int64(binary.BigEndian.Uint32(b[off:]))
}

func (h *handler) Change(billy.Filesystem) billy.Change { return h.fs }

func (h *handler) FSStat(_ context.Context, _ billy.Filesystem, s *gonfs.FSStat) error {
	const tb = 1 << 40
	s.TotalSize, s.FreeSize, s.AvailableSize = tb, tb, tb
	s.TotalFiles, s.FreeFiles, s.AvailableFiles = 1<<30, 1<<30, 1<<30
	return nil
}

func (h *handler) ToHandle(_ billy.Filesystem, p []string) []byte {
	id, ok := h.fs.handleID(p)
	if !ok {
		return nil
	}
	out := make([]byte, 16)
	copy(out, h.fsid[:])
	binary.BigEndian.PutUint64(out[8:], id)
	return out
}

// FromHandle answers ESTALE for a handle whose file ID the table does not know or whose path now holds another node.
func (h *handler) FromHandle(fh []byte) (billy.Filesystem, []string, error) {
	if len(fh) != 16 || string(fh[:8]) != string(h.fsid[:]) {
		return nil, nil, syscall.ESTALE
	}
	p, ok := h.fs.resolve(binary.BigEndian.Uint64(fh[8:]))
	if !ok {
		return nil, nil, syscall.ESTALE
	}
	return h.fs, p, nil
}

func (h *handler) InvalidateHandle(billy.Filesystem, []byte) error { return nil }
func (h *handler) HandleLimit() int                                { return 4096 }
