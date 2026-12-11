package ctl

import (
	"errors"
	"fmt"
	"net"
	"os"

	"go.majorcontext.com/motte/internal/vfs/stage"
)

// Listen binds the control socket before a caller mounts. The socket must lie in a directory that only the workspace
// of this mount can reach: the directory may not be open to others, and the socket is created 0660 and owned by uid
// and gid, so no other workspace or node process can connect.
func Listen(path string, uid, gid int) (net.Listener, error) {
	l, err := listen(path, uid, gid, path, true)
	if err != nil {
		return nil, err
	}
	return l, nil
}

// CheckPath refuses a control socket path that does not fit a unix socket name.
func CheckPath(path string) error { return stage.CheckPath("control socket", path) }

// CheckStagePath refuses a control socket whose parent leaves no room for the staging name beside it.
func CheckStagePath(path string) error { return stage.CheckStagePath("control socket", path) }

// Stage is the staging socket of a control socket.
type Stage = stage.Stage

// StageReplace binds a staging socket for the control socket at path.
func StageReplace(path string, uid, gid int) (*Stage, error) {
	return stage.New("control socket", path, ".c.", func(name string) (*net.UnixListener, error) { return listen(path, uid, gid, name, false) })
}

func stageWith(path string, uid, gid int, next func() (string, error)) (*Stage, error) {
	return stage.With("control socket", path, func(name string) (*net.UnixListener, error) { return listen(path, uid, gid, name, false) }, next)
}

func listen(path string, uid, gid int, bind string, clear bool) (*net.UnixListener, error) {
	if path == "" {
		return nil, errors.New("ctl: the mount needs a control socket")
	}
	parent := stage.ParentOf(path)
	if parent == "" {
		parent = "."
	}
	st, err := os.Stat(parent)
	if err != nil {
		return nil, err
	}
	if st.Mode().Perm()&0o007 != 0 {
		return nil, fmt.Errorf("ctl: control socket directory %s is open to others", parent)
	}
	if clear {
		_ = os.Remove(bind)
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: bind, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(bind, 0o660); err != nil {
		_ = l.Close()
		return nil, err
	}
	if err := os.Chown(bind, uid, gid); err != nil {
		_ = l.Close()
		return nil, err
	}
	return l, nil
}
