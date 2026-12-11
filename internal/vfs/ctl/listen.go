package ctl

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
)

// Listen binds the control socket before a caller mounts. The socket must lie in a directory that only the workspace
// of this mount can reach: the directory may not be open to others, and the socket is created 0660 and owned by uid
// and gid, so no other workspace or node process can connect.
func Listen(path string, uid, gid int) (net.Listener, error) {
	return listen(path, uid, gid, path)
}

// StageReplace is Listen for a process that takes over a socket that another process still serves: it binds beside the
// socket, and the returned function renames the new socket over the path, so that a connect never finds the path
// missing. The other process must not unlink the path when it closes its listener. A caller that does not call the
// function closes the listener and removes the staging name with Unstage.
func StageReplace(path string, uid, gid int) (net.Listener, func() error, error) {
	l, err := listen(path, uid, gid, path+".new")
	if err != nil {
		return nil, nil, err
	}
	return l, func() error { return os.Rename(path+".new", path) }, nil
}

// Unstage removes the staging name of a StageReplace that did not commit.
func Unstage(path string) { _ = os.Remove(path + ".new") }

func listen(path string, uid, gid int, bind string) (net.Listener, error) {
	if path == "" {
		return nil, errors.New("ctl: the mount needs a control socket")
	}
	st, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	if st.Mode().Perm()&0o007 != 0 {
		return nil, fmt.Errorf("ctl: control socket directory %s is open to others", filepath.Dir(path))
	}
	_ = os.Remove(bind)
	l, err := net.Listen("unix", bind)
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
