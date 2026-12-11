package ctl

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
)

const (
	stageNameLen = len(".s.") + 16
	maxSockPath  = 107
	stageTries   = 4
)

// Listen binds the control socket before a caller mounts. The socket must lie in a directory that only the workspace
// of this mount can reach: the directory may not be open to others, and the socket is created 0660 and owned by uid
// and gid, so no other workspace or node process can connect.
func Listen(path string, uid, gid int) (net.Listener, error) {
	return listen(path, uid, gid, path, true)
}

// parentOf is the part of path up to its last slash, with no cleaning: the kernel resolves a symbolic link before a
// dot dot, so a cleaned parent can name another directory than path does.
func parentOf(path string) string { return path[:strings.LastIndex(path, "/")+1] }

// CheckPath refuses a control socket path that does not fit a unix socket name.
func CheckPath(path string) error {
	if len(path) > maxSockPath {
		return fmt.Errorf("ctl: the control socket path %s has %d bytes, a unix socket name holds %d", path, len(path), maxSockPath)
	}
	return nil
}

// CheckStagePath refuses a control socket whose parent leaves no room for the staging name beside it.
func CheckStagePath(path string) error {
	if n := len(parentOf(path)) + stageNameLen; n > maxSockPath {
		return fmt.Errorf("ctl: the staging socket beside %s needs %d bytes, a unix socket name holds %d", path, n, maxSockPath)
	}
	return nil
}

// Stage is a socket that a process bound at a name of its own beside the control socket that another process serves.
// The other process must not unlink the path when it closes its listener, because Commit renames the staged socket over
// it and a connect never finds the path missing. Only a successful Commit ends the stage; closing the listener does not
// remove the staged name, and Abort does.
type Stage struct {
	net.Listener
	name, path string
	mu         sync.Mutex
	ended      bool
}

// StageReplace binds a staging socket for the control socket at path. The bind is the reservation of the name: it never
// removes a name that it did not bind, and it tries another name when one is taken.
func StageReplace(path string, uid, gid int) (*Stage, error) {
	return stageWith(path, uid, gid, func() (string, error) {
		var salt [8]byte
		if _, err := rand.Read(salt[:]); err != nil {
			return "", err
		}
		return fmt.Sprintf(".s.%x", salt), nil
	})
}

func stageWith(path string, uid, gid int, next func() (string, error)) (*Stage, error) {
	if err := CheckStagePath(path); err != nil {
		return nil, err
	}
	for range stageTries {
		base, err := next()
		if err != nil {
			return nil, err
		}
		name := parentOf(path) + base
		l, err := listen(path, uid, gid, name, false)
		if errors.Is(err, syscall.EADDRINUSE) {
			continue
		}
		if err != nil {
			return nil, err
		}
		l.(*net.UnixListener).SetUnlinkOnClose(false)
		return &Stage{Listener: l, name: name, path: path}, nil
	}
	return nil, fmt.Errorf("ctl: no free staging name beside %s", path)
}

// Commit renames the staged socket over the control socket.
func (s *Stage) Commit() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errors.New("ctl: the stage has ended")
	}
	if err := os.Rename(s.name, s.path); err != nil {
		return err
	}
	s.ended = true
	return nil
}

// Abort closes the listener and removes the name that this stage bound, and nothing after the stage has ended.
func (s *Stage) Abort() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	s.ended = true
	_ = s.Listener.Close()
	_ = os.Remove(s.name)
}

func listen(path string, uid, gid int, bind string, clear bool) (net.Listener, error) {
	if path == "" {
		return nil, errors.New("ctl: the mount needs a control socket")
	}
	parent := parentOf(path)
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
