// Package stage binds a socket at a name of its own beside the socket that another process serves, and renames it over
// that socket when the new owner is ready to serve.
package stage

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
	nameLen   = len(".c.") + 16
	maxPath   = 107
	nameTries = 4
)

// ParentOf is the part of path up to its last slash, with no cleaning: the kernel resolves a symbolic link before a
// dot dot, so a cleaned parent can name another directory than path does.
func ParentOf(path string) string { return path[:strings.LastIndex(path, "/")+1] }

func checkAbstract(what, path string) error {
	if strings.HasPrefix(path, "@") {
		return fmt.Errorf("stage: the %s path %s starts with @, which Go dials as an abstract address; write ./%s for a file", what, path, path)
	}
	return nil
}

// CheckPath refuses a socket path that does not fit a unix socket name or that names an abstract address.
func CheckPath(what, path string) error {
	if err := checkAbstract(what, path); err != nil {
		return err
	}
	if len(path) > maxPath {
		return fmt.Errorf("stage: the %s path %s has %d bytes, a unix socket name holds %d", what, path, len(path), maxPath)
	}
	return nil
}

// CheckStagePath refuses a socket whose parent leaves no room for the staging name beside it.
func CheckStagePath(what, path string) error {
	if err := checkAbstract(what, path); err != nil {
		return err
	}
	if n := len(ParentOf(path)) + nameLen; n > maxPath {
		return fmt.Errorf("stage: the staging socket for the %s beside %s needs %d bytes, a unix socket name holds %d", what, path, n, maxPath)
	}
	return nil
}

// Stage is a socket that a process bound at a name of its own beside the socket that another process serves. The other
// process must not unlink the path when it closes its listener, because Commit renames the staged socket over it and a
// connect never finds the path missing. Only a successful Commit ends the stage; closing the listener does not remove
// the staged name, and Abort does.
type Stage struct {
	*net.UnixListener
	name, path string
	mu         sync.Mutex
	ended      bool
}

// Bind binds the socket at name. It fails with EADDRINUSE when the name is taken and never removes a name that it did
// not bind.
type Bind func(name string) (*net.UnixListener, error)

// New binds a staging socket for the socket at path, at a name of the form prefix and 16 hexadecimal digits. The prefix
// is three bytes, one for each kind of socket, so that a sweep can tell the kinds apart and the limits stay the same.
// The bind is the reservation of the name, and New tries another name when one is taken.
func New(what, path, prefix string, bind Bind) (*Stage, error) {
	if len(prefix) != len(".c.") {
		return nil, fmt.Errorf("stage: the prefix %q of a staging name has %d bytes, want %d", prefix, len(prefix), len(".c."))
	}
	return With(what, path, bind, func() (string, error) {
		var salt [8]byte
		if _, err := rand.Read(salt[:]); err != nil {
			return "", err
		}
		return fmt.Sprintf("%s%x", prefix, salt), nil
	})
}

// With is New with the source of the names left to the caller, so a test can make a name collide.
func With(what, path string, bind Bind, next func() (string, error)) (*Stage, error) {
	if err := CheckStagePath(what, path); err != nil {
		return nil, err
	}
	for range nameTries {
		base, err := next()
		if err != nil {
			return nil, err
		}
		name := ParentOf(path) + base
		l, err := bind(name)
		if errors.Is(err, syscall.EADDRINUSE) {
			continue
		}
		if err != nil {
			return nil, err
		}
		l.SetUnlinkOnClose(false)
		return &Stage{UnixListener: l, name: name, path: path}, nil
	}
	return nil, fmt.Errorf("stage: no free staging name for the %s beside %s", what, path)
}

// Commit renames the staged socket over the path.
func (s *Stage) Commit() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errors.New("stage: the stage has ended")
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
	_ = s.UnixListener.Close()
	_ = os.Remove(s.name)
}
