// Package stage binds a socket at a name of its own beside the socket that another process serves, and renames it over
// that socket when the new owner is ready to serve.
package stage

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

const (
	nameLen   = len(".c.") + 16
	maxPath   = 107
	nameTries = 4
	// MaxProbeBase is the longest base name that CheckTarget can dial: it connects through /proc/self/fd/<descriptor>/<base>,
	// and a descriptor has at most ten digits.
	MaxProbeBase = maxPath - len("/proc/self/fd/") - 10 - len("/")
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

// CheckLiveName refuses a path whose base name has the form of a staging name or is the name of the guard lock, so that no process publishes a live
// endpoint that a sweep could take for a leftover.
func CheckLiveName(what, path string) error {
	if base := path[len(ParentOf(path)):]; stageName.MatchString(base) || base == lockName {
		return fmt.Errorf("stage: the %s name %s has the form of a staging name", what, base)
	}
	return nil
}

// CheckPath refuses a socket path that does not fit a unix socket name, that names an abstract address, or whose base
// name has the form of a staging name.
func CheckPath(what, path string) error {
	if err := checkAbstract(what, path); err != nil {
		return err
	}
	if err := CheckLiveName(what, path); err != nil {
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

// Stage is a socket that a process bound at a name of its own beside the socket that another process serves, in the
// directory that the guard lock covers, which is checked against the policy through its descriptor. Every step of a stage goes through the descriptor of that directory, so a
// symbolic link that is retargeted later cannot move it. The other process must not unlink the path when it closes its
// listener, because Commit renames the staged socket over it and a connect never finds the path missing. Only a
// successful Commit ends the stage; closing the listener does not remove the staged name, and Abort does.
type Stage struct {
	*net.UnixListener
	dfd        int
	name, path string
	// parent is the directory text of the configured path and network the socket type of the kind, kept for CheckTarget.
	parent, network string
	mu              sync.Mutex
	ended           bool
	unlink          func(dfd int, name string, flags int) error
	afterProbe      func()
}

// Bind binds the socket at name, a path through the descriptor of the directory. It fails with EADDRINUSE when the name
// is taken and never removes a name that it did not bind.
type Bind func(name string) (*net.UnixListener, error)

// Kind is a kind of staged socket. The prefix has three bytes, so that a sweep can tell the kinds apart and the limits
// stay the same, and the network is the socket type of the kind, which a sweep dials.
type Kind struct{ Prefix, Network string }

var (
	Control = Kind{".c.", "unix"}
	Handoff = Kind{".h.", "unixpacket"}
)

// New binds a staging socket for the socket at path, at a name of the form prefix of the kind and 16 hexadecimal
// digits. The bind is the reservation of the name, and New tries another name when one is taken.
func New(what, path string, kind Kind, bind Bind, o Options) (*Stage, error) {
	if len(kind.Prefix) != len(Control.Prefix) {
		return nil, fmt.Errorf("stage: the prefix %q of a staging name has %d bytes, want %d", kind.Prefix, len(kind.Prefix), len(Control.Prefix))
	}
	s, err := With(what, path, bind, func() (string, error) {
		var salt [8]byte
		if _, err := rand.Read(salt[:]); err != nil {
			return "", err
		}
		return fmt.Sprintf("%s%x", kind.Prefix, salt), nil
	}, o)
	if err == nil {
		s.network = kind.Network
	}
	return s, err
}

func procPath(dfd int, name string) string { return fmt.Sprintf("/proc/self/fd/%d/%s", dfd, name) }

// With is New with the source of the names left to the caller, so a test can make a name collide. It opens the
// directory once, holds the shared guard lock of the directory from before the first bind to after the last, so a sweep
// of the directory never sees a name that is bound and does not listen yet, and keeps the descriptor of the directory
// for the commit and the abort.
func With(what, path string, bind Bind, next func() (string, error), o Options) (*Stage, error) {
	if err := CheckStagePath(what, path); err != nil {
		return nil, err
	}
	if err := CheckLiveName(what, path); err != nil {
		return nil, err
	}
	dfd, err := openDir(ParentOf(path))
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(dfd, &st); err != nil {
		_ = unix.Close(dfd)
		return nil, err
	}
	if bits := fs.FileMode(st.Mode) & o.Mask; bits != 0 {
		_ = unix.Close(dfd)
		return nil, fmt.Errorf("stage: the directory of the %s has the mode bits %o that its policy refuses", what, bits)
	}
	release, err := lockShared(dfd, ParentOf(path), o)
	if err != nil {
		_ = unix.Close(dfd)
		return nil, err
	}
	defer release()
	for range nameTries {
		base, err := next()
		if err != nil {
			_ = unix.Close(dfd)
			return nil, err
		}
		l, err := bind(procPath(dfd, base))
		if errors.Is(err, syscall.EADDRINUSE) {
			continue
		}
		if err != nil {
			_ = unix.Close(dfd)
			return nil, err
		}
		l.SetUnlinkOnClose(false)
		return &Stage{UnixListener: l, dfd: dfd, name: base, path: path[len(ParentOf(path)):], parent: ParentOf(path)}, nil
	}
	_ = unix.Close(dfd)
	return nil, fmt.Errorf("stage: no free staging name for the %s beside %s", what, path)
}

// Commit renames the staged socket over the path.
func (s *Stage) Commit() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errors.New("stage: the stage has ended")
	}
	if err := unix.Renameat(s.dfd, s.name, s.dfd, s.path); err != nil {
		return err
	}
	s.ended = true
	_ = unix.Close(s.dfd)
	return nil
}

// Discard removes the name that this stage bound and ends the stage, and it leaves the listener to its owner, who closes
// it. The removal is best effort: a read-only directory keeps the name, and a sweep removes it later. It does nothing
// after the stage has ended.
func (s *Stage) Discard() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	s.ended = true
	_ = unix.Unlinkat(s.dfd, s.name, 0)
	_ = unix.Close(s.dfd)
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
	_ = unix.Unlinkat(s.dfd, s.name, 0)
	_ = unix.Close(s.dfd)
}

// Preflight checks, with the pinned descriptor of the directory of the stage and without publishing anything, what
// Commit and CommitStale need: the directory takes a new name and a rename inside it, and the target, when it exists, is a
// socket on the same mount as the directory, since the unlink of a name on another mount fails. A process that has
// adopted a mount calls it before it answers READY, because a failure after the old process ended has nothing to roll
// back to. The probe names are owned by the call (`.p.` and 16 hexadecimal digits) and the rename uses
// RENAME_NOREPLACE with no fallback to a plain rename, so it never replaces a name, and a file system that does not
// support it fails the check; the mount of a target is compared by the mount ID of statx, or by the device number when
// the kernel gives no mount ID; a failed removal of a probe name is an error, and a name that stays
// is inert litter that an operator may delete. It does not test a directory with the sticky bit and a target of
// another owner, nor a target that is immutable: the unlink or the rename fails and the commit retries.
func (s *Stage) Preflight() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errors.New("stage: the stage has ended")
	}
	return preflightAt(s.dfd, s.path)
}
