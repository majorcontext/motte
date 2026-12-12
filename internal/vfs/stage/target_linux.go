//go:build linux

package stage

import (
	"errors"
	"fmt"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// CheckTarget checks what CommitStale would replace, through the descriptor of the directory that the stage pinned and not
// through the text of the path: it refuses when the configured directory of the path no longer is that directory, so a
// link that moved never makes a commit report a name where no caller looks. A missing name passes. A name passes only
// when it is a socket of uid that refuses a connect on the socket type of the kind; a live socket, a file of another
// owner and anything that is no socket (a directory, a symbolic link, a file) are refused and left where they are. The
// check is not the commit: CommitStale checks the name again, and between a check and the removal of the name another
// writer of the directory can replace it, which only the rule of the directory excludes (see CommitStale).
func (s *Stage) CheckTarget(uid int) error {
	parent := s.parent
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errors.New("stage: the stage has ended")
	}
	if parent == "" {
		parent = "./"
	}
	var pinned, now unix.Stat_t
	if err := unix.Fstat(s.dfd, &pinned); err != nil {
		return err
	}
	if err := unix.Stat(parent, &now); err != nil {
		return fmt.Errorf("stage: the directory %s: %w", parent, err)
	}
	if pinned.Dev != now.Dev || pinned.Ino != now.Ino {
		return fmt.Errorf("stage: %s no longer is the directory that the stage is bound in", parent)
	}
	_, err := s.stale(uid)
	return err
}

// stale returns the entry at the path when it is a socket of uid that refuses a connect, and an entry with mode 0 when no
// name is there.
func (s *Stage) stale(uid int) (unix.Stat_t, error) {
	var st unix.Stat_t
	switch err := unix.Fstatat(s.dfd, s.path, &st, unix.AT_SYMLINK_NOFOLLOW); {
	case errors.Is(err, unix.ENOENT):
		return st, nil
	case err != nil:
		return st, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK || int(st.Uid) != uid {
		return st, fmt.Errorf("stage: %s is not a socket of the user %d", s.path, uid)
	}
	c, err := net.DialUnix(s.network, nil, &net.UnixAddr{Name: procPath(s.dfd, s.path), Net: s.network})
	if err == nil {
		_ = c.Close()
		return st, fmt.Errorf("stage: a process serves at %s", s.path)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return st, err
	}
	return st, nil
}
