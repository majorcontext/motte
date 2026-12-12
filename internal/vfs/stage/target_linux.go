//go:build linux

package stage

import (
	"errors"
	"fmt"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// CheckTarget checks what Commit would replace, through the descriptor of the directory that the stage pinned and not
// through the text of the path: it refuses when the configured directory of the path no longer is that
// directory, so a link that moved never makes a commit report a name where no caller looks. A missing name passes. A
// name passes only when it is a socket of uid that refuses a connect on the socket type of the kind; a live socket, a file of another owner
// and anything that is no socket are refused. CommitStale checks the displaced entry again in the step of the rename, so this check only keeps a live socket from
// being touched at all.
func (s *Stage) CheckTarget(uid int) error {
	parent, network := s.parent, s.network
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
	var st unix.Stat_t
	switch err := unix.Fstatat(s.dfd, s.path, &st, unix.AT_SYMLINK_NOFOLLOW); {
	case errors.Is(err, unix.ENOENT):
		return nil
	case err != nil:
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK || int(st.Uid) != uid {
		return fmt.Errorf("stage: %s is not a socket of the user %d", s.path, uid)
	}
	c, err := net.DialUnix(network, nil, &net.UnixAddr{Name: procPath(s.dfd, s.path), Net: network})
	if err == nil {
		_ = c.Close()
		return fmt.Errorf("stage: a process serves at %s", s.path)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return err
	}
	return nil
}
