//go:build linux

package stage

import (
	"errors"
	"fmt"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// CommitStale publishes the staged socket at the path in one rename, and it replaces only a socket of uid that refuses
// a connect. A missing path takes RENAME_NOREPLACE. A name that exists is exchanged with the staged name, so the check of
// the entry that the exchange displaced happens on that very entry and no step between a check and a rename can swap
// another entry in: a displaced entry that is no stale socket of uid goes back by a second exchange and the commit
// fails. Only a verified stale entry is unlinked.
func (s *Stage) CommitStale(uid int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errors.New("stage: the stage has ended")
	}
	err := unix.Renameat2(s.dfd, s.name, s.dfd, s.path, unix.RENAME_NOREPLACE)
	if errors.Is(err, unix.EEXIST) {
		err = s.exchangeStale(uid)
	}
	if err != nil {
		return err
	}
	s.ended = true
	_ = unix.Close(s.dfd)
	return nil
}

func (s *Stage) exchangeStale(uid int) error {
	if err := unix.Renameat2(s.dfd, s.name, s.dfd, s.path, unix.RENAME_EXCHANGE); err != nil {
		return err
	}
	verdict := s.displaced(uid)
	if verdict != nil {
		if err := unix.Renameat2(s.dfd, s.name, s.dfd, s.path, unix.RENAME_EXCHANGE); err != nil {
			return fmt.Errorf("%w; the exchange back failed: %v", verdict, err)
		}
		return verdict
	}
	_ = unix.Unlinkat(s.dfd, s.name, 0)
	return nil
}

func (s *Stage) displaced(uid int) error {
	var st unix.Stat_t
	if err := unix.Fstatat(s.dfd, s.name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK || int(st.Uid) != uid {
		return fmt.Errorf("stage: %s is not a socket of the user %d", s.path, uid)
	}
	c, err := net.DialUnix(s.network, nil, &net.UnixAddr{Name: procPath(s.dfd, s.name), Net: s.network})
	if err == nil {
		_ = c.Close()
		return fmt.Errorf("stage: a process serves at %s", s.path)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return err
	}
	return nil
}
