//go:build linux

package stage

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// CommitStale publishes the staged socket at the path. Nothing moves into or out of the staging name except the socket
// of the stage, and no rename replaces anything: the rename is RENAME_NOREPLACE, which is atomic. A missing path takes
// the rename at once. A name that exists must be a socket of uid that refuses a connect, and it is looked up twice
// through the pinned descriptor of the directory, which has to give the same device and inode; the stale name is then
// unlinked (a name that vanished is no error, any other error publishes nothing) and the rename follows. A name that
// someone published between the unlink and the rename makes the rename fail with EEXIST and the entry of that
// writer stays; a name that is absent between the unlink and the rename is the case that succeeds. With one writer in the directory, a live socket, a directory, a symbolic link and a file are never moved or removed.
//
// The unlink of a verified name is check-then-act: another writer of the directory can replace the name between the
// second look and the unlink, and the unlink then removes that entry. Two looks narrow the window and do not close it.
// What excludes the writer is the rule of the directory, which is trusted and has no group or other write bit, and
// the rule that the handoff path belongs to one plugin.
func (s *Stage) CommitStale(uid int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errors.New("stage: the stage has ended")
	}
	err := renameNoReplace(s.dfd, s.name, s.dfd, s.path, unix.RENAME_NOREPLACE)
	if errors.Is(err, unix.EEXIST) {
		if err = s.removeStale(uid); err == nil {
			err = renameNoReplace(s.dfd, s.name, s.dfd, s.path, unix.RENAME_NOREPLACE)
		}
	}
	if err != nil {
		return err
	}
	s.ended = true
	_ = unix.Close(s.dfd)
	return nil
}

func (s *Stage) removeStale(uid int) error {
	first, err := s.stale(uid)
	if err != nil {
		return err
	}
	if s.afterProbe != nil {
		s.afterProbe()
	}
	var again unix.Stat_t
	switch err := unix.Fstatat(s.dfd, s.path, &again, unix.AT_SYMLINK_NOFOLLOW); {
	case errors.Is(err, unix.ENOENT):
		return nil
	case err != nil:
		return err
	}
	if first.Dev != again.Dev || first.Ino != again.Ino {
		return fmt.Errorf("stage: %s changed while it was checked", s.path)
	}
	unlink := s.unlink
	if unlink == nil {
		unlink = unix.Unlinkat
	}
	if err := unlink(s.dfd, s.path, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("stage: remove the stale %s: %w", s.path, err)
	}
	return nil
}
