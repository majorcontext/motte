//go:build linux

package stage

import (
	"sync/atomic"

	"golang.org/x/sys/unix"
)

func ForceTmpfile(err error) (restore func()) {
	old := tmpfile
	tmpfile = func(int) (int, error) { return -1, err }
	return func() { tmpfile = old }
}

func ForceInode(open func(int) (int, error), linkErr error, linked *atomic.Int32) (restore func()) {
	oldTmp, oldLink := tmpfile, linkat
	tmpfile = open
	linkat = func(int, string, int, string, int) error {
		linked.Add(1)
		return linkErr
	}
	return func() { tmpfile, linkat = oldTmp, oldLink }
}

func PauseBeforeLink(f func()) { beforeLink = f }

func ForceNoReplaceUnsupported() {
	renameNoReplace = func(int, string, int, string, uint) error { return unix.ENOSYS }
}

func (s *Stage) ForceUnlink(f func(dfd int, name string, flags int) error) { s.unlink = f }
func (s *Stage) ForceAfterProbe(f func())                                  { s.afterProbe = f }
