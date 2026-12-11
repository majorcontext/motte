//go:build linux

package stage

import "golang.org/x/sys/unix"

func ForceTmpfile(err error) (restore func()) {
	old := tmpfile
	tmpfile = func(int) (int, error) { return -1, err }
	return func() { tmpfile = old }
}

func ForceLink(err error) (restore func()) {
	old := linkat
	linkat = func(int, string, int, string, int) error { return err }
	return func() { linkat = old }
}

func PauseBeforeLink(f func()) { beforeLink = f }

func ForceNoReplaceUnsupported() {
	renameNoReplace = func(int, string, int, string, uint) error { return unix.ENOSYS }
}
