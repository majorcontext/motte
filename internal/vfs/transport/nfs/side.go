package nfs

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	billy "github.com/go-git/go-billy/v5"

	"go.majorcontext.com/motte/internal/vfs/merged"
)

// sideBits marks the file ID of a side file. An upper file ID sets only the top bit over a unode that never reaches
// bit 62, and a base file ID clears the top bit, so no view node has both bits.
const sideBits = 3 << 62

func isSideID(id uint64) bool { return id&sideBits == sideBits }

// sideID names the AppleDouble file name in the directory of file ID dir.
func sideID(dir uint64, name string) uint64 {
	h := fnv.New64a()
	_ = binary.Write(h, binary.LittleEndian, dir)
	_, _ = h.Write([]byte(name))
	return h.Sum64() | sideBits
}

// sidePath is the host file of the AppleDouble file name in the directory of file ID dir. A directory keeps its file ID
// across a rename, so its side files follow it.
func (f *FS) sidePath(dir uint64, name string) string {
	return filepath.Join(f.side, strconv.FormatUint(dir, 16), name)
}

// onSide reports that the AppleDouble name in d is a side file: the view lacks it and the base tree does not hold
// its path, so the view keeps no extended attributes of its own.
func (f *FS) onSide(d merged.Entry, comps []string) (bool, error) {
	name := comps[len(comps)-1]
	if !appleDouble(name) {
		return false, nil
	}
	e, err := f.m.Lookup(bg(), d.Handle, name)
	if err == nil {
		f.forget(e.Handle)
		return false, nil
	}
	if !errors.Is(err, syscall.ENOENT) {
		return false, err
	}
	inBase, err := f.m.InBase(bg(), join(comps))
	return !inBase, err
}

// sideEntry walks to the parent of comps and answers the side file there, when the last name is one.
func (f *FS) sideEntry(comps []string, pn pins) (dir uint64, ok bool, err error) {
	if len(comps) == 0 || !appleDouble(comps[len(comps)-1]) {
		return 0, false, nil
	}
	d, err := f.walk(comps[:len(comps)-1], pn)
	if err != nil {
		return 0, false, err
	}
	defer f.forget(d.Handle)
	ok, err = f.onSide(d, comps)
	if !ok || err != nil {
		return 0, false, err
	}
	if id, pinned := pn[len(comps)-1]; pinned && id != sideID(d.FileID, comps[len(comps)-1]) {
		return 0, false, syscall.ESTALE
	}
	return d.FileID, true, nil
}

// sideFound answers the side file at comps when its host file exists. Only a name that the view and the base tree
// lack ever gets a host file, and a new export removes them all, so a lookup needs no check of the view.
func (f *FS) sideFound(comps []string, pn pins) (dir uint64, ok bool, err error) {
	if len(comps) == 0 || !appleDouble(comps[len(comps)-1]) {
		return 0, false, nil
	}
	d, err := f.walk(comps[:len(comps)-1], pn)
	if err != nil {
		return 0, false, err
	}
	f.forget(d.Handle)
	name := comps[len(comps)-1]
	if id, pinned := pn[len(comps)-1]; pinned && id != sideID(d.FileID, name) {
		return 0, false, nil
	}
	if _, err := os.Lstat(f.sidePath(d.FileID, name)); err != nil {
		return 0, false, nil
	}
	return d.FileID, true, nil
}

type sideInfo struct {
	os.FileInfo
	id       uint64
	uid, gid uint32
}

func (i sideInfo) Sys() any {
	return &syscall.Stat_t{Ino: i.id, Uid: i.uid, Gid: i.gid, Nlink: 1}
}

func (f *FS) sideStat(dir uint64, name string) (os.FileInfo, error) {
	fi, err := os.Lstat(f.sidePath(dir, name))
	if err != nil {
		return nil, err
	}
	return sideInfo{FileInfo: fi, id: sideID(dir, name), uid: f.uid, gid: f.gid}, nil
}

type sideFile struct {
	*os.File
	name string
}

func (s sideFile) Name() string  { return s.name }
func (s sideFile) Lock() error   { return nil }
func (s sideFile) Unlock() error { return nil }

func (f *FS) sideOpen(dir uint64, name, shown string, flag int, perm os.FileMode) (billy.File, error) {
	p := f.sidePath(dir, name)
	if flag&os.O_CREATE != 0 {
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			return nil, err
		}
	}
	h, err := os.OpenFile(p, flag, perm)
	if err != nil {
		return nil, err
	}
	return sideFile{h, shown}, nil
}

// sideMove moves the side file of a name with it. A name without one moves nothing.
func (f *FS) sideMove(fromDir uint64, from string, toDir uint64, to string) error {
	dst := f.sidePath(toDir, to)
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	err := os.Rename(f.sidePath(fromDir, from), dst)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// sideDrop removes the side files of a directory that the view removed.
func (f *FS) sideDrop(dir uint64) error {
	return os.RemoveAll(filepath.Join(f.side, strconv.FormatUint(dir, 16)))
}
