package upperstore

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"slices"
)

func (n *node) needsCopyUp() bool { return n.version == "" && n.origin != "" && n.kind == KindFile }

func versionName(unode, ver uint64) string { return fmt.Sprintf("%016x.%x", unode, ver) }

func (s *Store) versionPath(name string) string { return s.path("data", name[:2], name) }

// copyUp writes the blob of a base file to a new version file, keeps the file open until the next flush,
// and returns the record that installs it. The caller holds mu.
func (s *Store) copyUp(n *node) (copyupP, error) {
	name := versionName(n.unode, s.ix.seq+1)
	blob, err := s.o.Base.Blob(n.origin)
	if err != nil {
		return copyupP{}, err
	}
	defer blob.Close()
	if blob.Size() > MaxFileSize {
		return copyupP{}, ErrTooBig
	}
	shard, data := s.path("data", name[:2]), s.path("data")
	if err := s.disk.Mkdir(shard); err != nil && !isExist(err) {
		return copyupP{}, err
	}
	path := s.versionPath(name)
	f, err := s.disk.Create(path)
	if err != nil {
		return copyupP{}, err
	}
	crc, err := copyBlob(f, blob)
	if err != nil {
		f.Close()
		s.disk.Remove(path)
		return copyupP{}, err
	}
	s.pending.files = append(s.pending.files, f)
	for _, d := range []string{shard, data} {
		if !slices.Contains(s.pending.dirs, d) {
			s.pending.dirs = append(s.pending.dirs, d)
		}
	}
	if s.flushing.Load() || len(s.pending.files) >= s.maxVersions {
		files, dirs := s.pending.files, s.pending.dirs
		s.pending.files, s.pending.dirs = nil, nil
		if err := s.syncVersions(files, dirs); err != nil {
			return copyupP{}, s.fail(err)
		}
	}
	return copyupP{Unode: n.unode, File: name, Size: blob.Size(), CRC: crc}, nil
}

// syncVersions makes new version files durable, then each directory that lists one or a new directory on its path.
// It closes every file.
func (s *Store) syncVersions(files []File, dirs []string) error {
	var first error
	for _, f := range files {
		if first == nil {
			first = s.syncVersion(f)
		}
		_ = f.Close()
	}
	if first != nil {
		return first
	}
	for _, d := range dirs {
		if err := s.disk.Point(PointBeforeDirFsync); err != nil {
			return err
		}
		if err := s.disk.SyncDir(d); err != nil {
			return err
		}
	}
	return nil
}

func copyBlob(f File, b Blob) (uint32, error) {
	buf := make([]byte, 1<<20)
	var crc uint32
	for off := int64(0); off < b.Size(); {
		k, err := b.ReadAt(buf[:min(int64(len(buf)), b.Size()-off)], off)
		if k == 0 && err != nil && err != io.EOF {
			return 0, err
		}
		if k == 0 {
			return 0, io.ErrUnexpectedEOF
		}
		if _, err := f.WriteAt(buf[:k], off); err != nil {
			return 0, err
		}
		crc = crc32.Update(crc, castagnoli, buf[:k])
		off += int64(k)
	}
	return crc, nil
}

// versionOK reports whether the version file exists with the size and crc that its copyup record names. Only
// an absent file or different content answers false; any other failure is an error.
func (s *Store) versionOK(p copyupP) (bool, error) {
	f, err := s.disk.Open(s.versionPath(p.File))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	n, err := f.Size()
	if err != nil || n != p.Size {
		return false, err
	}
	buf := make([]byte, 1<<20)
	var crc uint32
	for off := int64(0); off < p.Size; {
		k := min(int64(len(buf)), p.Size-off)
		if err := readFull(f, buf[:k], off); err != nil {
			return false, err
		}
		crc = crc32.Update(crc, castagnoli, buf[:k])
		off += k
	}
	return crc == p.CRC, nil
}
