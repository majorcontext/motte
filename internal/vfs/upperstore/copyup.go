package upperstore

import (
	"fmt"
	"hash/crc32"
	"io"
)

func (n *node) needsCopyUp() bool { return n.version == "" && n.origin != "" && n.kind == KindFile }

func versionName(unode, ver uint64) string { return fmt.Sprintf("%016x.%x", unode, ver) }

func (s *Store) versionPath(name string) string { return s.path("data", name[:2], name) }

// copyUp writes the blob of a base file to a new version file, makes the file and its directories durable,
// and returns the record that installs it. The caller holds mu.
func (s *Store) copyUp(n *node) (copyupP, error) {
	name := versionName(n.unode, s.ix.seq+1)
	blob, err := s.o.Base.Blob(n.origin)
	if err != nil {
		return copyupP{}, err
	}
	defer blob.Close()
	shard, data := s.path("data", name[:2]), s.path("data")
	dirs := []string{shard}
	if err := s.disk.Mkdir(shard); err == nil {
		s.newShards[shard] = true
	} else if !isExist(err) {
		return copyupP{}, err
	}
	if s.newShards[shard] {
		dirs = append(dirs, data)
	}
	path := s.versionPath(name)
	f, err := s.disk.Create(path)
	if err != nil {
		return copyupP{}, err
	}
	crc, err := copyBlob(f, blob)
	if err == nil {
		err = s.syncNew(f, dirs)
	}
	f.Close()
	if err != nil {
		s.disk.Remove(path)
		return copyupP{}, err
	}
	delete(s.newShards, shard)
	return copyupP{Unode: n.unode, File: name, Size: blob.Size(), CRC: crc}, nil
}

// syncNew flushes a new file, then each directory that lists it or a new directory on its path.
func (s *Store) syncNew(f File, dirs []string) error {
	if err := s.disk.Point(PointBeforeVersionFsync); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := s.disk.Point(PointAfterVersionFsync); err != nil {
		return err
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

// versionOK reports whether the version file exists with the size and crc that its copyup record names.
func (s *Store) versionOK(p copyupP) bool {
	f, err := s.disk.Open(s.versionPath(p.File))
	if err != nil {
		return false
	}
	defer f.Close()
	if n, err := f.Size(); err != nil || n != p.Size {
		return false
	}
	buf := make([]byte, 1<<20)
	var crc uint32
	for off := int64(0); off < p.Size; {
		k, err := f.ReadAt(buf[:min(int64(len(buf)), p.Size-off)], off)
		if k == 0 && err != nil {
			return false
		}
		crc = crc32.Update(crc, castagnoli, buf[:k])
		off += int64(k)
	}
	return crc == p.CRC
}
