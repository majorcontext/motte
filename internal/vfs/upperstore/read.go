package upperstore

import (
	"errors"
	"io"
	"io/fs"
	"slices"
)

// backing is what a read needs of a node, copied under the lock so that the reads of the files need none.
type backing struct {
	size        int64
	origin      string
	version     string
	versionSize int64
	floor       int64
	ext         extents
}

// Read returns up to n bytes of the logical content of a file at off: the version file or the base blob,
// the extents above it in order, the holes as zeros. It returns fewer bytes only at the end of the file.
// The read holds a reference on the files of its backing, so that a checkpoint does not delete them under it.
func (s *Store) Read(unode uint64, off int64, n int) ([]byte, error) {
	s.mu.RLock()
	nd, err := s.ix.file(unode)
	if err != nil {
		s.mu.RUnlock()
		return nil, err
	}
	b := nd.backing()
	if off < 0 || n < 0 {
		s.mu.RUnlock()
		return nil, ErrInvalid
	}
	keys := b.keys()
	s.refs.acquire(keys)
	s.mu.RUnlock()
	defer s.release(keys)
	if err := s.disk.Point(PointReadReferenced); err != nil {
		return nil, err
	}
	return s.readBacking(b, off, n)
}

func (n *node) backing() backing {
	return backing{n.size, n.origin, n.version, n.versionSize, n.floor, n.ext}
}

// keys lists the version file and the segments that the backing reads.
func (b backing) keys() []refKey {
	var keys []refKey
	if b.version != "" {
		keys = append(keys, versionKey(b.version))
	}
	for _, x := range b.ext {
		if k := segmentKey(x.seg); !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	return keys
}

func (s *Store) readBacking(b backing, off int64, n int) ([]byte, error) {
	end := min(off+int64(n), b.size)
	if off >= end {
		return []byte{}, nil
	}
	buf := make([]byte, end-off)
	if err := s.readBase(b, off, buf); err != nil {
		return nil, err
	}
	for _, x := range b.ext {
		lo, hi := max(off, x.off), min(end, x.end())
		if lo >= hi {
			continue
		}
		f, err := s.segFile(x.seg)
		if err != nil {
			return nil, err
		}
		if err := readFull(f, buf[lo-off:hi-off], x.pos+lo-x.off); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func readFull(f io.ReaderAt, p []byte, off int64) error {
	n, err := f.ReadAt(p, off)
	if n == len(p) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return err
}

// readBase fills buf, which holds the bytes from off, with the bytes of the version file or the base blob
// below the floor, and leaves zeros elsewhere.
func (s *Store) readBase(b backing, off int64, buf []byte) error {
	var src io.ReaderAt
	var limit int64
	switch {
	case b.version != "":
		f, err := s.disk.Open(s.versionPath(b.version))
		if err != nil {
			return err
		}
		defer f.Close()
		src, limit = f, min(b.versionSize, b.floor)
	case b.origin != "":
		blob, err := s.o.Base.Blob(b.origin)
		if err != nil {
			return err
		}
		defer blob.Close()
		src, limit = blob, blob.Size()
	default:
		return nil
	}
	if k := min(int64(len(buf)), limit-off); k > 0 {
		return readFull(src, buf[:k], off)
	}
	return nil
}

// segFile returns the open file of a segment.
func (s *Store) segFile(id uint64) (File, error) {
	s.segMu.Lock()
	defer s.segMu.Unlock()
	if f, ok := s.files[id]; ok {
		return f, nil
	}
	f, err := s.disk.Open(s.path("journal", segmentName(id)))
	if err != nil {
		return nil, errors.Join(fs.ErrNotExist, err)
	}
	s.files[id] = f
	return f, nil
}
