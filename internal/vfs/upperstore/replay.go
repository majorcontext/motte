package upperstore

import (
	"cmp"
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

var contentDirs = []string{"journal", "data", "snapshot"}

// initDirs makes the layout of the upper directory. Content that belongs to another base commit is
// discarded, and the base file is written the way the volume plugin writes it.
func (s *Store) initDirs() error {
	cur, err := s.readFile(s.path("base"))
	if err == nil && string(cur) == s.o.BaseCommit {
		return s.makeDirs()
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, d := range contentDirs {
		if err := s.removeAll(s.path(d)); err != nil {
			return err
		}
	}
	if err := s.makeDirs(); err != nil {
		return err
	}
	tmp := s.path("base.new")
	if err := s.disk.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	f, err := s.disk.Create(tmp)
	if err != nil {
		return err
	}
	_, werr := f.WriteAt([]byte(s.o.BaseCommit), 0)
	serr := f.Sync()
	f.Close()
	if err := errors.Join(werr, serr); err != nil {
		return err
	}
	if err := s.disk.Rename(tmp, s.path("base")); err != nil {
		return err
	}
	if err := s.disk.Point(PointBeforeDirFsync); err != nil {
		return err
	}
	return errors.Join(s.disk.SyncDir(s.o.Dir), s.disk.SyncDir(filepath.Dir(s.o.Dir)))
}

func (s *Store) makeDirs() error {
	made := false
	for _, d := range contentDirs {
		switch err := s.disk.Mkdir(s.path(d)); {
		case err == nil:
			made = true
		case !isExist(err):
			return err
		}
	}
	if made {
		return s.disk.SyncDir(s.o.Dir)
	}
	return nil
}

func (s *Store) readFile(path string) ([]byte, error) {
	f, err := s.disk.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	n, err := f.Size()
	if err != nil {
		return nil, err
	}
	b := make([]byte, n)
	if n > 0 {
		if err := readFull(f, b, 0); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func (s *Store) removeAll(path string) error {
	es, err := s.disk.ReadDir(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range es {
		p := filepath.Join(path, e.Name)
		if e.Dir {
			err = s.removeAll(p)
		} else {
			err = s.disk.Remove(p)
		}
		if err != nil {
			return err
		}
	}
	if err := s.disk.Remove(path); err != nil {
		return err
	}
	return s.disk.SyncDir(filepath.Dir(path))
}

type segName struct {
	first uint64
	name  string
}

func (s *Store) listSegments() ([]segName, error) {
	es, err := s.disk.ReadDir(s.path("journal"))
	if err != nil {
		return nil, err
	}
	var out []segName
	for _, e := range es {
		if first, err := strconv.ParseUint(strings.TrimSuffix(e.Name, ".log"), 16, 64); err == nil && !e.Dir {
			out = append(out, segName{first, e.Name})
		}
	}
	slices.SortFunc(out, func(a, b segName) int { return cmp.Compare(a.first, b.first) })
	return out, nil
}

// replay rebuilds the index from the newest valid snapshot and the complete operations of the journal above
// it. It stops at the first bad record, a break in the sequence, an incomplete group or a copyup whose file
// is wrong, cuts the journal there and removes what lies beyond.
func (s *Store) replay() error {
	segs, err := s.listSegments()
	if err != nil {
		return err
	}
	found, err := s.loadSnapshot()
	if err != nil {
		return err
	}
	if !found && len(segs) > 0 && segs[0].first > 1 {
		return ErrCorrupt
	}
	skip := 0
	for found && skip+1 < len(segs) && segs[skip+1].first <= s.rec.c+1 {
		skip++
	}
	stopped, removed := false, false
	for i, sn := range segs[skip:] {
		if !stopped {
			ok, err := s.replaySegment(sn, i == 0)
			if err != nil {
				return err
			}
			stopped = !ok
			if ok || s.seg != nil && s.seg.id == sn.first {
				continue
			}
		}
		if err := s.disk.Remove(s.path("journal", sn.name)); err != nil {
			return err
		}
		removed = true
	}
	if removed {
		if err := s.disk.SyncDir(s.path("journal")); err != nil {
			return err
		}
	}
	if s.seg == nil {
		if err := s.newSegment(s.ix.seq + 1); err != nil {
			return err
		}
	}
	if err := s.deleteFiles(s.junk, PointBeforeOldSnapshotDelete); err != nil {
		return err
	}
	s.mu.Lock()
	paths, err := s.sweepVersions(func(name string) bool { return s.copyups[name] != 0 || s.rec.names[name] })
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.deleteFiles(paths, PointBeforeVersionDelete)
}

// loadSnapshot adopts the newest snapshot that passes its check and whose version files are present. A
// snapshot with bad content is ignored; one that cannot be read fails the call and nothing is deleted for it.
func (s *Store) loadSnapshot() (bool, error) {
	es, err := s.disk.ReadDir(s.path("snapshot"))
	if err != nil {
		return false, err
	}
	var cands []uint64
	for _, e := range es {
		if c, ok := parseSnapshotName(e.Name); ok {
			cands = append(cands, c)
		} else if strings.HasSuffix(e.Name, ".idx.tmp") {
			s.junk = append(s.junk, s.path("snapshot", e.Name))
		}
	}
	slices.Sort(cands)
	for _, c := range slices.Backward(cands) {
		b, err := s.readFile(s.path("snapshot", snapshotName(c)))
		if err != nil {
			return false, err
		}
		ix, got, err := decodeSnapshot(b, s.baseSize)
		if err != nil || got != c {
			continue
		}
		if ok, err := s.versionsValid(ix); err != nil || !ok {
			if err != nil {
				return false, err
			}
			continue
		}
		if err := s.disk.SyncDir(s.path("snapshot")); err != nil {
			return false, err
		}
		for _, o := range cands {
			if o < c {
				s.junk = append(s.junk, s.path("snapshot", snapshotName(o)))
			}
		}
		ix.seq = c
		s.ix, s.rec = ix, recovery{c: c, names: map[string]bool{}}
		for _, n := range ix.nodes {
			if n.version != "" {
				s.rec.names[n.version] = true
			}
		}
		return true, nil
	}
	return false, nil
}

// versionsValid reports whether each version file that the index names exists with the size and crc32c that
// the snapshot names. Only an absent file or other content answers false.
func (s *Store) versionsValid(ix *index) (bool, error) {
	for _, n := range ix.nodes {
		if n.version == "" {
			continue
		}
		if ok, err := s.versionOK(copyupP{File: n.version, Size: n.versionSize, CRC: n.versionCRC}); err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// replaySegment applies the complete groups of one segment. It returns false when replay must stop after it.
func (s *Store) replaySegment(sn segName, first bool) (bool, error) {
	f, err := s.disk.Open(s.path("journal", sn.name))
	if err != nil {
		return false, err
	}
	registered := false
	defer func() {
		if !registered {
			f.Close()
		}
	}()
	b, err := s.readFile(s.path("journal", sn.name))
	if err != nil {
		return false, err
	}
	hdr, herr := decodeSegHeader(b)
	if herr != nil || hdr != sn.first || hdr > s.ix.seq+1 || !first && hdr != s.ix.seq+1 {
		return false, nil
	}
	end, err := s.applyRecords(b, hdr)
	if err != nil {
		return false, err
	}
	if end < int64(len(b)) {
		if err := s.syncAdopted(); err != nil {
			return false, err
		}
		if err := errors.Join(f.Truncate(end), f.Sync()); err != nil {
			return false, err
		}
	}
	s.useSegment(&segment{id: hdr, f: f, size: end})
	registered = true
	return end == int64(len(b)), nil
}

type scanned struct {
	p    payload
	seq  uint64
	loc  location
	size int
	at   int64
}

// applyRecords applies the complete groups of the segment bytes b above the recovery sequence and returns the
// end of the last one. A segment from an older store may hold records on both sides of the cutoff.
func (s *Store) applyRecords(b []byte, id uint64) (int64, error) {
	pos, groupStart, next := segHeader, segHeader, id
	var group []scanned
	for pos < len(b) {
		r, n, err := decodeRecord(b[pos:])
		if err != nil || r.Seq != next {
			break
		}
		if r.Seq <= s.rec.c {
			pos += n
			groupStart, next = pos, next+1
			continue
		}
		p, err := decodePayload(r.Type, r.Payload)
		if err != nil {
			break
		}
		group = append(group, scanned{p, r.Seq, location{id, int64(pos)}, n, r.Time})
		pos, next = pos+n, next+1
		if r.More {
			continue
		}
		ok, err := s.groupFilesOK(group)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		for _, g := range group {
			if err := s.ix.apply(g.p, g.seq, g.loc, g.at); err != nil {
				return 0, err
			}
			if c, ok := g.p.(copyupP); ok {
				s.copyups[c.File] = g.seq
			}
			s.jbytes += int64(g.size)
		}
		group, groupStart = nil, pos
	}
	return int64(groupStart), nil
}

func (s *Store) groupFilesOK(group []scanned) (bool, error) {
	for _, g := range group {
		if c, ok := g.p.(copyupP); ok {
			if good, err := s.versionOK(c); err != nil || !good {
				return false, err
			}
		}
	}
	return true, nil
}

// syncAdopted makes the version files that the replayed journal names and the directory entries of everything that
// Open found durable, so that a flush after Open
// covers state that an earlier process left behind.
func (s *Store) syncAdopted() error {
	for name := range s.copyups {
		f, err := s.disk.Open(s.versionPath(name))
		if err != nil {
			return err
		}
		err = s.syncVersion(f)
		_ = f.Close()
		if err != nil {
			return err
		}
	}
	shards, err := s.disk.ReadDir(s.path("data"))
	if err != nil {
		return err
	}
	dirs := []string{}
	for _, sh := range shards {
		dirs = append(dirs, s.path("data", sh.Name))
	}
	for _, d := range append(dirs, append(s.pathDirs(), s.path("data"), s.path("journal"), s.path("snapshot"))...) {
		if err := s.disk.SyncDir(d); err != nil {
			return err
		}
	}
	return nil
}
