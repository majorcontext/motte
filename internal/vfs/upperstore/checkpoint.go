package upperstore

import (
	"bytes"
	"cmp"
	"errors"
	"hash/crc32"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"time"
)

// recovery names the snapshot that replay starts from and the version files that it names.
type recovery struct {
	c     uint64
	names map[string]bool
}

type job struct {
	unode uint64
	b     backing
}

// checkpoint is the state that Checkpoint takes under the index lock.
type checkpoint struct {
	c         uint64
	bytes     int64
	jobs      []job
	snap      *index
	compacted map[uint64]bool
	crcs      map[uint64]uint32
	data      []byte
	names     map[string]bool
}

const compactChunk = 1 << 20

// Checkpoint compacts the journal: it writes a version file for each node that has extents at the current
// sequence, writes a snapshot of the index, and then deletes what the snapshot makes redundant. Only one
// checkpoint runs at a time; a call that arrives during one waits for it.
func (s *Store) Checkpoint() error {
	s.ckpt <- struct{}{}
	defer func() { <-s.ckpt }()
	err := s.checkpoint()
	s.record(err)
	return err
}

// record keeps the outcome of a checkpoint for Health and the backoff. It runs before the checkpoint lock is
// released, so an older outcome never lands after a newer one.
func (s *Store) record(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case err == nil:
		s.bgErr, s.bgFails, s.retryAt = nil, 0, time.Time{}
	case !errors.Is(err, ErrClosed):
		s.bgErr = err
		s.retryAt = s.clk.Now().Add(retryDelay(s.bgFails))
		s.bgFails++
	}
}

func (s *Store) checkpoint() error {
	cp, err := s.captureCheckpoint()
	if err != nil || cp == nil {
		return err
	}
	if err := s.disk.Point(PointAfterCapture); err != nil {
		return err
	}
	for _, step := range []func(*checkpoint) error{s.writeCompacted, s.encode, s.writeSnapshot, s.publish, s.cleanup} {
		if err := step(cp); err != nil {
			return err
		}
	}
	return nil
}

// captureCheckpoint takes the checkpoint in one step under the index lock: it flushes and closes the open segment at
// the cutoff, starts the next one, and copies the index.
func (s *Store) captureCheckpoint() (*checkpoint, error) {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	if err := s.failure(); err != nil {
		return nil, err
	}
	c := s.ix.seq
	if c == s.rec.c {
		return nil, nil
	}
	if s.seg.size > segHeader {
		if err := s.startSegment(); err != nil {
			return nil, err
		}
	}
	cp := &checkpoint{c: c, bytes: s.jbytes, compacted: map[uint64]bool{}, snap: &index{nodes: make(map[uint64]*node, len(s.ix.nodes)), next: s.ix.next}}
	for unode, n := range s.ix.nodes {
		cp.snap.nodes[unode] = n.copyOf()
		if len(n.ext) > 0 {
			cp.jobs = append(cp.jobs, job{unode, n.backing()})
			cp.compacted[unode] = true
			n.cut = infinity
		}
	}
	return cp, nil
}

// encode sorts and encodes the copy of the index outside the index lock.
func (cp *checkpoint) encodeData() {
	cp.data = cp.snap.encodeSnapshot(cp.c, cp.crcs)
	cp.names = map[string]bool{}
	for _, n := range cp.snap.nodes {
		if n.detached {
			continue
		}
		if cp.compacted[n.unode] {
			cp.names[versionName(n.unode, cp.c)] = true
		} else if n.version != "" {
			cp.names[n.version] = true
		}
	}
}

func (s *Store) encode(cp *checkpoint) error {
	if err := s.disk.Point(PointBeforeEncode); err != nil {
		return err
	}
	cp.encodeData()
	return nil
}

// writeCompacted writes the version file <unode>.<c> of each job and makes the files and their directories
// durable.
func (s *Store) writeCompacted(cp *checkpoint) error {
	slices.SortFunc(cp.jobs, func(a, b job) int { return cmp.Compare(a.unode, b.unode) })
	cp.crcs = map[uint64]uint32{}
	es, err := s.disk.ReadDir(s.path("snapshot"))
	if err != nil {
		return err
	}
	named := slices.ContainsFunc(es, func(e Entry) bool { return e.Name == snapshotName(cp.c) })
	shards := map[string]bool{}
	for _, j := range cp.jobs {
		name := versionName(j.unode, cp.c)
		shard := s.path("data", name[:2])
		if err := s.disk.Mkdir(shard); err != nil && !isExist(err) {
			return err
		}
		shards[shard] = true
		crc, err := s.writeVersion(s.versionPath(name), j.b, named)
		if err != nil {
			return err
		}
		cp.crcs[j.unode] = crc
	}
	for _, d := range append(slices.Sorted(maps.Keys(shards)), s.path("data")) {
		if err := s.disk.Point(PointBeforeDirFsync); err != nil {
			return err
		}
		if err := s.disk.SyncDir(d); err != nil {
			return err
		}
	}
	return nil
}

var errVersionDiffers = errors.New("upperstore: a version file that a snapshot names holds other bytes")

// writeVersion makes the version file at path hold the logical content of b, flushed, and returns its crc32c.
// A file that is already there and holds that content is kept. One that holds other bytes is the leftover of
// an earlier attempt: it is replaced when no snapshot on disk names it, and otherwise the call fails and
// leaves it, because a flush that stops inside a rewrite would leave bytes that a snapshot trusts.
func (s *Store) writeVersion(path string, b backing, named bool) (uint32, error) {
	f, err := s.disk.Open(path)
	if err == nil {
		same, crc, err := s.sameContent(f, b)
		if err == nil && same {
			defer f.Close()
			return crc, s.syncVersion(f)
		}
		f.Close()
		if err != nil {
			return 0, err
		}
		if named {
			return 0, errVersionDiffers
		}
		if err := s.disk.Remove(path); err != nil {
			return 0, err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	f, err = s.disk.Create(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var crc uint32
	for off := int64(0); off < b.size; off += compactChunk {
		buf, err := s.readBacking(b, off, compactChunk)
		if err != nil {
			return 0, err
		}
		if _, err := f.WriteAt(buf, off); err != nil {
			return 0, err
		}
		crc = crc32.Update(crc, castagnoli, buf)
	}
	return crc, s.syncVersion(f)
}

// sameContent reports whether f holds the content of b, and returns its crc32c.
func (s *Store) sameContent(f File, b backing) (bool, uint32, error) {
	if n, err := f.Size(); err != nil || n != b.size {
		return false, 0, err
	}
	var crc uint32
	have := make([]byte, compactChunk)
	for off := int64(0); off < b.size; off += compactChunk {
		want, err := s.readBacking(b, off, compactChunk)
		if err != nil {
			return false, 0, err
		}
		if err := readFull(f, have[:len(want)], off); err != nil {
			return false, 0, err
		}
		if !bytes.Equal(want, have[:len(want)]) {
			return false, 0, nil
		}
		crc = crc32.Update(crc, castagnoli, want)
	}
	return true, crc, nil
}

func (s *Store) syncVersion(f File) error {
	if err := s.disk.Point(PointBeforeVersionFsync); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return s.disk.Point(PointAfterVersionFsync)
}

// writeSnapshot writes snapshot/<c>.idx, makes it durable and reads it back to check it.
func (s *Store) writeSnapshot(cp *checkpoint) error {
	tmp, final := s.path("snapshot", snapshotName(cp.c)+".tmp"), s.path("snapshot", snapshotName(cp.c))
	if err := s.disk.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	f, err := s.disk.Create(tmp)
	if err != nil {
		return err
	}
	_, werr := f.WriteAt(cp.data, 0)
	serr := f.Sync()
	f.Close()
	if err := errors.Join(werr, serr); err != nil {
		return err
	}
	for _, step := range []func() error{
		func() error { return s.disk.Point(PointBeforeSnapshotRename) },
		func() error { return s.disk.Rename(tmp, final) },
		func() error { return s.disk.Point(PointAfterSnapshotRename) },
		func() error { return s.disk.Point(PointBeforeDirFsync) },
		func() error { return s.disk.SyncDir(s.path("snapshot")) },
		func() error { return s.disk.Point(PointBeforeSnapshotCheck) },
	} {
		if err := step(); err != nil {
			return err
		}
	}
	b, err := s.readFile(final)
	if err != nil {
		return err
	}
	if !snapshotOK(b) {
		return errBadSnapshot
	}
	return nil
}

// publish makes the checkpoint the recovery state and swaps the backing of each compacted node to its new
// version file plus the extents above the cutoff, in one critical section.
func (s *Store) publish(cp *checkpoint) error {
	if err := s.disk.Point(PointBeforeSwap); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rec = recovery{c: cp.c, names: cp.names}
	s.jbytes -= cp.bytes
	for _, j := range cp.jobs {
		n := s.ix.nodes[j.unode]
		if n == nil {
			continue
		}
		n.version, n.versionSize, n.versionCRC, n.floor = versionName(j.unode, cp.c), j.b.size, cp.crcs[j.unode], n.cut
		n.cut = infinity
		n.ext = n.ext.above(cp.c)
	}
	return nil
}

// cleanup deletes the old snapshots, then the segments at or below the cutoff, then the version files that
// nothing holds. It is the only code besides replay that deletes a version file or a segment.
func (s *Store) cleanup(cp *checkpoint) error {
	if err := s.removeOldSnapshots(cp.c); err != nil {
		return err
	}
	if err := s.removeOldSegments(cp.c); err != nil {
		return err
	}
	paths, err := s.sweepLive(cp.c)
	if err != nil {
		return err
	}
	if err := s.deleteFiles(paths, PointBeforeVersionDelete); err != nil {
		return err
	}
	return s.disk.Point(PointAfterCleanup)
}

// sweepLive deletes the version files that nothing holds, under the index lock, so that no copy-up is in
// flight. A file is held by the live index, by the recovery snapshot, by a copyup record above c or by a reader.
func (s *Store) sweepLive(c uint64) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, seq := range s.copyups {
		if seq <= c {
			delete(s.copyups, name)
		}
	}
	held := maps.Clone(s.rec.names)
	for _, n := range s.ix.nodes {
		held[n.version] = true
	}
	return s.sweepVersions(func(name string) bool { return held[name] || s.copyups[name] != 0 })
}

func (s *Store) removeOldSnapshots(c uint64) error {
	es, err := s.disk.ReadDir(s.path("snapshot"))
	if err != nil {
		return err
	}
	var paths []string
	for _, e := range es {
		if e.Name != snapshotName(c) {
			paths = append(paths, s.path("snapshot", e.Name))
		}
	}
	return s.deleteFiles(paths, PointBeforeOldSnapshotDelete)
}

func (s *Store) removeOldSegments(c uint64) error {
	segs, err := s.listSegments()
	if err != nil {
		return err
	}
	s.mu.Lock()
	held := map[uint64]bool{s.seg.id: true}
	for _, n := range s.ix.nodes {
		for _, x := range n.ext {
			held[x.seg] = true
		}
	}
	var paths []string
	for i, sn := range segs {
		if i+1 < len(segs) && segs[i+1].first <= c+1 && !held[sn.first] && s.refs.retire(segmentKey(sn.first)) {
			paths = append(paths, s.keyPath(segmentKey(sn.first)))
		}
	}
	s.mu.Unlock()
	return s.deleteFiles(paths, PointBeforeOldSegmentDelete)
}

// sweepVersions lists the files of data that held does not name and no reader uses. The caller holds mu, so no
// copy-up has a file that its record does not name yet.
func (s *Store) sweepVersions(held func(name string) bool) ([]string, error) {
	shards, err := s.disk.ReadDir(s.path("data"))
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, sh := range shards {
		es, err := s.disk.ReadDir(s.path("data", sh.Name))
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			if !held(e.Name) && s.refs.retire(versionKey(e.Name)) {
				paths = append(paths, s.path("data", sh.Name, e.Name))
			}
		}
	}
	return paths, nil
}

// keyPath is the path of a version file or a segment. A segment is closed for reads first.
func (s *Store) keyPath(k refKey) string {
	if !k.seg {
		return s.versionPath(k.name)
	}
	s.segMu.Lock()
	defer s.segMu.Unlock()
	if f, ok := s.files[k.id]; ok {
		f.Close()
		delete(s.files, k.id)
	}
	return s.path("journal", segmentName(k.id))
}

// deleteFiles is the one path that deletes a version file, a segment or a snapshot, for the cleanup of a
// checkpoint and for the last reader of a retired file alike. A file that is already gone counts as deleted,
// and each directory that it touched is flushed before the call returns. point names the fault point before
// each deletion; the empty name has none.
func (s *Store) deleteFiles(paths []string, point string) error {
	var dirs []string
	for _, p := range paths {
		if point != "" {
			if err := s.disk.Point(point); err != nil {
				return err
			}
		}
		s.delMu.Lock()
		err := s.disk.Remove(p)
		s.delMu.Unlock()
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if d := filepath.Dir(p); !slices.Contains(dirs, d) {
			dirs = append(dirs, d)
		}
	}
	s.delMu.Lock()
	defer s.delMu.Unlock()
	for _, d := range dirs {
		if err := s.disk.SyncDir(d); err != nil {
			return err
		}
	}
	return nil
}

// release drops the references of a read and deletes the files that a checkpoint retired meanwhile.
func (s *Store) release(keys []refKey) {
	var paths []string
	for _, k := range s.refs.release(keys) {
		paths = append(paths, s.keyPath(k))
	}
	// A file that stays is deleted by the next checkpoint or by the next replay.
	_ = s.deleteFiles(paths, "")
}
