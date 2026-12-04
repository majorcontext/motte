package upperstore

// pending lists what the next flush must make durable.
type pending struct {
	files []string
	dirs  []string
	dirty bool
}

func (p *pending) addDir(d string) {
	for _, o := range p.dirs {
		if o == d {
			return
		}
	}
	p.dirs = append(p.dirs, d)
}

type capture struct {
	pending
	seg File
}

// commit appends the records of one operation, applies them, and arms the flush timer. The caller holds mu.
func (s *Store) commit(ps []payload) error {
	if err := s.failure(); err != nil {
		return err
	}
	seq, locs := s.ix.seq, make([]location, len(ps))
	for i, p := range ps {
		b := encodeRecord(seq+uint64(i)+1, i < len(ps)-1, p)
		if err := s.disk.Point(PointBeforeAppend); err != nil {
			return s.fail(err)
		}
		locs[i] = location{seg: s.seg.id, pos: s.seg.size}
		if _, err := s.seg.f.WriteAt(b, s.seg.size); err != nil {
			return s.fail(err)
		}
		s.seg.size += int64(len(b))
		if err := s.disk.Point(PointAfterAppend); err != nil {
			return s.fail(err)
		}
	}
	for i, p := range ps {
		if err := s.ix.apply(p, seq+uint64(i)+1, locs[i]); err != nil {
			return s.fail(err)
		}
	}
	s.pending.dirty = true
	if !s.timerSet && !s.closed {
		s.timerSet, s.timer = true, s.clk.AfterFunc(flushInterval, s.onTimer)
	}
	return nil
}

func (s *Store) onTimer() {
	s.mu.Lock()
	s.timerSet = false
	closed := s.closed
	s.mu.Unlock()
	if !closed {
		_ = s.Flush()
	}
}

// Flush makes every record that was answered before the call durable.
func (s *Store) Flush() error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	c := s.capture()
	s.mu.Unlock()
	return s.flushSteps(c)
}

func (s *Store) capture() capture {
	c := capture{pending: s.pending, seg: s.seg.f}
	s.pending = pending{}
	return c
}

// flushSteps runs the commit boundary: the version files and their directories, then the open segment.
func (s *Store) flushSteps(c capture) error {
	if err := s.failure(); err != nil {
		return err
	}
	for _, p := range c.files {
		if err := s.syncVersion(p); err != nil {
			return s.fail(err)
		}
	}
	for _, d := range c.dirs {
		if err := s.disk.Point(PointBeforeDirFsync); err != nil {
			return s.fail(err)
		}
		if err := s.disk.SyncDir(d); err != nil {
			return s.fail(err)
		}
	}
	if !c.dirty {
		return nil
	}
	if err := s.disk.Point(PointBeforeSegmentFsync); err != nil {
		return s.fail(err)
	}
	if err := c.seg.Sync(); err != nil {
		return s.fail(err)
	}
	return s.failIf(s.disk.Point(PointAfterSegmentFsync))
}

func (s *Store) failIf(err error) error {
	if err != nil {
		return s.fail(err)
	}
	return nil
}

func (s *Store) syncVersion(path string) error {
	if err := s.disk.Point(PointBeforeVersionFsync); err != nil {
		return err
	}
	f, err := s.disk.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return err
	}
	return s.disk.Point(PointAfterVersionFsync)
}

// rotate starts a new segment when the open one is full. It flushes the open segment whole first.
func (s *Store) rotate() error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seg.size < s.limit {
		return nil
	}
	if err := s.flushSteps(s.capture()); err != nil {
		return err
	}
	return s.failIf(s.newSegment(s.ix.seq + 1))
}

func (s *Store) newSegment(first uint64) error {
	f, err := s.disk.Create(s.path("journal", segmentName(first)))
	if err != nil {
		return err
	}
	if _, err := f.WriteAt(encodeSegHeader(first), 0); err != nil {
		return err
	}
	if err := s.disk.Point(PointBeforeSegmentFsync); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := s.disk.Point(PointBeforeDirFsync); err != nil {
		return err
	}
	if err := s.disk.SyncDir(s.path("journal")); err != nil {
		return err
	}
	s.useSegment(&segment{id: first, f: f, size: segHeader})
	return nil
}

func (s *Store) useSegment(g *segment) {
	s.seg = g
	s.segMu.Lock()
	s.files[g.id] = g.f
	s.segMu.Unlock()
}
