package upperstore

import (
	"time"
)

// pending says whether records wait for a flush.
type pending struct {
	dirty bool
	files []File
	dirs  []string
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
	seq, locs, recs, ats := s.ix.seq, make([]location, len(ps)), make([][]byte, len(ps)), make([]int64, len(ps))
	pins := make([]bool, len(ps))
	for i, p := range ps {
		ps[i], ats[i], pins[i] = unwrap(p)
		recs[i] = encodeTimed(seq+uint64(i)+1, i < len(ps)-1, ps[i], ats[i])
		if len(recs[i])-recHeader > maxPayload {
			return ErrTooBig
		}
	}
	for i, b := range recs {
		if err := s.disk.Point(PointBeforeAppend); err != nil {
			return s.fail(err)
		}
		locs[i] = location{seg: s.seg.id, pos: s.seg.size}
		if _, err := s.seg.f.WriteAt(b, s.seg.size); err != nil {
			return s.fail(err)
		}
		s.seg.size += int64(len(b))
		s.jbytes += int64(len(b))
		if err := s.disk.Point(PointAfterAppend); err != nil {
			return s.fail(err)
		}
	}
	for i, p := range ps {
		if err := s.ix.apply(p, seq+uint64(i)+1, locs[i], ats[i]); err != nil {
			return s.fail(err)
		}
		if c, ok := p.(createP); ok && pins[i] {
			s.ix.nodes[c.Unode].pins++
		}
		if c, ok := p.(copyupP); ok {
			s.copyups[c.File] = seq + uint64(i) + 1
		}
	}
	s.pending.dirty = true
	s.startCheckpoint()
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
	s.flushing.Store(true)
	s.pending = pending{}
	return c
}

// flushSteps makes the version files that the captured records name durable, and then the open segment. A record
// is never durable before the version file that it names.
func (s *Store) flushSteps(c capture) error {
	defer s.flushing.Store(false)
	if err := s.failure(); err != nil {
		return err
	}
	if err := s.syncVersions(c.files, c.dirs); err != nil {
		return s.fail(err)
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

// rotate starts a new segment when the open one is full. It flushes the open segment whole first.
func (s *Store) rotate() error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.seg.size < s.limit {
		return nil
	}
	return s.startSegment()
}

// startSegment flushes the open segment whole and starts the next one. The caller holds flushMu and mu.
func (s *Store) startSegment() error {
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
	registered := false
	defer func() {
		if !registered {
			f.Close()
		}
	}()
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
	registered = true
	return nil
}

func (s *Store) useSegment(g *segment) {
	s.seg = g
	s.segMu.Lock()
	s.files[g.id] = g.f
	s.segMu.Unlock()
}

const (
	retryMin = time.Second
	retryMax = time.Minute
)

// startCheckpoint starts one background checkpoint when the journal above the recovery snapshot passes a
// threshold. The caller holds mu. A checkpoint that ends with the journal still over a threshold starts the
// next one. Checkpoint records its own outcome. After a failure the next append over a threshold retries once the backoff has passed on the
// injected clock: 1 second, doubled for each failure up to 1 minute.
func (s *Store) startCheckpoint() {
	if s.auto || s.closed || (int(s.ix.seq-s.rec.c) < s.ckRecords && s.jbytes < s.ckBytes) || s.clk.Now().Before(s.retryAt) {
		return
	}
	s.auto = true
	s.bg.Add(1)
	go func() {
		defer s.bg.Done()
		_ = s.Checkpoint()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.auto = false
		s.startCheckpoint()
	}()
}

// retryDelay is the wait after n failures in a row.
func retryDelay(n int) time.Duration { return min(retryMin<<min(n, 6), retryMax) }
