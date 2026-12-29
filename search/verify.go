package search

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/coder/quartz"
	"go.majorcontext.com/motte/internal/clock"
)

const verifyBatch = 256

var errStop = errors.New("search: stop")

func Verify(ctx context.Context, src Blobs, c quartz.Clock, s Stream, q *Query, deadline time.Time) (Result, error) {
	defer s.Close()
	c = clock.Or(c)
	col := q.collect()
	late := func() bool {
		return errors.Is(ctx.Err(), context.DeadlineExceeded) || (!deadline.IsZero() && !c.Now().Before(deadline))
	}
	last := q.after
	for !col.done() {
		if late() {
			col.deadline()
			break
		}
		window, err := s.Next(ctx)
		if errors.Is(err, context.DeadlineExceeded) || err == nil && len(window) == 0 && late() {
			col.deadline()
			break
		}
		if err != nil {
			return Result{}, err
		}
		if len(window) == 0 {
			break
		}
		if err := checkWindow(window); err != nil {
			return Result{}, err
		}
		for lo := 0; lo < len(window) && !col.done(); lo += verifyBatch {
			part := window[lo:min(lo+verifyBatch, len(window))]
			for _, cd := range part {
				if cd.Path <= last {
					return Result{}, fmt.Errorf("search: candidate %q after %q", cd.Path, last)
				}
				if len(cd.Path) > MaxPathBytes {
					return Result{}, fmt.Errorf("search: candidate path of %d bytes, want at most %d", len(cd.Path), MaxPathBytes)
				}
				last = cd.Path
			}
			if err := verifyPart(ctx, src, part, q, col, late); errors.Is(err, context.DeadlineExceeded) {
				col.deadline()
			} else if err != nil {
				return Result{}, err
			}
		}
	}
	return col.result(), nil
}

func verifyPart(ctx context.Context, src Blobs, part []Candidate, q *Query, col *collector, late func() bool) error {
	halt := func() bool { return ctx.Err() != nil || late() }
	// halted ends the part with the candidate at work unsettled.
	halted := func() error {
		if late() {
			col.deadline()
			return nil
		}
		return ctx.Err()
	}
	var ids []string
	var idx []int
	next := 0
	settle := func(upto int) (bool, error) {
		for ; next < upto && !col.done(); next++ {
			if halt() {
				return false, halted()
			}
			cd := part[next]
			if q.Wants(cd.Path) {
				if cd.Unsearched || cd.Size > MaxFileBytes {
					col.skip()
				}
				col.res.Verified++
			}
			col.res.Last = cd.Path
		}
		return !col.done(), nil
	}
	for i, cd := range part {
		if halt() {
			return halted()
		}
		if q.Wants(cd.Path) && !cd.Unsearched && cd.Size <= MaxFileBytes {
			ids = append(ids, cd.Blob)
			idx = append(idx, i)
		}
	}
	if halt() {
		return halted()
	}
	if len(ids) == 0 {
		_, err := settle(len(part))
		return err
	}
	want := 0
	err := src.Blobs(ctx, ids, func(i int, data []byte) error {
		if i != want || i >= len(ids) {
			return fmt.Errorf("search: blob %d delivered, want %d", i, want)
		}
		want++
		k := idx[i]
		if ok, err := settle(k); !ok {
			return cmp.Or(err, errStop)
		}
		if halt() {
			return cmp.Or(halted(), errStop)
		}
		cd := part[k]
		settled, st := true, &stopper{stop: halt}
		if !Searched(data) {
			col.skip()
		} else if f, ok := q.match(cd.Path, cd.Blob, data, st); st.stopped {
			return cmp.Or(halted(), errStop)
		} else if ok {
			settled = col.add(f)
		}
		col.res.Verified++
		if settled {
			col.res.Last = cd.Path
		}
		next = k + 1
		if col.done() {
			return errStop
		}
		return nil
	})
	if errors.Is(err, errStop) {
		return nil
	}
	if err != nil {
		return err
	}
	if want != len(ids) {
		return fmt.Errorf("search: %d of %d blobs delivered", want, len(ids))
	}
	_, err = settle(len(part))
	return err
}

type merged struct {
	in   []Stream
	bufs [][]Candidate
	done []bool
	out  []Candidate
}

func Merge(streams ...Stream) Stream {
	return &merged{in: streams, bufs: make([][]Candidate, len(streams)), done: make([]bool, len(streams))}
}

func checkWindow(w []Candidate) error {
	n := 0
	for _, c := range w {
		n += WindowCost(c)
	}
	if len(w) > WindowFiles || n > WindowBytes {
		return fmt.Errorf("search: window of %d files and %d bytes", len(w), n)
	}
	return nil
}

func (m *merged) Close() {
	for _, s := range m.in {
		s.Close()
	}
	m.in, m.bufs, m.done, m.out = nil, nil, nil, nil
}

func (m *merged) Next(ctx context.Context) ([]Candidate, error) {
	out := m.out[:0]
	defer func() { m.out = out }()
	size := 0
	for len(out) < WindowFiles {
		best := -1
		for i := range m.in {
			if len(m.bufs[i]) == 0 && !m.done[i] {
				b, err := m.in[i].Next(ctx)
				if err == nil {
					err = checkWindow(b)
				}
				if err != nil {
					return nil, err
				}
				m.bufs[i], m.done[i] = b, len(b) == 0
			}
			if len(m.bufs[i]) > 0 && (best < 0 || m.bufs[i][0].Path < m.bufs[best][0].Path) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		cd := m.bufs[best][0]
		if size+WindowCost(cd) > WindowBytes {
			if len(out) == 0 {
				return nil, fmt.Errorf("search: candidate %q passes the window bound", cd.Path)
			}
			break
		}
		size += WindowCost(cd)
		for i := range m.in {
			if len(m.bufs[i]) > 0 && m.bufs[i][0].Path == cd.Path {
				m.bufs[i] = m.bufs[i][1:]
			}
		}
		out = append(out, cd)
	}
	return out, nil
}
