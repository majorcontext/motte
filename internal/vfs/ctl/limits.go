package ctl

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"
)

const (
	maxConnections  = 64
	maxLineMemory   = 256 << 20
	lineTimeout     = 30 * time.Second
	readBufferBytes = 4096
)

type lineBudget struct {
	limit int64
	used  atomic.Int64
}

var unfinishedLines = lineBudget{limit: maxLineMemory}
var errLineMemory = errors.New("ctl: unfinished request lines exceed the memory limit")

func (b *lineBudget) take(n int64) bool {
	for {
		old := b.used.Load()
		if n > b.limit-old {
			return false
		}
		if b.used.CompareAndSwap(old, old+n) {
			return true
		}
	}
}

func readLine(r *bufio.Reader, max int) ([]byte, bool, error) {
	return readBoundedLine(r, max, &unfinishedLines)
}

func readBoundedLine(r *bufio.Reader, limit int, budget *lineBudget) (line []byte, tooLong bool, err error) {
	defer func() { budget.used.Add(-int64(cap(line))) }()
	for {
		chunk, readErr := r.ReadSlice('\n')
		if !tooLong {
			if len(line)+len(chunk) > limit+1 {
				budget.used.Add(-int64(cap(line)))
				tooLong, line = true, nil
			} else {
				if n := len(line) + len(chunk); n > cap(line) {
					size := min(limit+1, max(n, 2*cap(line)))
					if !budget.take(int64(size)) {
						return line, false, errLineMemory
					}
					next := make([]byte, len(line), size)
					copy(next, line)
					budget.used.Add(-int64(cap(line)))
					line = next
				}
				line = append(line, chunk...)
			}
		}
		switch {
		case errors.Is(readErr, bufio.ErrBufferFull):
			continue
		case readErr == io.EOF && (len(line) > 0 || tooLong):
			return line, tooLong, nil
		case readErr != nil:
			return line, false, readErr
		}
		if n := len(line); n > 0 && line[n-1] == '\n' {
			line = line[:n-1]
		}
		return line, tooLong, nil
	}
}

func (s *Server) lineDeadline(c net.Conn, deadline time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conns[c] = deadline
	if !s.paused {
		_ = c.SetReadDeadline(deadline)
	}
}

func (s *Server) acceptStopped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paused && s.stopping
}

func (s *Server) waitRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		s.mu.Lock()
		if s.paused && s.stopping {
			s.mu.Unlock()
			return true
		}
		if s.changed == nil {
			s.changed = make(chan struct{})
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		case <-changed:
		}
	}
}
