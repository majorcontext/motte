package ctl

import (
	"context"
	"net"
	"time"
)

type hooks struct{ afterAccept, afterRead func() }

func (h *hooks) init() {
	if h.afterAccept == nil {
		h.afterAccept = func() {}
	}
	if h.afterRead == nil {
		h.afterRead = func() {}
	}
}

var past = time.Unix(1, 0)

func (s *Server) isPaused() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paused
}

func (s *Server) notifyLocked() {
	if s.changed != nil {
		close(s.changed)
	}
	s.changed = make(chan struct{})
}

// waitFor returns when done holds, which it checks under the lock after every state change, or when ctx ends.
func (s *Server) waitFor(ctx context.Context, waits *int, done func() bool) {
	for first := true; ; first = false {
		s.mu.Lock()
		if done() {
			s.mu.Unlock()
			return
		}
		if s.changed == nil {
			s.changed = make(chan struct{})
		}
		ch := s.changed
		if waits != nil && first {
			*waits++
		}
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

// register records the listener that Pause stops, and stops it at once when a Pause came first.
func (s *Server) register(l net.Listener) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a, ok := l.(interface{ SetDeadline(time.Time) error }); ok {
		s.acceptor = a
		if s.paused {
			s.stopAcceptLocked()
		}
	}
}

// stopAcceptLocked ends the accept by an expired deadline, and records whether the listener took it: a loop that goes on
// never parks, so nothing may wait for that.
func (s *Server) stopAcceptLocked() {
	s.stopping = s.acceptor != nil && s.acceptor.SetDeadline(past) == nil
}

// parked reports whether the accept loop goes on after its accept ended with an expired deadline. It waits while the
// server is paused, and leaves every deadline to Pause and Resume, which change them under the lock.
func (s *Server) parked(ctx context.Context) bool {
	s.mu.Lock()
	ch, paused := s.resume, s.paused
	if paused {
		s.parkedNow = true
		s.notifyLocked()
	}
	s.mu.Unlock()
	if !paused {
		return true
	}
	select {
	case <-ch:
		return true
	case <-ctx.Done():
		return false
	}
}

// Pause stops the server from accepting and ends every connection that waits for a request, by an expired read
// deadline. A request that was executing when Pause took the lock is finished and answered, and its connection then
// closes. A request that a handler reads after that point is not executed: its connection closes, and a client that
// cannot tell whether the request ran gets AnswerLost, as it does when any process ends. A connection that the
// listener holds and that nobody accepted stays queued, so a process that serves a duplicate of the listener answers
// it. No connection closes before the accept loop has stopped, so a client that dials after its connection closed
// reaches that queue: a request that is repeated on a new connection loses one connection to a pause at most. A listener
// that takes no deadline does not stop, and has no such rule. Park tells when the accept loop has stopped. Resume undoes
// Pause for what is still open.
func (s *Server) Pause() { _ = s.PauseContext(context.Background()) }

// PauseContext is Pause that stops its sweep of the connections when ctx ends. The server then stays paused, and Resume
// restores every connection, swept or not.
func (s *Server) PauseContext(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.paused {
		return nil
	}
	s.paused, s.resume = true, make(chan struct{})
	s.notifyLocked()
	s.stopAcceptLocked()
	for c := range s.conns {
		if err := ctx.Err(); err != nil {
			return err
		}
		_ = c.SetReadDeadline(past)
	}
	return nil
}

// Resume makes a paused server accept again.
func (s *Server) Resume() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.paused {
		return
	}
	s.paused, s.parkedNow = false, false
	if s.acceptor != nil {
		_ = s.acceptor.SetDeadline(time.Time{})
	}
	for c, deadline := range s.conns {
		_ = c.SetReadDeadline(deadline)
	}
	close(s.resume)
	s.notifyLocked()
}

// Park returns when the accept loop has parked or Serve has ended, or an error when ctx ends first. After it returns
// with Pause in effect, the loop accepts no more connections, so a connection that the listener still queues stays there.
func (s *Server) Park(ctx context.Context) error {
	s.waitFor(ctx, nil, s.parkedLocked)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.parkedLocked() {
		return ctx.Err()
	}
	return nil
}

// waitParked holds the close of a connection of a paused server until the accept loop has parked. The loop can be past
// the check of its deadline when Pause sets it, and then accepts one more connection, which gets no answer either. A
// client whose connection closed before that could lose its only retry to the same pause.
func (s *Server) waitParked(ctx context.Context) {
	s.waitFor(ctx, &s.closeWaits, func() bool { return !s.stopping || s.parkedLocked() })
}

func (s *Server) parkedLocked() bool { return !s.paused || !s.serving || s.parkedNow }

// Drain returns when no connection is open, or when ctx ends. After Pause it first waits until the accept loop has
// parked or has ended, so that a connection that the loop was accepting is registered before the count is read.
func (s *Server) Drain(ctx context.Context) {
	s.waitFor(ctx, &s.drainWaits, func() bool { return s.parkedLocked() && len(s.conns) == 0 })
}
