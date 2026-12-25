package ctl

var StageWith = stageWith

func (s *Server) SetHooks(afterAccept, afterRead func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hooks.afterAccept, s.hooks.afterRead = afterAccept, afterRead
}

func (s *Server) Registered() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acceptor != nil
}

func (s *Server) DrainWaits() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.drainWaits
}

func (s *Server) CloseWaits() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeWaits
}
