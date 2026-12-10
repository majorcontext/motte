// Motte patch. This file is not part of upstream go-fuse.

//go:build amd64 || arm64

package fuse

import (
	"testing"
	"time"
)

func abortServer() *Server {
	rc := &resumeCtl{}
	rc.cond = nil
	return &Server{resume: rc}
}

func TestConfirmAbortAcceptsADisconnectThatShowsLate(t *testing.T) {
	ms := abortServer()
	polls := 0
	ok := ms.confirmAbort(func(*Server) bool { polls++; return polls == 4 }, func(time.Duration) {})
	if !ok || polls != 4 {
		t.Fatalf("ok=%v after %d polls", ok, polls)
	}
}

func TestConfirmAbortAcceptsADisconnectTheReaderRecorded(t *testing.T) {
	ms := abortServer()
	n := 0
	ok := ms.confirmAbort(func(*Server) bool { return false }, func(time.Duration) {
		n++
		if n == 2 {
			ms.resume.mu.Lock()
			ms.resume.state = rsDead
			ms.resume.mu.Unlock()
		}
	})
	if !ok {
		t.Fatal("a clean end recorded by the reader was not accepted")
	}
}

func TestConfirmAbortRefusesALostReply(t *testing.T) {
	ms := abortServer()
	polls := 0
	if ms.confirmAbort(func(*Server) bool { polls++; return false }, func(time.Duration) {}) || polls != abortPolls {
		t.Fatalf("polls=%d", polls)
	}
}
