package servertest

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/tools/testcount"
)

type sharedTB struct {
	testing.TB
	mu       sync.Mutex
	cleanups []func()
}

func (s *sharedTB) Helper() {}

func (s *sharedTB) Cleanup(f func()) {
	s.mu.Lock()
	s.cleanups = append(s.cleanups, f)
	s.mu.Unlock()
}

func (s *sharedTB) TempDir() string {
	dir, err := os.MkdirTemp("", "server-shared-")
	if err != nil {
		s.Fatal(err)
	}
	s.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func (s *sharedTB) close() {
	s.mu.Lock()
	fns := s.cleanups
	s.cleanups = nil
	s.mu.Unlock()
	for i := len(fns) - 1; i >= 0; i-- {
		fns[i]()
	}
}

type sharedServer struct {
	once sync.Once
	ts   *testserver.Server
}

var (
	seq atomic.Uint64
	set sync.Map
)

// Share makes a backend that starts its server once for the whole run of the package and hands it to every caller.
// The first caller supplies the failure methods and the package must run through testcount.Run, which runs the
// cleanups after the last test. Callers keep to names of their own (Suffix, UniqueRepo).
func Share(start Backend) Backend {
	h := &sharedServer{}
	return func(t testing.TB) *testserver.Server {
		t.Helper()
		h.once.Do(func() {
			own := &sharedTB{TB: t}
			if !testcount.AtExit(own.close) {
				t.Fatal("the package does not run its tests through testcount.Run")
			}
			h.ts = start(own)
		})
		set.Store(h.ts, true)
		return h.ts
	}
}

// Suffix is "" for a server that one test owns, and a name part that no other test of the run uses for a shared one.
func Suffix(ts *testserver.Server) string {
	if _, ok := set.Load(ts); !ok {
		return ""
	}
	return fmt.Sprintf("-s%d", seq.Add(1))
}

// UniqueRepo names a repository that no other test of the run uses.
func UniqueRepo() string { return fmt.Sprintf("gh:acme/shared-%d", seq.Add(1)) }
