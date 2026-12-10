package server_test

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/tools/testcount"
)

// sharedTB owns a server that tests share for the whole run of the package. It takes the failure methods from the
// test that asked first and runs its cleanups after the last test.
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
	sharedRepoSeq atomic.Uint64
	sharedSet     sync.Map
)

// shareOf makes a backend that starts its server once and hands it to every caller, so that the callers run in
// names of their own (env.nameOf).
func shareOf(start backend) backend {
	h := &sharedServer{}
	return func(t testing.TB) *testserver.Server {
		t.Helper()
		ts := h.get(t, start)
		sharedSet.Store(ts, true)
		return ts
	}
}

var (
	sharedSQLiteBackend   = shareOf(sqliteBackend)
	sharedPostgresBackend = shareOf(postgresBackend)
	sharedD1Backend       = shareOf(d1Backend)
	sharedMemBackend      = shareOf(memBackend)
	sharedEvery           = []namedBackend{{"sqlite", sharedSQLiteBackend}, {"postgres", sharedPostgresBackend}, {"d1", sharedD1Backend}, {"mem", sharedMemBackend}}
)

func (s *sharedServer) get(t testing.TB, start backend) *testserver.Server {
	t.Helper()
	s.once.Do(func() {
		own := &sharedTB{TB: t}
		if !testcount.AtExit(own.close) {
			t.Fatal("the package does not run its tests through testcount.Run")
		}
		s.ts = start(own)
	})
	return s.ts
}

// uniqueRepo names a repository that no other test of the run uses, so that tests share a server and still do not
// see each other's refs, objects or lands.
func uniqueRepo() string { return fmt.Sprintf("gh:acme/shared-%d", sharedRepoSeq.Add(1)) }
