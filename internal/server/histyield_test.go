package server

import (
	"errors"
	"testing"
)

type stubObjects struct {
	objects
	free bool
}

func (s *stubObjects) TryReserve(int64) (func(), bool) { return func() {}, s.free }

func TestAPageThatNeedsMoreMemoryStopsItsWarmUpBeforeItFailsForMemory(t *testing.T) {
	t.Parallel()
	rows := 1
	stub := &stubObjects{}
	m := &histMem{s: &Server{objects: stub}, rows: &rows, held: historyBase, cap: historyBase + 64<<20}
	if err := m.check(1 << 20); !errors.Is(err, errPageMemory) {
		t.Fatalf("a page with no warm-up and no memory: %v, want errPageMemory", err)
	}
	stopped := 0
	m.yield = func() { stopped++; stub.free = true }
	if err := m.check(1 << 20); err != nil {
		t.Fatalf("a page whose warm-up gives its memory back: %v", err)
	}
	if stopped != 1 || m.yield != nil {
		t.Errorf("the warm-up was stopped %d times and still set: %v, want once and cleared", stopped, m.yield != nil)
	}
	m.held, stub.free = historyBase, false
	m.yield = func() { stopped++ }
	if err := m.check(1 << 20); !errors.Is(err, errPageMemory) {
		t.Errorf("a page that has no memory even without its warm-up: %v, want errPageMemory", err)
	}
}
