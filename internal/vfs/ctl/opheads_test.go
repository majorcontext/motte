package ctl

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/api"
)

type fakeOpHeads struct {
	reads int
	cur   api.OpHeads
	fail  error
	lost  error
	hold  chan struct{}
	held  map[string]chan struct{}
}

func (f *fakeOpHeads) OpHeads(context.Context) (api.OpHeads, error) {
	f.reads++
	if f.lost != nil {
		return api.OpHeads{}, f.lost
	}
	h := f.cur
	if g := f.hold; g != nil {
		f.hold = nil
		<-g
	}
	return h, nil
}

func (f *fakeOpHeads) SwapOpHeads(_ context.Context, _ int64, heads []string) (api.OpHeads, error) {
	if f.fail != nil {
		return api.OpHeads{}, f.fail
	}
	f.cur = api.OpHeads{Generation: f.cur.Generation + 1, Heads: heads}
	h := f.cur
	if g := f.held[heads[0]]; g != nil {
		<-g
	}
	return h, nil
}

func readHeads(c *opHeadsCache, s *fakeOpHeads, epoch uint64, plain bool) opHeadsAnswer {
	return c.serve(context.Background(), s, epoch, request{Op: "opheads", Cached: !plain}).(opHeadsAnswer)
}

func TestOpHeadsReadsWithinASecondTakeOneStoreCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opHeadsCache
		s := &fakeOpHeads{cur: api.OpHeads{Generation: 4, Heads: []string{"a"}}}
		readHeads(&c, s, 1, false)
		time.Sleep(100 * time.Millisecond)
		if got := readHeads(&c, s, 1, false); got.Gen != 4 || s.reads != 1 {
			t.Fatalf("second read = %v with %d store reads, want generation 4 and 1 read", got, s.reads)
		}
		time.Sleep(1100 * time.Millisecond)
		readHeads(&c, s, 1, false)
		if s.reads != 2 {
			t.Errorf("a read 1.1 s later made %d store reads in all, want 2", s.reads)
		}
	})
}

func TestOpHeadsPlainDropAndEpochReadTheStore(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opHeadsCache
		s := &fakeOpHeads{}
		readHeads(&c, s, 1, false)
		readHeads(&c, s, 1, true)
		if s.reads != 2 {
			t.Fatalf("a read that did not ask for a cached answer made %d store reads in all, want 2", s.reads)
		}
		c.drop()
		readHeads(&c, s, 1, false)
		if s.reads != 3 {
			t.Errorf("a read after a drop made %d store reads in all, want 3", s.reads)
		}
		readHeads(&c, s, 2, false)
		if s.reads != 4 {
			t.Errorf("a read under another epoch made %d store reads in all, want 4", s.reads)
		}
	})
}

func TestOpHeadsSwapKeepsOrDropsTheEntry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opHeadsCache
		s := &fakeOpHeads{}
		swap := func() any {
			return c.serve(context.Background(), s, 1, request{Op: "opheads", Heads: []string{"h"}})
		}
		swap()
		if got := readHeads(&c, s, 1, false); got.Gen != 1 || !slices.Equal(got.Heads, []string{"h"}) || s.reads != 0 {
			t.Fatalf("read after a swap = %v with %d store reads, want the swapped heads and none", got, s.reads)
		}
		s.fail = errors.New("lost")
		swap()
		readHeads(&c, s, 1, false)
		if s.reads != 1 {
			t.Errorf("a read after a failed swap made %d store reads, want 1", s.reads)
		}
	})
}

func TestOpHeadsReadAfterAnEventDoesNotJoinAnEarlierRead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opHeadsCache
		s := &fakeOpHeads{cur: api.OpHeads{Generation: 1, Heads: []string{"a"}}, hold: make(chan struct{})}
		first := s.hold
		go readHeads(&c, s, 1, false)
		synctest.Wait()
		s.cur = api.OpHeads{Generation: 2, Heads: []string{"b"}}
		c.drop()
		if got := readHeads(&c, s, 1, false); got.Gen != 2 || s.reads != 2 {
			t.Fatalf("read after a drop = %v with %d store reads, want generation 2 and 2 reads", got, s.reads)
		}
		close(first)
		synctest.Wait()
		if got := readHeads(&c, s, 1, false); got.Gen != 2 {
			t.Errorf("the earlier read left generation %d in the entry, want 2", got.Gen)
		}
	})
}

func TestOpHeadsLateSwapAnswersLeaveNoEntry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opHeadsCache
		late := make(chan struct{})
		s := &fakeOpHeads{held: map[string]chan struct{}{"a": late}}
		swap := func(h string) {
			c.serve(context.Background(), s, 1, request{Op: "opheads", Heads: []string{h}})
		}
		go swap("a")
		synctest.Wait()
		swap("b")
		close(late)
		synctest.Wait()
		if got := readHeads(&c, s, 1, false); got.Gen != 2 || s.reads != 1 {
			t.Fatalf("read after two swaps = %v with %d store reads, want the store state once", got, s.reads)
		}
		held := make(chan struct{})
		s.held["c"] = held
		go swap("c")
		synctest.Wait()
		c.drop()
		close(held)
		synctest.Wait()
		readHeads(&c, s, 1, false)
		if s.reads != 2 {
			t.Errorf("a swap that ended after a drop left an entry (%d store reads, want 2)", s.reads)
		}
	})
}

func TestOpHeadsPlainReadAfterATakeoverSeesTheStore(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opHeadsCache
		s := &fakeOpHeads{cur: api.OpHeads{Generation: 3, Heads: []string{"a"}}}
		readHeads(&c, s, 1, false)
		s.lost = errors.New("claim lost")
		time.Sleep(100 * time.Millisecond)
		if _, ok := c.serve(context.Background(), s, 1, request{Op: "opheads"}).(failure); !ok {
			t.Fatal("a plain read after a takeover that the daemon did not see was answered from the cache")
		}
		if s.reads != 2 {
			t.Errorf("store reads = %d, want 2", s.reads)
		}
	})
}

func TestOpHeadsCachedReadDoesNotJoinAReadOlderThanASecond(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var c opHeadsCache
		s := &fakeOpHeads{cur: api.OpHeads{Generation: 1, Heads: []string{"a"}}, hold: make(chan struct{})}
		first := s.hold
		go readHeads(&c, s, 1, false)
		synctest.Wait()
		s.cur = api.OpHeads{Generation: 2, Heads: []string{"b"}}
		time.Sleep(1100 * time.Millisecond)
		var got opHeadsAnswer
		go func() { got = readHeads(&c, s, 1, false) }()
		synctest.Wait()
		close(first)
		synctest.Wait()
		if got.Gen != 2 || s.reads != 2 {
			t.Fatalf("read after 1.1 s = %v with %d store reads, want generation 2 and 2 reads", got, s.reads)
		}
	})
}
