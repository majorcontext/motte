package pubtest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/mtsx"
	"github.com/majorcontext/motte/internal/search/trigram"
)

type Retired interface {
	Retired() []string
}

type New func(t *testing.T, clk *quartz.Mock) (trigram.Publisher, Retired)

func Run(t *testing.T, newPublisher New) {
	t.Helper()
	ctx := context.Background()
	layer := func(key string) trigram.Layer {
		return trigram.Layer{Key: key, Names: len(key), ID: mtsx.Identity{Root: [20]byte{1, byte(len(key)), 255}, Size: int64(len(key)) << 33, Checksum: 0xfedcba98}}
	}
	state := func(tree string, keys ...string) trigram.State {
		s := trigram.State{RefGen: 7, Tree: tree}
		for _, k := range keys {
			s.Layers = append(s.Layers, layer(k))
		}
		return s
	}
	t.Run("swap", func(t *testing.T) {
		t.Parallel()
		clk := quartz.NewMock(t)
		later := clk.Now().Add(time.Minute)
		p, r := newPublisher(t, clk)
		if s, err := p.Load(ctx, "main"); err != nil || s.Generation != 0 || len(s.Layers) != 0 {
			t.Fatalf("an empty ref: %+v %v", s, err)
		}
		if err := p.Retire(ctx, []string{"search/a", "search/b"}); err != nil {
			t.Fatal(err)
		}
		if err := p.Swap(ctx, "main", 0, state("t1", "search/a"), nil, later); err != nil {
			t.Fatal(err)
		}
		s, err := p.Load(ctx, "main")
		if err != nil || s.Generation != 1 || s.Tree != "t1" || s.RefGen != 7 || !slices.Equal(s.Layers, state("t1", "search/a").Layers) {
			t.Fatalf("after the swap: %+v %v", s, err)
		}
		if got := r.Retired(); !slices.Equal(got, []string{"search/b"}) {
			t.Errorf("retired after a swap that names search/a: %v", got)
		}
		if err := p.Swap(ctx, "main", 1, state("t2", "search/c"), []string{"search/a"}, later); err != nil {
			t.Fatal(err)
		}
		if got := r.Retired(); !slices.Equal(got, []string{"search/a", "search/b"}) {
			t.Errorf("retired after a swap that frees search/a: %v", got)
		}
		if err := p.Swap(ctx, "main", 2, state("t3", "search/c", "search/d"), []string{"search/d", "search/e"}, later); err != nil {
			t.Fatal(err)
		}
		if got := r.Retired(); !slices.Equal(got, []string{"search/a", "search/b", "search/e"}) {
			t.Errorf("retired after a swap that names and frees search/d: %v", got)
		}
		if s, _ := p.Load(ctx, "other"); s.Generation != 0 {
			t.Errorf("another ref: %+v", s)
		}
		if err := p.Swap(ctx, "other", 0, state("t9"), nil, later); err != nil {
			t.Errorf("the first swap of another ref: %v", err)
		}
	})
	t.Run("refused", func(t *testing.T) {
		t.Parallel()
		clk := quartz.NewMock(t)
		later := clk.Now().Add(time.Minute)
		p, r := newPublisher(t, clk)
		if err := p.Swap(ctx, "main", 0, state("t1", "search/a"), nil, later); err != nil {
			t.Fatal(err)
		}
		if err := p.Swap(ctx, "main", 0, state("t2", "search/b"), []string{"search/a"}, later); !errors.Is(err, trigram.ErrConflict) {
			t.Errorf("a stale generation: %v", err)
		}
		clk.Advance(time.Minute + time.Second).MustWait(ctx)
		if err := p.Swap(ctx, "main", 1, state("t2", "search/b"), []string{"search/a"}, later); !errors.Is(err, trigram.ErrDeadline) {
			t.Errorf("a swap after its deadline: %v", err)
		}
		if s, _ := p.Load(ctx, "main"); s.Generation != 1 || s.Tree != "t1" {
			t.Errorf("a refused swap changed the state: %+v", s)
		}
		if got := r.Retired(); len(got) != 0 {
			t.Errorf("a refused swap retired %v", got)
		}
	})
}
