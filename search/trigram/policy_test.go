package trigram_test

import (
	"context"
	"errors"
	"testing"

	"github.com/majorcontext/motte/internal/bucket/mem"
	"github.com/majorcontext/motte/mtsx"
	"github.com/majorcontext/motte/search/trigram"
)

func TestCheckMergesOnlyManyDeltasAndPublishesOnlyWhatAReaderTakes(t *testing.T) {
	t.Parallel()
	layer := func(size int64, names int) trigram.Layer {
		return trigram.Layer{ID: mtsx.Identity{Size: size}, Names: names}
	}
	of := func(ls ...trigram.Layer) trigram.State { return trigram.State{Generation: 1, Layers: ls} }
	nine := []trigram.Layer{layer(1000, 0)}
	for range 9 {
		nine = append(nine, layer(1, 1))
	}
	lim := trigram.Limits{}
	for name, c := range map[string]struct {
		st   trigram.State
		want trigram.Action
	}{
		"no layers":                         {of(), trigram.Rebuild},
		"a base":                            {of(layer(1000, 0)), trigram.Publish},
		"one delta of an eighth":            {of(layer(1000, 0), layer(200, 5)), trigram.Publish},
		"two deltas of an eighth":           {of(layer(1000, 0), layer(100, 5), layer(25, 5)), trigram.Merge},
		"one delta over half":               {of(layer(1000, 0), layer(501, 5)), trigram.Rebuild},
		"eight small deltas":                {of(append(nine[:1:1], nine[1:9]...)...), trigram.Merge},
		"nine small deltas":                 {of(nine...), trigram.Merge},
		"one delta that hides past the cap": {of(layer(1000, 0), layer(1, trigram.MaxHidden+1)), trigram.Rebuild},
	} {
		got := lim.Check(c.st)
		if got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
		if got == trigram.Publish {
			if _, err := (&trigram.Index{Store: mem.New()}).CandidatesOf(context.Background(), c.st, nil); errors.Is(err, mtsx.ErrCorrupt) {
				t.Errorf("%s: a reader refuses a state that Check publishes", name)
			}
		}
	}
}

func TestWriteCountsEveryDistinctPath(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(map[string]string{"a": "alpha", "c": "gamma"})
	files, err := src.Files(context.Background(), tree)
	if err != nil {
		t.Fatal(err)
	}
	b := trigram.Builder{Store: mem.New(), Blobs: src, Scratch: func() mtsx.Scratch { return &mtsx.MemScratch{} }}
	l, err := b.Write(context.Background(), "k", tree, files, []string{"b", "c", "d"})
	if err != nil {
		t.Fatal(err)
	}
	if l.Names != 4 {
		t.Fatalf("names %d, want 4 (a, b, c, d)", l.Names)
	}
}
