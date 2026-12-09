package npack_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/npack"
)

func TestTheGraphListsEachCommitThatItOmits(t *testing.T) {
	t.Parallel()
	id := func(o obj) gitpack.SHA { return gitpack.Hash(o.kind, o.body) }
	tree := gitpack.Hash(gitpack.Tree, nil).String()
	r := commit(1)
	z := obj{gitpack.Commit, append(commit(2, id(r)).body, bytes.Repeat([]byte("z"), 4096)...)}
	for name, o := range map[string]obj{
		"over 1 MiB":           {gitpack.Commit, []byte("tree " + tree + "\n\n" + strings.Repeat("m", npack.ChunkSize))},
		"more than 64 parents": commit(3, slices.Repeat([]gitpack.SHA{id(r)}, npack.MaxParents+1)...),
		"a bad tree line":      {gitpack.Commit, []byte("tree xyz\n\nm\n")},
		"a bad parent line":    {gitpack.Commit, []byte("tree " + tree + "\nparent xyz\n\nm\n")},
		"a zero root tree":     {gitpack.Commit, []byte("tree " + strings.Repeat("0", 40) + "\n\nm\n")},
	} {
		for _, reader := range []bool{false, true} {
			var buf bytes.Buffer
			w := npack.NewWriter(&buf, npack.WriterOptions{})
			add := func(c obj) error { _, err := w.Add(c.kind, c.body); return err }
			if reader {
				add = func(c obj) error {
					_, err := w.AddReader(c.kind, int64(len(c.body)), bytes.NewReader(c.body))
					return err
				}
			}
			for _, c := range []obj{r, o, z} {
				if err := add(c); err != nil {
					t.Fatal(err)
				}
			}
			info, err := w.Close()
			if err != nil {
				t.Fatal(err)
			}
			src := npack.Bytes(buf.Bytes())
			p := open(t, src, info)
			g, err := p.Graph(t.Context())
			if err != nil || g.OmittedDamaged() || !g.Omitted(id(o)) || g.Absent(id(o)) || g.Omitted(id(r)) || g.Omitted(id(z)) || g.Absent(id(r)) || g.Absent(id(z)) {
				t.Errorf("%s (reader %v): graph %v: want the commit on the list and the others in the graph", name, reader, err)
			}
			if e, _, _ := p.Lookup(t.Context(), id(z)); e.Rep != npack.Zstd {
				t.Errorf("%s: the second commit is %v, want a zstd record", name, e.Rep)
			}
			if err := p.CheckGraphCoverage(t.Context()); err != nil {
				t.Errorf("%s: CheckGraphCoverage = %v", name, err)
			}
		}
	}
	src, info := build(t, []obj{r, z}, npack.WriterOptions{})
	if g, err := open(t, src, info).Graph(t.Context()); err != nil || !g.Absent(gitpack.SHA{9}) || g.Absent(id(r)) {
		t.Errorf("a file that omits no commit: %v, want an empty list that marks the graph complete", err)
	}
	src, info = build(t, []obj{r, z}, npack.WriterOptions{NoGraph: true})
	if err := open(t, src, info).CheckGraphCoverage(t.Context()); err != nil {
		t.Errorf("NoGraph: CheckGraphCoverage = %v", err)
	}
}

func TestCoverageStopsWhenItsContextEnds(t *testing.T) {
	t.Parallel()
	src, info := build(t, []obj{commit(1)}, npack.WriterOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := open(t, src, info).CheckGraphCoverage(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("CheckGraphCoverage with a cancelled context = %v, want context.Canceled", err)
	}
}
