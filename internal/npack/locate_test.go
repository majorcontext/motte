package npack_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/npack"
)

func graphOf(src npack.Bytes, p *npack.Pack) []byte {
	off, n := p.GraphRegion()
	return src[off : off+n]
}

func TestAGraphLocatesTheRecordOfEachOfItsCommits(t *testing.T) {
	t.Parallel()
	id := func(o obj) gitpack.SHA { return gitpack.Hash(o.kind, o.body) }
	r := commit(1)
	a := commit(2, id(r))
	big := obj{gitpack.Commit, []byte("tree " + gitpack.Hash(gitpack.Tree, nil).String() + "\n\n" + strings.Repeat("m", npack.ChunkSize))}
	objs := []obj{a, {gitpack.Blob, bytes.Repeat([]byte("b"), 4096)}, r, big}
	src, info := build(t, objs, npack.WriterOptions{})
	p := open(t, src, info)
	g, err := p.ParseGraph(graphOf(src, p))
	if err != nil || g.LocationsDamaged() {
		t.Fatalf("ParseGraph = %v, damaged %v", err, g != nil && g.LocationsDamaged())
	}
	old, err := npack.ParseGraph(graphOf(src, p))
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []obj{r, a} {
		e, ok := g.Locate(id(o))
		if !ok || !e.Located {
			t.Fatalf("Locate(%s) = %v, want a located entry", id(o), ok)
		}
		body, err := npack.DecodeLocated(e, src[e.Offset:e.Offset+e.Stored])
		if err != nil || !bytes.Equal(body, o.body) {
			t.Fatalf("DecodeLocated = %v, want the commit body", err)
		}
		if body, err := p.LocatedBody(t.Context(), e); err != nil || !bytes.Equal(body, o.body) {
			t.Fatalf("LocatedBody = %v, want the commit body", err)
		}
		if _, ok := old.Locate(id(o)); ok {
			t.Error("the plain parse located a commit: it must skip the extension as an older reader does")
		}
		rec := src[e.Offset : e.Offset+e.Stored]
		for name, f := range map[string]func() error{
			"Record":           func() error { _, err := p.Record(t.Context(), e); return err },
			"Body":             func() error { _, err := p.Body(t.Context(), e); return err },
			"DecodeRecord":     func() error { _, err := npack.DecodeRecord(e, rec); return err },
			"DecodeRecordInto": func() error { _, err := npack.DecodeRecordInto(e, rec, make([]byte, 0, e.Logical)); return err },
		} {
			if err := f(); !errors.Is(err, npack.ErrLocation) {
				t.Errorf("%s of a located entry = %v, want ErrLocation", name, err)
			}
		}
	}
	held, err := p.Graph(t.Context())
	if c, ok, lerr := (npack.Layers{p}).Commit(t.Context(), id(a)); err != nil || lerr != nil || !ok || c.Parents[0] != id(r) || held.Bytes() != g.Bytes() {
		t.Errorf("Pack.Graph = %v (%d bytes, %d with locations), Layers.Commit = %v, %v: a reader of the graph alone keeps working and counts the extension it holds", err, held.Bytes(), g.Bytes(), ok, lerr)
	}
	if _, ok := g.Locate(id(big)); ok {
		t.Error("a commit above ChunkSize has no graph record and must not be located")
	}
}

func TestAFileWrittenBeforeLocationsWalksThroughItsDirectory(t *testing.T) {
	t.Parallel()
	b, err := os.ReadFile("testdata/before-locations.npack")
	if err != nil {
		t.Fatal(err)
	}
	src := npack.Bytes(b)
	p, err := npack.Open(t.Context(), src, sha256.Sum256(b[len(b)-npack.TrailerSize:]), npack.Options{})
	if err != nil {
		t.Fatal(err)
	}
	g, err := p.ParseGraph(graphOf(src, p))
	if err != nil || g.LocationsDamaged() || g.Len() != 4 {
		t.Fatalf("ParseGraph = %v, want 4 commits and no damage", err)
	}
	id := func(o obj) gitpack.SHA { return gitpack.Hash(o.kind, o.body) }
	r := commit(1)
	a, c := commit(2, id(r)), commit(3, id(r))
	for _, o := range []obj{r, a, c, commit(4, id(a), id(c))} {
		e, ok, err := p.Lookup(t.Context(), id(o))
		if _, located := g.Locate(id(o)); located || !ok || err != nil {
			t.Fatalf("Lookup(%s) = %v, %v; located %v: a file without locations reads through its directory", id(o), ok, err, located)
		}
		if body, err := p.Body(t.Context(), e); err != nil || !bytes.Equal(body, o.body) {
			t.Errorf("Body(%s) = %v", e.OID, err)
		}
	}
}
