package gitproto

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
)

// closedSink fails when a pack holds an object before one that it names.
type closedSink struct {
	t        *testing.T
	repo     *fakeRepo
	got      map[gitpack.SHA]bool
	chain    []gitpack.SHA
	complete bool
	stop     int
}

var errStop = errors.New("the client stops")

func (s *closedSink) Chain(shas []gitpack.SHA) error { s.chain = slices.Clone(shas); return nil }
func (s *closedSink) Large([]gitpack.SHA) error      { s.t.Error("a large blob"); return nil }
func (s *closedSink) Window(tip gitpack.SHA, n int, complete bool) error {
	if n > 0 && !s.got[tip] {
		s.t.Errorf("a window ends at %s, which did not arrive", tip)
	}
	s.complete = complete
	return nil
}

func (s *closedSink) Pack(pack []byte) error {
	objs, err := gitpack.Unpack(s.t.Context(), pack, nil)
	if err != nil {
		s.t.Fatal(err)
	}
	for _, o := range objs {
		var needs []gitpack.SHA
		switch o.Type {
		case gitpack.Commit:
			n, _ := parseCommit(gitpack.Hash(o.Type, o.Data), o.Data)
			needs = append(n.parents, n.tree)
		case gitpack.Tree:
			_ = EachEntry(o.Data, func(_ uint32, sha gitpack.SHA) { needs = append(needs, sha) })
		}
		for _, need := range needs {
			if !s.got[need] {
				s.t.Fatalf("a %v came before %s, which it names", o.Type, need)
			}
		}
		s.got[gitpack.Hash(o.Type, o.Data)] = true
	}
	if s.stop--; s.stop == 0 {
		return errStop
	}
	return nil
}

// TestACopyIsClosedAtEachPackAndGoesOnFromTheChain covers a commit that a client stores before an object that it
// reaches, and a copy that starts again from nothing after a cut.
func TestACopyIsClosedAtEachPackAndGoesOnFromTheChain(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 30; seed++ {
		f, commits := randomHistory(rand.New(rand.NewPCG(seed, 7)), 80)
		want := commits[len(commits)-1]
		all, err := (&collector{ctx: t.Context(), objs: f}).collect([]gitpack.SHA{want}, nil)
		if err != nil {
			t.Fatal(err)
		}
		sink := &closedSink{t: t, repo: f, got: map[gitpack.SHA]bool{}, stop: 3}
		if err := (&Copy{Objects: f, Want: want, WindowObjects: 8, WindowCommits: 6}).Serve(t.Context(), sink); err != nil && !errors.Is(err, errStop) {
			t.Fatal(err)
		}
		if !sink.complete {
			var have []gitpack.SHA
			if i := slices.IndexFunc(sink.chain, func(c gitpack.SHA) bool { return sink.got[c] }); i >= 0 {
				have = sink.chain[i : i+1]
			}
			if err := (&Copy{Objects: f, Want: want, Have: have}).Serve(t.Context(), sink); err != nil {
				t.Fatal(err)
			}
		}
		for _, sha := range all {
			if !sink.got[sha] {
				t.Fatalf("seed %d: %s is missing", seed, sha)
			}
		}
		if !sink.complete || len(sink.got) != len(all) {
			t.Errorf("seed %d: complete %v with %d objects, want %d", seed, sink.complete, len(sink.got), len(all))
		}
	}
}
