//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"io"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type blobStore struct {
	store.Store
	err   error
	calls int
}

func (b *blobStore) Blobs(context.Context, []gitpack.SHA) ([][]byte, error) {
	b.calls++
	return [][]byte{{1}}, b.err
}

func TestAFencedReferenceNeverServesAgain(t *testing.T) {
	t.Parallel()
	fenced := &blobStore{err: store.ErrGrantRefused}
	live := &blobStore{}
	s := &refStore{}
	s.add("a", fenced)
	s.add("b", live)
	for range 2 {
		if _, err := s.Blobs(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
	}
	if fenced.calls != 1 || live.calls != 2 {
		t.Errorf("fenced store called %d times, live %d, want 1 and 2", fenced.calls, live.calls)
	}
	s.remove(s.refs[0])
	s.remove(s.refs[0])
	if _, err := s.Blobs(t.Context(), nil); !errors.Is(err, errNoRefs) {
		t.Errorf("no reference: %v, want errNoRefs", err)
	}
}

type chunkSink struct {
	store.ChunkSink
	store.Store
	err   error
	calls int
}

func (c *chunkSink) PutLayerChunk(context.Context, string, int64, io.ReaderAt) error {
	c.calls++
	return c.err
}

func (c *chunkSink) LayerChunks(context.Context, string) ([]api.LayerChunk, error) {
	c.calls++
	return nil, c.err
}

func (c *chunkSink) Blobs(context.Context, []gitpack.SHA) ([][]byte, error) {
	c.calls++
	return nil, c.err
}

func TestABuildSendsAllItsCallsThroughOneReference(t *testing.T) {
	t.Parallel()
	calls := map[string]func(context.Context, *refStore) error{
		"put":   func(ctx context.Context, s *refStore) error { return s.PutLayerChunk(ctx, "name", 1, nil) },
		"list":  func(ctx context.Context, s *refStore) error { _, err := s.LayerChunks(ctx, "key"); return err },
		"blobs": func(ctx context.Context, s *refStore) error { _, err := s.Blobs(ctx, nil); return err },
	}
	for name, call := range calls {
		for _, refusal := range []error{store.ErrGrantRefused, client.ErrBusy} {
			first, second, s := &chunkSink{}, &chunkSink{}, &refStore{}
			ref := s.add("a", first)
			s.add("b", second)
			build := store.WithBuild(t.Context())
			if err := call(build, s); err != nil {
				t.Fatal(err)
			}
			first.err = refusal
			if err := call(build, s); !errors.Is(err, refusal) || second.calls != 0 {
				t.Errorf("%s of a build after %v = %v, %d calls through the next reference, want none", name, refusal, err, second.calls)
			}
			s.remove(ref)
			if err := call(build, s); !errors.Is(err, errNoRefs) || second.calls != 0 {
				t.Errorf("%s of a build whose reference is gone = %v, %d calls through the next one", name, err, second.calls)
			}
			if err := call(t.Context(), s); err != nil || second.calls != 1 {
				t.Errorf("%s outside of a build = %v, %d calls through the next reference, want 1", name, err, second.calls)
			}
		}
	}
}

type countedTrees struct {
	store.Store
	tree  *store.Tree
	calls int
}

func (c *countedTrees) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	c.calls++
	return []*store.Tree{c.tree}, nil
}

func TestASecondMountOfALayerReadsNoTree(t *testing.T) {
	t.Parallel()
	es := []store.Entry{{Name: "f", Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(t.TempDir()))}}
	st := &countedTrees{tree: store.NewTree(gitpack.Hash(gitpack.Tree, store.EncodeTree(es)), es)}
	for range 2 {
		refs := &refStore{}
		refs.add("a", st)
		v, err := lower.New(t.Context(), sharedConfig(lower.Config{CacheDir: t.TempDir(), Tree: st.tree.SHA}, refs))
		if err != nil {
			t.Fatal(err)
		}
		v.Close()
	}
	if st.calls != 1 {
		t.Errorf("two mounts of a layer made %d tree reads, want 1", st.calls)
	}
}
