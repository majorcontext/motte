//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/store"
)

var errNoRefs = errors.New("the shared layer has no live reference")

type storeRef struct {
	id   string
	st   store.Store
	dead bool
}

type refStore struct {
	mu   sync.Mutex
	refs []*storeRef
}

func (s *refStore) add(id string, st store.Store) *storeRef {
	r := &storeRef{id: id, st: st}
	s.mu.Lock()
	s.refs = append(s.refs, r)
	s.mu.Unlock()
	return r
}

func (s *refStore) remove(r *storeRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, x := range s.refs {
		if x == r {
			s.refs = append(s.refs[:i:i], s.refs[i+1:]...)
			return
		}
	}
}

func (s *refStore) live() []*storeRef {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*storeRef
	for _, r := range s.refs {
		if !r.dead {
			out = append(out, r)
		}
	}
	return out
}

func fenced(err error) bool {
	return errors.Is(err, store.ErrGrantRefused) || errors.Is(err, client.ErrClaimLost) || errors.Is(err, client.ErrRepoForbidden)
}

// pinned returns the live reference of the build that makes the call, or no reference when that one is gone.
func pinned(p *store.BuildPin, live []*storeRef) []*storeRef {
	if p.Ref == nil && len(live) > 0 {
		p.Ref = live[0]
	}
	for _, r := range live {
		if r == p.Ref {
			return []*storeRef{r}
		}
	}
	return nil
}

// try calls fn with one live reference after the other until one succeeds. A build of chunks has only its own.
func try[T any](ctx context.Context, s *refStore, fn func(store.Store) (T, error)) (T, error) {
	var zero T
	err := errNoRefs
	refs := s.live()
	if p := store.PinOf(ctx); p != nil {
		refs = pinned(p, refs)
	}
	for _, r := range refs {
		v, e := fn(r.st)
		if e == nil {
			return v, nil
		}
		if ctx.Err() != nil {
			return zero, e
		}
		if fenced(e) {
			s.mu.Lock()
			r.dead = true
			s.mu.Unlock()
		}
		err = e
	}
	return zero, err
}

func (s *refStore) Commit(ctx context.Context, sha gitpack.SHA) (gitpack.SHA, time.Time, error) {
	type c struct {
		tree gitpack.SHA
		when time.Time
	}
	v, err := try(ctx, s, func(st store.Store) (c, error) {
		t, w, err := st.Commit(ctx, sha)
		return c{t, w}, err
	})
	return v.tree, v.when, err
}

func (s *refStore) TreeBulk(ctx context.Context, sha gitpack.SHA, n int) ([]*store.Tree, error) {
	return try(ctx, s, func(st store.Store) ([]*store.Tree, error) { return st.TreeBulk(ctx, sha, n) })
}

func (s *refStore) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	return try(ctx, s, func(st store.Store) ([][]byte, error) { return st.Blobs(ctx, shas) })
}

func (s *refStore) PutObjects(context.Context, []gitpack.Object) error {
	return errors.New("a shared layer mount is read only")
}

func (s *refStore) Object(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	type o struct {
		t gitpack.Type
		d []byte
	}
	v, err := try(ctx, s, func(st store.Store) (o, error) {
		t, d, err := st.Object(ctx, sha)
		return o{t, d}, err
	})
	return v.t, v.d, err
}

func (s *refStore) OpenBlob(ctx context.Context, sha gitpack.SHA) (int64, io.ReadCloser, error) {
	type b struct {
		n int64
		r io.ReadCloser
	}
	v, err := try(ctx, s, func(st store.Store) (b, error) {
		bs, ok := st.(store.BlobStreamer)
		if !ok {
			return b{}, store.ErrNoBlobStream
		}
		n, r, err := bs.OpenBlob(ctx, sha)
		return b{n, r}, err
	})
	return v.n, v.r, err
}

func (s *refStore) StreamBlobs(ctx context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, []byte) error) error {
	_, err := try(ctx, s, func(st store.Store) (struct{}, error) {
		bs, ok := st.(store.BlobStreamBatcher)
		if !ok {
			return struct{}{}, store.ErrNoBlobStream
		}
		return struct{}{}, bs.StreamBlobs(ctx, shas, fn)
	})
	return err
}

func (s *refStore) TreeIndex(ctx context.Context, root gitpack.SHA, maxEntries int) ([]*store.Tree, error) {
	return try(ctx, s, func(st store.Store) ([]*store.Tree, error) {
		ix, ok := st.(store.TreeIndexer)
		if !ok {
			return nil, store.ErrNoBlobStream
		}
		return ix.TreeIndex(ctx, root, maxEntries)
	})
}

// tryChunks is try for the calls of a store of chunks. A store with none answers as a layer with no chunks.
func tryChunks[T any](ctx context.Context, s *refStore, fn func(store.ChunkSink) (T, error)) (T, error) {
	return try(ctx, s, func(st store.Store) (T, error) {
		cs, ok := st.(store.ChunkSink)
		if !ok {
			var zero T
			return zero, client.ErrNotFound
		}
		return fn(cs)
	})
}

func (s *refStore) LayerChunks(ctx context.Context, key string) ([]api.LayerChunk, error) {
	return tryChunks(ctx, s, func(st store.ChunkSink) ([]api.LayerChunk, error) { return st.LayerChunks(ctx, key) })
}

func (s *refStore) OpenLayerChunk(ctx context.Context, name string) (io.ReadCloser, error) {
	return tryChunks(ctx, s, func(st store.ChunkSink) (io.ReadCloser, error) { return st.OpenLayerChunk(ctx, name) })
}

func (s *refStore) Layer(ctx context.Context, key string) (layerrow.Row, error) {
	return tryChunks(ctx, s, func(st store.ChunkSink) (layerrow.Row, error) { return st.Layer(ctx, key) })
}

func (s *refStore) LayersByBase(ctx context.Context, base string) ([]layerrow.Row, error) {
	return tryChunks(ctx, s, func(st store.ChunkSink) ([]layerrow.Row, error) { return st.LayersByBase(ctx, base) })
}

func (s *refStore) ClaimLayerChunks(ctx context.Context, key string) (string, error) {
	return tryChunks(ctx, s, func(st store.ChunkSink) (string, error) { return st.ClaimLayerChunks(ctx, key) })
}

func (s *refStore) PutLayerChunk(ctx context.Context, name string, size int64, r io.ReaderAt) error {
	_, err := tryChunks(ctx, s, func(st store.ChunkSink) (struct{}, error) {
		return struct{}{}, st.PutLayerChunk(ctx, name, size, r)
	})
	return err
}

func (s *refStore) PutLayerChunks(ctx context.Context, key, tree string, names []string) error {
	_, err := tryChunks(ctx, s, func(st store.ChunkSink) (struct{}, error) {
		return struct{}{}, st.PutLayerChunks(ctx, key, tree, names)
	})
	return err
}
