package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// chunkStore is a store of blobs, batches and chunks. rows holds the layers of one base key, the last used first.
type chunkStore struct {
	*memStore
	rows []layerrow.Row
	// named holds the tree of the row of each key.
	named   map[string]string
	lists   map[string][]string
	chunks  map[string][]byte
	opened  []string
	state   string
	onClaim func()
	// onAsk hears of each question about layers and their lists.
	onAsk func(what string)
}

func newChunkStore() *chunkStore {
	return &chunkStore{memStore: newMemStore(), named: map[string]string{}, lists: map[string][]string{}, chunks: map[string][]byte{}, state: api.LayerChunksBuild}
}

func (s *chunkStore) ask(what string) {
	if s.onAsk != nil {
		s.onAsk(what)
	}
}

func (s *chunkStore) Layer(_ context.Context, key string) (layerrow.Row, error) {
	s.ask("layer")
	return layerrow.Row{Key: key, Tree: s.named[key], Base: "base"}, nil
}

func (s *chunkStore) LayersByBase(context.Context, string) ([]layerrow.Row, error) {
	s.ask("base")
	return s.rows, nil
}

func (s *chunkStore) LayerChunks(_ context.Context, key string) (out []api.LayerChunk, _ error) {
	s.ask("list")
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.lists[key]) == 0 {
		return nil, client.ErrNotFound
	}
	for _, n := range s.lists[key] {
		if r, err := layerchunk.Open(bytes.NewReader(s.chunks[n])); err == nil {
			out = append(out, api.LayerChunk{Name: n, Plain: r.Plain})
			continue
		}
		out = append(out, api.LayerChunk{Name: n})
	}
	return out, nil
}

func (s *chunkStore) OpenLayerChunk(_ context.Context, name string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opened = append(s.opened, name)
	return io.NopCloser(bytes.NewReader(s.chunks[name])), nil
}

func (s *chunkStore) ClaimLayerChunks(context.Context, string) (string, error) {
	if s.onClaim != nil {
		s.onClaim()
	}
	return s.state, nil
}

func (s *chunkStore) PutLayerChunk(_ context.Context, name string, size int64, r io.ReaderAt) error {
	b, err := io.ReadAll(io.NewSectionReader(r, 0, size))
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chunks[name] = b
	return err
}

func (s *chunkStore) PutLayerChunks(_ context.Context, key, tree string, names []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tree != s.named[key] {
		return client.ErrNotFound
	}
	s.lists[key] = names
	s.rows = append([]layerrow.Row{{Key: key, Base: "base"}}, s.rows...)
	return nil
}

// layer adds the layer of one directory with the named files of 200 KiB each, and one file that no chunk holds.
func (s *chunkStore) layer(names ...string) gitpack.SHA {
	files := []store.Entry{s.file("zz-large", strings.Repeat("large ", 60<<10))}
	for _, n := range names {
		files = append(files, s.file(n, n+strings.Repeat(" "+n, (200<<10)/(len(n)+1))))
	}
	slices.SortFunc(files, func(a, b store.Entry) int { return strings.Compare(a.Name, b.Name) })
	return s.dir("", files...).SHA
}

func numbered(prefix string, n int) (out []string) {
	for i := range n {
		out = append(out, fmt.Sprintf("%s%03d", prefix, i))
	}
	return out
}

// node is the cache of a new node that has read the trees of root.
func (s *chunkStore) node(t *testing.T, dir string, root gitpack.SHA) *store.Cache {
	t.Helper()
	c := prefetchCache(t, s, dir, store.NewTreeCache(store.DefaultTreeEntries))
	store.ShareNewPrefetchSlots(c)
	store.OwnQuiet(c)
	if _, err := c.PrefetchTrees(t.Context(), root, 1000); err != nil {
		t.Fatal(err)
	}
	return c
}

func build(t *testing.T, c *store.Cache, root gitpack.SHA, key string) store.ChunkBuild {
	t.Helper()
	if s, ok := c.Store.(*chunkStore); ok {
		s.named[key] = root.String()
	}
	got, err := c.BuildChunks(t.Context(), root, key, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func read(t *testing.T, c *store.Cache, root gitpack.SHA, key string) (store.ChunkPrefetch, error) {
	t.Helper()
	return c.PrefetchChunks(t.Context(), root, key, 1000, 1<<30)
}

func TestANodeReadsTheChunksThatAnotherNodeBuiltAndOnlyThoseThatItLacks(t *testing.T) {
	t.Parallel()
	s := newChunkStore()
	base := numbered("base", 45)
	v1, v2 := s.layer(base...), s.layer(append(base[1:], numbered("next", 5)...)...)
	n1 := s.node(t, t.TempDir(), v1)
	if got, err := read(t, n1, v1, "v1"); err != nil || got.Listed != 0 {
		t.Fatalf("read of a layer with no list = %+v, %v", got, err)
	}
	if got := build(t, n1, v1, "v1"); got.Built != 1 || got.Reused != 0 {
		t.Fatalf("build of the first layer = %+v, want 1 chunk", got)
	}
	batches := len(s.batches)
	n2 := s.node(t, t.TempDir(), v1)
	if got, err := read(t, n2, v1, "v1"); err != nil || got.Read != 1 || got.Blobs != 45 || got.Small != 0 {
		t.Fatalf("read on a new node = %+v, %v, want 45 contents of 1 chunk, none of them small", got, err)
	}
	if left, err := n2.PrefetchBlobs(t.Context(), v1, 1000, 1<<30); err != nil || left.Blobs != 0 || len(s.batches) != batches {
		t.Errorf("batches after the chunks = %+v, %v in %d calls, want none", left, err, len(s.batches)-batches)
	}

	if _, err := n1.PrefetchTrees(t.Context(), v2, 1000); err != nil {
		t.Fatal(err)
	}
	if got := build(t, n1, v2, "v2"); got.Built != 1 || got.Reused != 1 || got.Stored > 100<<10 {
		t.Fatalf("build of the next layer = %+v, want the old chunk again and a small new one", got)
	}
	n3 := s.node(t, t.TempDir(), v2)
	if got, err := read(t, n3, v2, "v2"); err != nil || got.Blobs != 49 {
		t.Errorf("read of the next layer on a new node = %+v, %v, want its 49 contents and not the one that only the old layer has", got, err)
	}
	if n3.HasBlob(gitpack.Hash(gitpack.Blob, []byte(base[0]+strings.Repeat(" "+base[0], (200<<10)/8)))) {
		t.Error("the cache holds a content that the tree does not name")
	}
	delete(s.chunks, s.lists["v2"][0])
	if got := build(t, n1, v2, "v3"); got.Built != 1 || got.Reused != 1 {
		t.Errorf("build after an old chunk was lost = %+v, want the other one again and a new one", got)
	}
}

func TestABadChunkLeavesItsContentsToTheBatches(t *testing.T) {
	t.Parallel()
	s := newChunkStore()
	root := s.layer(numbered("f", 45)...)
	build(t, s.node(t, t.TempDir(), root), root, "k")
	for n, b := range s.chunks {
		s.chunks[n] = b[:len(b)/2]
	}
	c := s.node(t, t.TempDir(), root)
	got, err := read(t, c, root, "k")
	if err == nil || got.Read != 0 {
		t.Fatalf("read of a cut chunk = %+v, %v, want an error", got, err)
	}
	for _, e := range c.CachedTree(t.Context(), root).Entries {
		if b, err := c.ReadBlob(t.Context(), e); err != nil || gitpack.Hash(gitpack.Blob, b) != e.SHA {
			t.Fatalf("%s after a cut chunk: %v", e.Name, err)
		}
	}
}

func TestABuildWaitsForEveryMountAndEndsWhenAnotherNodeBuilds(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := newChunkStore()
		root := s.layer(numbered("f", 45)...)
		c := s.node(t, dir, root)
		busy := store.OwnQuiet(c)
		claims := 0
		s.onClaim = func() { claims++ }
		first, second := busy(), busy()
		done := make(chan store.ChunkBuild)
		go func() { done <- build(t, c, root, "k") }()
		first()
		synctest.Wait()
		if claims != 0 {
			t.Error("a build began beside a mount")
		}
		s.state = api.LayerChunksBusy
		second()
		if got := <-done; got.State != api.LayerChunksBusy || got.Built != 0 || len(s.chunks) != 0 {
			t.Errorf("build beside the claim of another node = %+v, want nothing built", got)
		}
		s.state = api.LayerChunksBuild
		var end func()
		s.onClaim = func() {
			if end == nil {
				end = busy()
			}
		}
		go func() { done <- build(t, c, root, "k") }()
		synctest.Wait()
		if len(s.chunks) != 0 {
			t.Error("a build went on beside a mount that began after its claim")
		}
		end()
		if got := <-done; got.Built != 1 {
			t.Errorf("build after the mount = %+v, want 1 chunk", got)
		}
		defer busy()()
		ctx, cancel := context.WithCancel(t.Context())
		ended := make(chan error)
		go func() { _, err := c.BuildChunks(ctx, root, "k", 1000); ended <- err }()
		synctest.Wait()
		cancel()
		if err := <-ended; !errors.Is(err, context.Canceled) {
			t.Errorf("a build that waits, after its mount ended = %v", err)
		}
	})
}

func TestABuildThatWaitsAsksNothingMoreAndThenAsksForItsClaimAgain(t *testing.T) {
	t.Parallel()
	for _, during := range []string{"claim", "layer", "base", "list"} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			s := newChunkStore()
			root := s.layer(numbered("f", 45)...)
			c := s.node(t, dir, root)
			busy := store.OwnQuiet(c)
			build(t, c, root, "old")
			s.opened = nil
			var last string
			var end func()
			s.onAsk = func(what string) {
				last = what
				if what == during {
					end = busy()
				}
			}
			s.onClaim = func() { s.onAsk("claim") }
			done := make(chan store.ChunkBuild)
			go func() { done <- build(t, c, root, "k") }()
			synctest.Wait()
			time.Sleep(6 * time.Minute)
			if last != during || len(s.opened) != 0 {
				t.Errorf("beside a mount that began during %q, the build went on to %q and read %d chunks", during, last, len(s.opened))
			}
			s.state = api.LayerChunksBusy
			s.onAsk = func(what string) { last = what }
			end()
			if got := <-done; got.State != api.LayerChunksBusy || last != "claim" || len(s.opened) != 0 || s.lists["k"] != nil {
				t.Errorf("a build whose claim went to another node while it waited = %+v, asked last for %q, read %d chunks, stored the list %v", got, last, len(s.opened), s.lists["k"])
			}
		})
	}
}

func TestABuildEndsWhenTheAnswerToItsClaimIsOld(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := newChunkStore()
		root := s.layer(numbered("f", 45)...)
		c := s.node(t, dir, root)
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		claims := 0
		s.named["k"] = root.String()
		s.onClaim = func() { claims++; time.Sleep(65 * time.Second) }
		if _, err := c.BuildChunks(ctx, root, "k", 1000); err == nil || claims != 1 || len(s.chunks) != 0 {
			t.Errorf("a build with a slow service = %v after %d claims, %d chunks stored, want an error after 1", err, claims, len(s.chunks))
		}
	})
}

func TestABuildStoresNoListForAKeyThatNamesAnotherTree(t *testing.T) {
	t.Parallel()
	for _, after := range []int{0, 1} {
		s := newChunkStore()
		root, other := s.layer(numbered("f", 45)...), s.layer(numbered("g", 45)...)
		c := s.node(t, t.TempDir(), root)
		s.named["k"] = root.String()
		asked := 0
		s.onAsk = func(what string) {
			if what == "layer" {
				if asked == after {
					s.named["k"] = other.String()
				}
				asked++
			}
		}
		claims := 0
		s.onClaim = func() { claims++ }
		if got, err := c.BuildChunks(t.Context(), root, "k", 1000); err == nil || got.Built != after || claims != after || s.lists["k"] != nil {
			t.Errorf("the key names another tree after %d answers: build = %+v, %v, %d claims, list %v, want an error, %d chunks and claims, and no list", after, got, err, claims, s.lists["k"], after)
		}
	}
}

func TestABuildThatWouldFetchTooMuchAsksNothing(t *testing.T) {
	t.Parallel()
	s := newChunkStore()
	var files []store.Entry
	for i := range (512<<20)/layerchunk.MaxBlob + 1 {
		name := fmt.Sprintf("%05d", i)
		files = append(files, store.Entry{Name: name, Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(name)), Size: layerchunk.MaxBlob})
	}
	root := s.dir("", files...).SHA
	c := prefetchCache(t, s, t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries))
	store.ShareNewPrefetchSlots(c)
	store.OwnQuiet(c)
	if _, err := c.PrefetchTrees(t.Context(), root, 5000); err != nil {
		t.Fatal(err)
	}
	asked := 0
	s.onClaim = func() { asked++ }
	batches := len(s.batches)
	if got, err := c.BuildChunks(t.Context(), root, "k", 5000); !errors.Is(err, store.ErrBuildTooLarge) || got != (store.ChunkBuild{}) || asked != 0 || len(s.batches) != batches {
		t.Errorf("build of a layer of over 512 MiB that the cache lacks = %+v, %v after %d claims, want ErrBuildTooLarge and nothing asked", got, err, asked)
	}
}

func TestABuildFetchesAgainWhatWasEvictedAndEndsWhenThatIsTooMuch(t *testing.T) {
	t.Parallel()
	const all = 180 * (48<<10 + 4)
	for name, tc := range map[string]struct {
		most, fetched                 int64
		tooLarge                      bool
		files, follows, refuseBatches bool
	}{
		"evicted":                           {most: all, fetched: all},
		"evicted over the limit":            {most: all - 1, tooLarge: true},
		"evicted, repeats are over it":      {most: all, tooLarge: true, refuseBatches: true},
		"evicted, but there as a file each": {files: true},
		"evicted by the owner of the cache": {most: all, fetched: all, follows: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newChunkStore()
			var files []store.Entry
			for _, n := range numbered("f", 180) {
				files = append(files, s.file(n, n+strings.Repeat("x", 48<<10)))
			}
			root := s.dir("", files...).SHA
			s.named["k"] = root.String()
			c := s.node(t, t.TempDir(), root)
			if _, err := c.PrefetchBlobs(t.Context(), root, 1000, 1<<30); err != nil {
				t.Fatal(err)
			}
			if err := store.SealCache(c); err != nil {
				t.Fatal(err)
			}
			evict := func() bool { return store.EvictOldestSegment(c) }
			if tc.files {
				for _, e := range files {
					if _, err := c.Blob(t.Context(), e, nil); err != nil {
						t.Fatal(err)
					}
				}
			}
			if tc.follows {
				dir := t.TempDir()
				owner, err := store.OpenSegStore(filepath.Join(dir, "seg"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(owner.Abandon)
				for _, e := range files {
					if _, err := owner.Put([]store.SegBlob{store.NewSegBlob(s.blobs[e.SHA])}); err != nil {
						t.Fatal(err)
					}
				}
				if err := owner.Seal(); err != nil {
					t.Fatal(err)
				}
				trees := c.Trees
				c, evict = store.NewCache(s, dir), owner.EvictOldest
				c.Trees = trees
				store.ShareNewPrefetchSlots(c)
				store.OwnQuiet(c)
				if err := c.UseSegmentsFollowing(filepath.Join(t.TempDir(), "scratch")); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.Close() })
			}
			store.SetBuildFetchMost(c, tc.most)
			s.single = tc.refuseBatches
			s.onClaim = func() {
				for evict() {
				}
			}
			got, err := c.BuildChunks(t.Context(), root, "k", 1000)
			if errors.Is(err, store.ErrBuildTooLarge) != tc.tooLarge || !tc.tooLarge && (err != nil || got.Built != 1 || got.Fetched != tc.fetched) || got.Fetched > tc.most {
				t.Errorf("build = %+v, %v, want %+v", got, err, tc)
			}
		})
	}
}

type refusingStream struct {
	*chunkStore
	calls int
	err   error
}

func (s *refusingStream) StreamBlobs(context.Context, []gitpack.SHA, func(gitpack.SHA, []byte) error) error {
	s.calls++
	return s.err
}

func TestABuildChecksTheLimitBeforeEachRetry(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"batch", "stream", "fallback", "exact"} {
		t.Run(mode, func(t *testing.T) {
			s := newChunkStore()
			var files []store.Entry
			for _, name := range numbered("f", 32) {
				files = append(files, s.file(name, name+strings.Repeat("x", (256<<10)-len(name))))
			}
			root := s.dir("", files...).SHA
			s.named["k"] = root.String()
			c := s.node(t, t.TempDir(), root)
			st := &refusingStream{chunkStore: s, err: errors.New("refused")}
			if mode == "stream" || mode == "fallback" {
				c.Store = st
				if mode == "fallback" {
					st.err = store.ErrNoBlobStream
				}
			}
			calls := 0
			s.onBlobs = func() { calls++; s.single = calls == 1 }
			limit, want, wantErr := int64(8<<20), 1, store.ErrBuildTooLarge
			if mode == "exact" {
				limit, want, wantErr = 16<<20, 3, nil
			}
			store.SetBuildFetchMost(c, limit)
			got, err := c.BuildChunks(t.Context(), root, "k", 1000)
			calls += st.calls
			if !errors.Is(err, wantErr) || calls != want || wantErr == nil && got.Built != 1 {
				t.Errorf("build = %+v, %d calls, %v; want %d calls, %v", got, calls, err, want, wantErr)
			}
		})
	}
}

// Catches a build that takes a stream cut after its first blob for a repeated request, and one that opens the files of a
// chunk while a mount waits.
func TestABuildCountsOnlyWhatItAsksForAndGivesWayBeforeEachFile(t *testing.T) {
	t.Parallel()
	st := &fakeStream{blobs: map[gitpack.SHA][]byte{}, failAt: 1, failErr: errors.New("connection reset")}
	var blobs []layerchunk.Blob
	for _, body := range numbered("f", 3) {
		b := layerchunk.Blob{SHA: gitpack.Hash(gitpack.Blob, []byte(body)), Size: int64(len(body))}
		st.blobs[b.SHA], blobs = []byte(body), append(blobs, b)
	}
	c := store.NewCache(st, t.TempDir())
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	store.SetBuildFetchMost(c, (3+2+1)*blobs[0].Size)
	turns := 0
	if err := c.FetchMissing(t.Context(), blobs, func() error { turns++; return nil }); err != nil || st.streams.Load() != 3 {
		t.Errorf("three requests, each cut after one blob = %v after %d, want no error", err, st.streams.Load())
	}
	turns, stop := 0, errors.New("a mount waits")
	if err := c.FetchMissing(t.Context(), blobs, func() error {
		if turns++; turns == 2 {
			return stop
		}
		return nil
	}); !errors.Is(err, stop) {
		t.Errorf("a look at files that the cache holds = %v after %d turns, want it to end at the second", err, turns)
	}
}
