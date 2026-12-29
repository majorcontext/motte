package lower

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

type layerStore struct {
	store.Store
	trees     map[gitpack.SHA]*store.Tree
	blobs     map[gitpack.SHA][]byte
	treeCalls atomic.Int64
	onTree    func(maxEntries int)
	onBlobs   func(context.Context)
}

func (s *layerStore) TreeBulk(ctx context.Context, sha gitpack.SHA, maxEntries int) ([]*store.Tree, error) {
	s.treeCalls.Add(1)
	if s.onTree != nil {
		s.onTree(maxEntries)
	}
	var out []*store.Tree
	for queue, total := []gitpack.SHA{sha}, 0; len(queue) > 0 && (len(out) == 0 || total < maxEntries); queue = queue[1:] {
		t := s.trees[queue[0]]
		out, total = append(out, t), total+len(t.Entries)
		for _, e := range t.Entries {
			if e.IsDir() {
				queue = append(queue, e.SHA)
			}
		}
	}
	return out, ctx.Err()
}

func (s *layerStore) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	if s.onBlobs != nil {
		s.onBlobs(ctx)
	}
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, ctx.Err()
}

func layerTree(s *layerStore) (gitpack.SHA, []string) {
	s.trees, s.blobs = map[gitpack.SHA]*store.Tree{}, map[gitpack.SHA][]byte{}
	var paths []string
	dir := func(es ...store.Entry) store.Entry {
		sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		s.trees[sha] = store.NewTree(sha, es)
		return store.Entry{Mode: 0o40000, SHA: sha}
	}
	var top []store.Entry
	for i := range 4 {
		var mids []store.Entry
		for j := range 4 {
			f := blobEntry("package.json", fmt.Sprintf("%d-%d", i, j))
			s.blobs[f.SHA] = []byte(fmt.Sprintf("%d-%d", i, j))
			d := dir(f)
			d.Name = fmt.Sprintf("m%d", j)
			mids = append(mids, d)
			paths = append(paths, fmt.Sprintf("d%d/m%d/package.json", i, j))
		}
		d := dir(mids...)
		d.Name = fmt.Sprintf("d%d", i)
		top = append(top, d)
	}
	return dir(top...).SHA, paths
}

func openLayer(t *testing.T, s *layerStore, root gitpack.SHA, cfg Config) *VFS {
	t.Helper()
	c := store.NewCache(s, t.TempDir())
	c.BulkEntries = 2
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	cfg.Store, cfg.Cache, cfg.Tree, cfg.Prefetch = s, c, root, true
	v, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	return v
}

func TestALayerMountReadsItsWholeTreeInOneReadAndLookupsNeedNoStoreCall(t *testing.T) {
	t.Parallel()
	s := &layerStore{}
	root, paths := layerTree(s)
	v := openLayer(t, s, root, Config{})
	for _, p := range paths {
		if _, errno := v.resolve(t.Context(), p); errno != 0 {
			t.Fatal(p, errno)
		}
	}
	if got := s.treeCalls.Load(); got != 2 {
		t.Errorf("tree reads = %d, want 2: the open and the prefetch", got)
	}
}

func TestALookupWaitsForTheTreePrefetchUntilItsTimeLimit(t *testing.T) {
	t.Parallel()
	s := &layerStore{}
	root, paths := layerTree(s)
	gate := make(chan struct{})
	s.onTree = func(maxEntries int) {
		if maxEntries > 1000 {
			<-gate
		}
	}
	v := openLayer(t, s, root, Config{PrefetchWait: time.Hour})
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, errno := v.resolve(t.Context(), paths[len(paths)-1]); errno != 0 {
			t.Error(errno)
		}
	}()
	close(gate)
	<-done
	if got := s.treeCalls.Load(); got != 2 {
		t.Errorf("tree reads = %d, want 2: the lookup read a tree that the prefetch was reading", got)
	}
	held := &layerStore{}
	root, paths = layerTree(held)
	release := make(chan struct{})
	held.onTree = func(maxEntries int) {
		if maxEntries > 1000 {
			<-release
		}
	}
	w := openLayer(t, held, root, Config{PrefetchWait: time.Nanosecond})
	if _, errno := w.resolve(t.Context(), paths[0]); errno != 0 {
		t.Errorf("a lookup past the time limit: %v", errno)
	}
	close(release)
}

func TestCloseEndsABlobPrefetchThatWaitsOnTheStore(t *testing.T) {
	t.Parallel()
	s := &layerStore{}
	root, _ := layerTree(s)
	entered := make(chan struct{}, 1)
	s.onBlobs = func(ctx context.Context) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
	}
	v := openLayer(t, s, root, Config{})
	<-entered
	v.Close()
}

// The limit of a mount ends the wait of the mount and not the tree read, or each try would ask for the tree from the start.
func TestAMountThatIsTriedAgainTakesTheRunningTreeReadOfItsRepository(t *testing.T) {
	t.Parallel()
	s := &layerStore{}
	root, _ := layerTree(s)
	started, gate := make(chan struct{}, 3), make(chan struct{})
	s.onTree = func(int) {
		started <- struct{}{}
		<-gate
	}
	mine, other := store.NewTreeCache(1<<20), store.NewTreeCache(1<<20)
	mount := func(ctx context.Context, trees *store.TreeCache) chan error {
		done := make(chan error, 1)
		go func() {
			v, err := New(ctx, Config{Store: s, CacheDir: t.TempDir(), Trees: trees, Tree: root})
			if err == nil {
				v.Close()
			}
			done <- err
		}()
		return done
	}
	ctx, cancel := context.WithCancel(t.Context())
	first := mount(ctx, mine)
	<-started
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("the first try gave %v while its read ran, want its own end", err)
	}
	second, elsewhere := mount(t.Context(), mine), mount(t.Context(), other)
	<-started
	close(gate)
	for _, done := range []chan error{second, elsewhere} {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if got := s.treeCalls.Load(); got != 2 {
		t.Errorf("tree reads = %d, want one for each repository", got)
	}
}

type claimStore struct {
	*layerStore
	store.ChunkSink
	tree   string
	claims chan string
}

func (s *claimStore) Layer(_ context.Context, key string) (layerrow.Row, error) {
	return layerrow.Row{Key: key, Tree: s.tree}, nil
}

func (s *claimStore) LayerChunks(context.Context, string) ([]api.LayerChunk, error) {
	return nil, client.ErrNotFound
}

func (s *claimStore) ClaimLayerChunks(_ context.Context, key string) (string, error) {
	s.claims <- key
	return api.LayerChunksBusy, nil
}

func TestALayerMountWithAKeyAsksToBuildTheChunksAfterItsPrefetch(t *testing.T) {
	t.Parallel()
	s := &claimStore{layerStore: &layerStore{blobs: map[gitpack.SHA][]byte{}}, claims: make(chan string)}
	var files []store.Entry
	for i := range 160 {
		name := fmt.Sprintf("%03d", i)
		body := strings.Repeat(name+" ", 15<<10)
		f := blobEntry(name, body)
		s.blobs[f.SHA] = []byte(body)
		files = append(files, f)
	}
	root := gitpack.Hash(gitpack.Tree, store.EncodeTree(files))
	s.trees = map[gitpack.SHA]*store.Tree{root: store.NewTree(root, files)}
	s.tree = root.String()
	chunks0, batches0, _ := LayerFills()
	var logs bytes.Buffer
	v, err := New(t.Context(), Config{Telemetry: tel.Telemetry{Logger: slog.New(slog.NewTextHandler(&logs, nil))}, Store: s, CacheDir: t.TempDir(), Tree: root, Layer: true, Prefetch: true, LayerKey: "the key"})
	if err != nil {
		t.Fatal(err)
	}
	end := sync.OnceFunc(v.Close)
	t.Cleanup(end)
	if got := <-s.claims; got != "the key" {
		t.Errorf("claim of %q", got)
	}
	if chunks, batches, _ := LayerFills(); chunks != chunks0 || batches != batches0+1 {
		t.Errorf("fills = %d by chunks and %d by batches, want %d and %d", chunks, batches, chunks0, batches0+1)
	}
	for _, f := range files {
		if !v.c.HasBlob(f.SHA) {
			t.Fatal("the claim came before the end of the prefetch")
		}
	}
	end()
	if out := logs.String(); !strings.Contains(out, "msg=vfs.layer.fill tree="+root.String()+" source=batches outcome=done duration_ms=") {
		t.Errorf("the log has no record of the fill: %s", out)
	}
}
