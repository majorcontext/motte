package layerpack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type memStore struct {
	mu       sync.Mutex
	objs     map[gitpack.SHA]gitpack.Object
	puts     int
	failAt   int
	blobPuts int
	sizes    []int
	bytes    []int
}

var errBoom = errors.New("store failed")

var heavySlot = make(chan struct{}, 1)

// heavy lets one test at a time hold blobs over gitpack.MaxObjectBytes, which bounds the memory of the package.
func heavy(t *testing.T) {
	t.Helper()
	heavySlot <- struct{}{}
	t.Cleanup(func() { <-heavySlot })
}

func newStore() *memStore { return &memStore{objs: map[gitpack.SHA]gitpack.Object{}} }

func (m *memStore) Has(_ context.Context, shas []gitpack.SHA) ([]bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]bool, len(shas))
	for i, s := range shas {
		_, out[i] = m.objs[s]
	}
	return out, nil
}

func (m *memStore) PutObjects(_ context.Context, objs []gitpack.Object) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.puts++; m.failAt > 0 && m.puts >= m.failAt {
		return errBoom
	}
	held := 0
	for _, o := range objs {
		m.objs[gitpack.Hash(o.Type, o.Data)] = o
		held += len(o.Data)
	}
	m.sizes, m.bytes = append(m.sizes, len(objs)), append(m.bytes, held)
	return nil
}

func (m *memStore) PutBlob(_ context.Context, sha gitpack.SHA, size int64, r io.Reader) error {
	data := make([]byte, size)
	_, err := io.ReadFull(r, data)
	if err == nil {
		var extra [1]byte
		if n, _ := r.Read(extra[:]); n != 0 {
			err = errors.New("blob is longer than its size")
		}
	}
	if err != nil || gitpack.Hash(gitpack.Blob, data) != sha {
		return errors.Join(err, errors.New("blob does not match"))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.puts++; m.failAt > 0 && m.puts >= m.failAt {
		return errBoom
	}
	m.blobPuts++
	m.objs[sha] = gitpack.Object{Type: gitpack.Blob, Data: data}
	return nil
}

func (m *memStore) danglingTrees() int {
	n := 0
	for _, o := range m.objs {
		if o.Type != gitpack.Tree {
			continue
		}
		for _, e := range decodeTree(o.Data) {
			if _, ok := m.objs[e.SHA]; !ok && e.Mode != 0o160000 {
				n++
			}
		}
	}
	return n
}

func tree() fstest.MapFS {
	return fstest.MapFS{
		"node_modules/a/index.js":       {Data: []byte("a"), Mode: 0o644},
		"node_modules/a/bin/run":        {Data: []byte("#!/bin/sh"), Mode: 0o755},
		"node_modules/.bin/run":         {Data: []byte("../a/bin/run"), Mode: fs.ModeSymlink | 0o777},
		"node_modules/empty/.keep":      {Data: nil, Mode: 0o644},
		"packages/p/node_modules/b/x":   {Data: []byte("b"), Mode: 0o644},
		"packages/p/src/tracked.js":     {Data: []byte("t"), Mode: 0o644},
		"node_modules/dup/copy-of-a.js": {Data: []byte("a"), Mode: 0o644},
	}
}

func opts() Options {
	return Options{Mount: "/work/app", Roots: []string{"node_modules", "packages/p/node_modules"}, Workers: 3}
}

func decodeTree(data []byte) []store.Entry {
	var out []store.Entry
	for len(data) > 0 {
		sp, nul := bytes.IndexByte(data, ' '), bytes.IndexByte(data, 0)
		mode, _ := strconv.ParseUint(string(data[:sp]), 8, 32)
		e := store.Entry{Name: string(data[sp+1 : nul]), Mode: uint32(mode)}
		copy(e.SHA[:], data[nul+1:nul+21])
		out = append(out, e)
		data = data[nul+21:]
	}
	return out
}

func decode(t *testing.T, m *memStore, sha gitpack.SHA) []store.Entry {
	t.Helper()
	o, ok := m.objs[sha]
	if !ok || o.Type != gitpack.Tree {
		t.Fatalf("tree %s is not stored", sha)
	}
	return decodeTree(o.Data)
}

func TestPackKeepsRootsPathsModesAndLinks(t *testing.T) {
	t.Parallel()
	m := newStore()
	fsys := tree()
	fsys["node_modules/.git/config"] = &fstest.MapFile{Data: []byte("x")}
	fsys["node_modules/a/.JJ"] = &fstest.MapFile{Data: []byte("y")}
	res, err := Pack(t.Context(), fsys, m, opts())
	if err != nil {
		t.Fatal(err)
	}
	if res.Files != 6 || res.Bytes != int64(len("a")+len("#!/bin/sh")+len("../a/bin/run")+0+len("b")+len("a")) {
		t.Errorf("files %d bytes %d", res.Files, res.Bytes)
	}
	top := decode(t, m, res.Tree)
	if len(top) != 2 || top[0].Name != "node_modules" || top[1].Name != "packages" {
		t.Fatalf("top = %+v, want node_modules and packages only: src/ is no root", top)
	}
	nm := decode(t, m, top[0].SHA)
	byName := map[string]store.Entry{}
	for _, e := range nm {
		byName[e.Name] = e
	}
	bin := decode(t, m, byName[".bin"].SHA)[0]
	if bin.Mode != 0o120000 || string(m.objs[bin.SHA].Data) != "../a/bin/run" {
		t.Errorf(".bin/run = %+v", bin)
	}
	run := decode(t, m, decode(t, m, byName["a"].SHA)[0].SHA)
	if run[0].Name != "run" || run[0].Mode != 0o100755 {
		t.Errorf("a/bin = %+v, want an executable run", run)
	}
	if _, ok := byName["empty"]; !ok {
		t.Error("a directory with a file was left out")
	}
}

func TestPackIsDeterministicAndRepeatStoresNothing(t *testing.T) {
	t.Parallel()
	m := newStore()
	first, err := Pack(t.Context(), tree(), m, opts())
	if err != nil {
		t.Fatal(err)
	}
	stored, puts := len(m.objs), m.puts
	o := opts()
	o.Workers = 1
	second, err := Pack(t.Context(), tree(), m, o)
	if err != nil || second != first {
		t.Fatalf("second = %+v, %v, want %+v", second, err, first)
	}
	if len(m.objs) != stored || m.puts != puts {
		t.Errorf("a repeat stored objects: %d puts, want %d", m.puts, puts)
	}
}

func TestAFailedPutNeverLeavesATreeThatNamesAMissingObject(t *testing.T) {
	t.Parallel()
	heavy(t)
	fsys := tree()
	fsys["node_modules/big"] = &fstest.MapFile{Data: bytes.Repeat([]byte("l"), gitpack.MaxObjectBytes+1)}
	pack := func(failAt int) (*memStore, error) {
		m := newStore()
		m.failAt = failAt
		o := opts()
		o.Workers, o.BatchObjects = 1, 2
		_, err := Pack(t.Context(), fsys, m, o)
		return m, err
	}
	whole, err := pack(0)
	if err != nil {
		t.Fatal(err)
	}
	if n := whole.danglingTrees(); n != 0 {
		t.Fatalf("a whole pack left %d dangling tree entries", n)
	}
	puts := whole.puts
	if puts < 4 {
		t.Fatalf("only %d puts: the batches and the large blob were not all failed in turn", puts)
	}
	var g errgroup.Group
	g.SetLimit(2)
	for failAt := 1; failAt <= puts; failAt++ {
		g.Go(func() error {
			m, err := pack(failAt)
			if n := m.danglingTrees(); n != 0 {
				return fmt.Errorf("failure at put %d left %d dangling tree entries", failAt, n)
			}
			if !errors.Is(err, errBoom) {
				return fmt.Errorf("failure at put %d: %v", failAt, err)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestBatchesStayWithinTheirLimits(t *testing.T) {
	t.Parallel()
	heavy(t)
	fsys := fstest.MapFS{}
	for i := range 4 {
		fsys[fmt.Sprintf("nm/b%d", i)] = &fstest.MapFile{Data: bytes.Repeat([]byte{byte('a' + i)}, 15<<20)}
	}
	m := newStore()
	if _, err := Pack(t.Context(), fsys, m, Options{Mount: "/w", Roots: []string{"nm"}, Workers: 4, BatchObjects: 3}); err != nil {
		t.Fatal(err)
	}
	for i, n := range m.sizes {
		if n > 3 || m.bytes[i] > 48<<20 {
			t.Errorf("put %d held %d objects and %d bytes, want at most 3 and 48 MiB", i, n, m.bytes[i])
		}
	}
	if len(m.sizes) < 3 {
		t.Errorf("%d puts, want the blobs split in more than one put", len(m.sizes))
	}
}

func TestRootsShareParentsInAnyOrder(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{"z/b/x": {Data: []byte("1")}, "a/x": {Data: []byte("2")}, "z/c/x": {Data: []byte("3")}}
	var want gitpack.SHA
	for i, roots := range [][]string{{"z/b", "a", "z/c"}, {"a", "z/b", "z/c"}, {"z/c", "z/b", "a"}} {
		res, err := Pack(t.Context(), fsys, newStore(), Options{Mount: "/w", Roots: roots})
		if err != nil {
			t.Fatal(err)
		}
		m := newStore()
		if _, err := Pack(t.Context(), fsys, m, Options{Mount: "/w", Roots: roots}); err != nil {
			t.Fatal(err)
		}
		if top := decode(t, m, res.Tree); len(top) != 2 {
			t.Errorf("roots %v: %d top entries, want a and z once each", roots, len(top))
		}
		if i == 0 {
			want = res.Tree
		} else if res.Tree != want {
			t.Errorf("roots %v: tree %s, want %s", roots, res.Tree, want)
		}
	}
}

type changingFS struct {
	fstest.MapFS
	gone   string
	grow   string
	opened map[string]int
	mu     sync.Mutex
}

func (c *changingFS) Open(name string) (fs.File, error) {
	c.mu.Lock()
	c.opened[name]++
	n := c.opened[name]
	c.mu.Unlock()
	if name == c.gone {
		return nil, fs.ErrNotExist
	}
	if name == c.grow && n > 1 {
		return fstest.MapFS{name: {Data: append(bytes.Clone(c.MapFS[name].Data), 'x')}}.Open(name)
	}
	return c.MapFS.Open(name)
}

func TestAFileThatChangesIsAnErrorAndNeverASilentSkip(t *testing.T) {
	t.Parallel()
	heavy(t)
	big := bytes.Repeat([]byte("l"), gitpack.MaxObjectBytes+1)
	for name, c := range map[string]*changingFS{
		"a file vanishes after the walk":   {MapFS: fstest.MapFS{"nm/a": {Data: []byte("1")}, "nm/b": {Data: []byte("2")}}, gone: "nm/b"},
		"a large file grows between reads": {MapFS: fstest.MapFS{"nm/big": {Data: big}}, grow: "nm/big"},
	} {
		c.opened = map[string]int{}
		if _, err := Pack(t.Context(), c, newStore(), Options{Mount: "/w", Roots: []string{"nm"}}); !errors.Is(err, ErrChanged) {
			t.Errorf("%s: error = %v, want ErrChanged", name, err)
		}
	}
}

func TestNegativeWorkersAreRefused(t *testing.T) {
	t.Parallel()
	for name, o := range map[string]Options{"workers": {Workers: -1}, "batch": {BatchObjects: -1}, "uploads": {Uploads: -1}} {
		o.Mount, o.Roots = "/w", []string{"node_modules"}
		if _, err := Pack(t.Context(), tree(), newStore(), o); err == nil {
			t.Errorf("a negative count of %s ran", name)
		}
	}
}

func TestPackRefusesWhatATreeCannotHold(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		fsys fstest.MapFS
		edit func(*Options)
		want error
	}{
		"fifo":         {fstest.MapFS{"nm/f": {Mode: fs.ModeNamedPipe}}, nil, ErrUnsupported},
		"setuid":       {fstest.MapFS{"nm/f": {Data: []byte("x"), Mode: fs.ModeSetuid | 0o755}}, nil, ErrUnsupported},
		"link":         {fstest.MapFS{"nm/l": {Data: []byte("/work/app/src/x"), Mode: fs.ModeSymlink}}, nil, ErrUnsupported},
		"too many":     {fstest.MapFS{"nm/a": {Data: []byte("x")}, "nm/b": {Data: []byte("y")}}, func(o *Options) { o.Limits.Files = 1 }, ErrTooLarge},
		"too big":      {fstest.MapFS{"nm/a": {Data: []byte("xxxx")}}, func(o *Options) { o.Limits.Bytes = 3 }, ErrTooLarge},
		"no file":      {fstest.MapFS{"nm/d": {Mode: fs.ModeDir | 0o755}}, nil, ErrEmpty},
		"missing root": {fstest.MapFS{}, nil, ErrEmpty},
		"linked root":  {fstest.MapFS{"nm": {Data: []byte("elsewhere"), Mode: fs.ModeSymlink}, "elsewhere/f": {Data: []byte("x")}}, nil, ErrUnsupported},
	} {
		o := Options{Mount: "/work/app", Roots: []string{"nm"}}
		if tc.edit != nil {
			tc.edit(&o)
		}
		if _, err := Pack(t.Context(), tc.fsys, newStore(), o); !errors.Is(err, tc.want) {
			t.Errorf("%s: error = %v, want %v", name, err, tc.want)
		}
	}
}

func TestPackAllowsALinkInsideARootAndOutsideTheMount(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{
		"nm/in":  {Data: []byte("/work/app/nm/x"), Mode: fs.ModeSymlink},
		"nm/out": {Data: []byte("/usr/bin/node"), Mode: fs.ModeSymlink},
	}
	if _, err := Pack(t.Context(), fsys, newStore(), Options{Mount: "/work/app", Roots: []string{"nm"}}); err != nil {
		t.Fatal(err)
	}
}

func TestPackStreamsALargeBlob(t *testing.T) {
	t.Parallel()
	heavy(t)
	big := bytes.Repeat([]byte("l"), gitpack.MaxObjectBytes+1)
	m := newStore()
	res, err := Pack(t.Context(), fstest.MapFS{"nm/big": {Data: big}}, m, Options{Mount: "/w", Roots: []string{"nm"}})
	if err != nil {
		t.Fatal(err)
	}
	if m.blobPuts != 1 || res.Bytes != int64(len(big)) {
		t.Errorf("blob puts %d bytes %d, want one streamed put", m.blobPuts, res.Bytes)
	}
}

type cancelStore struct {
	*memStore
	cancel context.CancelFunc
}

func (c cancelStore) PutBlob(context.Context, gitpack.SHA, int64, io.Reader) error {
	c.cancel()
	return context.Canceled
}

type countingFS struct {
	fstest.MapFS
	read *int64
}

type countingFile struct {
	fs.File
	read *int64
}

func (f countingFile) Read(b []byte) (int, error) {
	n, err := f.File.Read(b)
	*f.read += int64(n)
	return n, err
}

func (c countingFS) Open(name string) (fs.File, error) {
	f, err := c.MapFS.Open(name)
	return countingFile{f, c.read}, err
}

func TestACanceledUploadDoesNotReadTheRestOfTheFile(t *testing.T) {
	t.Parallel()
	heavy(t)
	size := gitpack.MaxObjectBytes + 1
	var read int64
	fsys := countingFS{fstest.MapFS{"nm/big": {Data: bytes.Repeat([]byte("l"), size)}}, &read}
	ctx, cancel := context.WithCancel(t.Context())
	_, err := Pack(ctx, fsys, cancelStore{newStore(), cancel}, Options{Mount: "/w", Roots: []string{"nm"}})
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrChanged) {
		t.Fatalf("error = %v, want the cancellation", err)
	}
	if read > int64(size)+1<<20 {
		t.Errorf("read %d bytes, want the first read of the file and no drain after the cancellation", read)
	}
}

type gateStore struct {
	*memStore
	mu2      sync.Mutex
	inflight int
	maxSeen  int
	together chan struct{}
	once     sync.Once
}

func (g *gateStore) PutObjects(ctx context.Context, o []gitpack.Object) error {
	g.mu2.Lock()
	g.inflight++
	g.maxSeen = max(g.maxSeen, g.inflight)
	if g.inflight == 2 {
		g.once.Do(func() { close(g.together) })
	}
	g.mu2.Unlock()
	select {
	case <-g.together:
	case <-ctx.Done():
	}
	g.mu2.Lock()
	g.inflight--
	g.mu2.Unlock()
	return g.memStore.PutObjects(ctx, o)
}

func TestBlobBatchesUploadAtOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fsys := fstest.MapFS{}
		for i := range 6 {
			fsys[fmt.Sprintf("nm/f%d", i)] = &fstest.MapFile{Data: []byte{byte(i)}}
		}
		g := &gateStore{memStore: newStore(), together: make(chan struct{})}
		if _, err := Pack(t.Context(), fsys, g, Options{Mount: "/w", Roots: []string{"nm"}, BatchObjects: 1, Uploads: 3, Workers: 2}); err != nil {
			t.Fatal(err)
		}
		if g.maxSeen < 2 {
			t.Errorf("at most %d puts at once, want at least 2", g.maxSeen)
		}
	})
}

func TestProgressCountsHashedUploadedAndSkippedBytes(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{"nm/a": {Data: []byte("aaaa")}, "nm/b": {Data: []byte("bb")}, "nm/l": {Data: []byte("a"), Mode: fs.ModeSymlink}}
	m := newStore()
	var first, second Progress
	if _, err := Pack(t.Context(), fsys, m, Options{Mount: "/w", Roots: []string{"nm"}, Progress: &first}); err != nil {
		t.Fatal(err)
	}
	if _, err := Pack(t.Context(), fsys, m, Options{Mount: "/w", Roots: []string{"nm"}, Progress: &second}); err != nil {
		t.Fatal(err)
	}
	if first.Files.Load() != 3 || first.Bytes.Load() != 7 || first.Skipped.Load() != 0 || first.Uploaded.Load() < 7 {
		t.Errorf("first run: files %d bytes %d uploaded %d skipped %d", first.Files.Load(), first.Bytes.Load(), first.Uploaded.Load(), first.Skipped.Load())
	}
	if second.Uploaded.Load() != 0 || second.Skipped.Load() != first.Uploaded.Load() {
		t.Errorf("second run uploaded %d and skipped %d, want 0 and %d", second.Uploaded.Load(), second.Skipped.Load(), first.Uploaded.Load())
	}
}

type blobGate struct {
	*memStore
	mu2      sync.Mutex
	inflight int
	maxSeen  int
	hold     chan struct{}
	failObjs bool
}

func (g *blobGate) PutBlob(ctx context.Context, sha gitpack.SHA, size int64, r io.Reader) error {
	g.mu2.Lock()
	g.inflight++
	g.maxSeen = max(g.maxSeen, g.inflight)
	g.mu2.Unlock()
	defer func() { g.mu2.Lock(); g.inflight--; g.mu2.Unlock() }()
	select {
	case <-g.hold:
	case <-ctx.Done():
		return ctx.Err()
	}
	return g.memStore.PutBlob(ctx, sha, size, r)
}

func (g *blobGate) PutObjects(ctx context.Context, o []gitpack.Object) error {
	if g.failObjs {
		return errBoom
	}
	return g.memStore.PutObjects(ctx, o)
}

func bigFile(b byte) *fstest.MapFile {
	return &fstest.MapFile{Data: bytes.Repeat([]byte{b}, gitpack.MaxObjectBytes+1)}
}

func TestLargeUploadsShareTheLimitOfPuts(t *testing.T) {
	t.Parallel()
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		fsys := fstest.MapFS{"nm/a": bigFile('a'), "nm/b": bigFile('b'), "nm/c": bigFile('c'), "nm/d": bigFile('d')}
		g := &blobGate{memStore: newStore(), hold: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			_, err := Pack(t.Context(), fsys, g, Options{Mount: "/w", Roots: []string{"nm"}, Uploads: 2, Workers: 4})
			done <- err
		}()
		synctest.Wait()
		g.mu2.Lock()
		seen := g.maxSeen
		g.mu2.Unlock()
		close(g.hold)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if seen != 2 {
			t.Errorf("%d large puts at once, want the limit of 2", seen)
		}
	})
}

func TestAFailedBatchPutEndsAPackThatWaitsInALargeUpload(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fsys := fstest.MapFS{"nm/a": {Data: []byte("a")}, "nm/b": {Data: []byte("b")}, "nm/c": bigFile('c')}
		g := &blobGate{memStore: newStore(), hold: make(chan struct{}), failObjs: true}
		_, err := Pack(t.Context(), fsys, g, Options{Mount: "/w", Roots: []string{"nm"}, BatchObjects: 1, Workers: 1})
		if !errors.Is(err, errBoom) {
			t.Fatalf("error = %v, want the failed put", err)
		}
	})
}

// A pod can swap a declared root, or a directory on the way to it, for a link. A pack over the confined file system
// of the mount refuses every such link, whether it leaves the mount or stays inside it, and stores no file below it.
func TestPackOverARootedMountNeverFollowsALinkOnTheWayToARoot(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		roots []string
		link  func(base string) string
	}{
		"root out of the mount":   {[]string{"nm"}, func(b string) string { return filepath.Join(b, "outside") }},
		"parent out of the mount": {[]string{"nm/inner"}, func(b string) string { return filepath.Join(b, "outside") }},
		"root inside the mount":   {[]string{"nm"}, func(string) string { return "real" }},
		"parent inside the mount": {[]string{"nm/inner"}, func(string) string { return "real" }},
	} {
		base := t.TempDir()
		mount := filepath.Join(base, "mount")
		for _, d := range []string{filepath.Join(mount, "real", "inner"), filepath.Join(base, "outside", "inner")} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(d, "secret"), []byte("grant key"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Symlink(tc.link(base), filepath.Join(mount, "nm")); err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(mount)
		if err != nil {
			t.Fatal(err)
		}
		st := newStore()
		_, err = Pack(t.Context(), root.FS(), st, Options{Mount: "/work/app", Roots: tc.roots})
		_ = root.Close()
		if !errors.Is(err, ErrUnsupported) || len(st.objs) != 0 {
			t.Errorf("%s: Pack = %v with %d stored objects, want ErrUnsupported and no object", name, err, len(st.objs))
		}
	}
}

func TestPackReadsFilesBelowTheOpenRoot(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := root.Mkdir("nm", 0700); err != nil {
		t.Fatal(err)
	}
	if err := root.WriteFile("nm/a", []byte("one"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Pack(t.Context(), Files(root), newStore(), Options{Mount: "/w", Roots: []string{"nm"}}); err != nil {
		t.Fatal(err)
	}
}
