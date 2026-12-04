package layerpack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strconv"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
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
	data, err := io.ReadAll(r)
	if err != nil || int64(len(data)) != size || gitpack.Hash(gitpack.Blob, data) != sha {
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
	res, err := Pack(t.Context(), tree(), m, opts())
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
	fsys := tree()
	fsys["node_modules/big"] = &fstest.MapFile{Data: bytes.Repeat([]byte("l"), gitpack.MaxObjectBytes+1)}
	for failAt := 1; ; failAt++ {
		m := newStore()
		m.failAt = failAt
		o := opts()
		o.Workers, o.BatchObjects = 1, 2
		_, err := Pack(t.Context(), fsys, m, o)
		if n := m.danglingTrees(); n != 0 {
			t.Fatalf("failure at put %d left %d dangling tree entries", failAt, n)
		}
		if err == nil {
			if failAt < 5 {
				t.Fatalf("only %d puts: the batches and the large blob were not all failed in turn", failAt-1)
			}
			return
		}
		if !errors.Is(err, errBoom) {
			t.Fatal(err)
		}
	}
}

func TestBatchesStayWithinTheirLimits(t *testing.T) {
	t.Parallel()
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
	if _, err := Pack(t.Context(), tree(), newStore(), Options{Mount: "/w", Roots: []string{"node_modules"}, Workers: -1}); err == nil {
		t.Error("a negative worker count ran")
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
