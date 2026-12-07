package merged_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/store"
	"github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

type memStore struct {
	store.Store
	blobs map[gitpack.SHA][]byte
	calls *atomic.Int64
}

func (m memStore) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	if m.calls != nil {
		m.calls.Add(1)
	}
	out := make([][]byte, len(shas))
	for i, s := range shas {
		b, ok := m.blobs[s]
		if !ok {
			return nil, fmt.Errorf("no blob %s", s)
		}
		out[i] = b
	}
	return out, nil
}

func (m memStore) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	return nil, errors.New("tree unavailable")
}

func (m memStore) OpenBlob(_ context.Context, s gitpack.SHA) (int64, io.ReadCloser, error) {
	b, ok := m.blobs[s]
	if !ok {
		return 0, nil, fmt.Errorf("no blob %s", s)
	}
	return int64(len(b)), io.NopCloser(bytes.NewReader(b)), nil
}

// dirNode is a directory of the base tree under construction.
type dirNode struct {
	kids map[string]*dirNode
	leaf *store.Entry
}

// buildBase makes a base tree from leaves. "p" is a file, "p*" an executable and "p@" a symlink whose content is
// the target. A size in sizes replaces the size of the entry and the blob is not stored.
func buildBase(t testing.TB, leaves map[string]string, sizes map[string]int64) *lower.VFS {
	return buildBaseOf(t, leaves, sizes, false)
}

// coldBase is the base of buildBase with only the root tree in the cache: every other tree and every blob is unavailable.
func coldBase(t testing.TB, leaves map[string]string) *lower.VFS {
	return buildBaseOf(t, leaves, nil, true)
}

func buildBaseOf(t testing.TB, leaves map[string]string, sizes map[string]int64, cold bool) *lower.VFS {
	return buildBaseCounted(t, leaves, sizes, cold, nil)
}

func buildBaseCounted(t testing.TB, leaves map[string]string, sizes map[string]int64, cold bool, calls *atomic.Int64) *lower.VFS {
	return buildBaseWith(t, leaves, sizes, cold, calls, tel.Telemetry{})
}

func buildBaseWith(t testing.TB, leaves map[string]string, sizes map[string]int64, cold bool, calls *atomic.Int64, telemetry tel.Telemetry) *lower.VFS {
	t.Helper()
	c := store.NewCache(nil, t.TempDir())
	ms := memStore{blobs: map[gitpack.SHA][]byte{}, calls: calls}
	c.Store = ms
	root := &dirNode{kids: map[string]*dirNode{}}
	for p, body := range leaves {
		mode := uint32(0o100644)
		switch {
		case strings.HasSuffix(p, "*"):
			p, mode = strings.TrimSuffix(p, "*"), 0o100755
		case strings.HasSuffix(p, "@"):
			p, mode = strings.TrimSuffix(p, "@"), 0o120000
		}
		sha := gitpack.Hash(gitpack.Blob, []byte(body))
		ms.blobs[sha] = []byte(body)
		e := store.Entry{Mode: mode, SHA: sha, Size: int64(len(body))}
		if n, ok := sizes[p]; ok {
			e.Size = n
		}
		d := root
		parts := strings.Split(p, "/")
		for _, name := range parts[:len(parts)-1] {
			if d.kids[name] == nil {
				d.kids[name] = &dirNode{kids: map[string]*dirNode{}}
			}
			d = d.kids[name]
		}
		e.Name = parts[len(parts)-1]
		d.kids[e.Name] = &dirNode{leaf: &e}
	}
	var encode func(d *dirNode) gitpack.SHA
	encode = func(d *dirNode) gitpack.SHA {
		var es []store.Entry
		for name, k := range d.kids {
			if k.leaf != nil {
				es = append(es, *k.leaf)
				continue
			}
			es = append(es, store.Entry{Name: name, Mode: 0o40000, SHA: encode(k)})
		}
		sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		if !cold || d == root {
			c.AddTree(store.NewTree(sha, es))
		}
		return sha
	}
	v, err := lower.New(t.Context(), lower.Config{Store: ms, Cache: c, Tree: encode(root), TreeTime: time.Unix(1700000000, 0), UID: 501, GID: 20, Telemetry: telemetry})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	if cold {
		clear(ms.blobs)
	}
	return v
}

type fx struct {
	t     *testing.T
	disk  *upperstore.FakeDisk
	base  *lower.VFS
	fs    *merged.FS
	boots int
	clk   *quartz.Mock
	hook  func(merged.Point)
}

func newFx(t *testing.T, leaves map[string]string) *fx {
	t.Helper()
	return newFxOn(t, buildBase(t, leaves, nil))
}

func newFxOn(t *testing.T, base *lower.VFS) *fx {
	t.Helper()
	x := &fx{t: t, disk: upperstore.NewFakeDisk(), base: base, clk: quartz.NewMock(t)}
	x.open()
	return x
}

func (x *fx) open() {
	x.t.Helper()
	x.boots++
	att, err := direct.Transport{Merged: merged.Options{Base: x.base, Disk: x.disk, Dir: "/u", Boot: fmt.Sprint("b", x.boots), Clock: x.clk, UID: 501, GID: 20, Hook: func(p merged.Point) {
		if x.hook != nil {
			x.hook(p)
		}
	}}}.Attach(x.t.Context(), transport.Workspace{})
	if err != nil {
		x.t.Fatal(err)
	}
	x.fs = att.(*direct.Attachment).FS()
}

// crash stops the disk as mode says and opens the file system again, as a new process does.
func (x *fx) crash(mode upperstore.CrashMode, seed int64) {
	x.t.Helper()
	x.disk.Crash(mode, seed)
	x.disk.Restart()
	x.open()
}

func ok(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (x *fx) walk(p string) merged.Entry {
	x.t.Helper()
	e, err := x.try(p)
	ok(x.t, err)
	return e
}

func (x *fx) try(p string) (merged.Entry, error) {
	cur := merged.Entry{Handle: merged.RootHandle}
	if p == "" {
		return cur, nil
	}
	for _, name := range strings.Split(p, "/") {
		var err error
		if cur, err = x.fs.Lookup(x.t.Context(), cur.Handle, name); err != nil {
			return merged.Entry{}, err
		}
	}
	return cur, nil
}

func (x *fx) parent(p string) (merged.Handle, string) {
	i := strings.LastIndexByte(p, '/')
	if i < 0 {
		return merged.RootHandle, p
	}
	return x.walk(p[:i]).Handle, p[i+1:]
}

func (x *fx) read(h merged.Handle) string {
	x.t.Helper()
	a, err := x.fs.GetAttr(x.t.Context(), h)
	ok(x.t, err)
	b, err := x.fs.Read(x.t.Context(), h, 0, int(a.Size))
	ok(x.t, err)
	return string(b)
}

func (x *fx) text(p string) string { x.t.Helper(); return x.read(x.walk(p).Handle) }

func (x *fx) write(h merged.Handle, off int64, s string) {
	x.t.Helper()
	n, err := x.fs.Write(x.t.Context(), h, off, []byte(s))
	ok(x.t, err)
	if n != len(s) {
		x.t.Fatalf("wrote %d of %d bytes", n, len(s))
	}
}

func (x *fx) size(h merged.Handle, n int64) {
	x.t.Helper()
	_, err := x.fs.SetAttr(x.t.Context(), h, merged.SetAttr{Size: &n})
	ok(x.t, err)
}

func (x *fx) create(p, body string) merged.Entry {
	x.t.Helper()
	d, name := x.parent(p)
	e, err := x.fs.Create(x.t.Context(), d, name, 0o644)
	ok(x.t, err)
	if body != "" {
		x.write(e.Handle, 0, body)
	}
	return e
}

func (x *fx) names(p string) []string {
	x.t.Helper()
	es, err := x.fs.ReadDir(x.t.Context(), x.walk(p).Handle)
	ok(x.t, err)
	var out []string
	for _, e := range es {
		out = append(out, e.Name)
	}
	slices.Sort(out)
	return out
}

func (x *fx) token() string {
	x.t.Helper()
	tok, err := x.fs.Token(nil)
	ok(x.t, err)
	return tok.String("b")
}

func (x *fx) dirty() string { x.t.Helper(); return x.dirtyFmt(false) }

func (x *fx) dirtyFmt(exec bool) string {
	x.t.Helper()
	es, _, err := x.fs.Dirty(x.t.Context(), nil)
	ok(x.t, err)
	var out []string
	for _, e := range es {
		s := e.Path + ":" + e.Kind
		if e.Opaque {
			s += ":opaque"
		}
		if exec && e.Exec {
			s += ":exec"
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

func newDisk() *upperstore.FakeDisk { return upperstore.NewFakeDisk() }

func (x *fx) read2(h merged.Handle, off int64, n int) string {
	x.t.Helper()
	b, err := x.fs.Read(x.t.Context(), h, off, n)
	ok(x.t, err)
	return string(b)
}

func (x *fx) tokenNoWait() string { return x.token() }
