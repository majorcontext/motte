// Package transporttest is the conformance suite of transport.Transport. Every implementation runs Run from a
// top-level test.
package transporttest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/eintr"
	"go.majorcontext.com/motte/internal/vfs/merged"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

var baseLeaves = map[string]string{"a": "A", "b": "B", "f": "F", "g": "G", "d/x": "X", "e/y": "Y"}

type scenario struct {
	name  string
	steps []step
}

type step struct {
	do      func(t *testing.T, e env)
	dirty   string
	refused bool
}

type env struct {
	v   view
	att transport.Attachment
}

func (e env) read(t *testing.T, p, want string) {
	t.Helper()
	if got, err := e.v.read(p); err != nil || got != want {
		t.Fatalf("%s reads %q, %v, want %q", p, got, err, want)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var scenarios = []scenario{
	{"create", []step{{func(t *testing.T, e env) { must(t, e.v.create("n", "new")); e.read(t, "n", "new") }, "n:file", false}}},
	{"write", []step{{func(t *testing.T, e env) { must(t, e.v.write("a", 1, "Z")); e.read(t, "a", "AZ") }, "a:file", false}}},
	{"truncate", []step{
		{func(t *testing.T, e env) { must(t, e.v.truncate("a", 0)); e.read(t, "a", "") }, "a:file", false},
		{func(t *testing.T, e env) { must(t, e.v.truncate("a", 3)); e.read(t, "a", "\x00\x00\x00") }, "a:file", false},
	}},
	{"chmod", []step{
		{func(t *testing.T, e env) { must(t, e.v.chmod("f", 0o755)); e.read(t, "f", "F") }, "f:file:exec", false},
		{func(t *testing.T, e env) { must(t, e.v.chmod("f", 0o644)) }, "", false},
	}},
	{"mkdir", []step{{func(t *testing.T, e env) { must(t, e.v.mkdir("m")) }, "m:dir", false}}},
	{"symlink", []step{{func(t *testing.T, e env) { must(t, e.v.symlink("s", "a")) }, "s:symlink", false}}},
	{"rename of a file", []step{{func(t *testing.T, e env) { must(t, e.v.rename("b", "c")); e.read(t, "c", "B") }, "b:deleted c:file", false}}},
	{"rename of a base directory", []step{{func(t *testing.T, e env) { must(t, e.v.rename("d", "dd")); e.read(t, "dd/x", "X") }, "d:deleted dd/x:file", false}}},
	{"unlink", []step{{func(t *testing.T, e env) { must(t, e.v.remove("a", false)) }, "a:deleted", false}}},
	{"rmdir", []step{
		{func(t *testing.T, e env) { must(t, e.v.remove("e/y", false)) }, "e/y:deleted", false},
		{func(t *testing.T, e env) { must(t, e.v.remove("e", true)) }, "e:deleted", false},
	}},
	{"replace by rename", []step{{func(t *testing.T, e env) { must(t, e.v.rename("f", "g")); e.read(t, "g", "F") }, "f:deleted g:file", false}}},
	{"rename over a non-empty directory", []step{
		{func(t *testing.T, e env) {
			if err := e.v.rename("d", "e"); !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
				t.Fatalf("rename of a directory over a non-empty directory answers %v, want ENOTEMPTY or EEXIST", err)
			}
			e.read(t, "d/x", "X")
			e.read(t, "e/y", "Y")
		}, "", true},
	}},
	{"exclusive create", []step{
		{func(t *testing.T, e env) {
			if err := e.v.create("a", "x"); !errors.Is(err, fs.ErrExist) {
				t.Fatalf("create of an existing name answers %v, want EEXIST", err)
			}
			e.read(t, "a", "A")
		}, "", true},
		{func(t *testing.T, e env) { must(t, e.v.create("n", "1")) }, "n:file", false},
		{func(t *testing.T, e env) {
			if err := e.v.create("n", "2"); !errors.Is(err, fs.ErrExist) {
				t.Fatalf("second create answers %v, want EEXIST", err)
			}
			e.read(t, "n", "1")
		}, "n:file", true},
	}},
	{"barrier", []step{
		{func(t *testing.T, e env) {
			must(t, e.v.create("n", "bytes"))
			must(t, e.v.write("a", 0, "Q"))
			must(t, e.att.Barrier(t.Context()))
			e.read(t, "n", "bytes")
			e.read(t, "a", "Q")
		}, "a:file n:file", false},
	}},
}

// Run attaches a fresh workspace for each scenario of the contract and applies its steps through Path, or through
// merged.FS when Path is empty. After every step the dirty set equals the expected one, and a step that changes the
// view changes the token. A refused step leaves the dirty set as it was, and the token too unless the transport reports an unsettled one. A Detach
// that fails leaves the attachment served, and the transport must implement Faulter to prove it.
func Run(t *testing.T, newTransport func(t *testing.T) transport.Transport) {
	t.Helper()
	if len(scenarios) == 0 {
		t.Fatal("the suite has no scenario")
	}
	t.Run("validate", func(t *testing.T) {
		t.Parallel()
		runValidate(t, newTransport)
	})
	t.Run("operation statistics", func(t *testing.T) {
		t.Parallel()
		runOperationStats(t, newTransport)
	})
	t.Run("failed detach", func(t *testing.T) {
		t.Parallel()
		runFailedDetach(t, newTransport)
	})
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			w := NewWorkspace(t, baseLeaves)
			att, err := newTransport(t).Attach(ctx, w)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := att.Detach(context.Background()); err != nil {
					t.Errorf("detach: %v", err)
				}
				if err := att.Detach(context.Background()); err != nil {
					t.Errorf("second detach: %v", err)
				}
			})
			defer func() {
				if t.Failed() {
					dumpMountState(t, w.StateDir, w.Target)
				}
			}()
			e := env{v: viewOf(t, att), att: att}
			dirty := render(t, att)
			if dirty != "" {
				t.Fatalf("a fresh attachment has the dirty set %q", dirty)
			}
			for i, s := range sc.steps {
				before := token(t, att)
				s.do(t, e)
				got, after := render(t, att), token(t, att)
				switch {
				case got != s.dirty:
					t.Fatalf("step %d: dirty %q, want %q", i, got, s.dirty)
				case !s.refused && after == before:
					t.Fatalf("step %d: the token %q did not change", i, after)
				case s.refused && after != before && !strings.Contains(before+after, ":unsettled."):
					t.Fatalf("step %d: a refused call moved the token from %q to %q", i, before, after)
				}
			}
		})
	}
}

// Faulter is implemented by the transport that a test passes to Run when it can make Detach fail. The suite calls
// FailDetach, then Barrier, then writes once more, then Detach: the fault must hit the final flush of that Detach,
// after the late write. The returned heal undoes the fault; it is nil when the fault cannot be undone.
type Faulter interface {
	FailDetach(t *testing.T, a transport.Attachment) (heal func())
}

func runFailedDetach(t *testing.T, newTransport func(t *testing.T) transport.Transport) {
	tr := newTransport(t)
	f, ok := tr.(Faulter)
	if !ok {
		t.Fatal("the transport has no fault seam for Detach")
	}
	ctx := t.Context()
	att, err := tr.Attach(ctx, NewWorkspace(t, baseLeaves))
	if err != nil {
		t.Fatal(err)
	}
	e := env{v: viewOf(t, att), att: att}
	must(t, e.v.create("n", "kept"))
	heal := f.FailDetach(t, att)
	must(t, att.Barrier(ctx))
	must(t, e.v.create("late", "after the barrier"))
	if err := att.Detach(ctx); err == nil {
		t.Fatal("a Detach that hit the fault answered nil")
	}
	e.read(t, "n", "kept")
	e.read(t, "a", "A")
	if got := render(t, att); !strings.Contains(got, "n:file") || !strings.Contains(got, "late:file") {
		t.Fatalf("after the failed Detach the dirty set is %q, want n and late", got)
	}
	if heal == nil {
		if err := att.Detach(ctx); err == nil {
			t.Fatal("a repeated Detach answered nil while the fault stands")
		}
		return
	}
	heal()
	must(t, att.Detach(ctx))
	must(t, att.Detach(ctx))
}

// Invalidator is implemented by the transport that a test passes to Run when it implements transport.Validator: it
// returns a copy of w that the transport must refuse by its names alone.
type Invalidator interface {
	InvalidWorkspace(w transport.Workspace) transport.Workspace
}

func runValidate(t *testing.T, newTransport func(t *testing.T) transport.Transport) {
	tr := newTransport(t)
	v, ok := tr.(transport.Validator)
	if !ok {
		t.Skip("the transport does not implement transport.Validator, so it refuses no workspace by its names")
	}
	inv, ok := tr.(Invalidator)
	if !ok {
		t.Fatal("the transport implements Validator and has no Invalidator to name a workspace it refuses")
	}
	good := NewWorkspace(t, baseLeaves)
	if err := v.Validate(good); err != nil {
		t.Fatalf("Validate refuses a valid workspace: %v", err)
	}
	bad := inv.InvalidWorkspace(good)
	root := filepath.Dir(good.StateDir)
	before := tree(t, root)
	if err := v.Validate(bad); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("Validate answers %v for a refused workspace, want ErrInvalid", err)
	}
	if _, err := tr.Attach(t.Context(), bad); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("Attach answers %v for a refused workspace, want ErrInvalid", err)
	}
	if after := tree(t, root); after != before {
		t.Fatalf("a refused workspace changed the filesystem:\nbefore %s\nafter  %s", before, after)
	}
}

func tree(t *testing.T, root string) string {
	t.Helper()
	var out []string
	must(t, filepath.WalkDir(root, func(p string, _ fs.DirEntry, err error) error {
		out = append(out, p)
		return err
	}))
	return strings.Join(out, "\n")
}

func token(t *testing.T, a transport.Attachment) string {
	t.Helper()
	tok, err := a.Token(nil)
	must(t, err)
	return tok.String("b")
}

func render(t *testing.T, a transport.Attachment) string {
	t.Helper()
	es, _, err := a.Dirty(t.Context(), nil)
	must(t, err)
	var out []string
	for _, e := range es {
		s := e.Path + ":" + e.Kind
		if e.Opaque {
			s += ":opaque"
		}
		if e.Exec {
			s += ":exec"
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

type view interface {
	create(p, body string) error
	write(p string, off int64, s string) error
	truncate(p string, n int64) error
	chmod(p string, mode uint32) error
	mkdir(p string) error
	symlink(p, target string) error
	rename(from, to string) error
	remove(p string, dir bool) error
	read(p string) (string, error)
	list(p string) ([]string, error)
}

func viewOf(t *testing.T, a transport.Attachment) view {
	t.Helper()
	if p := a.Path(); p != "" {
		return osView{p}
	}
	d, ok := a.(interface{ FS() *merged.FS })
	if !ok {
		t.Fatal("an attachment with no path serves no merged.FS")
	}
	return fsView{ctx: t.Context(), f: d.FS()}
}

type osView struct{ root string }

func (v osView) path(p string) string { return filepath.Join(v.root, p) }

func (v osView) create(p, body string) error {
	f, err := os.OpenFile(v.path(p), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteString(body)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

func (v osView) write(p string, off int64, s string) error {
	f, err := os.OpenFile(v.path(p), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteAt([]byte(s), off)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

func (v osView) truncate(p string, n int64) error  { return os.Truncate(v.path(p), n) }
func (v osView) chmod(p string, mode uint32) error { return os.Chmod(v.path(p), fs.FileMode(mode)) }
func (v osView) mkdir(p string) error              { return os.Mkdir(v.path(p), 0o755) }
func (v osView) symlink(p, target string) error    { return os.Symlink(target, v.path(p)) }
func (v osView) rename(from, to string) error      { return os.Rename(v.path(from), v.path(to)) }
func (v osView) remove(p string, _ bool) error     { return os.Remove(v.path(p)) }

func (v osView) read(p string) (string, error) {
	b, err := os.ReadFile(v.path(p))
	return string(b), err
}

func (v osView) list(p string) ([]string, error) {
	es, err := os.ReadDir(v.path(p))
	names := make([]string, len(es))
	for i, e := range es {
		names[i] = e.Name()
	}
	return names, err
}

type fsView struct {
	ctx context.Context
	f   *merged.FS
}

func (v fsView) walk(p string) (merged.Entry, error) {
	cur := merged.Entry{Handle: merged.RootHandle}
	for _, name := range strings.Split(p, "/") {
		var err error
		if cur, err = v.f.Lookup(v.ctx, cur.Handle, name); err != nil {
			return merged.Entry{}, err
		}
	}
	return cur, nil
}

func (v fsView) parent(p string) (merged.Handle, string, error) {
	dir, name := filepath.Split(p)
	if dir == "" {
		return merged.RootHandle, name, nil
	}
	e, err := v.walk(strings.TrimSuffix(dir, "/"))
	return e.Handle, name, err
}

func (v fsView) create(p, body string) error {
	d, name, err := v.parent(p)
	if err != nil {
		return err
	}
	e, err := v.f.Create(v.ctx, d, name, 0o644)
	if err != nil {
		return err
	}
	_, err = v.f.Write(v.ctx, e.Handle, 0, []byte(body))
	return err
}

func (v fsView) write(p string, off int64, s string) error {
	e, err := v.walk(p)
	if err != nil {
		return err
	}
	_, err = v.f.Write(v.ctx, e.Handle, off, []byte(s))
	return err
}

func (v fsView) setattr(p string, a merged.SetAttr) error {
	e, err := v.walk(p)
	if err != nil {
		return err
	}
	_, err = v.f.SetAttr(v.ctx, e.Handle, a)
	return err
}

func (v fsView) truncate(p string, n int64) error  { return v.setattr(p, merged.SetAttr{Size: &n}) }
func (v fsView) chmod(p string, mode uint32) error { return v.setattr(p, merged.SetAttr{Mode: &mode}) }

func (v fsView) mkdir(p string) error {
	d, name, err := v.parent(p)
	if err == nil {
		_, err = v.f.Mkdir(v.ctx, d, name, 0o755)
	}
	return err
}

func (v fsView) symlink(p, target string) error {
	d, name, err := v.parent(p)
	if err == nil {
		_, err = v.f.Symlink(v.ctx, d, name, target)
	}
	return err
}

func (v fsView) rename(from, to string) error {
	od, on, err := v.parent(from)
	if err != nil {
		return err
	}
	nd, nn, err := v.parent(to)
	if err != nil {
		return err
	}
	return v.f.Rename(v.ctx, od, on, nd, nn)
}

func (v fsView) remove(p string, dir bool) error {
	d, name, err := v.parent(p)
	switch {
	case err != nil:
		return err
	case dir:
		return v.f.Rmdir(v.ctx, d, name)
	}
	return v.f.Unlink(v.ctx, d, name)
}

func (v fsView) read(p string) (string, error) {
	e, err := v.walk(p)
	if err != nil {
		return "", err
	}
	b, err := v.f.Read(v.ctx, e.Handle, 0, int(e.Size))
	return string(b), err
}

func (v fsView) list(p string) ([]string, error) {
	e, err := v.walk(p)
	if err != nil {
		return nil, err
	}
	es, err := v.f.ReadDir(v.ctx, e.Handle)
	names := make([]string, len(es))
	for i, c := range es {
		names[i] = c.Name
	}
	return names, err
}

type memStore struct {
	store.Store
	root  gitpack.SHA
	blobs map[gitpack.SHA][]byte
	trees map[gitpack.SHA]*store.Tree
	// fetch runs before the store answers for a blob.
	fetch func(gitpack.SHA)
}

func (m *memStore) hookFetch(s gitpack.SHA) {
	if m.fetch != nil {
		m.fetch(s)
	}
}

func (m *memStore) Commit(ctx context.Context, _ gitpack.SHA) (gitpack.SHA, time.Time, error) {
	return m.root, time.Unix(1700000000, 0), ctx.Err()
}

func (m *memStore) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([][]byte, len(shas))
	for i, s := range shas {
		m.hookFetch(s)
		b, ok := m.blobs[s]
		if !ok {
			return nil, fmt.Errorf("no blob %s", s)
		}
		out[i] = b
	}
	return out, nil
}

func (m *memStore) OpenBlob(ctx context.Context, s gitpack.SHA) (int64, io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	m.hookFetch(s)
	b, ok := m.blobs[s]
	if !ok {
		return 0, nil, fmt.Errorf("no blob %s", s)
	}
	return int64(len(b)), io.NopCloser(bytes.NewReader(b)), nil
}

// TreeBulk answers the requested tree alone, so a cache that asks for a subtree later asks the store again.
func (m *memStore) TreeBulk(ctx context.Context, sha gitpack.SHA, _ int) ([]*store.Tree, error) {
	t, ok := m.trees[sha]
	if err := ctx.Err(); err != nil || !ok {
		return nil, errors.Join(err, errors.New("tree unavailable"))
	}
	return []*store.Tree{t}, nil
}

type dirNode struct {
	kids map[string]*dirNode
	leaf *store.Entry
}

func NewWorkspace(t *testing.T, leaves map[string]string) transport.Workspace {
	t.Helper()
	return NewWorkspaceFetching(t, leaves, nil)
}

// NewWorkspaceFetching is NewWorkspace with a store that calls fetch before it answers for a blob, so a test can hold
// a fetch.
func NewWorkspaceFetching(t *testing.T, leaves map[string]string, fetch func(gitpack.SHA)) transport.Workspace {
	t.Helper()
	ms := &memStore{blobs: map[gitpack.SHA][]byte{}, trees: map[gitpack.SHA]*store.Tree{}, fetch: fetch}
	c := store.NewCache(ms, t.TempDir())
	root := &dirNode{kids: map[string]*dirNode{}}
	for p, body := range leaves {
		sha := gitpack.Hash(gitpack.Blob, []byte(body))
		ms.blobs[sha] = []byte(body)
		d := root
		parts := strings.Split(p, "/")
		for _, name := range parts[:len(parts)-1] {
			if d.kids[name] == nil {
				d.kids[name] = &dirNode{kids: map[string]*dirNode{}}
			}
			d = d.kids[name]
		}
		name := parts[len(parts)-1]
		d.kids[name] = &dirNode{leaf: &store.Entry{Name: name, Mode: 0o100644, SHA: sha, Size: int64(len(body))}}
	}
	var encode func(d *dirNode) gitpack.SHA
	encode = func(d *dirNode) gitpack.SHA {
		var es []store.Entry
		for _, name := range slices.Sorted(maps.Keys(d.kids)) {
			k := d.kids[name]
			if k.leaf != nil {
				es = append(es, *k.leaf)
				continue
			}
			es = append(es, store.Entry{Name: name, Mode: 0o40000, SHA: encode(k)})
		}
		sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		t := store.NewTree(sha, es)
		ms.trees[sha] = t
		c.AddTree(t)
		return sha
	}
	ms.root = encode(root)
	state := t.TempDir()
	return transport.Workspace{Cache: c, Base: gitpack.Hash(gitpack.Commit, []byte("commit")), StateDir: filepath.Join(state, "vol"), Target: filepath.Join(state, "target"), UID: uint32(os.Getuid()), GID: uint32(os.Getgid()), Telemetry: capturedTelemetry(t)}
}

// ReadSomeNames reads the next few names of an open directory with one small getdents call, so nothing but the kernel
// remembers how far the listing got. It returns no name at the end.
func ReadSomeNames(dir *os.File) ([]string, error) {
	buf := make([]byte, 512)
	var n int
	if err := eintr.Do(func() (err error) { n, err = syscall.ReadDirent(int(dir.Fd()), buf); return err }); err != nil {
		return nil, err
	}
	_, _, names := syscall.ParseDirent(buf[:n], -1, nil)
	return names, nil
}
