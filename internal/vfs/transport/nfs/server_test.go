package nfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	billy "github.com/go-git/go-billy/v5"
	gonfs "github.com/willscott/go-nfs"
	nfsclient "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/transport/direct"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
)

type export struct {
	t    *testing.T
	d    *direct.Attachment
	dir  string
	tab  *table
	fs   *FS
	a    *Attachment
	stop func()
	addr *net.TCPAddr
}

type exportCfg struct {
	wrap  func(*handler) gonfs.Handler
	fetch func(gitpack.SHA)
}

type exportOpt func(*exportCfg)

// withHandler serves the handler that wrap returns for the one of the export.
func withHandler(wrap func(*handler) gonfs.Handler) exportOpt {
	return func(c *exportCfg) { c.wrap = wrap }
}

// withFetch calls fetch before the store answers for a blob.
func withFetch(fetch func(gitpack.SHA)) exportOpt {
	return func(c *exportCfg) { c.fetch = fetch }
}

func config(opts []exportOpt) exportCfg {
	var c exportCfg
	for _, o := range opts {
		o(&c)
	}
	return c
}

// serveExport serves a workspace at the state directory dir on the port of the previous run, as a restarted daemon does.
func serveExport(t *testing.T, leaves map[string]string, dir string, opts ...exportOpt) *export {
	t.Helper()
	w := transporttest.NewWorkspaceFetching(t, leaves, config(opts).fetch)
	in, err := direct.Transport{}.Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	return startExport(t, in.(*direct.Attachment), dir, opts...)
}

func startExport(t *testing.T, d *direct.Attachment, dir string, opts ...exportOpt) *export {
	t.Helper()
	tab, err := openTable(dir + "/handles.log")
	if err != nil {
		t.Fatal(err)
	}
	fsid, err := exportID(dir)
	if err != nil {
		t.Fatal(err)
	}
	l, err := listen(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	srv := newServer(d.FS(), tab, dir+"/side", fsid, uint32(os.Getuid()))
	h := srv.Handler.(*handler)
	if wrap := config(opts).wrap; wrap != nil {
		srv.Handler = wrap(h)
	}
	done := make(chan struct{})
	go func() { _ = srv.Serve(l); close(done) }()
	a := &Attachment{srv: srv, l: l, tab: tab, served: done}
	x := &export{t: t, d: d, dir: dir, tab: tab, fs: h.fs, a: a, addr: l.Addr().(*net.TCPAddr)}
	x.stop = func() { _ = a.stop() }
	t.Cleanup(func() { x.stop(); _ = d.Detach(context.Background()) })
	return x
}

func (x *export) connect(uid uint32) (*nfsclient.Target, error) {
	c, err := nfsclient.DialServiceAtPort("127.0.0.1", x.addr.Port)
	if err != nil {
		return nil, err
	}
	tgt, err := (&nfsclient.Mount{Client: c}).Mount("/", rpc.NewAuthUnix("test", uid, uid).Auth())
	if err == nil {
		x.t.Cleanup(tgt.Close)
	}
	return tgt, err
}

func (x *export) mount() *nfsclient.Target {
	x.t.Helper()
	tgt, err := x.connect(uint32(os.Getuid()))
	if err != nil {
		x.t.Fatal(err)
	}
	return tgt
}

func TestRenameOverNonEmptyDirectory(t *testing.T) {
	t.Parallel()
	x := serveExport(t, map[string]string{"d/x": "X", "e/y": "Y"}, t.TempDir())
	if err := x.mount().Rename("/d", "/e"); !nfsclient.IsNotEmptyError(err) {
		t.Fatalf("rename of a directory over a non-empty directory answers %v, want NFS3ERR_NOTEMPTY", err)
	}
}

func TestAnotherUserIsRefused(t *testing.T) {
	t.Parallel()
	x := serveExport(t, map[string]string{"a": "A"}, t.TempDir())
	if _, err := x.connect(uint32(os.Getuid()) + 1); err == nil {
		t.Fatal("a mount with the credential of another user succeeded")
	}
	if _, _, err := x.mount().Lookup("/a"); err != nil {
		t.Fatalf("a call with the credential of the daemon's user failed: %v", err)
	}
}

// A ._ file that the view and the base tree lack holds the extended attributes that the macOS client writes, so a copy
// of a file with attributes works; it must never reach the listing or the dirty set. A tracked ._ file stays ordinary.
func TestAppleDoubleFilesOutsideTheViewStayHidden(t *testing.T) {
	t.Parallel()
	x := serveExport(t, map[string]string{"a": "A", "._a": "meta", "d/f": "F"}, t.TempDir())
	tgt := x.mount()
	w, err := tgt.OpenFile("/._b", 0o644)
	if err != nil {
		t.Fatalf("create of a side file: %v", err)
	}
	if _, err := w.Write([]byte("attrs")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if b := readAll(t, tgt, "/._b"); b != "attrs" {
		t.Fatalf("side file reads %q, want attrs", b)
	}
	if b := readAll(t, tgt, "/._a"); b != "meta" {
		t.Fatalf("tracked ._a reads %q, want meta", b)
	}
	if err := tgt.Rename("/a", "/._c"); err != nil {
		t.Fatalf("rename of a view file to a side name: %v", err)
	}
	if b := readAll(t, tgt, "/._c"); b != "A" {
		t.Fatalf("side file made by rename reads %q, want A", b)
	}
	if _, err := tgt.Create("/d/._f", 0o644); err != nil {
		t.Fatal(err)
	}
	es, err := tgt.ReadDirPlus("/")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range es {
		names = append(names, e.Name())
	}
	if want := []string{"._a", "d"}; !slices.Equal(sorted(names), want) {
		t.Fatalf("listing is %v, want %v", names, want)
	}
	dirty, _, err := x.d.Dirty(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range dirty {
		if e.Path != "a" {
			t.Fatalf("dirty set holds %q; want only the removal of a", e.Path)
		}
	}
	if err := errors.Join(tgt.Remove("/d/._f"), tgt.Remove("/d/f"), tgt.RmDir("/d")); err != nil {
		t.Fatalf("a directory whose only other entry is a side file is not removable: %v", err)
	}
	if err := tgt.Remove("/._b"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tgt.Lookup("/._b"); err == nil {
		t.Fatal("removed side file is still found")
	}
}

func readAll(t *testing.T, tgt *nfsclient.Target, name string) string {
	t.Helper()
	f, err := tgt.Open(name)
	if err != nil {
		t.Fatalf("open %s: %v", name, err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(b)
}

func sorted(s []string) []string { s = slices.Clone(s); slices.Sort(s); return s }

// paused holds one call after its handle resolved, until proceed closes.
type paused struct {
	*handler
	armed    atomic.Bool
	resolved chan struct{}
	proceed  chan struct{}
}

func (p *paused) FromHandle(fh []byte) (billy.Filesystem, []string, error) {
	fs, path, err := p.handler.FromHandle(fh)
	if p.armed.CompareAndSwap(true, false) {
		close(p.resolved)
		<-p.proceed
	}
	return fs, path, err
}

// A handle that resolved and was then overtaken by a rename names a node that is gone from its path: the call must not
// act on the file that now holds the name.
func TestRenamedNameDoesNotMisdirectAHandle(t *testing.T) {
	t.Parallel()
	p := &paused{resolved: make(chan struct{}), proceed: make(chan struct{})}
	x := serveExport(t, map[string]string{"f": "XXXX", "tmp": "Y"}, t.TempDir(), withHandler(func(h *handler) gonfs.Handler {
		p.handler = h
		return p
	}))
	tgt := x.mount()
	_, fx, err := tgt.Lookup("/f")
	if err != nil {
		t.Fatal(err)
	}
	p.armed.Store(true)
	got := make(chan error, 1)
	go func() { _, err := tgt.GetAttr(fx); got <- err }()
	<-p.resolved
	other := x.mount()
	if err := errors.Join(other.Rename("/f", "/f~"), other.Rename("/tmp", "/f")); err != nil {
		t.Fatal(err)
	}
	close(p.proceed)
	if err := <-got; err == nil {
		t.Fatal("a handle that a rename overtook answered for the file that now holds its old name")
	}
}

// A call that resolves a handle waits for a rename that holds the namespace, and then follows its file.
func TestHandleWaitsForTheNamespace(t *testing.T) {
	t.Parallel()
	x := serveExport(t, map[string]string{"f": "XXXX", "tmp": "Y"}, t.TempDir())
	tgt := x.mount()
	_, fx, err := tgt.Lookup("/f")
	if err != nil {
		t.Fatal(err)
	}
	x.fs.ns.Lock()
	got := make(chan error, 1)
	go func() { a, err := tgt.GetAttr(fx); got <- errors.Join(err, sizeIs(a, 4)) }()
	select {
	case err := <-got:
		t.Fatalf("a call answered %v while a rename held the namespace", err)
	case <-time.After(300 * time.Millisecond): //lint:allow wallclock a call that waits on a lock has no event to wait for
	}
	x.fs.ns.Unlock()
	if err := <-got; err != nil {
		t.Fatal(err)
	}
}

func sizeIs(a *nfsclient.Fattr, n int64) error {
	if a != nil && a.Size() != n {
		return fmt.Errorf("size %d, want %d", a.Size(), n)
	}
	return nil
}

// A fetch that the store holds stalls its own call and no other: a rename and a call on a cached file go on.
func TestHeldFetchDoesNotStopTheNamespace(t *testing.T) {
	t.Parallel()
	big := gitpack.Hash(gitpack.Blob, []byte("BIG"))
	fetching, release := make(chan struct{}), make(chan struct{})
	var once, free sync.Once
	t.Cleanup(func() { free.Do(func() { close(release) }) })
	x := serveExport(t, map[string]string{"big": "BIG", "a": "A", "x": "X"}, t.TempDir(), withFetch(func(s gitpack.SHA) {
		if s == big {
			once.Do(func() { close(fetching) })
			<-release
		}
	}))
	reader, other, third := x.mount(), x.mount(), x.mount()
	_, fa, err := third.Lookup("/a")
	if err != nil {
		t.Fatal(err)
	}
	read := make(chan error, 1)
	go func() {
		f, err := reader.Open("/big")
		if err == nil {
			_, err = io.ReadAll(f)
		}
		read <- err
	}()
	<-fetching
	renamed := make(chan error, 1)
	go func() { renamed <- other.Rename("/x", "/y") }()
	stat := make(chan error, 1)
	go func() { _, err := third.GetAttr(fa); stat <- err }()
	for _, c := range []chan error{renamed, stat} {
		select {
		case err := <-c:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second): //lint:allow wallclock a call that waits on a lock has no event to wait for
			t.Fatal("a call stood behind a fetch that the store held")
		}
	}
	free.Do(func() { close(release) })
	if err := <-read; err != nil {
		t.Fatal(err)
	}
}

func TestTableMovesAndDropsSubtrees(t *testing.T) {
	t.Parallel()
	path := t.TempDir() + "/handles.log"
	tab, err := openTable(path)
	if err != nil {
		t.Fatal(err)
	}
	tab.set(1, "d")
	tab.set(2, "d/x")
	tab.set(3, "d/y/z")
	tab.move("d", "e")
	tab.del("e/y")
	check := func(tab *table) {
		t.Helper()
		if p, ok := tab.path(2); !ok || p != "e/x" {
			t.Fatalf("id 2 is at %q, %v, want e/x", p, ok)
		}
		if _, ok := tab.path(3); ok {
			t.Fatal("id 3 survived the removal of its directory")
		}
		if _, ok := tab.id("d/x"); ok {
			t.Fatal("the old path still names an ID")
		}
	}
	check(tab)
	if err := tab.close(); err != nil {
		t.Fatal(err)
	}
	replayed, err := openTable(path)
	if err != nil {
		t.Fatal(err)
	}
	check(replayed)
}

func TestTableReplaysAwkwardPaths(t *testing.T) {
	t.Parallel()
	path := t.TempDir() + "/handles.log"
	tab, err := openTable(path)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"a b/c d", "quote\"s", "line\nbreak", "tab\t", "bad\xff\xfebytes", "sp ace/\"q\" 1"}
	for i, n := range names {
		tab.set(uint64(i+1), n)
	}
	tab.move("a b", "e f")
	names[0] = "e f/c d"
	for pass := 0; pass < 2; pass++ {
		if err := tab.close(); err != nil {
			t.Fatal(err)
		}
		if tab, err = openTable(path); err != nil {
			t.Fatal(err)
		}
		for i, n := range names {
			if p, ok := tab.path(uint64(i + 1)); !ok || p != n {
				t.Fatalf("after replay %d id %d is at %q, %v, want %q", pass, i+1, p, ok, n)
			}
		}
	}
}

func TestHandleSurvivesRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	x := serveExport(t, map[string]string{"d/x": "X"}, dir)
	tgt := x.mount()
	_, fh, err := tgt.Lookup("/d/x")
	if err != nil {
		t.Fatal(err)
	}
	if err := tgt.Rename("/d/x", "/d/z"); err != nil {
		t.Fatal(err)
	}
	port := x.addr.Port
	x.stop()
	y := startExport(t, x.d, dir)
	if y.addr.Port != port {
		t.Fatalf("restarted daemon serves port %d, want %d", y.addr.Port, port)
	}
	a, err := y.mount().GetAttr(fh)
	if err != nil || a.Size() != 1 {
		t.Fatalf("the old handle answers %v, %v, want the file of size 1", a, err)
	}
}
