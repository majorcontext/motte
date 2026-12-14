// Package nfs serves merged.FS to the kernel as an NFSv3 export on 127.0.0.1 and mounts it with mount(8). The mount
// needs no extension and no privilege. The daemon keeps the port, the export ID and the handle table in StateDir, so
// a restarted daemon serves the same handles and a hard mount resumes.
package nfs

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gonfs "github.com/willscott/go-nfs"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/merged"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/transport/direct"
)

const (
	handlers = 16
	// A process that scans a new volume can hold it for a moment, so an unmount that finds it busy tries again.
	unmountTries = 20
	unmountPause = 100 * time.Millisecond
)

// A refused call reaches the client as a status, so the log would repeat each refused create of an AppleDouble name.
func init() { gonfs.Log.SetLevel(gonfs.FatalLevel) }

type Options struct {
	Merged merged.Options
}

type Transport struct{ o Options }

func New(o Options) *Transport { return &Transport{o} }

var (
	_ transport.Transport = (*Transport)(nil)
	_ transport.Reclaimer = (*Transport)(nil)
)

type Attachment struct {
	*direct.Attachment
	target string
	clk    clock.Clock
	srv    *gonfs.Server
	l      net.Listener
	tab    *table
	served chan struct{}

	stopped sync.Once
	mu      sync.Mutex
	closed  bool
}

var _ transport.Attachment = (*Attachment)(nil)

// Attach opens the merged view, serves it on the port that StateDir remembers and mounts it. A target that the mount
// table already lists is a mount of an earlier daemon of this workspace: Attach resumes it and neither mounts again
// nor reads the target, because the call would block until the server answers. Attach fails when that mount needs a
// port that another process holds. A stale export under a listed mount is refused before the upper store opens, because
// opening it for another base commit wipes it.
func (t *Transport) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	target, up, err := t.prepare(ctx, w)
	if err != nil {
		closeHost(w)
		return nil, err
	}
	stale := t.staleExport(w)
	if stale && up {
		closeHost(w)
		return nil, transport.Wrap(transport.ErrUnavailable, "the mount at %s serves another base or upper than this workspace; unmount it first", target)
	}
	late := &atomic.Pointer[Attachment]{}
	if w.Host != nil {
		w.Host = barrierHost{w.Host, late}
	}
	in, err := direct.Transport{Merged: t.o.Merged}.Attach(ctx, w)
	if err != nil {
		return nil, err
	}
	if stale {
		err = resetExport(w)
	}
	var a *Attachment
	if err == nil {
		a, err = t.serve(ctx, in.(*direct.Attachment), w, target, up)
	}
	if err != nil {
		return nil, errors.Join(err, in.Detach(context.WithoutCancel(ctx)))
	}
	if !up {
		if err := mountNFS(ctx, a.l.Addr().(*net.TCPAddr).Port, target); err != nil {
			return nil, errors.Join(err, a.stop(), in.Detach(context.WithoutCancel(ctx)))
		}
	}
	late.Store(a)
	return a, nil
}

// barrierHost serves the control protocol with a workspace that pushes the mapped pages of the mount before it
// answers, so a snapshot sees what a process wrote through a shared mapping.
type barrierHost struct {
	transport.Host
	a *atomic.Pointer[Attachment]
}

func (h barrierHost) Serve(w ctl.Workspace) { h.Host.Serve(barriered{w, h.a}) }

type barriered struct {
	ctl.Workspace
	a *atomic.Pointer[Attachment]
}

func (b barriered) push(ctx context.Context, skip []string) error {
	if a := b.a.Load(); a != nil {
		return a.pushMapped(ctx, skip)
	}
	return nil
}

func (b barriered) Token(skip []string) (ctl.Token, error) {
	if err := b.push(context.Background(), skip); err != nil {
		return nil, err
	}
	return b.Workspace.Token(skip)
}

func (b barriered) Dirty(ctx context.Context, skip []string) ([]ctl.DirtyEntry, ctl.Token, error) {
	if err := b.push(ctx, skip); err != nil {
		return nil, nil, err
	}
	return b.Workspace.Dirty(ctx, skip)
}

func (b barriered) DirtySince(ctx context.Context, skip []string, same func(ctl.Token) bool) ([]ctl.DirtyEntry, ctl.Token, bool, error) {
	if err := b.push(ctx, skip); err != nil {
		return nil, nil, false, err
	}
	if d, ok := b.Workspace.(interface {
		DirtySince(context.Context, []string, func(ctl.Token) bool) ([]ctl.DirtyEntry, ctl.Token, bool, error)
	}); ok {
		return d.DirtySince(ctx, skip, same)
	}
	if same != nil {
		tok, err := b.Workspace.Token(skip)
		if err != nil || same(tok) {
			return nil, tok, err == nil, err
		}
	}
	es, tok, err := b.Workspace.Dirty(ctx, skip)
	return es, tok, false, err
}

func (b barriered) Changes(ctx context.Context) ([]ctl.ChangeEntry, ctl.Token, error) {
	if err := b.push(ctx, nil); err != nil {
		return nil, nil, err
	}
	return b.Workspace.Changes(ctx)
}

func (b barriered) MergedView() {}

func (b barriered) CallStats() *tel.CallStats {
	if c, ok := b.Workspace.(interface{ CallStats() *tel.CallStats }); ok {
		return c.CallStats()
	}
	return nil
}

func closeHost(w transport.Workspace) {
	if w.Host != nil {
		w.Host.Close()
	}
}

func (t *Transport) prepare(ctx context.Context, w transport.Workspace) (string, bool, error) {
	if err := os.MkdirAll(filepath.Dir(filepath.Clean(w.Target)), 0o755); err != nil {
		return "", false, err
	}
	target, err := resolveTarget(w.Target)
	if err != nil {
		return "", false, err
	}
	up, foreign, err := mountedAt(ctx, target, storedPort(filepath.Join(w.StateDir, "nfs")))
	if foreign {
		err = transport.Wrap(transport.ErrUnavailable, "%s holds a mount that this workspace does not serve", target)
	}
	if err != nil || up {
		return target, up, err
	}
	return target, false, os.MkdirAll(target, 0o755)
}

// staleExport reports that the export of StateDir was made for another base commit or another upper store. File IDs
// of the upper are reused then, so a handle of the old export must not name a node of the new one.
func (t *Transport) staleExport(w transport.Workspace) bool {
	upper := t.o.Merged.Dir
	if upper == "" {
		upper = filepath.Join(w.StateDir, "upper")
	}
	old, err := os.ReadFile(filepath.Join(w.StateDir, "nfs", "base"))
	if _, uerr := os.Stat(upper); uerr != nil {
		return err == nil
	}
	return err == nil && string(old) != w.Base.String()
}

func resetExport(w transport.Workspace) error {
	dir := filepath.Join(w.StateDir, "nfs")
	for _, n := range []string{"fsid", "handles.log"} {
		if err := os.Remove(filepath.Join(dir, n)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (t *Transport) serve(ctx context.Context, d *direct.Attachment, w transport.Workspace, target string, up bool) (*Attachment, error) {
	dir := filepath.Join(w.StateDir, "nfs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, "base"), []byte(w.Base.String()), 0o600); err != nil {
		return nil, err
	}
	tab, err := openTable(filepath.Join(dir, "handles.log"))
	if err != nil {
		return nil, err
	}
	l, err := listen(dir, up)
	if err != nil {
		return nil, errors.Join(err, tab.close())
	}
	fsid, err := exportID(dir)
	if err != nil {
		return nil, errors.Join(err, l.Close(), tab.close())
	}
	a := &Attachment{Attachment: d, target: target, clk: clock.Or(w.Clock), l: l, tab: tab, served: make(chan struct{})}
	a.srv = newServer(d.FS(), tab, fsid, uint32(os.Getuid()))
	go func() { _ = a.srv.Serve(l); close(a.served) }()
	return a, nil
}

func newServer(m *merged.FS, tab *table, fsid [8]byte, uid uint32) *gonfs.Server {
	return &gonfs.Server{Handler: &handler{fs: &FS{m: m, tab: tab}, fsid: fsid, uid: uid}, ConcurrentHandlers: handlers}
}

// listen binds the port of the last run. A live mount holds the client on that port, so a port that is taken is an
// error then; without a mount any free port serves.
func listen(dir string, up bool) (net.Listener, error) {
	file := filepath.Join(dir, "port")
	port := storedPort(dir)
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil && !up {
		l, err = net.Listen("tcp", "127.0.0.1:0")
	}
	if err != nil {
		if up {
			err = transport.Wrap(transport.ErrUnavailable, "the mount of an earlier daemon needs port %d: %v", port, err)
		}
		return nil, err
	}
	if err := os.WriteFile(file, []byte(strconv.Itoa(l.Addr().(*net.TCPAddr).Port)), 0o600); err != nil {
		return nil, errors.Join(err, l.Close())
	}
	return l, nil
}

func storedPort(dir string) int {
	b, err := os.ReadFile(filepath.Join(dir, "port"))
	if err != nil {
		return 0
	}
	port, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	return port
}

func exportID(dir string) ([8]byte, error) {
	var id [8]byte
	file := filepath.Join(dir, "fsid")
	if b, err := os.ReadFile(file); err == nil && len(b) == len(id) {
		copy(id[:], b)
		return id, nil
	}
	if _, err := rand.Read(id[:]); err != nil {
		return id, err
	}
	return id, os.WriteFile(file, id[:], 0o600)
}

func (a *Attachment) Path() string { return a.target }

// Barrier pushes the pages that a process dirtied through a shared mapping and then flushes the upper store. The
// mount is synchronous, so a write that returned has reached the server and only a mapped page waits in the client.
// A page of a mapped file shows in the vnode that every mapping shares, so a mapping that the barrier makes and
// msync(2) on it pushes the pages of all the others. The barrier does this for each regular file in the dirty set,
// from a goroutine that holds no lock, because the writes that it provokes are answered by the server of this process.
// A file that the view has not changed is not in the set, so its mapped pages wait for the process that mapped it.
func (a *Attachment) Barrier(ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- a.pushMapped(ctx, nil) }()
	select {
	case err := <-done:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return a.Attachment.Barrier(ctx)
}

// pushMapped msyncs each regular file of the dirty set outside the skip roots, which the caller answers for in the
// request that carries them. Nothing tells which files a process mapped for writing, and the mtime of a file does not
// move until the pages reach the server, so the dirty set less the skip roots is the cheapest set that stays correct.
func (a *Attachment) pushMapped(ctx context.Context, skip []string) error {
	es, _, err := a.Attachment.Dirty(ctx, nil)
	if err != nil {
		return err
	}
	for _, e := range es {
		if e.Kind != "file" || skipped(skip, e.Path) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		pushFile(filepath.Join(a.target, e.Path))
	}
	return nil
}

func skipped(skip []string, p string) bool {
	return slices.ContainsFunc(skip, func(root string) bool { return p == root || strings.HasPrefix(p, root+"/") })
}

func pushFile(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	if fi, err := f.Stat(); err == nil && fi.Size() > 0 {
		if m, err := unix.Mmap(int(f.Fd()), 0, int(fi.Size()), unix.PROT_READ, unix.MAP_SHARED); err == nil {
			_ = unix.Msync(m, unix.MS_SYNC)
			_ = unix.Munmap(m)
		}
	}
}

// Detach flushes, and only then unmounts, so a failed flush or a busy mount leaves the attachment served. The server
// stops after the unmount and the store after the server.
func (a *Attachment) Detach(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	up, _, err := mountedAt(ctx, a.target, a.l.Addr().(*net.TCPAddr).Port)
	if err != nil {
		return err
	}
	if up {
		if err := a.Barrier(ctx); err != nil {
			return err
		}
		if err := a.unmount(ctx); err != nil {
			return err
		}
	}
	if err := a.stop(); err != nil {
		return err
	}
	if err := a.Attachment.Detach(ctx); err != nil {
		return err
	}
	a.closed = true
	return nil
}

func (a *Attachment) unmount(ctx context.Context) error {
	err := unmountNFS(ctx, a.target, false)
	for i := 1; err != nil && i < unmountTries; i++ {
		if werr := clock.Wait(ctx, a.clk, unmountPause); werr != nil {
			return errors.Join(err, werr)
		}
		err = unmountNFS(ctx, a.target, false)
	}
	return err
}

func (a *Attachment) stop() error {
	a.stopped.Do(func() {
		_ = a.srv.Close()
		_ = a.l.Close()
		<-a.served
	})
	return a.tab.close()
}

// Release unmounts what a process that died left for w, without deleting state. It reports whether StateDir exists.
func (t *Transport) Release(ctx context.Context, w transport.Workspace) (bool, error) {
	target, err := resolveTarget(w.Target)
	if err == nil {
		var up bool
		if up, _, err = mountedAt(ctx, target, storedPort(filepath.Join(w.StateDir, "nfs"))); err == nil && up {
			if err = unmountNFS(ctx, target, false); err != nil {
				err = unmountNFS(ctx, target, true)
			}
		}
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	_, serr := os.Stat(w.StateDir)
	return serr == nil, nil
}

func (t *Transport) Remove(_ context.Context, w transport.Workspace) error {
	return os.RemoveAll(w.StateDir)
}
