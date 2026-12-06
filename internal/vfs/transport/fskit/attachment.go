package fskit

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"os"
	"sync"
	"time"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
)

// Attachment is the handle of one mounted workspace. One goroutine, run, owns the mount state: the mounted path,
// the server, the store and the recovery. Detach and the loss of the module reach it as events, and it supervises
// until a Detach has succeeded.
type Attachment struct {
	*direct.Attachment
	mnt      Mounter
	syncFS   func() error
	stateDir string
	url      string
	clk      clock.Clock
	onExit   func()
	reqs     chan *request
	exited   chan struct{}
	life     context.Context
	endLife  context.CancelFunc

	pmu  sync.Mutex
	path string

	// The fields below belong to run once it starts.
	rolling bool
	srv     *Server
	served  chan struct{}
	paths   int
	mounted bool
	done    bool
	um      *unmountCall
}

type request struct {
	ctx   context.Context
	reply chan error
}

type unmountCall struct {
	dir  string
	done chan struct{}
	err  error
}

var _ transport.Attachment = (*Attachment)(nil)

func newAttachment(in *direct.Attachment, o Options, w transport.Workspace) *Attachment {
	life, end := context.WithCancel(context.Background())
	return &Attachment{Attachment: in, mnt: o.Mounter, syncFS: o.SyncFS, path: w.Target, stateDir: w.StateDir,
		url: "motte://" + workspaceName(w), clk: clock.Or(w.Clock), reqs: make(chan *request),
		exited: make(chan struct{}), life: life, endLife: end}
}

// start serves the view and mounts it, before run owns the state.
func (a *Attachment) start(ctx context.Context, sock string) error {
	srv, err := NewServer(ctx, a.FS(), a.Boot())
	if err != nil {
		return err
	}
	if err := os.Remove(sock); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	l, err := net.Listen("unix", sock)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return transport.Wrap(transport.ErrPrecondition, "the group container directory of %s does not exist", sock)
	case err != nil:
		return err
	}
	a.srv, a.served = srv, make(chan struct{})
	go func() { _ = srv.Serve(l); close(a.served) }()
	if err = os.Chmod(sock, 0o600); err == nil {
		err = os.MkdirAll(a.path, 0o755)
	}
	if err == nil {
		err = a.mountAt(ctx, a.path)
	}
	return err
}

// run serves requests and recovers from each loss of the module until a detach succeeds. A request interrupts a
// recovery, and a failed detach leaves the recovery to run again.
func (a *Attachment) run() {
	defer func() {
		a.endLife()
		close(a.exited)
		if a.onExit != nil {
			a.onExit()
		}
	}()
	handled := 0
	var req *request
	for {
		var exit bool
		if req != nil {
			req, exit = a.serve(req)
		} else {
			req, exit = a.await(&handled)
		}
		if exit {
			return
		}
	}
}

// serve detaches for req. After a failed rollback of an Attach it retries for one recovery window.
func (a *Attachment) serve(req *request) (*request, bool) {
	err := a.detach(req.ctx)
	req.reply <- err
	if err == nil {
		return nil, true
	}
	if !a.rolling {
		return nil, false
	}
	a.rolling = false
	next, rerr := a.preempt(a.retryRollback)
	if next != nil {
		return next, false
	}
	return nil, rerr == nil
}

func (a *Attachment) retryRollback(ctx context.Context) error {
	return a.retry(ctx, a.clk.Now().Add(recoverWindow), a.detach)
}

// await blocks for a request or a loss of the module. A loss with no live connection is recovered.
func (a *Attachment) await(handled *int) (*request, bool) {
	var changes <-chan struct{}
	if a.srv != nil {
		changes = a.srv.Changes()
		if ended := a.srv.Ended(); ended > *handled {
			prev := *handled
			*handled = ended
			if a.srv.Live() == 0 && a.mounted {
				return a.recoverLoss(handled, prev)
			}
		}
	}
	select {
	case r := <-a.reqs:
		return r, false
	case <-changes:
		return nil, false
	}
}

// recoverLoss mounts again. When the recovery fails, it detaches the workspace, which flushes the upper store. A
// request that arrives first cancels either step and leaves the loss unhandled.
func (a *Attachment) recoverLoss(handled *int, prev int) (*request, bool) {
	req, err := a.preempt(a.reattach)
	if req != nil {
		*handled = prev
		return req, false
	}
	if err == nil {
		return nil, false
	}
	req, err = a.preempt(func(ctx context.Context) error {
		c, done := a.bounded(ctx, mountTimeout)
		defer done()
		return a.detach(c)
	})
	return req, req == nil && err == nil
}

// preempt runs f with a context that ends when a request arrives, and returns that request.
func (a *Attachment) preempt(f func(context.Context) error) (*request, error) {
	ctx, cancel := context.WithCancel(a.life)
	defer cancel()
	got, stop, done := make(chan *request, 1), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		select {
		case r := <-a.reqs:
			got <- r
			cancel()
		case <-stop:
		}
	}()
	err := f(ctx)
	close(stop)
	<-done
	select {
	case r := <-got:
		return r, err
	default:
		return nil, err
	}
}

// Detach flushes, and only then unmounts, so a failed flush leaves the mount in place. It releases the state as
// package direct does and stops the server last. A failed step leaves the mount, the server and the store as they
// are, and the next call repeats only the steps that did not succeed.
func (a *Attachment) Detach(ctx context.Context) error {
	r := &request{ctx: ctx, reply: make(chan error, 1)}
	select {
	case a.reqs <- r:
	case <-a.exited:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-r.reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *Attachment) detach(ctx context.Context) error {
	if a.done {
		return nil
	}
	if a.mounted {
		if err := a.Attachment.Barrier(ctx); err != nil {
			return err
		}
		if err := a.unmount(ctx); err != nil {
			return err
		}
	}
	if err := a.Attachment.Detach(ctx); err != nil {
		return err
	}
	if a.srv != nil {
		a.srv.Close()
		<-a.served
	}
	a.done = true
	return nil
}

// mountAt mounts the volume at dir, which holds no mount of this attachment, and waits until dir can be read. A
// failure after the mount leaves it mounted, as the record says.
func (a *Attachment) mountAt(ctx context.Context, dir string) error {
	mctx, done := a.bounded(ctx, mountTimeout)
	err := a.mnt.Mount(mctx, a.url, dir)
	if err != nil && ctx.Err() == nil && mctx.Err() != nil {
		err = transport.Wrap(transport.ErrUnavailable, "mounting %s took more than %s", dir, mountTimeout)
	}
	done()
	if err != nil {
		if up, terr := a.mnt.Mounted(dir); terr == nil && !up {
			return err
		}
	}
	a.pmu.Lock()
	a.path = dir
	a.pmu.Unlock()
	a.mounted = true
	if err != nil {
		return err
	}
	return a.waitReadable(ctx, dir)
}

// unmount clears the record only when the unmount worked. A failure keeps the record and the path.
func (a *Attachment) unmount(ctx context.Context) error {
	if !a.mounted {
		return nil
	}
	up, err := a.mnt.Mounted(a.path)
	if err != nil {
		return err
	}
	if up {
		if err := a.unmountOnce(ctx, a.path); err != nil {
			return err
		}
	}
	a.mounted = false
	return nil
}

// unmountOnce keeps one unmount call in flight. A call that ctx left runs on, and the next call waits for it. A
// call that ended since the caller read the table is not repeated: the table is read again before a new call.
func (a *Attachment) unmountOnce(ctx context.Context, dir string) error {
	if a.um != nil {
		select {
		case <-a.um.done:
			a.um = nil
		default:
		}
	}
	for a.um == nil || a.um.dir != dir {
		if a.um != nil {
			if err := a.wait(ctx, a.um); err != nil && ctx.Err() != nil {
				return err
			}
			continue
		}
		if up, err := a.mnt.Mounted(dir); err != nil || !up {
			return err
		}
		c := &unmountCall{dir: dir, done: make(chan struct{})}
		a.um = c
		go func() { c.err = a.mnt.Unmount(a.life, dir); close(c.done) }()
	}
	return a.wait(ctx, a.um)
}

func (a *Attachment) wait(ctx context.Context, c *unmountCall) error {
	select {
	case <-c.done:
		a.um = nil
		return c.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *Attachment) waitReadable(ctx context.Context, dir string) error {
	rctx, done := a.bounded(ctx, mountTimeout)
	defer done()
	for {
		up, err := a.mnt.Mounted(dir)
		if err != nil {
			return err
		}
		if up && a.mnt.Readable(rctx, dir) == nil {
			return nil
		}
		if err := rctx.Err(); err != nil {
			return a.expired(ctx, err, dir)
		}
		if err := clock.Wait(rctx, a.clk, mountPoll); err != nil {
			return a.expired(ctx, err, dir)
		}
	}
}

// bounded returns a context that ends with ctx or when the injected clock passes d, so a blocked call leaves at d.
func (a *Attachment) bounded(ctx context.Context, d time.Duration) (context.Context, func()) {
	c, cancel := context.WithCancel(ctx)
	t := a.clk.AfterFunc(d, cancel)
	return c, func() { t.Stop(); cancel() }
}

func (a *Attachment) expired(ctx context.Context, err error, dir string) error {
	if ctx.Err() != nil {
		return err
	}
	return transport.Wrap(transport.ErrUnavailable, "%s is not readable after %s", dir, mountTimeout)
}

func (a *Attachment) Path() string {
	a.pmu.Lock()
	defer a.pmu.Unlock()
	return a.path
}

// Barrier runs sync(2) from a goroutine that holds no lock, because the write calls that sync(2) provokes are
// answered by the server of this process, and then flushes the upper store.
func (a *Attachment) Barrier(ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- a.syncFS() }()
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
