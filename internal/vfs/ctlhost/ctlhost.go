// Package ctlhost is the transport.Host of a workspace host that serves the control protocol on a unix socket.
package ctlhost

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

// Host binds Sock for Srv and gives the node cache to the transport. OnPrepare, when set, runs at the Prepare step.
// Segments makes the cache keep small blobs in segment files.
type Host struct {
	Srv       *ctl.Server
	Cache     *store.Cache
	Sock      string
	UID, GID  int
	Tel       tel.Telemetry
	OnPrepare func() error
	Segments  bool
	// Hist is the history directory of the repository, which the workspaces of the node share, and Commit is the commit
	// of the mount. Serve starts the hydrate of Commit in the background, and Close releases Hist.
	Hist   *hist.Dir
	Commit gitpack.SHA

	mu      sync.Mutex
	l       net.Listener
	stop    func()
	closed  bool
	hydrate func()
}

var _ transport.Host = (*Host)(nil)

func (h *Host) Prepare() error {
	if h.OnPrepare == nil {
		return nil
	}
	return h.OnPrepare()
}

func (h *Host) Open() error {
	if !h.Segments {
		return nil
	}
	if err := h.Cache.UseSegments(); err != nil {
		return fmt.Errorf("node cache: %w", err)
	}
	return nil
}

func (h *Host) Listen() error {
	l, err := ctl.Listen(h.Sock, h.UID, h.GID)
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.l = l
	h.mu.Unlock()
	return nil
}

func (h *Host) Serve(w ctl.Workspace) {
	h.Srv.Workspace = w
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stop = serve(h.Srv, h.l, h.Tel)
	if !h.closed {
		h.hydrate = h.startHydrate()
	}
}

// startHydrate fetches the recent history of the commit in the background. A mount never fails because of it: a failure
// is logged and leaves the reads to the store.
func (h *Host) startHydrate() func() {
	src, ok := h.Srv.Store.(hist.Source)
	if h.Hist == nil || !ok {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, span := h.Tel.Start(ctx, "vfs.hydrate", attribute.String("commit", h.Commit.String()))
		res, err := h.Hist.Hydrate(ctx, src, h.Commit, hist.DefaultCommits)
		since := ""
		if res.Since != nil {
			since = res.Since.String()
		}
		unsupported := errors.Is(err, hist.ErrUnsupported)
		if unsupported {
			err = nil
		}
		tel.FinishTyped(span, err, attribute.Bool("requested", res.Requested), attribute.Int("commits", res.Commits),
			attribute.Int("objects", res.Objects), attribute.Int64("bytes", res.Bytes), attribute.String("since", since),
			attribute.Bool("unsupported", unsupported))
		if err != nil && !errors.Is(err, context.Canceled) {
			h.Tel.LogError(ctx, "vfs.hydrate failed", err)
		}
	}()
	return func() { cancel(); <-done }
}

func (h *Host) SetLayers(lp ctl.LayerPacker) { h.Srv.SetLayers(lp) }

func (h *Host) Stop() {
	h.mu.Lock()
	l, stop, hydrate := h.l, h.stop, h.hydrate
	h.l, h.stop, h.hydrate = nil, nil, nil
	h.mu.Unlock()
	if hydrate != nil {
		hydrate()
	}
	switch {
	case stop != nil:
		stop()
	case l != nil:
		_ = l.Close()
	}
}

func (h *Host) Close() {
	h.mu.Lock()
	done, hydrate := h.closed, h.hydrate
	h.closed, h.hydrate = true, nil
	h.mu.Unlock()
	if hydrate != nil {
		hydrate()
	}
	if !done {
		_ = h.Cache.Close()
		if h.Hist != nil {
			hist.Release(h.Hist)
		}
	}
}

// serve answers the control protocol on l until the returned stop function runs. Stop returns after every control
// connection is closed.
func serve(srv *ctl.Server, l net.Listener, t tel.Telemetry) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(ctx, l); err != nil {
			t.LogError(ctx, "control socket failed", err)
		}
	}()
	return func() { cancel(); <-done }
}
