// Package ctlhost is the transport.Host of a workspace host that serves the control protocol on a unix socket.
package ctlhost

import (
	"context"
	"fmt"
	"net"
	"sync"

	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/store"
	"github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport"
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

	mu     sync.Mutex
	l      net.Listener
	stop   func()
	closed bool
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
}

func (h *Host) SetLayers(lp ctl.LayerPacker) { h.Srv.SetLayers(lp) }

func (h *Host) Stop() {
	h.mu.Lock()
	l, stop := h.l, h.stop
	h.l, h.stop = nil, nil
	h.mu.Unlock()
	switch {
	case stop != nil:
		stop()
	case l != nil:
		_ = l.Close()
	}
}

func (h *Host) Close() {
	h.mu.Lock()
	done := h.closed
	h.closed = true
	h.mu.Unlock()
	if !done {
		_ = h.Cache.Close()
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
