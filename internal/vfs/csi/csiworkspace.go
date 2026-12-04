//go:build linux

package csi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/store"
	telemetry "github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport"
	volattr "github.com/majorcontext/motte/volume"
)

// attached is a workspace of a pod: the attachment and the host that serves its control socket.
type attached struct {
	att   transport.Attachment
	host  *host
	epoch *ctl.Epoch
}

// host is the transport.Host of one workspace: it records the control directory, binds and serves the control
// socket, and owns the node cache.
type host struct {
	p      *NodePlugin
	srv    *ctl.Server
	cache  *store.Cache
	volDir string
	ctlDir string
	tel    telemetry.Telemetry

	mu     sync.Mutex
	l      net.Listener
	stop   func()
	closed bool
}

func (h *host) Prepare() error { return h.p.recordCtlDir(h.volDir, h.ctlDir) }

func (h *host) Open() error {
	if err := h.cache.UseSegments(); err != nil {
		return fmt.Errorf("node cache: %w", err)
	}
	return nil
}

func (h *host) Listen() error {
	l, err := ctl.Listen(filepath.Join(h.ctlDir, volattr.CtlSocket), int(h.p.UID), int(h.p.GID))
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.l = l
	h.mu.Unlock()
	return nil
}

func (h *host) Serve(w ctl.Workspace) {
	h.srv.Workspace = w
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stop = serveCtl(h.srv, h.l, h.tel)
}

func (h *host) SetLayers(lp ctl.LayerPacker) { h.srv.SetLayers(lp) }

func (h *host) Stop() {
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

func (h *host) Close() {
	h.mu.Lock()
	done := h.closed
	h.closed = true
	h.mu.Unlock()
	if !done {
		_ = h.cache.Close()
	}
}

func (p *NodePlugin) workspaceOf(id, target string, tel telemetry.Telemetry) transport.Workspace {
	return transport.Workspace{StateDir: p.volDir(id), Target: target, UID: p.UID, GID: p.GID, Telemetry: tel, Clock: p.Clock}
}

// grpcError maps the kind of a transport failure to a status code. Any other failure is Internal.
func grpcError(err error) error {
	code := codes.Internal
	switch {
	case errors.Is(err, transport.ErrInvalid):
		code = codes.InvalidArgument
	case errors.Is(err, transport.ErrPrecondition):
		code = codes.FailedPrecondition
	case errors.Is(err, transport.ErrUnavailable):
		code = codes.Unavailable
	case errors.Is(err, transport.ErrDenied):
		code = codes.PermissionDenied
	}
	return status.Error(code, err.Error())
}

// recordCtlDir writes the control directory of the workspace into its volume directory, so that an unpublish after
// a restart finds it.
func (p *NodePlugin) recordCtlDir(volDir, ctlDir string) error {
	rel, err := filepath.Rel(filepath.Join(p.StateDir, "ctl"), ctlDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(volDir, 0o700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(volDir, ctlDirFile), []byte(rel), 0o600)
}

// publishWorkspace attaches the workspace through the transport and then serves its control socket. It holds no
// plugin lock.
func (p *NodePlugin) publishWorkspace(ctx context.Context, req *csi.NodePublishVolumeRequest, pub volattr.Publication, tel telemetry.Telemetry) (*volume, error) {
	base, err := gitpack.ParseSHA(pub.Commit)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if id := req.VolumeId; id == "." || id == ".." || strings.Contains(id, "/") {
		return nil, status.Error(codes.InvalidArgument, "the volume id is no single path element")
	}
	ws := p.workspaceOf(req.VolumeId, req.TargetPath, tel)
	if v, ok := p.Transport.(transport.Validator); ok {
		if err := v.Validate(ws); err != nil {
			return nil, grpcError(err)
		}
	}
	ctlDir, err := p.ctlDir(req.VolumeContext, pub.Workspace)
	if err != nil {
		return nil, err
	}
	if err = p.claimCtlDir(ctlDir, req.VolumeId); err != nil {
		return nil, err
	}
	epoch := ctl.NewEpoch(pub.Epoch)
	st := &store.HTTPStore{BaseURL: p.APIURL, Client: p.HTTP, Tel: tel, Grant: func(context.Context) (string, error) {
		now := pub
		now.Epoch = epoch.Load()
		return p.Grant(now)
	}}
	cache := store.NewCache(st, filepath.Join(p.StateDir, "cache"))
	cache.Trees = store.SharedTrees
	srv := &ctl.Server{Store: st, Cache: cache, Epoch: epoch, UnsyncedFile: filepath.Join(ws.StateDir, ctl.UnsyncedFile)}
	h := &host{p: p, srv: srv, cache: cache, volDir: ws.StateDir, ctlDir: ctlDir, tel: tel}
	ws.Cache, ws.Base, ws.LayerEnv, ws.Host = cache, base, pub.LayerEnv, h
	att, err := p.Transport.Attach(ctx, ws)
	if err != nil {
		return nil, grpcError(err)
	}
	return &volume{ready: true, lay: &attached{att: att, host: h, epoch: epoch}, tel: tel}, nil
}

// serveCtl answers the control protocol on l until the returned stop function runs. Stop returns after every control
// connection is closed.
func serveCtl(srv *ctl.Server, l net.Listener, tel telemetry.Telemetry) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(ctx, l); err != nil {
			tel.LogError(ctx, "control socket failed", err)
		}
	}()
	return func() { cancel(); <-done }
}

// removeWorkspace deletes the control directory of the workspace and then the state of the transport, if it keeps any.
func (p *NodePlugin) removeWorkspace(ctx context.Context, ws transport.Workspace, rec transport.Reclaimer) (*csi.NodeUnpublishVolumeResponse, error) {
	if err := p.removeCtlDir(ws.StateDir); err != nil {
		return nil, err
	}
	if rec != nil {
		if err := rec.Remove(ctx, ws); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}
