//go:build linux

package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/ctlhost"
	"github.com/majorcontext/motte/internal/vfs/store"
	telemetry "github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport"
	volattr "github.com/majorcontext/motte/volume"
)

type attached struct {
	att   transport.Attachment
	host  *ctlhost.Host
	epoch *ctl.Epoch
}

func (p *NodePlugin) workspaceOf(id, target string, tel telemetry.Telemetry) transport.Workspace {
	return transport.Workspace{StateDir: p.volDir(id), Target: target, UID: p.UID, GID: p.GID, Telemetry: tel, Clock: p.Clock}
}

// grpcError maps a transport error kind to a status code; any other error is Internal.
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
	srv := &ctl.Server{Store: st, Cache: cache, Epoch: epoch, ID: pub.Workspace}
	h := &ctlhost.Host{Srv: srv, Cache: cache, Sock: filepath.Join(ctlDir, volattr.CtlSocket), UID: int(p.UID), GID: int(p.GID), Tel: tel, Segments: true,
		OnPrepare: func() error { return p.recordCtlDir(ws.StateDir, ctlDir) }}
	ws.Cache, ws.Base, ws.LayerEnv, ws.Host = cache, base, pub.LayerEnv, h
	att, err := p.Transport.Attach(ctx, ws)
	if err != nil {
		return nil, grpcError(err)
	}
	return &volume{ready: true, lay: &attached{att: att, host: h, epoch: epoch}, tel: tel}, nil
}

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
