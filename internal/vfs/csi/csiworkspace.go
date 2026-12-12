//go:build linux

package csi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/store"
	telemetry "go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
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
	ws, h, epoch := p.assemble(ws, ctlDir, pub, base, tel)
	if h.FollowScratch == "" {
		p.openHistory(ctx, h, pub.Repo, base, tel)
	}
	att, err := p.Transport.Attach(ctx, ws)
	if err != nil {
		p.unfollow(h)
		h.Close()
		return nil, grpcError(err)
	}
	return &volume{ready: true, lay: &attached{att: att, host: h, epoch: epoch}, tel: tel,
		rec: &volumeRecord{target: req.TargetPath, attrs: keepAttrs(req.VolumeContext), ctlDir: ctlDir}}, nil
}

// assemble builds the host of a workspace and fills the parts of ws that depend on it: the store with the grant that
// reads the live epoch, the node cache and the control server. A publish and a takeover share it, so the two build the
// same workspace. It binds nothing and opens no history directory: the transport drives the host, and openHistory runs
// once the process owns the volume, because opening the directory deletes what its catalog does not name.
func (p *NodePlugin) assemble(ws transport.Workspace, ctlDir string, pub volattr.Publication, base gitpack.SHA, tel telemetry.Telemetry) (transport.Workspace, *ctlhost.Host, *ctl.Epoch) {
	epoch := ctl.NewEpoch(pub.Epoch)
	st := &store.HTTPStore{BaseURL: p.APIURL, Client: p.HTTP, Tel: tel, Grant: func(context.Context) (string, error) {
		now := pub
		now.Epoch = epoch.Load()
		return p.Grant(now)
	}}
	cache := store.NewCache(st, filepath.Join(p.StateDir, "cache"))
	cache.Trees = store.SharedTrees
	srv := &ctl.Server{Store: st, Cache: cache, Epoch: epoch, ID: pub.Workspace, Spans: p.Spans}
	st.OnRefusal(srv.ObserveRefusal)
	h := &ctlhost.Host{Srv: srv, Cache: cache, Sock: filepath.Join(ctlDir, volattr.CtlSocket), Guard: p.ctlGuard(ctlDir), UID: int(p.UID), GID: int(p.GID), Tel: tel, Segments: true,
		OnPrepare: func() error { return p.recordCtlDir(ws.StateDir, ctlDir) }}
	if p.followBuild(h, pub.Repo, base, tel) {
		h.FollowScratch = p.Follow.Scratch
	}
	ws.Cache, ws.Base, ws.LayerEnv, ws.Host = cache, base, pub.LayerEnv, h
	return ws, h, epoch
}

// histDir is the history directory of a repository. Its name is a hash, so that no repository name can name another path.
func (p *NodePlugin) histDir(repo string) string {
	sum := sha256.Sum256([]byte(repo))
	return filepath.Join(p.StateDir, "cache", store.HistDir, hex.EncodeToString(sum[:]))
}

func (p *NodePlugin) removeWorkspace(ctx context.Context, ws transport.Workspace, rec transport.Reclaimer, own ownership) (*csi.NodeUnpublishVolumeResponse, error) {
	if err := p.removeCtlDir(ws.StateDir, own); err != nil {
		return nil, err
	}
	if rec != nil {
		if err := rec.Remove(ctx, ws); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// openHistory gives the host the history directory of its repository. hist.Open removes the staging directory and every
// file that the catalog does not name, so the process that serves the volume runs it, not a takeover that the old
// process still writes beside.
func (p *NodePlugin) openHistory(ctx context.Context, h *ctlhost.Host, repo string, base gitpack.SHA, tel telemetry.Telemetry) {
	if hd, err := hist.Acquire(p.histDir(repo), hist.Budget(p.CacheBytes)); err != nil {
		tel.LogError(ctx, "history directory", err)
	} else {
		h.SetHistory(hd, base)
	}
}

const layerEnvKey = "layer-env"

// keepAttrs is what a takeover keeps of the volume context of a publish request: the attributes that the driver reads,
// as the request sent them, so a layer-env that is valid as sent stays valid. The epoch is not among them; the live epoch
// of the volume travels in its record.
func keepAttrs(attrs map[string]string) map[string]string {
	kept := map[string]string{}
	for _, k := range []string{"workspace", "repo", "commit", "runtime", layerEnvKey} {
		if v, ok := attrs[k]; ok {
			kept[k] = v
		}
	}
	return kept
}
