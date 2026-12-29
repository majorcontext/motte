//go:build linux

package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/eintr"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/repos"
	"go.majorcontext.com/motte/internal/vfs/repos/httpattach"
	"go.majorcontext.com/motte/internal/vfs/store"
	telemetry "go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/signing"
	volattr "go.majorcontext.com/motte/volume"
)

// AttachConfig lets a repos volume ask the control plane for an attach: the key that signs the request and the
// verifier of the attach grant in the answer. Without it the plugin refuses a repos volume.
type AttachConfig struct {
	Kid      string
	Key      signing.Signer
	Verifier *grant.Verifier
}

// reposDrainWait bounds the drain of every repos volume of a takeover together, because the volumes that drained first
// answer nothing meanwhile.
const reposDrainWait = 5 * time.Second

type reposMount struct {
	fs  *repos.FS
	srv reposServer
	pod string
}

func (p *NodePlugin) publishRepos(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	if p.Attach == nil {
		return p.refusePublish(ctx, req, status.Error(codes.FailedPrecondition, "the plugin has no attach key, so it serves no repos volume"))
	}
	rv, err := volattr.ParseRepos(req.VolumeContext)
	if err != nil {
		return p.refusePublish(ctx, req, status.Error(codes.InvalidArgument, err.Error()))
	}
	pod := req.VolumeContext[volattr.PodUIDAttr]
	if pod == "" {
		return p.refusePublish(ctx, req, status.Error(codes.InvalidArgument, "a repos volume needs the pod UID from podInfoOnMount"))
	}
	tel := p.reposTelemetry(req.VolumeId, rv)
	ctx, span := tel.Start(ctx, "NodePublishVolume", attribute.String("component", "csi"), attribute.String("kind", "repos"))
	var perr error
	defer func() {
		if perr != nil {
			logPublishFailure(ctx, tel, req, perr)
		}
		telemetry.Finish(span, perr)
	}()
	done, err := p.reservePublish(req.VolumeId, req.TargetPath)
	if err != nil || done {
		perr = err
		if err != nil {
			return nil, err
		}
		return &csi.NodePublishVolumeResponse{}, nil
	}
	release := func() {
		p.mu.Lock()
		delete(p.vols, req.VolumeId)
		p.mu.Unlock()
	}
	if err := p.claimRepos(pod, req.VolumeId); err != nil {
		release()
		perr = err
		return nil, err
	}
	m, err := p.mountRepos(ctx, req, rv, pod, tel)
	if err != nil {
		p.mu.Lock()
		delete(p.reposPods, pod)
		p.mu.Unlock()
		release()
		perr = err
		return nil, err
	}
	p.mu.Lock()
	p.vols[req.VolumeId] = &volume{ready: true, tel: tel, repos: m, rec: &volumeRecord{target: req.TargetPath, attrs: reposAttrs(rv, pod)}}
	p.mu.Unlock()
	return &csi.NodePublishVolumeResponse{}, nil
}

func (p *NodePlugin) claimRepos(pod, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if owner, ok := p.reposPods[pod]; ok && owner != id {
		return status.Errorf(codes.FailedPrecondition, "the pod already has the repos volume %s", owner)
	}
	if p.reposPods == nil {
		p.reposPods = map[string]string{}
	}
	p.reposPods[pod] = id
	return nil
}

func (p *NodePlugin) mountRepos(ctx context.Context, req *csi.NodePublishVolumeRequest, rv volattr.Repos, pod string, tel telemetry.Telemetry) (*reposMount, error) {
	if err := eintr.Do(func() error { return syscall.Unmount(req.TargetPath, syscall.MNT_DETACH) }); err != nil && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOENT) {
		return nil, status.Errorf(codes.Internal, "unmount of a stale mount: %v", err)
	}
	if err := os.MkdirAll(req.TargetPath, 0o755); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	f := repos.New(p.reposFS(req.VolumeId, rv, pod, tel))
	m := &reposMount{fs: f, pod: pod}
	var err error
	if p.Intree {
		m.srv, err = mountReposIntree(ctx, f, req.TargetPath)
	} else if srv, merr := f.Mount(req.TargetPath, true); srv != nil {
		m.srv, err = srv, merr
	} else {
		err = merr
	}
	if err == nil {
		return m, nil
	}
	if m.srv == nil {
		f.Close()
	} else if uerr := p.endRepos(req.TargetPath, tel, m); uerr != nil {
		f.Stop()
		p.retained.Close(req.TargetPath, tel, uerr, m.srv.WaitEnd, f.Close)
	}
	return nil, status.Errorf(codes.Internal, "mount: %v", err)
}

var errScanRuns = errors.New("skipped, because the scan for another volume still runs")

type reposServer interface {
	UnmountUnused(by time.Time) error
	WaitEnd()
}

func (p *NodePlugin) reposTelemetry(id string, rv volattr.Repos) telemetry.Telemetry {
	return telemetry.Telemetry{Logger: p.Logger, SlowOp: p.SlowOp, StatsEvery: p.StatsEvery,
		Corr: telemetry.Correlation{WorkspaceID: rv.Workspace, MountID: id, Mode: "repos", Node: p.NodeID}}
}

func (p *NodePlugin) reposFS(id string, rv volattr.Repos, pod string, tel telemetry.Telemetry) repos.Config {
	return repos.Config{
		Attacher: &httpattach.Client{URL: rv.AttachURL, Kid: p.Attach.Kid, Key: p.Attach.Key, Verifier: p.Attach.Verifier,
			PodUID: pod, VolumeID: id, Workspace: rv.Workspace, HTTP: p.HTTP, Clock: p.Clock},
		Open:   p.reposOpener(tel),
		Budget: rv.Budget, Clock: p.Clock, UID: p.UID, GID: p.GID, Telemetry: tel,
	}
}

func reposAttrs(rv volattr.Repos, pod string) map[string]string {
	attrs := rv.Attributes()
	attrs[volattr.PodUIDAttr] = pod
	return attrs
}

func (p *NodePlugin) reposOpener(tel telemetry.Telemetry) repos.Opener {
	return func(ctx context.Context, c grant.Claims) (lower.Config, error) {
		pub := volattr.Publication{Workspace: c.WS, Epoch: c.Epoch, Repo: c.Repo, Commit: c.Commit}
		st := &store.HTTPStore{BaseURL: p.APIURL, Client: p.HTTP, Tel: tel, Grant: func(context.Context) (string, error) { return p.Grant(pub) }}
		return p.reposConfig(ctx, st, c, tel)
	}
}

// reposConfig names the tree of the commit of c, with no cache of its own: the lower layer then opens the shared
// node cache with its segments, and closes it with the tree. A plugin that took over names its follower scratch for as
// long as it runs: the store of the process is shared, and after the promotion the scratch changes nothing.
func (p *NodePlugin) reposConfig(ctx context.Context, st store.Store, c grant.Claims, tel telemetry.Telemetry) (lower.Config, error) {
	base, err := gitpack.ParseSHA(c.Commit)
	if err != nil {
		return lower.Config{}, err
	}
	tree, when, err := st.Commit(ctx, base)
	if err != nil {
		return lower.Config{}, err
	}
	cfg := lower.Config{Store: st, CacheDir: filepath.Join(p.StateDir, "cache"), Trees: store.TreesOf(c.Repo), Tree: tree, TreeTime: when, UID: p.UID, GID: p.GID, Clock: p.Clock, Telemetry: tel}
	if p.Follow != nil {
		cfg.CacheScratch = p.Follow.Scratch
	}
	return cfg, nil
}

func (p *NodePlugin) unpublishRepos(vol *volume, req *csi.NodeUnpublishVolumeRequest) error {
	m := vol.repos
	if err := p.endRepos(req.TargetPath, vol.tel, m); err != nil {
		return status.Errorf(codes.Unavailable, "unmount %s: %v", req.TargetPath, err)
	}
	p.mu.Lock()
	delete(p.reposPods, m.pod)
	p.mu.Unlock()
	return nil
}

// endRepos takes the mount away and waits for its server for a limited time. The file system is read-only, so nothing is
// lost when another holder keeps it: the server then runs on in p.retained, or answers ENOTCONN, and no volume waits.
func (p *NodePlugin) endRepos(target string, tl telemetry.Telemetry, m *reposMount) error {
	holders := func() ([]string, error) { return nil, nil }
	if p.Holders != nil {
		holders = p.Holders(target)
	}
	by := time.Now().Add(lower.UnmountWait)
	err := m.srv.UnmountUnused(by)
	if err != nil && !errors.Is(err, lower.ErrServerRuns) {
		return err
	}
	if !time.Now().Before(by) {
		// The scan reads every process of the node, so the volume does not wait for it, and only one runs at a time. A
		// volume that finds one running goes without its own, because a queue of them would grow with the volumes.
		go func() {
			found, serr := []string(nil), errScanRuns
			if p.scans.TryLock() {
				found, serr = holders()
				p.scans.Unlock()
			}
			tl.Log().Warn("something else kept the file system of a repos volume after its unmount", "target", target, "holders", found, "scan_error", serr)
		}()
	}
	m.fs.Stop()
	p.retained.Close(target, tl, err, m.srv.WaitEnd, m.fs.Close)
	return nil
}
