//go:build linux

package csi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/eintr"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/sockguard"
	"go.majorcontext.com/motte/internal/vfs/store"
	telemetry "go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/volumetree"
	volattr "go.majorcontext.com/motte/volume"
)

// NodePlugin is the CSI node plugin of the virtual workspace. NodePublishVolume attaches the tree of one commit for
// one pod through Transport, signs the node grant of the volume and serves the control socket in a directory of that
// pod. NodeUnpublishVolume detaches it and removes its volume directory and the socket directory.
type NodePlugin struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedNodeServer

	DriverName string
	NodeID     string
	// Spans, when set, relays the trace requests that the control sockets of the workspaces receive.
	Spans ctl.SpanSink
	// StateDir holds the blob cache of the node and the volume directory of every workspace.
	StateDir string
	// APIURL is the store base URL. Grant signs the node grant of a volume; the plugin calls it for every
	// store call, so a mount outlives any one grant.
	APIURL string
	Grant  func(volattr.Publication) (string, error)
	UID    uint32
	GID    uint32
	// AllowedNamespaces lists the namespaces whose pods may publish a volume. The plugin refuses every other pod.
	AllowedNamespaces []string
	HTTP              *http.Client
	Clock             clock.Clock
	// Logger receives the vfs.stats, vfs.health and error records. SlowOp and StatsEvery tune them; zero is the default.
	Logger     *slog.Logger
	SlowOp     time.Duration
	StatsEvery time.Duration

	Transport transport.Transport
	// CacheBytes is the size of the node cache above which the plugin evicts the least recently used blobs. Zero evicts
	// nothing.
	CacheBytes int64
	// SweepCache replaces the walk of the node cache that Serve starts in the background.
	SweepCache func(dir string)
	// Follow, when set, makes the plugin follow the node cache of a process that owns it, until the promotion that a
	// takeover starts at SERVING. The caller sets it only after store.CanFollow, and only for a process that asked for a
	// takeover. Nil makes Serve own the cache at once.
	Follow *Follow
	// Holders notes the file system mounted at target and returns a scan for the other mount namespaces that have it,
	// for the log. Nil names no holder.
	Holders  func(target string) func() ([]string, error)
	scans    sync.Mutex
	retained lower.Retained
	// Intree serves the mount of a repos volume with the in-tree server, which a takeover needs.
	Intree bool
	// Attach lets the plugin serve a repos volume. Nil refuses every repos volume.
	Attach *AttachConfig
	// RequireRebindGrant refuses a rebind to a higher epoch without a rebind grant that the verifier of Attach accepts.
	// Without it the plugin checks a grant that comes, and logs a rebind that has none.
	RequireRebindGrant bool
	// Status, when set, gives the manifest of GetPluginInfo. Every process that reaches the endpoint can read it.
	Status func() map[string]string
	// BeforeReady, when set, runs in a takeover after the adoption and before READY.
	BeforeReady func()
	// Bound runs once in Serve, when the plugin holds the endpoint and the cache and before it accepts a call: a
	// takeover server that opens here never answers a plugin that could not serve. An error ends Serve with it.
	Bound func() error
	// Ending runs once when Serve starts to end for any reason, before it gives the endpoint or the cache up, so a
	// caller that publishes a name for the node stops publishing while this process still owns the node.
	Ending func()
	// OnReady runs once, at the ready point: this process owns the node cache and its owner steps ran to the end, or it
	// started cold, holds the cache and Bound returned. It never runs for a promotion that failed or was cancelled.
	OnReady func()
	// mu guards vols, ctlOwners and reposPods. It is never held across a mount, a scan of mountinfo or a delete.
	mu        sync.Mutex
	vols      map[string]*volume
	ctlOwners map[string]string
	reposPods map[string]string
	// adoptMount replaces the adoption of a repos mount in a test. Nil adopts with the in-tree server.
	adoptMount adoptReposFunc
	// owner is the token of the freeze that makes NodePublishVolume and NodeUnpublishVolume answer Aborted while a
	// takeover moves the volumes, or 0; only the owner of the token releases it. flight counts the calls that began
	// before the freeze, and idle is closed when the last of them ends. All of them are guarded by mu.
	owner  uint64
	seq    uint64
	flight int
	idle   chan struct{}
	// srv, ln and socket describe the running endpoint, and passed is the listener that a takeover brought, which Serve
	// uses in place of a bind. They are guarded by mu.
	srv    *grpc.Server
	ln     *parkListener
	socket string
	passed *passedListener
	// connTimeout replaces connectionTimeout when it is not zero.
	connTimeout time.Duration
	// fol is the state of the follower cache; follow.go describes it.
	fol followState
	// ending makes Ending run once. completed is set before a committed takeover stops the server of csi.sock, so that Serve
	// tells that stop from a failure.
	ending    sync.Once
	completed atomic.Bool
}

type volume struct {
	// ready is false while one publish or unpublish of the volume runs; a second call then answers Aborted.
	ready bool
	tel   telemetry.Telemetry
	// lay is the attached workspace of a workspace volume; a control socket volume has none.
	lay *attached
	// repos is the mount of a repos volume.
	repos *reposMount
	// rec is what a takeover needs to rebuild the volume; the publish request carries it and no file does.
	rec *volumeRecord
	// target is set while the first publish runs, when the volume has no record yet.
	target string
}

type volumeRecord struct {
	target string
	attrs  map[string]string
	ctlDir string
}

// Service says what this process does for a mount at the target of a volume.
type Service int

const (
	// Unserved is the mount of no volume of this process.
	Unserved Service = iota
	Served
	// Broken is a volume with a FUSE server that ended, so its pod gets errors.
	Broken
	// Unsettled is a volume that is being published: the mount can be the new one or one that another process left.
	Unsettled
)

// Targets returns the target path of each volume of this process.
func (p *NodePlugin) Targets() map[string]Service {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[string]Service{}
	for _, v := range p.vols {
		switch {
		case v.rec != nil && v.lost():
			out[v.rec.target] = Broken
		case v.rec != nil:
			out[v.rec.target] = Served
		case v.target != "":
			out[v.target] = Unsettled
		}
	}
	return out
}

func (v *volume) lost() bool {
	var served any
	switch {
	case v.lay != nil:
		served = v.lay.att
	case v.repos != nil:
		served = v.repos.srv
	}
	l, ok := served.(interface{ Lost() bool })
	return ok && l.Lost()
}

// ending reports whether an unpublish that did not finish unmounted the volume. The volume serves nothing then, and only
// another unpublish removes it.
func (v *volume) ending() bool {
	if v.lay == nil {
		return false
	}
	e, ok := v.lay.att.(interface{ Ending() bool })
	return ok && e.Ending()
}

// Unfinished returns the directories of the volumes whose unpublish failed after it unmounted them, and of the FUSE
// servers that run on after their unmount.
func (p *NodePlugin) Unfinished() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.unfinished()
}

func (p *NodePlugin) unfinished() []string {
	out := p.retained.Dirs()
	if t, ok := p.Transport.(interface{ Retained() []string }); ok {
		out = append(out, t.Retained()...)
	}
	for id, v := range p.vols {
		if v.ready && v.ending() {
			out = append(out, p.volDir(id))
		}
	}
	slices.Sort(out)
	return out
}

// telemetry names the mount of a volume in its spans and records.
func (p *NodePlugin) telemetry(id string, pub volattr.Publication) telemetry.Telemetry {
	return telemetry.Telemetry{
		Logger: p.Logger, SlowOp: p.SlowOp, StatsEvery: p.StatsEvery,
		Corr: telemetry.Correlation{WorkspaceID: pub.Workspace, Repo: pub.Repo, MountID: id, Mode: "mount", Runtime: pub.Runtime, Node: p.NodeID, Epoch: pub.Epoch},
	}
}

// Mounts is the number of workspaces the plugin serves.
func (p *NodePlugin) Mounts() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, v := range p.vols {
		if v.lay != nil {
			n++
		}
	}
	return n
}

// sweepCache removes the temporary files that an earlier process left in the node cache and adds the size of its blobs
// to the tier-2 figure of vfs.health. Serve runs it in the background: it walks the whole cache, and it keeps the
// temporary file of a live writer.
func (p *NodePlugin) sweepCache(dir string) {
	store.RemoveStrayTemps(dir)
	store.SeedCacheSize(dir)
}

func (p *NodePlugin) volDir(id string) string { return filepath.Join(p.StateDir, "vol", id) }

const ctlDirFile = "ctl-dir"

// maxSocketPath is the longest unix socket path that Linux binds, without the terminating NUL.
const maxSocketPath = 107

func (p *NodePlugin) ctlPath(uid, workspace string) string {
	sum := sha256.Sum256([]byte(uid + "/" + workspace))
	return filepath.Join(p.StateDir, "ctl", hex.EncodeToString(sum[:16]))
}

// ctlDir is the control socket directory of one workspace of a pod. The kubelet names the pod, so a pod cannot name
// the directory of another one, and a pod with two workspace volumes has two directories. The name is a fixed-length
// hash of both, so the socket path stays short for any pod UID and workspace.
func (p *NodePlugin) ctlDir(attrs map[string]string, workspace string) (string, error) {
	uid := attrs[volattr.PodUIDAttr]
	if uid == "" || strings.Trim(uid, "0123456789abcdefABCDEF-") != "" {
		return "", status.Errorf(codes.InvalidArgument, "the publish request names no pod UID (%s); the CSIDriver needs podInfoOnMount", volattr.PodUIDAttr)
	}
	if !volattr.ValidWorkspace(workspace) {
		return "", status.Error(codes.InvalidArgument, "the volume attributes name no valid workspace")
	}
	dir := p.ctlPath(uid, workspace)
	if sock := filepath.Join(dir, volattr.CtlSocket); len(sock) > maxSocketPath {
		return "", status.Errorf(codes.InvalidArgument, "the socket path %s is %d bytes and a unix socket path holds %d; use a shorter state directory", sock, len(sock), maxSocketPath)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	if err := os.Chown(dir, int(p.UID), int(p.GID)); err != nil {
		return "", status.Error(codes.Internal, err.Error())
	}
	return dir, nil
}

// checkNamespace refuses a pod whose namespace the plugin does not list. The attributes of a volume come from the
// pod spec, so the namespace that the kubelet reports is the only part of the request that the pod cannot choose.
func (p *NodePlugin) checkNamespace(attrs map[string]string) error {
	ns := attrs[volattr.PodNamespaceAttr]
	if ns == "" {
		return status.Errorf(codes.InvalidArgument, "the publish request names no pod namespace (%s); the CSIDriver needs podInfoOnMount", volattr.PodNamespaceAttr)
	}
	if !slices.Contains(p.AllowedNamespaces, ns) {
		return status.Error(codes.PermissionDenied, "the plugin does not allow the namespace of the pod to publish a volume")
	}
	return nil
}

// ctlGuard is the guard file of a control directory. It lies in a directory that only the plugin writes and the pod
// never sees, because the control directory belongs to the workspace user, and it outlives the cleanup of that directory.
func (p *NodePlugin) ctlGuard(ctlDir string) string {
	return filepath.Join(p.StateDir, "guard", filepath.Base(ctlDir)+".lock")
}

// ownership says which control socket the plugin may remove at an unpublish. A volume that this process served owns the
// file that its host bound or adopted, and none when the host lost the path to another file; a volume that this process
// did not serve owns a socket only while nobody serves it.
type ownership struct {
	served bool
	id     ctlhost.FileID
}

// removeCtlDir cleans the control directory that the volume directory names, under its guard. The directory belongs to
// the workspace user and a pod may leave files in it, so where the plugin owns the socket (or none is left) it removes
// the whole directory. Where the socket is not the plugin's, a replacement that a successor or a stranger put there, it
// leaves the socket and removes the directory only when that leaves it empty.
func (p *NodePlugin) removeCtlDir(ctx context.Context, volDir string, own ownership) error {
	rel, err := os.ReadFile(filepath.Join(volDir, ctlDirFile))
	if err != nil || !filepath.IsLocal(string(rel)) {
		return nil
	}
	dir := filepath.Join(p.StateDir, "ctl", string(rel))
	lk, err := sockguard.LockFile(p.ctlGuard(dir))
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	defer lk.Close()
	sock := filepath.Join(dir, volattr.CtlSocket)
	ours := false
	switch cur := ctlhost.FileOf(sock); {
	case cur == (ctlhost.FileID{}):
		ours = !own.served || own.id != (ctlhost.FileID{})
	case own.served:
		ours = own.id != (ctlhost.FileID{}) && cur == own.id
	default:
		stale, err := staleSocket(sock)
		ours = err == nil && stale
	}
	if ours {
		if err := volumetree.Remove(ctx, dir); err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		return nil
	}
	if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) {
		return status.Error(codes.Internal, err.Error())
	}
	return nil
}

var errSocketInUse = errors.New("csi: a process serves the socket")

// listenEndpoint returns the listener that a takeover passed, and otherwise binds the socket. A bind removes the socket
// only when it is stale, and it fails when a live plugin serves it: a new process takes over first, and binds only on
// the cold path. The lock file serializes the starters and the shutdown removal of a socket path.
func (p *NodePlugin) listenEndpoint(socket string) (*parkListener, error) {
	p.mu.Lock()
	l := p.passed
	if l != nil && filepath.Clean(socket) == l.path {
		p.passed = nil
	}
	p.mu.Unlock()
	if l != nil {
		if filepath.Clean(socket) != l.path {
			return nil, fmt.Errorf("the takeover brought the listener of %s, not of %s", l.path, socket)
		}
		if id, err := idOf(socket); err != nil || id != l.id {
			_ = l.ln.Close()
			return nil, fmt.Errorf("the socket %s is no longer the file that the takeover brought", socket)
		}
		return newParkListener(l.ln, socket, l.id), nil
	}
	lk, err := sockguard.Lock(socket)
	if err != nil {
		return nil, err
	}
	defer lk.Close()
	stale, err := staleSocket(socket)
	if err != nil {
		return nil, err
	}
	if stale {
		if err := os.Remove(socket); err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	nl, err := net.Listen("unix", socket)
	if err != nil {
		return nil, err
	}
	return newParkListener(nl.(*net.UnixListener), socket, fileID{}), nil
}

// connectionTimeout bounds the handshake of an accepted connection. A server that stops waits for the handshakes in
// progress, so a peer that never sends its preface would hold the end of the old process after SERVING; the bound is a
// small part of the grace period of a takeover (lower.TerminationGrace), and a handshake on a local socket takes
// milliseconds.
const connectionTimeout = 5 * time.Second

func ResolveStateDir(dir string) (string, error) {
	if dir == "" {
		return "", os.ErrInvalid
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(dir)
}

// Serve answers CSI calls on the unix socket until ctx ends.
func (p *NodePlugin) Serve(ctx context.Context, socket string) error {
	cacheDir := filepath.Join(p.StateDir, "cache")
	var release func()
	if p.Follow == nil {
		rel, err := store.HoldNodeCache(cacheDir)
		if err != nil {
			return err
		}
		release = rel
		p.closePromoted()
		p.closeReady()
	} else {
		if err := p.useFollow(); err != nil {
			return err
		}
		release = func() { p.dropFollow(); p.dropBuilt() }
	}
	var workers sync.WaitGroup
	ctx, stop := context.WithCancel(ctx)
	defer p.endServe(stop, &workers, release)
	pl, err := p.listenEndpoint(socket)
	if err != nil {
		return err
	}
	p.mu.Lock()
	if p.vols == nil {
		p.vols, p.ctlOwners = map[string]*volume{}, map[string]string{}
	}
	p.mu.Unlock()
	ct := p.connTimeout
	if ct == 0 {
		ct = connectionTimeout
	}
	s := grpc.NewServer(grpc.ConnectionTimeout(ct))
	csi.RegisterIdentityServer(s, p)
	csi.RegisterNodeServer(s, p)
	p.mu.Lock()
	p.srv, p.ln = s, pl
	if filepath.IsAbs(socket) {
		p.socket = filepath.Clean(socket)
	}
	p.mu.Unlock()
	sweep := p.SweepCache
	if sweep == nil {
		sweep = p.sweepCache
	}
	ready := p.readyChan()
	swept := make(chan struct{})
	workers.Add(2)
	go func() {
		defer workers.Done()
		defer close(swept)
		select {
		case <-ready:
			if ctx.Err() == nil {
				sweep(cacheDir)
			}
		case <-ctx.Done():
		}
	}()
	go func() {
		defer workers.Done()
		select {
		case <-ready:
			store.Maintain(ctx, store.MaintainOptions{Every: time.Second, MaxBytes: p.CacheBytes, Dir: cacheDir, EvictAfter: swept})
		case <-ctx.Done():
		}
	}()
	if p.Bound != nil {
		if err := p.Bound(); err != nil {
			_ = pl.Close()
			return err
		}
	}
	if p.Follow == nil && p.OnReady != nil {
		p.OnReady()
	}
	workers.Add(1)
	go func() { defer workers.Done(); <-ctx.Done(); p.fence(); p.awaitExports(); s.Stop() }()
	err = s.Serve(pl)
	// A takeover that completed while Bound ran has stopped the server before grpc served, with the context still live.
	if errors.Is(err, grpc.ErrServerStopped) && (p.completed.Load() || ctx.Err() != nil) {
		return nil
	}
	return err
}

func (p *NodePlugin) fence() {
	if p.Ending != nil {
		p.ending.Do(p.Ending)
	}
}

func (p *NodePlugin) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	info := &csi.GetPluginInfoResponse{Name: p.DriverName, VendorVersion: "1"}
	if p.Status != nil {
		info.Manifest = p.Status()
	}
	return info, nil
}

func (p *NodePlugin) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{}, nil
}

func (p *NodePlugin) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}

func (p *NodePlugin) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{}, nil
}

func (p *NodePlugin) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{NodeId: p.NodeID}, nil
}

func validVolumeID(id string) bool {
	return len(id) > 0 && len(id) <= 255 && id != "." && id != ".." && !strings.ContainsAny(id, "/\x00")
}

// NodePublishVolume mounts the workspace of the workspace named by the volume attributes at the target path, or binds
// the control socket directory of the workspace for a control socket volume.
func (p *NodePlugin) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	if err := p.enterCall(); err != nil {
		return nil, err
	}
	defer p.leaveCall()
	if err := p.checkNamespace(req.VolumeContext); err != nil {
		return p.refusePublish(ctx, req, err)
	}
	if !validVolumeID(req.VolumeId) || req.TargetPath == "" {
		return p.refusePublish(ctx, req, status.Error(codes.InvalidArgument, "need a volume id of one path element up to 255 bytes and a target path"))
	}
	if u := volattr.UnknownAttributes(req.VolumeContext); len(u) != 0 {
		return p.refusePublish(ctx, req, status.Errorf(codes.FailedPrecondition, "this build does not know the volume attributes %q", u))
	}
	if volattr.IsCtl(req.VolumeContext) {
		resp, err := p.publishCtl(req)
		if err != nil {
			return p.refusePublish(ctx, req, err)
		}
		return resp, nil
	}
	if volattr.IsRepos(req.VolumeContext) {
		return p.publishRepos(ctx, req)
	}
	pub, err := volattr.ParsePublication(req.VolumeContext)
	if err != nil {
		return p.refusePublish(ctx, req, status.Error(codes.InvalidArgument, err.Error()))
	}
	tel := p.telemetry(req.VolumeId, pub)
	ctx, span := tel.Start(ctx, "NodePublishVolume", attribute.String("component", "csi"))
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
	vol, err := p.publishWorkspace(ctx, req, pub, tel)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		perr = err
		delete(p.vols, req.VolumeId)
		p.dropCtlOwner(req.VolumeId)
		return nil, err
	}
	p.vols[req.VolumeId] = vol
	return &csi.NodePublishVolumeResponse{}, nil
}

// refusePublish logs and returns a failure of a publish that has no telemetry of its own.
func (p *NodePlugin) refusePublish(ctx context.Context, req *csi.NodePublishVolumeRequest, err error) (*csi.NodePublishVolumeResponse, error) {
	corr := telemetry.Correlation{MountID: req.VolumeId, Mode: "mount", Node: p.NodeID}
	switch {
	case volattr.IsCtl(req.VolumeContext):
		corr.Mode = "ctl"
	case volattr.IsRepos(req.VolumeContext):
		corr.Mode = "repos"
	}
	if ws := req.VolumeContext["workspace"]; volattr.ValidWorkspace(ws) {
		corr.WorkspaceID = ws
	}
	logPublishFailure(ctx, telemetry.Telemetry{Logger: p.Logger, Corr: corr}, req, err)
	return nil, err
}

// logPublishFailure names the attributes of the volume and never their values, because a pod can put anything there.
func logPublishFailure(ctx context.Context, tel telemetry.Telemetry, req *csi.NodePublishVolumeRequest, err error) {
	attrs := []any{slog.Any("attributes", slices.Sorted(maps.Keys(req.VolumeContext)))}
	if uid := req.VolumeContext[volattr.PodUIDAttr]; uid != "" {
		attrs = append(attrs, slog.String("pod_uid", uid))
	}
	tel.LogError(ctx, "NodePublishVolume failed", err, attrs...)
}

// reservePublish marks the volume as being published. It reports done when the volume is already served, and fails
// with Aborted when another call works on it.
func (p *NodePlugin) reservePublish(id, target string) (done bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.vols[id]; ok {
		if !cur.ready {
			return false, status.Error(codes.Aborted, "the volume is still being published")
		}
		if cur.ending() {
			return false, status.Error(codes.Aborted, "the volume is unmounted and its unpublish is not finished")
		}
		return true, nil
	}
	p.vols[id] = &volume{target: target}
	return false, nil
}

// claimCtlDir records that the volume serves its workspace socket in dir. A second volume of the same workspace in
// the same pod would rebind the socket of the first, so it fails.
func (p *NodePlugin) claimCtlDir(dir, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if owner, ok := p.ctlOwners[dir]; ok && owner != id {
		return status.Errorf(codes.FailedPrecondition, "the volume %s already serves the control socket in %s", owner, dir)
	}
	if p.ctlOwners == nil {
		p.ctlOwners = map[string]string{}
	}
	p.ctlOwners[dir] = id
	return nil
}

func (p *NodePlugin) dropCtlOwner(id string) {
	for dir, owner := range p.ctlOwners {
		if owner == id {
			delete(p.ctlOwners, dir)
		}
	}
}

// publishCtl binds the control socket directory of the workspace at the target path. The workspace volume creates the
// socket in it, in whichever order the kubelet publishes the two.
func (p *NodePlugin) publishCtl(req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	dir, err := p.ctlDir(req.VolumeContext, req.VolumeContext["workspace"])
	if err != nil {
		return nil, err
	}
	done, err := p.reservePublish(req.VolumeId, req.TargetPath)
	if err != nil {
		return nil, err
	}
	if done {
		return &csi.NodePublishVolumeResponse{}, nil
	}
	fail := func(err error) (*csi.NodePublishVolumeResponse, error) {
		p.mu.Lock()
		delete(p.vols, req.VolumeId)
		p.mu.Unlock()
		return nil, err
	}
	if err := os.MkdirAll(req.TargetPath, 0o700); err != nil {
		return fail(status.Error(codes.Internal, err.Error()))
	}
	if err := eintr.Do(func() error { return syscall.Mount(dir, req.TargetPath, "", syscall.MS_BIND, "") }); err != nil {
		return fail(status.Errorf(codes.Internal, "bind %s: %v", dir, err))
	}
	p.mu.Lock()
	p.vols[req.VolumeId] = &volume{ready: true, tel: telemetry.Telemetry{Logger: p.Logger, Corr: telemetry.Correlation{MountID: req.VolumeId, Mode: "ctl", Node: p.NodeID}},
		rec: &volumeRecord{target: req.TargetPath, attrs: volattr.CtlAttributes(req.VolumeContext["workspace"]), ctlDir: dir}}
	p.mu.Unlock()
	return &csi.NodePublishVolumeResponse{}, nil
}

// NodeUnpublishVolume unmounts the workspace and deletes its volume directory. A volume this process does not know,
// for example after a restart, still loses its mount and its volume directory. It holds no lock of the plugin while it
// unmounts, scans mountinfo or deletes, so a slow volume blocks only itself.
func (p *NodePlugin) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if err := p.enterCall(); err != nil {
		return nil, err
	}
	defer p.leaveCall()
	if !validVolumeID(req.VolumeId) {
		return nil, status.Error(codes.InvalidArgument, "need a volume id of one path element up to 255 bytes")
	}
	tel := telemetry.Telemetry{Logger: p.Logger, Corr: telemetry.Correlation{MountID: req.VolumeId, Mode: "mount", Node: p.NodeID}}
	p.mu.Lock()
	cur, known := p.vols[req.VolumeId]
	if known && !cur.ready {
		p.mu.Unlock()
		return nil, status.Error(codes.Aborted, "the volume is still being published")
	}
	if known {
		tel = cur.tel
		cur.ready = false
	} else {
		p.vols[req.VolumeId] = &volume{}
	}
	p.mu.Unlock()
	ctx, span := tel.Start(ctx, "NodeUnpublishVolume", attribute.String("component", "csi"))
	resp, err := p.unpublish(ctx, req, cur, tel)
	if err != nil {
		tel.LogError(ctx, "NodeUnpublishVolume failed", err)
	}
	telemetry.Finish(span, err)
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case err == nil:
		delete(p.vols, req.VolumeId)
		p.dropCtlOwner(req.VolumeId)
	case known:
		cur.ready = true
	default:
		delete(p.vols, req.VolumeId)
	}
	return resp, err
}

func (p *NodePlugin) unpublish(ctx context.Context, req *csi.NodeUnpublishVolumeRequest, vol *volume, tel telemetry.Telemetry) (*csi.NodeUnpublishVolumeResponse, error) {
	ws := p.workspaceOf(req.VolumeId, req.TargetPath, tel)
	rec, _ := p.Transport.(transport.Reclaimer)
	switch {
	case vol != nil && vol.repos != nil:
		if err := p.unpublishRepos(vol, req); err != nil {
			return nil, err
		}
		return &csi.NodeUnpublishVolumeResponse{}, nil
	case vol != nil && vol.lay != nil:
		own := ownership{served: true, id: vol.lay.host.ID()}
		retire, release := vol.lay.host.Hold()
		defer release()
		if err := vol.lay.att.Detach(ctx); err != nil {
			return nil, grpcError(err)
		}
		retire()
		p.unfollow(vol.lay.host)
		return p.removeWorkspace(ctx, ws, rec, own)
	case vol == nil && rec != nil:
		held, err := rec.Release(ctx, ws)
		if err != nil {
			return nil, grpcError(err)
		}
		if held {
			return p.removeWorkspace(ctx, ws, rec, ownership{})
		}
	}
	// A control socket volume, or the state of a volume that this process does not serve.
	if err := eintr.Do(func() error { return syscall.Unmount(req.TargetPath, syscall.MNT_DETACH) }); err != nil && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOENT) {
		return nil, status.Errorf(codes.Internal, "unmount: %v", err)
	}
	if err := p.removeCtlDir(ctx, ws.StateDir, ownership{}); err != nil {
		return nil, err
	}
	if err := volumetree.Remove(ctx, ws.StateDir); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}
