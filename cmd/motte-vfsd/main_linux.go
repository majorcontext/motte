//go:build linux

package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/nodegrant"
	"go.majorcontext.com/motte/internal/vfs/repos"
	"go.majorcontext.com/motte/internal/vfs/stage"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport/fuseoverlay"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

func init() {
	platformCommands["mount"] = runMount
	platformCommands["csi"] = runCSI
}

func runCSI(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("csi", flag.ExitOnError)
	endpoint := fl.String("endpoint", defaultEndpoint, "unix socket of the plugin")
	driver := fl.String("driver", "vfs.motte.dev", "CSI driver name")
	node := fl.String("node-id", "node", "node name")
	state := fl.String("state", "/var/lib/motte-vfsd", "directory of the blob cache and the overlays")
	cacheBytes := fl.Int64("cache-bytes", 0, "size of the node blob cache above which the plugin evicts the least recently used segments and the oldest files; 0 evicts nothing")
	api := fl.String("api", "", "store base URL")
	keyFile := fl.String("grant-key-file", "", `file with the JSON {"kid","key"} of the key that signs node grants; key is a PKCS#8 PEM block of an ML-DSA-65 private key (from motte keygen)`)
	attachKey := fl.String("attach-key-file", "", `file with the JSON {"kid","key"} of the public key that verifies attach and rebind grants; key is the standard base64 of a raw ML-DSA-65 public key. Without it the plugin refuses a repos volume`)
	rebindGrant := fl.Bool("require-rebind-grant", false, "refuse a rebind to a higher epoch without a rebind grant; needs -attach-key-file")
	podToken := fl.String("pod-token-file", "", "file with the service account token of this pod; at its start the plugin logs whether the token names the pod and the node, and never the token")
	namespaces := fl.String("allowed-namespaces", "", "comma-separated namespaces whose pods may publish a volume; the plugin refuses every other pod")
	uid := fl.Uint("uid", 1000, "owner of base files")
	gid := fl.Uint("gid", 1000, "group of base files")
	bridge := fl.String("fuse-bridge", "fs", "FUSE server of the lower layers: fs for the go-fuse node bridge, or raw")
	intree := fl.Bool("fuse-intree", false, "serve the lower layers with the in-tree resumable FUSE server: linux amd64 or arm64, and -fuse-bridge does not apply")
	takeover := fl.Bool("takeover", false, "start as the follower of the plugin that serves this node and take its volumes over; the plugin exits when the takeover is refused or does not take, and starts cold only when no live process uses the node. A pod that served the node before takes nothing over: it stands by until no plugin serves the node")
	handoffSock := fl.String("handoff-socket", "", "with -takeover: unix socket where the plugin that serves this node answers a takeover; default csi-handoff.sock in -state")
	readyFile := fl.String("ready-file", "", "file that the plugin writes with its process id at its ready point, for the readiness probe csi-ready; the file lies in the file system of the container")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if err := checkTakeoverArch(*takeover); err != nil {
		return err
	}
	if *handoffSock != "" && !*takeover {
		return errors.New("-handoff-socket needs -takeover")
	}
	resolved, resolveErr := csi.ResolveStateDir(*state)
	if resolveErr != nil {
		return resolveErr
	}
	*state = resolved
	cacheDir := filepath.Join(*state, "cache")
	handoff := cmp.Or(*handoffSock, filepath.Join(*state, "csi-handoff.sock"))
	if err := checkCSITakeoverFlags(*takeover, *intree, *endpoint, handoff); err != nil {
		return err
	}
	if *takeover {
		if err := stage.CheckPath("handoff socket", handoff); err != nil {
			return err
		}
		if err := stage.CheckStagePath("handoff socket", handoff); err != nil {
			return err
		}
	}
	env := csiStartEnv{
		canFollow: store.CanFollow,
		prove: func() *store.OwnerProof {
			return proveLogged(cacheDir, func() (int, bool) { return probeTakeover(ctx, handoff) })
		},
		endpointLive: func() (bool, error) { return csi.EndpointLive(*endpoint) },
		cacheHeld:    func() (bool, error) { return store.NodeCacheHeld(cacheDir) },
	}
	dropReady := func() error {
		if *readyFile == "" {
			return nil
		}
		if err := os.Remove(*readyFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove a stale ready file: %w", err)
		}
		return nil
	}
	ready := func(role string) {
		if *readyFile == "" {
			return
		}
		if err := writeReadyFile(*readyFile, role); err != nil {
			logger.Error("the ready file could not be written; the readiness probe stays failing", "error", err.Error())
		}
	}
	if err := dropReady(); err != nil {
		return err
	}
	var self pod
	if *takeover {
		var err error
		if self, err = thisPod(*state, os.Getenv(podUIDEnv)); err != nil {
			return err
		}
		served, err := self.hasServed()
		if err != nil {
			return err
		}
		if served {
			if standBy(ctx, env.nodeFree, checkEvery, func() { ready(roleStandby) }) {
				return nil
			}
			if err := dropReady(); err != nil {
				return err
			}
			env.canFollow = func() error { return errors.New("this pod served the node before") }
		}
	}
	ctx, stopHealth := context.WithCancel(ctx)
	defer stopHealth()
	pluginCtx, stopPlugin := context.WithCancel(ctx)
	defer stopPlugin()
	var allowed []string
	for _, ns := range strings.Split(*namespaces, ",") {
		if ns = strings.TrimSpace(ns); ns != "" {
			allowed = append(allowed, ns)
		}
	}
	if *api == "" || *keyFile == "" || len(allowed) == 0 {
		return errors.New("-api, -grant-key-file and -allowed-namespaces are required")
	}
	if err := fuseoverlay.CheckHostPID(os.Readlink); err != nil {
		return err
	}
	minter, err := nodegrant.Load(*keyFile)
	if err != nil {
		return err
	}
	if *podToken != "" {
		logPodToken(logger, *podToken, *node)
	}
	p := &csi.NodePlugin{
		DriverName: *driver, NodeID: *node, StateDir: *state, APIURL: *api,
		Holders: func(target string) func() ([]string, error) { return fuseoverlay.Holders("/proc", target) },
		Grant:   minter.Mint, AllowedNamespaces: allowed, Transport: &fuseoverlay.Transport{Bridge: *bridge, Intree: *intree}, Intree: *intree,
		UID: uint32(*uid), GID: uint32(*gid), HTTP: &http.Client{Timeout: 2 * time.Minute}, Logger: logger, CacheBytes: *cacheBytes,
	}
	if *rebindGrant && *attachKey == "" {
		return errors.New("-require-rebind-grant needs -attach-key-file")
	}
	p.RequireRebindGrant = *rebindGrant
	if *attachKey != "" {
		verifier, err := nodegrant.LoadAttachVerifier(*attachKey)
		if err != nil {
			return err
		}
		kid, key := minter.Key()
		p.Attach = &csi.AttachConfig{Kid: kid, Key: key, Verifier: verifier}
	}
	p.Spans = spanSink
	var owner atomic.Bool
	p.OnReady = func() {
		owner.Store(true)
		ready(roleServing)
	}
	volumes := func() (served, lost int, err error) {
		return countVolumes(p.Targets, p.Unfinished, func() ([][]string, error) { return fuseoverlay.PodMounts("/proc", *state, repos.MountType) })
	}
	go (&tel.Health{Logger: logger, Node: *node, Mounts: p.Mounts, Tier2: store.Tier2Bytes, Tier2Evictions: store.Tier2Evictions, Tier2WriteFailures: store.Tier2WriteFailures, LostServers: lower.LostServers, LostVolumes: lostVolumes(owner.Load, volumes), Spans: spanCounts, LayerFills: lower.LayerFills, Hist: histFigures}).Run(ctx)
	wire, err := wireCSITakeover(ctx, csiTakeoverEnv{
		p: p, logger: logger, takeover: *takeover, pod: self, handoff: handoff,
		endpoint: *endpoint, cacheDir: cacheDir, stopPlugin: stopPlugin,
	})
	if err != nil {
		return err
	}
	defer wire.stop()
	p.Status = func() map[string]string { return pluginStatus(wire.takeoverState(), volumes) }
	serve := func(sctx context.Context, predecessor int) error {
		logger.Info("serving", "driver", *driver, "endpoint", *endpoint)
		wire.serving(predecessor)
		return p.Serve(sctx, *endpoint)
	}
	return startCSI(pluginCtx, *takeover, env, p, cacheDir, wire.request, serve)
}

// holdStep is nil in every build except the one of the end-to-end tests (tag e2ehook). It is called at each step of the
// takeover conversation of the old plugin, before ("copy") and after ("copied") the copy of the mounts by the new one,
// and, as "taken", after the conversation ended and before the old plugin ends.
var holdStep func(ctx context.Context, step string)

// groupDeadline is 0, the default of the takeover server, in every build except that one.
var groupDeadline time.Duration

func checkTakeoverPaths(ctlSock, handoffSock, nodeLog string, takeover bool) error {
	if err := stage.CheckLiveName("node log", nodeLog); err != nil {
		return err
	}
	if err := ctl.CheckPath(ctlSock); err != nil {
		return err
	}
	if err := stage.CheckPath("handoff socket", handoffSock); err != nil {
		return err
	}
	if err := stage.CheckStagePath("handoff socket", handoffSock); err != nil {
		return err
	}
	if takeover {
		return ctl.CheckStagePath(ctlSock)
	}
	return nil
}

func stageOptions() stage.Options {
	return stage.Options{
		Info: func(format string, args ...any) { logger.Info(fmt.Sprintf(format, args...)) },
		Warn: func(format string, args ...any) { logger.Warn(fmt.Sprintf(format, args...)) },
	}
}

type ctlPass struct {
	srv  *ctl.Server
	path string
	mu   sync.Mutex
	ln   *net.UnixListener
}

func (p *ctlPass) open(ln net.Listener) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ln, _ = ln.(*net.UnixListener)
}

func (p *ctlPass) listener() *net.UnixListener {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ln
}

func (p *ctlPass) Dup() (fd int, err error) {
	ln := p.listener()
	if ln == nil {
		return -1, nil
	}
	rc, err := ln.SyscallConn()
	if err != nil {
		return -1, err
	}
	if cerr := rc.Control(func(l uintptr) { fd, err = unix.FcntlInt(l, unix.F_DUPFD_CLOEXEC, 0) }); cerr != nil {
		return -1, cerr
	}
	return fd, err
}

func (p *ctlPass) Path() string { return p.path }

func (p *ctlPass) Instance() string { return p.srv.Instance() }

func (p *ctlPass) SetInstance(id string) bool { return p.srv.SetInstance(id) }
func (p *ctlPass) Quiesce(ctx context.Context) error {
	p.srv.Pause()
	return p.srv.Park(ctx)
}

func (p *ctlPass) Resume() { p.srv.Resume() }

const releaseBound = 5 * time.Second

func (p *ctlPass) Release() {
	ctx, cancel := context.WithTimeout(context.Background(), releaseBound)
	defer cancel()
	p.srv.Drain(ctx)
	if ln := p.listener(); ln != nil {
		_ = ln.Close()
	}
}

type followEnv struct {
	prove   func(dir string) *store.OwnerProof
	scratch func(dir string) (string, error)
	open    func(context.Context, lower.Config) (*lower.VFS, error)
}

// newLowerFollowing opens the lower layer. A node cache that another process owns is an error, except for a takeover
// whose handoff socket answers as a takeover server and whose process holds the lock of the cache: the new process
// then follows the sealed segments of the old one until it is promoted, and the proof of that process comes back with
// it. The proof is made before the open, so a daemon that cannot follow does not log an open failure that it expected.
func newLowerFollowing(ctx context.Context, cfg lower.Config, takeover bool, e followEnv) (v *lower.VFS, proof *store.OwnerProof, err error) {
	if takeover {
		proof = e.prove(cfg.CacheDir)
	}
	if proof == nil {
		v, err = e.open(ctx, cfg)
		return v, nil, err
	}
	if cfg.CacheScratch, err = e.scratch(cfg.CacheDir); err != nil {
		proof.Close()
		return nil, nil, err
	}
	if v, err = e.open(ctx, cfg); err != nil {
		_ = os.RemoveAll(cfg.CacheScratch)
		proof.Close()
		return nil, nil, err
	}
	return v, proof, nil
}

func proveLogged(dir string, probe func() (int, bool)) *store.OwnerProof {
	p, why := store.ProveOwnerWhy(dir, probe)
	if p == nil && why != "" {
		logger.Warn("a process answers at the handoff socket as a takeover server, but it is not proved to own the node cache, so no follower is made", "reason", why)
	}
	return p
}

func logPromote(outcome string, waited time.Duration, err error) {
	attrs := []any{"outcome", outcome, "wait_ms", waited.Milliseconds()}
	if err != nil {
		logger.Warn("the node cache stays read-only until the process that owns it ends", append(attrs, "error", err.Error())...)
		return
	}
	logger.Info("the node cache is promoted", attrs...)
}

func dropCtl(ln net.Listener, ctlStage *ctl.Stage) {
	if ctlStage != nil {
		ctlStage.Abort()
	}
	if ln != nil {
		_ = ln.Close()
	}
}

func runMount(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("mount", flag.ExitOnError)
	var sf storeFlags
	sf.register(fl)
	mnt := fl.String("mnt", "", "mount point")
	cacheDir := fl.String("cache", "/var/lib/motte-vfsd/cache", "node blob cache")
	upper := fl.String("upper", "", "upper directory of the kernel overlay over the mount: the daemon serves a read-only lower layer and reads the dirty set from this directory")
	uid := fl.Uint("uid", 1000, "owner of base files")
	gid := fl.Uint("gid", 1000, "group of base files")
	ctlSock := fl.String("ctl-sock", "", "unix socket that serves the control protocol; its directory must be private to the workspace (mode 0700 or 0750)")
	noOpen := fl.Bool("noopen", false, "answer OPEN with ENOSYS so the kernel skips OPEN and RELEASE")
	bridge := fl.String("fuse-bridge", "fs", "FUSE server: fs for the go-fuse node bridge, or raw")
	nodeLog := fl.String("node-log", "", "with -fuse-intree: file that records the node ids; default nodes.log beside -ctl-sock. It may not lie on the mount and may not be a symbolic link")
	handoffSock := fl.String("handoff-sock", "", "with -fuse-intree: unix socket where a new process takes this mount over; default handoff.sock beside -ctl-sock")
	takeover := fl.Bool("takeover", false, "with -fuse-intree: take the mount over from the process that serves it at -handoff-sock; mount afresh when no process listens there")
	intree := fl.Bool("fuse-intree", false, "serve the raw bridge on a direct mount with the in-tree resumable server: linux amd64 or arm64, CAP_SYS_ADMIN, and -fuse-bridge does not apply")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *mnt == "" || *upper == "" || *ctlSock == "" {
		return errors.New("-mnt, -upper and -ctl-sock are required")
	}
	if (*takeover || *nodeLog != "" || *handoffSock != "") && !*intree {
		return errors.New("-takeover, -node-log and -handoff-sock need -fuse-intree")
	}
	iopts := intreeOpts{mnt: *mnt, nodeLog: *nodeLog, handoffSock: *handoffSock, ctlSock: *ctlSock, uid: int(*uid)}
	if *intree {
		if err := intreeSupported(); err != nil {
			return err
		}
		if iopts.nodeLog == "" {
			iopts.nodeLog = filepath.Join(filepath.Dir(*ctlSock), "nodes.log")
		}
		if iopts.handoffSock == "" {
			iopts.handoffSock = filepath.Join(filepath.Dir(*ctlSock), "handoff.sock")
		}
		if err := checkTakeoverPaths(*ctlSock, iopts.handoffSock, iopts.nodeLog, *takeover); err != nil {
			return err
		}
	}
	if err := upperdir.ProbeTrustedBeside(*upper); err != nil {
		return err
	}
	st, sha, err := sf.open("mount")
	if err != nil {
		return err
	}
	tl := sf.telemetry("mount")
	h := &tel.Health{Logger: logger, Node: sf.node, Mounts: func() int { return 1 }, Tier2: store.Tier2Bytes, Tier2Evictions: store.Tier2Evictions, Tier2WriteFailures: store.Tier2WriteFailures, Spans: spanCounts}
	go h.Run(ctx)
	cfg := lower.Config{Telemetry: tl, Store: st, CacheDir: *cacheDir, UpperDir: *upper, Base: sha, UID: uint32(*uid), GID: uint32(*gid), NoOpen: *noOpen, Bridge: *bridge}
	env := followEnv{scratch: store.NewFollowerScratch, open: lower.New,
		prove: func(dir string) *store.OwnerProof {
			return proveLogged(dir, func() (int, bool) { return probeTakeover(ctx, iopts.handoffSock) })
		}}
	v, proof, err := newLowerFollowing(ctx, cfg, *takeover && *intree, env)
	if err != nil {
		return err
	}
	if proof != nil {
		iopts.peer, iopts.exited, iopts.gone = proof.PID, proof.Exited, proof.Gone
	}
	closeVFS := v.Close
	defer func() { closeVFS() }()
	defer proof.Close()
	pctx, stopPromote := context.WithCancel(ctx)
	var promoting sync.WaitGroup
	defer func() {
		stopPromote()
		promoting.Wait()
	}()
	if err := os.MkdirAll(*mnt, 0o755); err != nil {
		return err
	}
	var ln net.Listener
	var ctlStage *ctl.Stage
	bindCtl := func(replace bool) (func() error, *ctl.Stage, error) {
		var err error
		commit := func() error { return nil }
		if replace {
			if ctlStage, err = ctl.StageReplace(*ctlSock, int(*uid), int(*gid), stageOptions()); err == nil {
				ln, commit = ctlStage.UnixListener, ctlStage.Commit
			}
		} else {
			ln, err = ctl.Listen(*ctlSock, int(*uid), int(*gid))
		}
		if err != nil {
			return nil, nil, fmt.Errorf("control socket: %w", err)
		}
		if *intree {
			ln.(*net.UnixListener).SetUnlinkOnClose(false)
		}
		return commit, ctlStage, nil
	}
	adoptCtl := func(f *os.File, offered string) error {
		l, err := adoptControl(f, offered, *ctlSock)
		if err == nil {
			ln = l
		}
		return err
	}
	srv := &ctl.Server{Store: st, Cache: v.Cache(), Workspace: v, ID: sf.workspace, Spans: spanSink}
	st.OnRefusal(srv.ObserveRefusal)
	pass := &ctlPass{srv: srv}
	if filepath.IsAbs(*ctlSock) {
		pass.path = filepath.Clean(*ctlSock)
	}
	var unmount func() error
	var wait func() error
	teardown := func() {}
	server, bridgeName := "go-fuse", *bridge
	if *intree {
		server, bridgeName = "intree", "raw"
		var err error
		if unmount, wait, teardown, err = startIntree(ctx, v, iopts, *takeover, bindCtl, adoptCtl, pass); err != nil {
			dropCtl(ln, ctlStage)
			if errors.Is(err, errServerLeft) {
				closeVFS = func() {}
			}
			return fmt.Errorf("mount: %w", err)
		}
	} else {
		if _, _, err := bindCtl(false); err != nil {
			return err
		}
		srv, err := v.MountFUSE(ctx, *mnt, lower.MountOpts{DefaultPermission: true})
		if err != nil {
			if srv != nil {
				if uerr := unmountWithin(lower.UnmountWait+lower.UnmountDrain, srv.Unmount); uerr != nil {
					closeVFS, err = func() {}, errors.Join(err, errServerLeft, uerr)
				}
			}
			_ = ln.Close()
			return fmt.Errorf("mount: %w", err)
		}
		unmount, wait = srv.Unmount, func() error { srv.Wait(); return nil }
	}
	logger.Info("mounted", "commit", sha.String(), "mnt", *mnt, "bridge", bridgeName, "server", server)
	if proof != nil {
		promoting.Add(1)
		go func() {
			defer promoting.Done()
			store.PromoteLoop(pctx, func(c context.Context) error { return v.PromoteCache(c, proof.Exited) }, logPromote)
		}()
	}
	pass.open(ln)
	srv.BeforeClose = func() { teardown() }
	ctlCtx, closeCtl := context.WithCancel(context.WithoutCancel(ctx))
	var once sync.Once
	stopServing := func() { once.Do(func() { teardown(); closeCtl() }) }
	defer stopServing()
	go func() { <-ctx.Done(); stopServing() }()
	go func() {
		if err := srv.Serve(ctlCtx, ln); err != nil {
			logger.Error("control socket failed", "error", err.Error())
		}
	}()
	return serve(ctx, unmount, wait, *intree)
}

// errServerLeft means that the server of a failed mount can still use the file system. It ends with the process.
var errServerLeft = errors.New("the FUSE server of the failed mount runs on")

// unmountWithin limits an unmount that waits for its server, which another mount namespace can keep.
func unmountWithin(limit time.Duration, unmount func() error) error {
	done := make(chan error, 1)
	go func() { done <- unmount() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		return fmt.Errorf("the unmount did not end in %s", limit)
	}
}

var unmountRetry = time.Second

func serve(ctx context.Context, unmount func() error, wait func() error, retry bool) error {
	ended, watcherDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
		case <-ended:
			return
		}
		for {
			select {
			case <-ended:
				return
			default:
			}
			err := unmount()
			if err == nil || !retry {
				if err != nil {
					logger.Warn("unmount failed", "error", err.Error())
				}
				return
			}
			logger.Warn("unmount failed, retrying", "error", err.Error())
			select {
			case <-ended:
				return
			case <-time.After(unmountRetry):
			}
		}
	}()
	err := wait()
	close(ended)
	<-watcherDone
	return err
}

func histFigures() tel.HistFigures {
	t := hist.Sum()
	return tel.HistFigures{Hits: t.Hits, Misses: t.Misses, BadObjects: t.BadObjects, BadPacks: t.BadPacks, FetchFailures: t.FetchFailures, Bytes: t.Bytes, Evictions: t.Evictions,
		Requests: t.Requests, Unsupported: t.Unsupported}
}
