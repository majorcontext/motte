//go:build darwin

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/transport/nfs"
)

func init() { platformCommands["mount-nfs"] = runMountNFS }

// runMountNFS attaches one workspace through the NFS transport and serves its control socket until ctx ends. A start
// finds the mount of an earlier daemon of the workspace and resumes it, so it never releases the workspace first, and
// a failed Attach leaves that mount as it found it.
func runMountNFS(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("mount-nfs", flag.ExitOnError)
	var sf storeFlags
	sf.register(fl)
	mnt := fl.String("mnt", "", "mount point, a directory that the caller owns")
	state := fl.String("state", "", "state directory of the workspace; it keeps the port and the handles of the mount")
	cacheDir := fl.String("cache", "", "node blob cache")
	uid := fl.Uint("uid", uint(os.Getuid()), "owner of base files")
	gid := fl.Uint("gid", uint(os.Getgid()), "group of base files")
	ctlSock := fl.String("ctl-sock", "", "unix socket that serves the control protocol; its directory must be private to the workspace (mode 0700 or 0750)")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *mnt == "" || *state == "" || *cacheDir == "" || *ctlSock == "" {
		return errors.New("-mnt, -state, -cache and -ctl-sock are required")
	}
	var st *store.HTTPStore
	var sha gitpack.SHA
	var err error
	if sf.keyFile != "" && sf.workspace != "" {
		st, sha, err = sf.openClaimed(ctx, "mount-nfs")
	} else {
		st, sha, err = sf.open("mount-nfs")
	}
	if err != nil {
		return err
	}
	tl := sf.telemetry("mount-nfs")
	if err := os.MkdirAll(*cacheDir, 0o755); err != nil {
		return err
	}
	cache := store.NewCache(st, *cacheDir)
	cache.Trees = store.SharedTrees
	srv := &ctl.Server{Store: st, Cache: cache, ID: sf.workspace, Spans: spanSink}
	st.OnRefusal(srv.ObserveRefusal)
	h := &ctlhost.Host{Srv: srv, Cache: cache, Sock: *ctlSock, UID: int(*uid), GID: int(*gid), Tel: tl}
	w := transport.Workspace{Cache: cache, Base: sha, StateDir: *state, Target: *mnt, UID: uint32(*uid), GID: uint32(*gid), Telemetry: tl, Clock: clock.Real(), Host: h}
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	retry, stopRetry := make(chan struct{}), make(chan struct{})
	defer close(stopRetry)
	go retryOn(sigs, retry, stopRetry)
	att, err := nfs.New(nfs.Options{}).Attach(context.WithoutCancel(ctx), w)
	if err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	go (&tel.Health{Logger: logger, Node: sf.node, Mounts: func() int { return 1 }, Tier2: store.Tier2Bytes, Tier2Evictions: store.Tier2Evictions, Tier2WriteFailures: store.Tier2WriteFailures, Spans: spanCounts}).Run(ctx)
	logger.Info("mounted", "commit", sha.String(), "mnt", att.Path())
	<-ctx.Done()
	return detachUntilDone(context.WithoutCancel(ctx), att, retry)
}
