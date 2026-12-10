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
	"time"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/transport/fskit"
)

const (
	detachTimeout = time.Minute
	retryEvery    = 5 * time.Second
)

func init() { platformCommands["mount-fskit"] = runMountFSKit }

// runMountFSKit attaches one workspace through the FSKit transport and serves its control socket until ctx ends.
func runMountFSKit(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("mount-fskit", flag.ExitOnError)
	var sf storeFlags
	sf.register(fl)
	mnt := fl.String("mnt", "", "mount point, a directory that the caller owns")
	group := fl.String("group", "", "app group container directory of the MotteFS module")
	state := fl.String("state", "", "state directory of the workspace; its base name is the workspace name of the mount URL")
	cacheDir := fl.String("cache", "", "node blob cache")
	uid := fl.Uint("uid", uint(os.Getuid()), "owner of base files")
	gid := fl.Uint("gid", uint(os.Getgid()), "group of base files")
	ctlSock := fl.String("ctl-sock", "", "unix socket that serves the control protocol; its directory must be private to the workspace (mode 0700 or 0750)")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *mnt == "" || *group == "" || *state == "" || *cacheDir == "" || *ctlSock == "" {
		return errors.New("-mnt, -group, -state, -cache and -ctl-sock are required")
	}
	st, sha, err := sf.open("mount-fskit")
	if err != nil {
		return err
	}
	tl := sf.telemetry("mount-fskit")
	if err := os.MkdirAll(*cacheDir, 0o755); err != nil {
		return err
	}
	cache := store.NewCache(st, *cacheDir)
	cache.Trees = store.SharedTrees
	srv := &ctl.Server{Store: st, Cache: cache, ID: sf.workspace, Spans: spanSink}
	st.OnRefusal(srv.ObserveRefusal)
	h := &ctlhost.Host{Srv: srv, Cache: cache, Sock: *ctlSock, UID: int(*uid), GID: int(*gid), Tel: tl}
	w := transport.Workspace{Cache: cache, Base: sha, StateDir: *state, Target: *mnt, UID: uint32(*uid), GID: uint32(*gid), Telemetry: tl, Clock: clock.Real(), Host: h}
	tr := fskit.New(fskit.Options{GroupDir: *group})
	if _, err := tr.Release(ctx, w); err != nil {
		h.Close()
		return fmt.Errorf("release: %w", err)
	}
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	retry, stopRetry := make(chan struct{}), make(chan struct{})
	defer close(stopRetry)
	go retryOn(sigs, retry, stopRetry)
	att, err := attachOrRelease(context.WithoutCancel(ctx), tr, w, retry)
	if err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	go (&tel.Health{Logger: logger, Node: sf.node, Mounts: func() int { return 1 }, Tier2: store.Tier2Bytes, Tier2Evictions: store.Tier2Evictions, Tier2WriteFailures: store.Tier2WriteFailures, Spans: spanCounts}).Run(ctx)
	logger.Info("mounted", "commit", sha.String(), "mnt", att.Path())
	<-ctx.Done()
	return detachUntilDone(context.WithoutCancel(ctx), att, retry)
}

// retryOn sends on retry for each signal and each tick until stop closes.
func retryOn(sigs <-chan os.Signal, retry chan<- struct{}, stop <-chan struct{}) {
	tick := clock.Real().NewTicker(retryEvery)
	defer tick.Stop()
	for {
		select {
		case <-sigs:
		case <-tick.C:
		case <-stop:
			return
		}
		select {
		case retry <- struct{}{}:
		case <-stop:
			return
		}
	}
}

type reclaimingTransport interface {
	transport.Transport
	transport.Reclaimer
}

// attachOrRelease attaches w. A failed Attach can keep an attachment whose rollback could not unmount, and its
// sockets still serve the mount, so it calls Release until that succeeds before it returns the error.
func attachOrRelease(ctx context.Context, tr reclaimingTransport, w transport.Workspace, retry <-chan struct{}) (transport.Attachment, error) {
	att, err := tr.Attach(ctx, w)
	if err == nil {
		return att, nil
	}
	logger.Error("attach failed; releasing", "error", err.Error())
	if rerr := untilDone(ctx, "release", retry, func(c context.Context) error { _, e := tr.Release(c, w); return e }); rerr != nil {
		return nil, errors.Join(err, rerr)
	}
	return nil, err
}

// detachUntilDone calls Detach until it succeeds. A failed Detach keeps the attachment served, so the process stays
// until a receive on retry starts the next attempt.
func detachUntilDone(ctx context.Context, att transport.Attachment, retry <-chan struct{}) error {
	return untilDone(ctx, "detach", retry, att.Detach)
}

// untilDone runs op, each try bounded by detachTimeout, until it succeeds. After a failure it waits for a receive on
// retry. It returns early only when ctx ends.
func untilDone(ctx context.Context, what string, retry <-chan struct{}, op func(context.Context) error) error {
	for {
		dctx, stop := context.WithTimeout(ctx, detachTimeout)
		err := op(dctx)
		stop()
		if err == nil {
			return nil
		}
		logger.Error(what+" failed; the volume stays served", "error", err.Error())
		select {
		case <-retry:
		case <-ctx.Done():
			return err
		}
	}
}
