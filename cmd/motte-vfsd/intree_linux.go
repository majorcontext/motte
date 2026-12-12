//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/stage"
)

type intreeOpts struct {
	mnt         string
	nodeLog     string
	handoffSock string
	ctlSock     string
	uid         int
	peer        int
	exited      func(context.Context) error
	gone        func() bool
}

func intreeSupported() error { return nil }

var errNoNodeLog = errors.New("the mount has no node log to hand over")

var errNodeLogOnMount = errors.New("the node log lies on the mount or is a symbolic link")

func checkNodeLog(mnt, nodeLog string) error {
	abs := func(p string) (string, error) {
		a, err := filepath.Abs(p)
		if err != nil {
			return "", err
		}
		dir, err := filepath.EvalSymlinks(filepath.Dir(a))
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, filepath.Base(a)), nil
	}
	m, err := abs(mnt)
	if err != nil {
		return err
	}
	l, err := abs(nodeLog)
	if err != nil {
		return err
	}
	if l == m || strings.HasPrefix(l, m+"/") {
		return fmt.Errorf("%w: %s", errNodeLogOnMount, nodeLog)
	}
	if fi, err := os.Lstat(l); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", errNodeLogOnMount, nodeLog)
	}
	return nil
}

type mounted interface {
	lower.Adopted
	Unmount() error
	Wait() error
}

type intreeEnv struct {
	request   func(ctx context.Context, path string, adopt func(dev, log *os.File, state []byte, ctl *os.File, ctlPath string) (lower.Adopted, bool, error)) (bool, error)
	preReplay func(nodeLog string) (*lower.PreReplay, error)
	adopt     func(ctx context.Context, dev, log *os.File, state []byte, pre *lower.PreReplay) (mounted, error)
	mount     func(ctx context.Context) (mounted, error)
	hasLog    func() bool
	serve     func(ctx context.Context, ln *net.UnixListener, m mounted)
	sweep     func(o intreeOpts, background bool)
	owned     func() error
}

func startIntree(ctx context.Context, v *lower.VFS, o intreeOpts, takeover bool, bindCtl func(replace bool) (func() error, error), adoptCtl func(*os.File, string) error, control lower.Control) (func() error, func() error, error) {
	env := intreeEnv{
		request: func(ctx context.Context, path string, adopt func(dev, log *os.File, state []byte, ctl *os.File, ctlPath string) (lower.Adopted, bool, error)) (bool, error) {
			var passed *os.File
			var passedPath string
			var kept bool
			return lower.RequestTakeover(ctx, path, lower.NewHello(), func(dev, log *os.File, state []byte) (lower.Adopted, error) {
				a, k, err := adopt(dev, log, state, passed, passedPath)
				kept = k
				return a, err
			}, lower.WithControl(func(f *os.File, p string) { passed, passedPath = f, p }, func() bool { return kept }), lower.WithPeer(o.peer, o.gone))
		},
		preReplay: lower.PreReplayLog,
		adopt: func(ctx context.Context, dev, log *os.File, state []byte, pre *lower.PreReplay) (mounted, error) {
			return v.AdoptIntreeHeld(ctx, o.mnt, lower.MountOpts{DefaultPermission: true}, dev, log, state, pre)
		},
		mount: func(ctx context.Context) (mounted, error) {
			v.SetNodeLog(o.nodeLog)
			return v.MountIntree(ctx, o.mnt, lower.MountOpts{DefaultPermission: true})
		},
		hasLog: func() bool { return v.NodeLogFile() != nil },
		sweep:  sweepStages,
		owned:  func() error { return v.PromoteCache(cancelledCtx(), o.exited) },
		serve: func(ctx context.Context, ln *net.UnixListener, m mounted) {
			serveTakeovers(ctx, v, m.(*lower.Intree), ln, control)
		},
	}
	return prepareIntree(ctx, env, o, takeover, bindCtl, adoptCtl)
}

func probeTakeover(ctx context.Context, path string) (int, bool) {
	pid, ok, _ := lower.ProbeTakeover(ctx, path)
	return pid, ok
}

func cancelledCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func sweepOptions(o intreeOpts) stage.Options {
	so := stageOptions()
	so.Uids = []int{os.Getuid(), o.uid}
	return so
}

func sweepStages(o intreeOpts, background bool) {
	run := func() {
		res := stage.Sweep([]stage.Target{
			{Dir: stage.ParentOf(o.ctlSock), Kind: stage.Control, Mask: 0o007, Live: baseOf(o.ctlSock)},
			{Dir: stage.ParentOf(o.handoffSock), Kind: stage.Handoff, Mask: 0o027, Live: baseOf(o.handoffSock)},
		}, sweepOptions(o))
		if res.Removed+res.Vanished > 0 {
			logger.Info("swept the staging sockets of attempts that ended", "removed", res.Removed, "vanished", res.Vanished)
		}
	}
	if background {
		go run()
		return
	}
	run()
}

func baseOf(path string) string { return path[len(stage.ParentOf(path)):] }

func prepareIntree(ctx context.Context, env intreeEnv, o intreeOpts, takeover bool, bindCtl func(replace bool) (func() error, error), adoptCtl func(*os.File, string) error) (func() error, func() error, error) {
	if err := checkNodeLog(o.mnt, o.nodeLog); err != nil {
		return nil, nil, err
	}
	var pre *lower.PreReplay
	if takeover {
		var err error
		if pre, err = env.preReplay(o.nodeLog); err != nil {
			logger.Info("no node log to replay before the takeover", "error", err.Error())
			pre = nil
		}
	}
	var m mounted
	var handoff *stage.Stage
	var passed bool
	defer func() {
		if handoff != nil {
			handoff.Abort()
		}
	}()
	if takeover {
		var commit func() error
		taken, err := env.request(ctx, o.handoffSock, func(dev, log *os.File, state []byte, ctl *os.File, ctlPath string) (lower.Adopted, bool, error) {
			var aerr error
			if m, aerr = env.adopt(ctx, dev, log, state, pre); aerr != nil {
				return nil, false, aerr
			}
			if !env.hasLog() {
				aerr = errNoNodeLog
			}
			kept := false
			if aerr == nil && ctl != nil {
				if cerr := adoptCtl(ctl, ctlPath); cerr == nil {
					commit, kept, passed = func() error { return nil }, true, true
				} else {
					logger.Warn("the passed control listener is not usable, so the control socket is bound again", "error", cerr.Error())
				}
			}
			if aerr == nil && commit == nil {
				commit, aerr = bindCtl(true)
			}
			if aerr == nil {
				handoff, aerr = lower.StageTakeover(o.handoffSock, stageOptions())
			}
			if aerr != nil {
				return nil, false, errors.Join(aerr, m.Abandon())
			}
			return m, kept, nil
		})
		if err != nil {
			return nil, nil, err
		}
		if taken {
			logger.Info("took over the mount", "mnt", o.mnt, "control_listener", passed)
			if err := commit(); err != nil {
				return nil, nil, errors.Join(err, m.Unmount())
			}
			if err := handoff.Commit(); err != nil {
				return nil, nil, errors.Join(err, m.Unmount())
			}
			env.serve(ctx, handoff.UnixListener, m)
			handoff = nil
			env.sweep(o, true)
			return m.Unmount, m.Wait, nil
		}
	}
	if env.owned != nil {
		if err := env.owned(); err != nil {
			return nil, nil, fmt.Errorf("no process took the mount over, and another process still owns the node cache: %w", err)
		}
	}
	env.sweep(o, false)
	var err error
	if handoff, err = lower.StageTakeover(o.handoffSock, stageOptions()); err != nil {
		return nil, nil, err
	}
	if m, err = env.mount(ctx); err != nil {
		return nil, nil, err
	}
	if !env.hasLog() {
		return nil, nil, errors.Join(errNoNodeLog, m.Unmount())
	}
	if _, err := bindCtl(false); err != nil {
		return nil, nil, errors.Join(err, m.Unmount())
	}
	if err := handoff.Commit(); err != nil {
		return nil, nil, errors.Join(err, m.Unmount())
	}
	env.serve(ctx, handoff.UnixListener, m)
	handoff = nil
	return m.Unmount, m.Wait, nil
}

func adoptControl(f *os.File, offered, ctlSock string) (net.Listener, error) {
	if !filepath.IsAbs(ctlSock) || offered != filepath.Clean(ctlSock) {
		return nil, fmt.Errorf("the passed listener is published at %q, not at the absolute path %s", offered, ctlSock)
	}
	rc, err := f.SyscallConn()
	if err != nil {
		return nil, err
	}
	var accepting int
	var gerr error
	if err := rc.Control(func(fd uintptr) { accepting, gerr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ACCEPTCONN) }); err != nil {
		return nil, err
	}
	if gerr != nil {
		return nil, gerr
	}
	if accepting != 1 {
		return nil, errors.New("the passed descriptor is a socket that does not listen")
	}
	l, err := net.FileListener(f)
	if err != nil {
		return nil, err
	}
	ul, ok := l.(*net.UnixListener)
	if !ok || ul.Addr().Network() != "unix" {
		_ = l.Close()
		return nil, fmt.Errorf("the passed listener is a %T, not a unix stream listener", l)
	}
	ul.SetUnlinkOnClose(false)
	return ul, nil
}

func serveTakeovers(ctx context.Context, v *lower.VFS, m *lower.Intree, ln *net.UnixListener, control lower.Control) {
	srv := &lower.TakeoverServer{Hello: lower.NewHello(), Log: v.NodeLogFile(), Control: control, Export: func(ctx context.Context) (lower.Handoff, error) {
		e, err := m.Export(ctx)
		if err != nil {
			return nil, err
		}
		return e, nil
	}, Logf: func(format string, args ...any) { logger.Warn(fmt.Sprintf(format, args...)) }}
	go func() {
		go func() { <-ctx.Done(); _ = ln.Close() }()
		if err := srv.Serve(ctx, ln); err == nil {
			logger.Info("the mount was taken over by another process")
		}
	}()
}
