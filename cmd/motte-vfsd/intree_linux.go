//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/ctl"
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
	serve     func(ctx context.Context, ln *net.UnixListener, m mounted, ended func(error))
	sweep     func(o intreeOpts, background bool)
	owned     func() error
	preflight func(s *stage.Stage) error
	pause     func(ctx context.Context, attempt int) bool
}

func startIntree(ctx context.Context, v *lower.VFS, o intreeOpts, takeover bool, bindCtl func(replace bool) (func() error, *ctl.Stage, error), adoptCtl func(*os.File, string) error, control lower.Control) (func() error, func() error, func(), error) {
	env := intreeEnv{
		request: func(ctx context.Context, path string, adopt func(dev, log *os.File, state []byte, ctl *os.File, ctlPath string) (lower.Adopted, bool, error)) (bool, error) {
			var passed *os.File
			var passedPath string
			var kept bool
			opts := []lower.TakeoverOption{lower.WithControl(func(f *os.File, p string) { passed, passedPath = f, p }, func() bool { return kept }), lower.WithPeer(o.peer, o.gone)}
			if in, ok := control.(lower.Instancer); ok {
				opts = append(opts, lower.WithInstance(func(id string) error {
					if !in.SetInstance(id) {
						return errors.New("the control server already has an instance of its own")
					}
					return nil
				}))
			}
			return lower.RequestTakeover(ctx, path, lower.NewHello(), func(dev, log *os.File, state []byte) (lower.Adopted, error) {
				a, k, err := adopt(dev, log, state, passed, passedPath)
				kept = k
				return a, err
			}, opts...)
		},
		preReplay: lower.PreReplayLog,
		adopt: func(ctx context.Context, dev, log *os.File, state []byte, pre *lower.PreReplay) (mounted, error) {
			return v.AdoptIntreeHeld(ctx, o.mnt, lower.MountOpts{DefaultPermission: true}, dev, log, state, pre)
		},
		mount: func(ctx context.Context) (mounted, error) {
			v.SetNodeLog(o.nodeLog)
			m, err := v.MountIntree(ctx, o.mnt, lower.MountOpts{DefaultPermission: true})
			if err != nil && m != nil {
				if uerr := m.UnmountUnused(time.Now().Add(lower.UnmountWait)); uerr != nil {
					err = errors.Join(err, errServerLeft, uerr)
				}
			}
			return m, err
		},
		hasLog:    func() bool { return v.NodeLogFile() != nil },
		sweep:     sweepStages,
		owned:     func() error { return v.PromoteCache(cancelledCtx(), o.exited) },
		preflight: (*stage.Stage).Preflight,
		pause:     commitPause,
		serve: func(ctx context.Context, ln *net.UnixListener, m mounted, ended func(error)) {
			serveTakeovers(ctx, v, m.(*lower.Intree), ln, control, ended)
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

func prepareIntree(ctx context.Context, env intreeEnv, o intreeOpts, takeover bool, bindCtl func(replace bool) (func() error, *ctl.Stage, error), adoptCtl func(*os.File, string) error) (func() error, func() error, func(), error) {
	if err := checkNodeLog(o.mnt, o.nodeLog); err != nil {
		return nil, nil, nil, err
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
		var ctlStage *ctl.Stage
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
				commit, ctlStage, aerr = bindCtl(true)
			}
			if aerr == nil {
				handoff, aerr = lower.StageTakeover(o.handoffSock, stageOptions())
			}
			if aerr == nil && env.preflight != nil {
				aerr = env.preflight(handoff)
				if ctlStage != nil {
					aerr = errors.Join(aerr, env.preflight(ctlStage))
				}
			}
			if aerr != nil {
				return nil, false, errors.Join(aerr, m.Abandon())
			}
			return m, kept, nil
		})
		if err != nil {
			return nil, nil, nil, err
		}
		if taken {
			logger.Info("took over the mount", "mnt", o.mnt, "control_listener", passed)
			stg := handoff
			handoff = nil
			steps := []commitStep{{name: "handoff", do: stg.Commit, abort: stg.Discard}}
			if ctlStage != nil {
				steps = append([]commitStep{{name: "control", do: commit, abort: ctlStage.Discard}}, steps...)
			}
			c := newCommitter(env, steps, func() { env.sweep(o, true) })
			env.serve(ctx, stg.UnixListener, m, c.ended)
			c.start()
			return m.Unmount, func() error { defer c.stop(); return m.Wait() }, c.stop, nil
		}
	}
	if env.owned != nil {
		if err := env.owned(); err != nil {
			return nil, nil, nil, fmt.Errorf("no process took the mount over, and another process still owns the node cache (the serving process may still be retrying its socket renames): %w", err)
		}
	}
	env.sweep(o, false)
	var err error
	if handoff, err = lower.StageTakeover(o.handoffSock, stageOptions()); err != nil {
		return nil, nil, nil, err
	}
	if m, err = env.mount(ctx); err != nil {
		return nil, nil, nil, err
	}
	if !env.hasLog() {
		return nil, nil, nil, errors.Join(errNoNodeLog, m.Unmount())
	}
	if _, _, err := bindCtl(false); err != nil {
		return nil, nil, nil, errors.Join(err, m.Unmount())
	}
	if err := handoff.Commit(); err != nil {
		return nil, nil, nil, errors.Join(err, m.Unmount())
	}
	env.serve(ctx, handoff.UnixListener, m, func(error) {})
	handoff = nil
	return m.Unmount, m.Wait, func() {}, nil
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

func serveTakeovers(ctx context.Context, v *lower.VFS, m *lower.Intree, ln *net.UnixListener, control lower.Control, ended func(error)) {
	srv := &lower.TakeoverServer{Hello: lower.NewHello(), Log: v.NodeLogFile(), Control: control, Export: func(ctx context.Context) (lower.Handoff, error) {
		e, err := m.Export(ctx)
		if err != nil {
			return nil, err
		}
		return e, nil
	}, Logf: func(format string, args ...any) { logger.Warn(fmt.Sprintf(format, args...)) }}
	go func() {
		go func() { <-ctx.Done(); ended(nil); _ = ln.Close() }()
		err := srv.Serve(ctx, ln)
		ended(err)
		_ = ln.Close()
		if err == nil {
			logger.Info("the mount was taken over by another process")
		}
	}()
}

const (
	commitFirst = time.Second
	commitCap   = 30 * time.Second
	commitLog   = time.Minute
)

func commitPause(ctx context.Context, attempt int) bool {
	d := min(commitFirst<<min(attempt, 5), commitCap)
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

var errStopped = errors.New("the renames of the sockets were stopped")

type commitStep struct {
	name  string
	do    func() error
	abort func()
}

// committer renames the staged sockets over their names, in order, after the old process ended: the control socket
// first and the handoff socket last, so that no takeover reaches this process before both names are published. A
// failure there has nothing to roll back to, and the mount may carry an overlay that an unmount refuses, so the process
// keeps serving and tries again with a growing pause until the renames work or the serve ends. stop ends the retries,
// removes the staged names that no rename published, and waits for the worker; every rename holds the same mutex, so a
// rename never publishes a listener that stop closed.
type committer struct {
	env    intreeEnv
	steps  []commitStep
	finish func()
	onFail func(err error, attempts int)
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once
	mu     sync.Mutex
	next   int
	done   bool
}

func newCommitter(env intreeEnv, steps []commitStep, finish func()) *committer {
	ctx, cancel := context.WithCancel(context.Background())
	return &committer{env: env, steps: steps, finish: finish, ctx: ctx, cancel: cancel, onFail: func(err error, attempts int) {
		logger.Error("the new process could not rename its sockets into place; it serves the mount and tries again", "error", err.Error(), "attempts", attempts)
	}}
}

func (c *committer) attempt() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done || len(c.steps) == 0 {
		return errStopped
	}
	for c.next < len(c.steps) {
		if err := c.steps[c.next].do(); err != nil {
			return err
		}
		c.next++
	}
	return nil
}

func (c *committer) stop() {
	c.once.Do(func() {
		c.mu.Lock()
		c.done = true
		for _, s := range c.steps[c.next:] {
			s.abort()
		}
		c.mu.Unlock()
		c.cancel()
		c.wg.Wait()
	})
}

// ended is the end of the serve of the handoff socket, for any reason. The handoff step goes, because no server
// answers on it: a rename that has not published it never will, and the name that a rename published stays and
// refuses a dial once the caller closes the listener. The control step is not affected and goes on until it works or
// the mount ends or the signal comes.
func (c *committer) ended(error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done {
		return
	}
	for i := c.next; i < len(c.steps); i++ {
		if c.steps[i].name == "handoff" {
			c.steps[i].abort()
			c.steps = slices.Delete(c.steps, i, i+1)
			return
		}
	}
}

func (c *committer) start() {
	err := c.attempt()
	if err == nil {
		c.finish()
		return
	}
	if errors.Is(err, errStopped) {
		return
	}
	c.mu.Lock()
	if c.done {
		c.mu.Unlock()
		return
	}
	c.wg.Add(1)
	c.mu.Unlock()
	c.onFail(err, 1)
	go func() {
		defer c.wg.Done()
		logged := time.Now()
		for n := 1; ; n++ {
			if !c.env.pause(c.ctx, n-1) {
				return
			}
			switch err := c.attempt(); {
			case err == nil:
				logger.Info("the sockets are renamed into place", "attempts", n+1)
				c.finish()
				return
			case errors.Is(err, errStopped):
				return
			case time.Since(logged) >= commitLog:
				c.onFail(err, n+1)
				logged = time.Now()
			}
		}
	}()
}
