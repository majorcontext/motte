//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/stage"
)

// csiHandoff is the takeover server of the plugin, bound in the serving process: the listener is a staged socket that
// this process made and no other process passed or inherited. A cold start publishes the name when Serve holds the
// endpoint and the cache. A follower publishes it only after the old process has exited, so at no instant do two live
// processes answer at the name; the old process closes its listener at GO and serves one takeover in its life.
//
// The end has two steps. fence stops every publication and joins the waiter that watches the old process, and the
// plugin calls it before it gives the node up, so a process that no longer owns the node never renames over the name
// of its successor. stop closes the listener, last.
type csiHandoff struct {
	sock      string
	st        *stage.Stage
	srv       *lower.GroupServer
	pause     func(context.Context, int) bool
	published func()
	taken     func()
	exited    func(context.Context) error

	cancelWait context.CancelFunc
	cancelSrv  context.CancelFunc
	done       chan struct{}
	wg         sync.WaitGroup
	cm         *committer
	fenced     chan struct{}
	fence1     sync.Once
}

func sweepCSIHandoff(sock string) {
	so := stageOptions()
	so.Uids = []int{os.Getuid()}
	res := stage.Sweep([]stage.Target{{Dir: stage.ParentOf(sock), Kind: stage.Handoff, Mask: 0o027, Live: baseOf(sock)}}, so)
	if res.Removed+res.Vanished > 0 {
		logger.Info("swept the staging sockets of attempts that ended", "removed", res.Removed, "vanished", res.Vanished)
	}
}

// newCSIHandoff stages the socket and proves that the rename will work, before anything is asked of the old process: a
// failure after the old process ended has nothing to roll back to.
func newCSIHandoff(sock string, srv *lower.GroupServer, taken func()) (*csiHandoff, error) {
	sweepCSIHandoff(sock)
	st, err := lower.StageTakeover(sock, stageOptions())
	if err != nil {
		return nil, fmt.Errorf("stage the handoff socket %s: %w", sock, err)
	}
	if err := st.Preflight(); err != nil {
		st.Abort()
		return nil, fmt.Errorf("check the rename of the handoff socket %s: %w", sock, err)
	}
	h := &csiHandoff{sock: sock, st: st, srv: srv, pause: commitPause, taken: taken, fenced: make(chan struct{})}
	h.published = func() {
		logger.Info("the takeover server answers at the handoff socket", "socket", sock)
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			sweepCSIHandoff(sock)
		}()
	}
	srv.OnStep = func(step string) {
		if step == "go" {
			_ = st.UnixListener.Close()
		}
	}
	return h, nil
}

// guardName refuses to replace what is at the public name unless it is nothing, or a socket of this user that no
// process serves. A live socket or a file of another owner is not the stale name of a predecessor that ended, and the
// predecessor that this process proved has ended before any rename, so its socket refuses a connect. The check and the
// rename are two steps; the policy of the directory trusts every principal that can write there.
func guardName(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); fi.Mode().Type() != os.ModeSocket || !ok || int(st.Uid) != os.Getuid() {
		return fmt.Errorf("%s is not a socket of this user", path)
	}
	c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err == nil {
		_ = c.Close()
		return fmt.Errorf("a process serves at %s", path)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return err
	}
	return nil
}

func (h *csiHandoff) commit() error {
	if err := guardName(h.sock); err != nil {
		err = fmt.Errorf("refuse to replace the handoff socket: %w", err)
		logger.Error(err.Error())
		return err
	}
	if err := h.st.Commit(); err != nil {
		return fmt.Errorf("publish the handoff socket %s: %w", h.sock, err)
	}
	return nil
}

// bound starts the server. exited is nil for a cold start, which publishes the name now.
func (h *csiHandoff) bound(ctx context.Context) error {
	if h.exited == nil {
		if err := h.commit(); err != nil {
			return err
		}
		h.published()
	} else {
		h.cm = newCommitter(intreeEnv{pause: h.pause}, []commitStep{{name: "handoff", do: h.commit, abort: h.st.Discard}}, h.published)
	}
	var sctx, wctx context.Context
	sctx, h.cancelSrv = context.WithCancel(ctx)
	wctx, h.cancelWait = context.WithCancel(ctx)
	h.done = make(chan struct{})
	go func() {
		defer close(h.done)
		err := h.srv.Serve(sctx, h.st.UnixListener)
		if h.cm != nil {
			h.cm.ended(err)
		}
		switch {
		case err == nil:
			logger.Info("the plugin was taken over by another process and ends")
			h.taken()
		case sctx.Err() == nil && !errors.Is(err, net.ErrClosed):
			logger.Error("the takeover server ended and its listener is closed; the plugin serves without it", "error", err.Error())
		}
	}()
	if h.cm != nil {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			logger.Info("waiting for the old plugin to exit before publishing the handoff socket", "socket", h.sock)
			if err := h.exited(wctx); err != nil {
				if wctx.Err() == nil {
					logger.Error("the old plugin could not be proved to have exited, so the handoff socket stays unpublished", "error", err.Error())
				}
				return
			}
			h.cm.start()
		}()
	}
	return nil
}

// fence ends every publication and joins the goroutines that publish. The committer holds its lock across a rename and
// marks itself done under that lock, so once fence returns no rename is running or will run.
func (h *csiHandoff) fence() {
	h.fence1.Do(func() {
		if h.cancelWait != nil {
			h.cancelWait()
		}
		if h.cm != nil {
			h.cm.stop()
		}
		h.wg.Wait()
		close(h.fenced)
	})
}

// stop is the end of the server, after Serve returned and every export is over: the listener closes last, without
// removing a name that a successor may own, and an unpublished name goes.
func (h *csiHandoff) stop() {
	h.fence()
	if h.done == nil {
		h.st.Abort()
		return
	}
	h.cancelSrv()
	_ = h.st.UnixListener.Close()
	<-h.done
}
