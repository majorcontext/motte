//go:build linux

package main

import (
	"context"
	"os"
	"sync"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/stage"
)

// csiHandoff is the takeover server of the plugin, bound in the serving process: the listener is a staged socket that
// this process made and no other process passed or inherited. A cold start publishes the name when Serve holds the
// endpoint and the cache. A follower publishes it only after the old process has exited, so at no instant do two live
// processes answer at the name; the old process closes its listener at GO and serves one takeover in its life.
type csiHandoff struct {
	st     *stage.Stage
	srv    *lower.GroupServer
	pause  func(context.Context, int) bool
	sweep  func()
	taken  func()
	exited func(context.Context) error

	cancel context.CancelFunc
	done   chan struct{}
	wg     sync.WaitGroup
	cm     *committer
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
		return nil, err
	}
	if err := st.Preflight(); err != nil {
		st.Abort()
		return nil, err
	}
	h := &csiHandoff{st: st, srv: srv, pause: commitPause, sweep: func() {
		logger.Info("the takeover server answers at the handoff socket", "socket", sock)
		go sweepCSIHandoff(sock)
	}, taken: taken}
	srv.OnStep = func(step string) {
		if step == "go" {
			_ = st.UnixListener.Close()
		}
	}
	return h, nil
}

// bound starts the server. exited is nil for a cold start, which publishes the name now.
func (h *csiHandoff) bound(ctx context.Context) error {
	if h.exited == nil {
		if err := h.st.Commit(); err != nil {
			return err
		}
		h.sweep()
	} else {
		h.cm = newCommitter(intreeEnv{pause: h.pause}, []commitStep{{name: "handoff", do: h.st.Commit, abort: h.st.Discard}}, h.sweep)
	}
	ctx, h.cancel = context.WithCancel(ctx)
	h.done = make(chan struct{})
	go func() {
		defer close(h.done)
		err := h.srv.Serve(ctx, h.st.UnixListener)
		if h.cm != nil {
			h.cm.ended(err)
		}
		if err == nil {
			logger.Info("the plugin was taken over by another process and ends")
			h.taken()
		}
	}()
	if h.cm != nil {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			if err := h.exited(ctx); err != nil {
				if ctx.Err() == nil {
					logger.Error("the old plugin could not be proved to have exited, so the handoff socket stays unpublished", "error", err.Error())
				}
				return
			}
			h.cm.start()
		}()
	}
	return nil
}

// stop is the end of the server, after Serve returned and every export is over: the listener closes last, without
// removing a name that a successor may own, and an unpublished name goes.
func (h *csiHandoff) stop() {
	if h.cancel == nil {
		h.st.Abort()
		return
	}
	h.cancel()
	_ = h.st.UnixListener.Close()
	<-h.done
	h.wg.Wait()
	if h.cm != nil {
		h.cm.stop()
	}
}
