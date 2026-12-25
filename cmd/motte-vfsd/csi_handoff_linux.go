//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/stage"
	"go.majorcontext.com/motte/internal/vfs/store"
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
	// predecessor is the pid of the proven old plugin, or 0 for a cold start; the waiting log line names it.
	predecessor int

	mu           sync.Mutex
	state        int
	cancelWait   context.CancelFunc
	cancelSrv    context.CancelFunc
	sctx         context.Context
	done         chan struct{}
	wg           sync.WaitGroup
	cm           *committer
	fenced       chan struct{}
	named, ended atomic.Bool
}

const (
	handoffNone = iota
	handoffBound
	handoffFenced
)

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
		h.named.Store(true)
		logger.Info("the takeover server answers at the handoff socket", "socket", sock)
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			sweepCSIHandoff(sock)
		}()
	}
	srv.OnStep = func(step string) {
		if holdStep != nil {
			holdStep(h.sctx, step)
		}
		if step == "go" {
			_ = st.UnixListener.Close()
		}
	}
	return h, nil
}

// answers asks the takeover server at the name. The kernel completes a connect to a socket whose server is stuck, so only
// an answer counts.
func (h *csiHandoff) answers() bool {
	ctx, cancel := context.WithTimeout(context.Background(), selfBound)
	defer cancel()
	pid, ok := probeTakeover(ctx, h.sock)
	return ok && pid == os.Getpid()
}

func (h *csiHandoff) word() string {
	switch {
	case h.ended.Load():
		return takeoverEnded
	case h.named.Load():
		if !h.answers() {
			return takeoverSilent
		}
		return takeoverReady
	}
	return takeoverWaiting
}

func (h *csiHandoff) commit() error {
	if err := h.st.CheckTarget(os.Getuid()); err != nil {
		err = fmt.Errorf("refuse to replace the handoff socket %s: %w", h.sock, err)
		logger.Error(err.Error())
		return err
	}
	if err := h.st.CommitStale(os.Getuid()); err != nil {
		return fmt.Errorf("publish the handoff socket %s: %w", h.sock, err)
	}
	return nil
}

// bound starts the server, once and never after fence: the lifecycle lock makes the end of the plugin either come
// first, and bound starts nothing, or wait until everything that bound started can be joined. exited is nil for a cold
// start, which publishes the name now.
func (h *csiHandoff) bound(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state != handoffNone {
		return errors.New("the plugin ended before the takeover server opened")
	}
	if h.exited == nil {
		if err := h.commit(); err != nil {
			return err
		}
		h.published()
	} else {
		h.cm = newCommitter(intreeEnv{pause: h.pause}, []commitStep{{name: "handoff", do: h.commit, abort: h.st.Discard}}, h.published)
	}
	h.state = handoffBound
	var sctx, wctx context.Context
	sctx, h.cancelSrv = context.WithCancel(ctx)
	h.sctx = sctx
	wctx, h.cancelWait = context.WithCancel(ctx)
	h.done = make(chan struct{})
	h.srv.OnFatal = h.fence
	go func() {
		defer close(h.done)
		err := h.srv.Serve(sctx, h.st.UnixListener)
		h.ended.Store(true)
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
			note := func() {
				logger.Info("waiting for the old plugin to exit before publishing the handoff socket", "socket", h.sock, "old_pid", h.predecessor)
			}
			if err := awaitExit(wctx, waitingEvery, h.exited, note); err != nil {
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

// waitingEvery is the period of the waiting line: a hung old plugin shows in the rollout as a line that repeats.
const waitingEvery = 5 * time.Minute

// awaitExit calls note at once and then every period until exited returns, and it returns what exited returns.
func awaitExit(ctx context.Context, every time.Duration, exited func(context.Context) error, note func()) error {
	res := make(chan error, 1)
	go func() { res <- exited(ctx) }()
	note()
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			note()
		case err := <-res:
			return err
		}
	}
}

// fence ends every publication and joins the goroutines that publish. The committer holds its lock across a rename and
// marks itself done under that lock, so once fence returns no rename is running or will run. It is safe before bound,
// during it and after it, and from any goroutine; a second call waits for the first.
func (h *csiHandoff) fence() {
	h.mu.Lock()
	if h.state == handoffFenced {
		h.mu.Unlock()
		<-h.fenced
		return
	}
	was, cancel, cm := h.state, h.cancelWait, h.cm
	h.state = handoffFenced
	h.mu.Unlock()
	if was == handoffBound {
		cancel()
		if cm != nil {
			cm.stop()
		}
		h.wg.Wait()
	}
	close(h.fenced)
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

// ownerCheck is the check that runs on the connection that sends HELLO, before it: the process on that connection must
// hold the node cache. It proves the owner with the handle that the connection gives, so the number of an ended process
// cannot name another one. Where the kernel gives no handle, the proof opens one from the number; the takeover is still
// safe, because GO needs the same live peer on the connection, and the connection ends when the owner does.
func ownerCheck(cacheDir string, prove func(dir string, pid, pidfd int) *store.OwnerProof, b *boundOwner) func(lower.GroupPeer) error {
	return func(peer lower.GroupPeer) error {
		proof := prove(cacheDir, peer.PID, peer.PidFD)
		if proof == nil {
			return fmt.Errorf("process %d answers the handoff socket and does not own the node cache", peer.PID)
		}
		b.set(proof)
		return nil
	}
}
