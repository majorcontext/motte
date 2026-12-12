//go:build linux

package main

import (
	"context"
	"slices"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/store"
)

const exitPoll = 50 * time.Millisecond

// peerProof is what a follower knows about the process that owns the node cache: its id and a handle on it. The proof
// owns the handle, and close ends it exactly once, after the last wait.
type peerProof struct {
	pid    int
	fd     int
	once   sync.Once
	exited func(context.Context) error
	gone   func() bool
}

func (p *peerProof) close() {
	if p != nil && p.fd > 0 {
		p.once.Do(func() { _ = unix.Close(p.fd) })
	}
}

// proveOwner returns the proof when the process that answers at the handoff socket as a takeover server, with the
// user of the caller, holds the exclusive lock of the node cache dir. It opens a handle on that process before it
// reads the lock table, so the process id cannot name another process by the time that the wait uses it. A system
// without pidfd gives no proof, and no follower is made.
func proveOwner(dir string, probe func() (int, bool)) *peerProof {
	pid, ok := probe()
	if !ok {
		return nil
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return nil
	}
	holders, err := store.NodeCacheLockHolders(dir)
	if err != nil || !slices.Contains(holders, pid) {
		_ = unix.Close(fd)
		return nil
	}
	p := &peerProof{pid: pid, fd: fd}
	p.exited = func(ctx context.Context) error { return waitPidfd(ctx, fd) }
	p.gone = func() bool { return pidfdReady(fd) }
	return p
}

func pidfdReady(fd int) bool {
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(fds, 0)
	return err == nil && n > 0
}

func waitPidfd(ctx context.Context, fd int) error {
	for {
		if pidfdReady(fd) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(exitPoll):
		}
	}
}
