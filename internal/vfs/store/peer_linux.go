//go:build linux

package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
)

const (
	exitPoll     = 50 * time.Millisecond
	promoteBound = 30 * time.Second
	promoteRetry = time.Second
)

// OwnerProof is what a follower knows about the process that owns the node cache: its id and a handle on it. The proof
// owns the handle, and Close ends it exactly once, after the last wait.
type OwnerProof struct {
	PID    int
	fd     int
	opened bool
	once   sync.Once
	Exited func(context.Context) error
	Gone   func() bool
}

func (p *OwnerProof) Close() {
	if p != nil && p.opened {
		p.once.Do(func() { _ = unix.Close(p.fd) })
	}
}

// CanFollow reports whether this system can prove the owner of a node cache: /proc/locks names the holders of a lock and
// pidfd_open gives a handle on a process. It returns the reason when it cannot.
func CanFollow() error {
	fd, err := eintr.Value(func() (int, error) { return unix.PidfdOpen(unix.Getpid(), 0) })
	if err != nil {
		return err
	}
	_ = unix.Close(fd)
	_, err = os.ReadFile("/proc/locks")
	return err
}

// NodeCacheHeld reports that a process owns the node cache dir. It asks for the lock without waiting and gives it back
// at once, so for that moment a starter that asks without waiting can fail and restart; a second starter on a node ends
// and restarts anyway. It opens seg as a directory without following a link, so a pipe or a link fails closed and
// never blocks the start.
func NodeCacheHeld(dir string) (bool, error) {
	seg := filepath.Join(dir, "seg")
	fi, err := os.Lstat(seg)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !fi.IsDir() {
		return false, fmt.Errorf("store: %s is not a directory", seg)
	}
	fd, err := eintr.Value(func() (int, error) {
		return unix.Open(seg, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer unix.Close(fd)
	if err := eintr.Do(func() error { return unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) }); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			return true, nil
		}
		return false, err
	}
	return false, unix.Flock(fd, unix.LOCK_UN)
}

// ProveOwner returns the proof when the process that probe names, the one that answers at the handoff socket as a
// takeover server with the user of the caller, holds the exclusive lock of the node cache dir. It opens a handle on that
// process before it reads the lock, so the process id cannot name another process by the time that the wait uses it. The
// lock is read from the descriptors of that process (/proc/PID/fdinfo), not from the table of all locks, whose reader can
// skip a row while other locks change. A system without pidfd, with a kernel that prints no lock lines in fdinfo, or whose
// /proc is the procfs of another pid namespace gives no proof, and no follower is made.
func ProveOwner(dir string, probe func() (int, bool)) *OwnerProof {
	p, _ := ProveOwnerWhy(dir, probe)
	return p
}

// ProveOwnerWhy is ProveOwner that also says why a process that answered did not give a proof. The reason is empty
// when probe names no process or the proof is made.
func ProveOwnerWhy(dir string, probe func() (int, bool)) (*OwnerProof, string) {
	pid, ok := probe()
	if !ok {
		return nil, ""
	}
	return proveOwnerOf("/proc", dir, pid, -1)
}

// ProveOwnerOf proves that the process pid holds the exclusive lock of the node cache dir. pidfd is a handle on it that
// the caller took from the connection of that process, or -1 to open one from the number, which names a process that
// may be another one when the original ended and the number was reused. The proof owns the handle, which it closes
// when it refuses. A handle on a process that ended is refused before and after the descriptors or the lock table are
// read.
func ProveOwnerOf(dir string, pid, pidfd int) *OwnerProof {
	p, _ := proveOwnerOf("/proc", dir, pid, pidfd)
	return p
}

func proveOwnerOf(proc, dir string, pid, pidfd int) (*OwnerProof, string) {
	if pid <= 0 {
		if pidfd >= 0 {
			_ = unix.Close(pidfd)
		}
		return nil, fmt.Sprintf("the probed process id %d is not positive", pid)
	}
	if pidfd < 0 {
		fd, err := eintr.Value(func() (int, error) { return unix.PidfdOpen(pid, 0) })
		if err != nil {
			return nil, fmt.Sprintf("pidfd open of %d failed: %v", pid, err)
		}
		pidfd = fd
	}
	refuse := func(why string) (*OwnerProof, string) { _ = unix.Close(pidfd); return nil, why }
	if ended, err := pidfdReady(pidfd); err != nil || ended {
		return refuse(fmt.Sprintf("process %d ended before the lock was read (ended %v, error %v)", pid, ended, err))
	}
	if held, why := holdsLock(proc, dir, pid, pidfd); !held {
		return refuse(why)
	}
	if ended, err := pidfdReady(pidfd); err != nil || ended {
		return refuse(fmt.Sprintf("process %d ended after the lock was read (ended %v, error %v)", pid, ended, err))
	}
	p := &OwnerProof{PID: pid, fd: pidfd, opened: true}
	p.Exited = func(ctx context.Context) error { return WaitPidfd(ctx, pidfd) }
	p.Gone = func() bool { ended, err := pidfdReady(pidfd); return err == nil && ended }
	return p, ""
}

// pidfdReady reports that the process behind fd ended: a pidfd turns readable (and hangs up) at the exit. A descriptor
// that is closed or in error says nothing about the process, so it is an error and no exit.
func pidfdReady(fd int) (bool, error) {
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := eintr.Value(func() (int, error) { return unix.Poll(fds, 0) })
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, nil
	}
	if fds[0].Revents&(unix.POLLNVAL|unix.POLLERR) != 0 {
		return false, errors.New("store: the handle on the owner of the node cache is unusable")
	}
	return fds[0].Revents&(unix.POLLIN|unix.POLLHUP) != 0, nil
}

// WaitPidfd returns when the process behind fd has ended, or an error when ctx ends first.
func WaitPidfd(ctx context.Context, fd int) error {
	for {
		ended, err := pidfdReady(fd)
		if err != nil {
			return err
		}
		if ended {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(exitPoll):
		}
	}
}

// PromoteLoop runs promote until the process owns the node cache: first once with the bound promoteBound, then, after
// one report of the timeout, every promoteRetry with no wait of its own, until it returns nil or ctx ends. report gets
// the outcome ("timeout" once, then "promoted" or "failed") with the time since the start and the last error. A
// follower that never promotes serves reads from the store and writes nothing in the node cache.
func PromoteLoop(ctx context.Context, promote func(ctx context.Context) error, report func(outcome string, waited time.Duration, err error)) {
	t0 := time.Now()
	pctx, cancel := context.WithTimeout(ctx, promoteBound)
	err := promote(pctx)
	cancel()
	for timedOut := false; errors.Is(err, ErrNodeCacheOwned) && ctx.Err() == nil; {
		if !timedOut {
			report("timeout", time.Since(t0), err)
			timedOut = true
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(promoteRetry):
		}
		cancelled, stop := context.WithCancel(ctx)
		stop()
		err = promote(cancelled)
	}
	if err != nil && ctx.Err() != nil {
		return
	}
	outcome := "promoted"
	if err != nil {
		outcome = "failed"
	}
	report(outcome, time.Since(t0), err)
}
