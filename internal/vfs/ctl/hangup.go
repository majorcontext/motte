package ctl

import (
	"context"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// hangupPollMS is how long the watcher of untilHangup blocks in one poll before it checks that its context is alive.
const hangupPollMS = 100

// untilHangup returns a context that ends when ctx ends or the peer has closed c. A handler that waits on the store
// for a blob then stops, and its upload ends, instead of running on for a caller that has gone. The watcher asks for
// no read event, so it never reads, and it never spins on request bytes that wait in the socket.
func untilHangup(ctx context.Context, c net.Conn) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	sc, ok := c.(syscall.Conn)
	if !ok {
		return ctx, cancel
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return ctx, cancel
	}
	go func() {
		for ctx.Err() == nil {
			var hup bool
			if raw.Control(func(fd uintptr) {
				fds := []unix.PollFd{{Fd: int32(fd)}}
				n, _ := unix.Poll(fds, hangupPollMS)
				hup = n > 0 && fds[0].Revents&unix.POLLHUP != 0
			}) != nil || hup {
				cancel()
				return
			}
		}
	}()
	return ctx, cancel
}
