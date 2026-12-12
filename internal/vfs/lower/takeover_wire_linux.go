//go:build linux && (amd64 || arm64)

package lower

import (
	"fmt"
	"net"
	"time"

	"golang.org/x/sys/unix"
)

const (
	takeoverMaxMsg     = 4096
	abortWriteDeadline = time.Second
)

func expect(c *net.UnixConn, want string) error {
	msg, err := readMsg(c)
	if err != nil {
		return err
	}
	if string(msg) != want {
		return fmt.Errorf("got %q, want %s", msg, want)
	}
	return nil
}

func readMsg(c *net.UnixConn) ([]byte, error) {
	buf := make([]byte, takeoverMaxMsg+1)
	n, err := c.Read(buf)
	if err != nil {
		return nil, err
	}
	if n == 0 || n > takeoverMaxMsg {
		return nil, fmt.Errorf("a message of %d bytes", n)
	}
	return buf[:n], nil
}

func peerCred(c *net.UnixConn) (*unix.Ucred, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return nil, err
	}
	var cred *unix.Ucred
	var cerr error
	if err := raw.Control(func(fd uintptr) { cred, cerr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return nil, err
	}
	return cred, cerr
}

func peerIs(c *net.UnixConn, uid int) error {
	cred, err := peerCred(c)
	if err != nil {
		return err
	}
	if int(cred.Uid) != uid {
		return fmt.Errorf("a peer of user %d", cred.Uid)
	}
	return nil
}

// soPeerPidfd is SO_PEERPIDFD, which x/sys does not name yet.
const soPeerPidfd = 77

// peerPidfd returns the handle that the kernel keeps for the peer of the connection, so that it names the process that
// connected even after that process ended and its number was reused, or -1 when the kernel has no such option.
func peerPidfd(c *net.UnixConn) int {
	raw, err := c.SyscallConn()
	if err != nil {
		return -1
	}
	fd := -1
	if err := raw.Control(func(s uintptr) {
		if v, err := unix.GetsockoptInt(int(s), unix.SOL_SOCKET, soPeerPidfd); err == nil {
			fd = v
		}
	}); err != nil {
		return -1
	}
	return fd
}
