//go:build linux

package linux_test

import (
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/tools/testcount"
)

func (r *csiRig) standalone(t *testing.T, bin, name, regDir string) *daemon {
	t.Helper()
	cmd := testcount.Command(t, bin, "csi-registrar", "-csi-address="+r.sock, "-kubelet-registration-path="+r.sock,
		"-plugin-registration-path="+regDir, "-ready-file="+filepath.Join(r.dir, "registrar.ready"))
	cmd.Dir = r.dir
	return spawn(t, name, cmd)
}

// listenerOf returns the process that bound the socket, or 0 when none answers.
func listenerOf(sock string) int32 {
	c, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		return 0
	}
	defer c.Close()
	raw, err := c.SyscallConn()
	if err != nil {
		return 0
	}
	var pid int32
	_ = raw.Control(func(fd uintptr) {
		if cred, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED); err == nil {
			pid = cred.Pid
		}
	})
	return pid
}

func (r *csiRig) mustBeRegisteredBy(t *testing.T, d *daemon, dir string) {
	t.Helper()
	sock := filepath.Join(dir, regSock)
	for deadline := time.Now().Add(30 * time.Second); listenerOf(sock) != int32(d.cmd.Process.Pid); { //lint:allow wallclock a registrar that never takes the name has no event
		if time.Now().After(deadline) {
			t.Fatalf("%s does not serve the registration: %s", d.name, d.dump())
		}
		time.Sleep(20 * time.Millisecond) //lint:allow wallclock the owner of a name has no event
	}
	r.mustRegister(t, dir)
}

// The whole life of a node in the move of the registrar: the pod of the previous release with its registrar container
// stays while the standalone registrar waits, that container crashes and restarts, the pod ends, a new pod without a
// registrar starts, and on the way back the standalone one ends before a pod with a registrar starts. mustRegister is what
// a kubelet does with the socket, also after its own restart.
func TestACSIPluginMovesItsRegistrarOutAndBackWithNoActionOnTheNode(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	dir, _ := registrationRig(t, r)
	old := r.start(t, "the plugin of the previous release", binary(t, "MOTTE_TEST_VFSD", ""))
	old.mustLog(t, "serving")
	side := r.registrar(t, "the registrar of the old pod", dir)
	r.mustBeRegisteredBy(t, side, dir)

	alone := r.standalone(t, bin, "the standalone registrar", dir)
	alone.mustLog(t, "another registrar serves this node; waiting")
	r.mustBeRegisteredBy(t, side, dir)

	mustf(t, side.cmd.Process.Kill(), "SIGKILL")
	side.mustEnd(t)
	side = r.registrar(t, "the restarted registrar of the old pod", dir)
	r.mustBeRegisteredBy(t, side, dir)

	for _, d := range []*daemon{side, old} {
		mustf(t, d.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
		d.mustEnd(t)
	}
	fresh := r.start(t, "the plugin without a registrar", bin, "-fuse-intree", "-takeover")
	fresh.mustLog(t, answers)
	r.mustBeRegisteredBy(t, alone, dir)
	alone.mustLog(t, "the kubelet registered the driver through this registrar")

	before, err := os.Lstat(filepath.Join(dir, regSock))
	mustf(t, err, "lstat")
	mustf(t, alone.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	alone.mustEnd(t)
	alone.mustExitWith(t, 0)
	if after, err := os.Lstat(filepath.Join(dir, regSock)); err != nil || !os.SameFile(before, after) {
		t.Fatalf("the end of the standalone registrar changed its socket, so the kubelet unregisters the driver in the gap: %v", err)
	}
	side = r.registrar(t, "the registrar of the way back", dir)
	r.mustBeRegisteredBy(t, side, dir)
	r.answers(t)
}
