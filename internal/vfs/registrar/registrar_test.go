//go:build linux

package registrar

import (
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"go.majorcontext.com/motte/internal/vfs/csi"
)

type rig struct {
	*Registrar
	t *testing.T
}

func newRig(t *testing.T) *rig {
	t.Helper()
	dir, err := os.MkdirTemp("", "reg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	g := &rig{t: t, Registrar: &Registrar{Driver: "d", Endpoint: "/host/csi.sock", Plugin: filepath.Join(dir, "csi.sock"),
		Dir: filepath.Join(dir, "r"), ReadyFile: filepath.Join(dir, "ready"), Log: slog.New(slog.DiscardHandler)}}
	g.must(os.Mkdir(g.Dir, 0o700))
	t.Cleanup(func() { g.drop() })
	return g
}

func (g *rig) must(err error) {
	g.t.Helper()
	if err != nil {
		g.t.Fatal(err)
	}
}

func (g *rig) looks(n int) {
	g.t.Helper()
	for range n {
		g.must(g.look())
	}
}

// bind is what the node-driver-registrar does at its start: it unlinks the name and binds it.
func (g *rig) bind(path string) *net.UnixListener {
	g.t.Helper()
	g.must(remove(path))
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	g.must(err)
	ln.SetUnlinkOnClose(false)
	g.t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func (g *rig) stat() os.FileInfo {
	g.t.Helper()
	fi, err := os.Lstat(g.name())
	g.must(err)
	return fi
}

func (g *rig) owns(want bool) {
	g.t.Helper()
	if got := g.own != nil && os.SameFile(g.stat(), g.own.fi); got != want {
		g.t.Fatalf("this registrar owns the name: %v, want %v", got, want)
	}
}

func (g *rig) isReady(want bool) {
	g.t.Helper()
	_, err := os.Lstat(g.ReadyFile)
	if (err == nil) != want {
		g.t.Fatalf("ready is %v, want %v", err == nil, want)
	}
}

func (g *rig) call(method string, in, out *dynamicpb.Message) {
	g.t.Helper()
	conn, err := grpc.NewClient("unix:"+g.name(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	g.must(err)
	defer conn.Close()
	g.must(conn.Invoke(g.t.Context(), "/pluginregistration.Registration/"+method, in, out))
}

func (g *rig) ask() {
	g.t.Helper()
	g.call("GetInfo", dynamicpb.NewMessage(infoRequest), dynamicpb.NewMessage(pluginInfo))
}

func (g *rig) notify(ok bool) {
	g.t.Helper()
	st := dynamicpb.NewMessage(registrationStatus)
	st.Set(registrationStatus.Fields().ByName("plugin_registered"), protoreflect.ValueOfBool(ok))
	g.call("NotifyRegistrationStatus", st, dynamicpb.NewMessage(statusResponse))
}

func TestARegistrarWaitsWhileAnotherServesAndTakesTheNameOnlyAfterItIsGoneForLong(t *testing.T) {
	t.Parallel()
	for _, crash := range []bool{false, true} {
		g := newRig(t)
		g.bind(g.Plugin)
		old := g.bind(g.name())
		g.looks(settle + 1)
		g.owns(false)
		g.isReady(true)
		_ = old.Close()
		if !crash {
			g.must(os.Remove(g.name()))
		}
		g.looks(settle - 1)
		if g.own != nil {
			t.Fatal("took the name before the other registrar had time to restart")
		}
		g.isReady(false)
		back := g.bind(g.name())
		g.looks(settle)
		g.owns(false)
		_ = back.Close()
		g.looks(settle)
		g.owns(true)
		g.isReady(false)
		g.notify(true)
		g.looks(1)
		g.isReady(true)
	}
}

func TestARegistrarOffersNothingBeforeThePluginServes(t *testing.T) {
	t.Parallel()
	g := newRig(t)
	g.looks(settle + 1)
	if g.own != nil {
		t.Fatal("offered a driver that does not serve: the kubelet would refuse it")
	}
	g.bind(g.Plugin)
	g.looks(1)
	g.owns(true)
}

func TestARegistrarYieldsToOneThatStartsAndRestoresTheNameThatItsEndRemoves(t *testing.T) {
	t.Parallel()
	g := newRig(t)
	g.bind(g.Plugin)
	g.looks(settle)
	g.owns(true)
	side := g.bind(g.name())
	g.looks(settle + 1)
	g.owns(false)
	g.drop()
	if _, err := net.Dial("unix", g.name()); err != nil {
		t.Fatalf("the end of the registrar that waits took the name of the other: %v", err)
	}
	_ = side.Close()
	g.looks(settle)
	g.owns(true)
	g.must(os.Remove(g.name()))
	g.looks(settle)
	g.owns(true)
}

func TestARegistrarNeverDisplacesALiveSocketThatAppearsWhileItTakesTheName(t *testing.T) {
	t.Parallel()
	for _, dead := range []bool{false, true} {
		g := newRig(t)
		g.bind(g.Plugin)
		if dead {
			_ = g.bind(g.name()).Close()
		}
		var fi os.FileInfo
		g.judged = func() { g.bind(g.name()); fi = g.stat() }
		g.looks(settle)
		g.judged = nil
		if fi == nil {
			t.Fatal("the registrar never tried to take the name")
		}
		g.looks(settle + 1)
		g.owns(false)
		if !os.SameFile(fi, g.stat()) {
			t.Fatal("the socket of the other registrar lost its name")
		}
		if left, err := filepath.Glob(filepath.Join(g.Dir, ".*")); err != nil || len(left) != 0 {
			t.Fatalf("left %v, %v", left, err)
		}
	}
}

// A registrar that starts binds the name before it listens. In between, its socket refuses a connect as a dead one does,
// and it can have the inode number of the dead one that it replaced.
func TestASocketThatIsBoundButDoesNotListenYetIsNotTakenForTheDeadOne(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"between two looks", "after the judgement"} {
		g := newRig(t)
		g.bind(g.Plugin)
		_ = g.bind(g.name()).Close()
		fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
		g.must(err)
		t.Cleanup(func() { _ = unix.Close(fd) })
		start := func() {
			g.must(os.Remove(g.name()))
			g.must(unix.Bind(fd, &unix.SockaddrUnix{Name: g.name()}))
		}
		if step == "after the judgement" {
			g.judged = start
			g.looks(settle)
			g.judged = nil
		} else {
			g.looks(settle - 1)
			start()
			g.looks(1)
		}
		g.must(unix.Listen(fd, 16))
		g.looks(settle)
		if live, err := csi.EndpointLive(g.name()); g.own != nil || err != nil || !live {
			t.Fatalf("%s: the registrar that started lost its name (%v)", step, err)
		}
	}
}

// The end of the process between the move of a socket and its return leaves the socket of a live registrar under the name
// of the dead one; the next process may have offered its own by then.
func TestALiveSocketThatADeadProcessLeftAsideGetsItsNameBack(t *testing.T) {
	t.Parallel()
	for _, offered := range []bool{false, true} {
		g := newRig(t)
		g.bind(g.Plugin)
		if offered {
			g.looks(settle)
			g.owns(true)
		}
		g.bind(filepath.Join(g.Dir, ".d-reg.old"))
		g.looks(settle + 1)
		g.owns(false)
		g.isReady(true)
	}
	for _, starts := range []bool{false, true} {
		g := newRig(t)
		g.bind(g.Plugin)
		fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
		g.must(err)
		t.Cleanup(func() { _ = unix.Close(fd) })
		g.must(unix.Bind(fd, &unix.SockaddrUnix{Name: filepath.Join(g.Dir, ".d-reg.old")}))
		g.looks(1)
		if starts {
			g.must(unix.Listen(fd, 16))
		}
		g.looks(settle)
		g.owns(!starts)
	}
}

func TestTheEndOfARegistrarLeavesItsSocketSoTheKubeletKeepsTheDriver(t *testing.T) {
	t.Parallel()
	g := newRig(t)
	g.bind(g.Plugin)
	g.looks(settle)
	before := g.stat()
	g.drop()
	if !os.SameFile(before, g.stat()) {
		t.Fatal("the name changed")
	}
	next := &Registrar{Driver: g.Driver, Plugin: g.Plugin, Dir: g.Dir, ReadyFile: g.ReadyFile, Log: g.Log}
	g.Registrar = next
	g.looks(settle)
	g.owns(true)
}

func TestARegistrationThatTheKubeletRefusedIsOfferedAgainAsANewSocket(t *testing.T) {
	t.Parallel()
	g := newRig(t)
	g.bind(g.Plugin)
	g.looks(settle)
	first := g.stat()
	g.notify(false)
	g.looks(retryAfter - 1)
	if !os.SameFile(first, g.stat()) {
		t.Fatal("offered again at once")
	}
	g.isReady(false)
	g.looks(1)
	g.owns(true)
	if os.SameFile(first, g.stat()) {
		t.Fatal("the kubelet sees no new socket, and it does not try the old one again")
	}
}

func TestASocketThatTheKubeletAskedAndGaveNoAnswerIsReplacedAfterAWaitThatGrows(t *testing.T) {
	t.Parallel()
	g := newRig(t)
	g.bind(g.Plugin)
	g.looks(settle)
	stays := func(looks int) {
		t.Helper()
		was := g.stat()
		if g.looks(looks); !os.SameFile(was, g.stat()) {
			t.Fatalf("a new socket within %d looks", looks)
		}
	}
	waits := func(looks int) {
		t.Helper()
		g.ask()
		stays(looks - 1)
		was := g.stat()
		if g.looks(1); os.SameFile(was, g.stat()) {
			t.Fatalf("no new socket after %d looks, and the kubelet does not try the old one again", looks)
		}
		g.owns(true)
	}
	stays(2 * answerAtMost)
	for _, looks := range []int{30, 60, 120, 240, 480, 600, 600} {
		waits(looks)
	}
	g.notify(true)
	stays(2 * answerAtMost)
	g.isReady(true)
	waits(30)
	g.isReady(false)
}

func TestAFileThatIsNoSocketAtTheNameStays(t *testing.T) {
	t.Parallel()
	g := newRig(t)
	g.bind(g.Plugin)
	g.must(os.WriteFile(g.name(), nil, 0o600))
	for range settle + 1 {
		if g.look() == nil {
			t.Fatal("no error")
		}
	}
	if fi, err := os.Lstat(g.name()); errors.Is(err, fs.ErrNotExist) || !fi.Mode().IsRegular() {
		t.Fatal("the file is gone")
	}
}
