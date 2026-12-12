//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

type fakeControl struct {
	ln         *net.UnixListener
	calls      chan string
	quiesceErr error
}

func (f *fakeControl) note(s string) { f.calls <- s }
func (f *fakeControl) Dup() (fd int, err error) {
	f.note("dup")
	rc, err := f.ln.SyscallConn()
	if err != nil {
		return -1, err
	}
	if cerr := rc.Control(func(l uintptr) { fd, err = unix.FcntlInt(l, unix.F_DUPFD_CLOEXEC, 0) }); cerr != nil {
		return -1, cerr
	}
	return fd, err
}
func (f *fakeControl) Path() string { return filepath.Clean(f.ln.Addr().String()) }
func (f *fakeControl) Quiesce(context.Context) error {
	f.note("quiesce")
	return f.quiesceErr
}
func (f *fakeControl) Resume()  { f.note("resume") }
func (f *fakeControl) Release() { f.note("release") }
func (f *fakeControl) seen(n int) []string {
	var got []string
	for len(got) < n {
		got = append(got, <-f.calls)
	}
	for {
		select {
		case c := <-f.calls:
			got = append(got, c)
		default:
			return got
		}
	}
}

type doneNote struct {
	fakeHandoff
	ctl *fakeControl
}

func (d doneNote) Done() error { d.ctl.note("done"); return nil }

func controlRig(t *testing.T, withControl bool) (sock, ctlPath string, ctl *fakeControl) {
	t.Helper()
	dir := privateDir(t)
	ctlPath, sock = filepath.Join(dir, "ctl.sock"), filepath.Join(dir, "handoff.sock")
	cl, err := net.ListenUnix("unix", &net.UnixAddr{Name: ctlPath, Net: "unix"})
	ln, lerr := listenTakeover(sock)
	dev, derr := os.Create(filepath.Join(dir, "dev"))
	if err != nil || lerr != nil || derr != nil {
		t.Fatal(err, lerr, derr)
	}
	t.Cleanup(func() { _ = cl.Close(); _ = ln.Close(); _ = dev.Close() })
	ctl = &fakeControl{ln: cl, calls: make(chan string, 8)}
	srv := &TakeoverServer{Hello: NewHello(), Log: dev, Export: func(context.Context) (Handoff, error) { return doneNote{fakeHandoff{fd: int(dev.Fd())}, ctl}, nil }}
	if withControl {
		srv.Control = ctl
	}
	go func() { _ = srv.Serve(t.Context(), ln) }()
	return sock, ctlPath, ctl
}

func TestAControlListenerGoesOnlyToAClientThatAsksAndTheOldProcessQuiescesOnlyWhenTheClientKeepsIt(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name          string
		server, ask   bool
		keep          bool
		want          []string
		wantPath, got bool
	}{
		{"both sides and the client keeps it", true, true, true, []string{"dup", "quiesce", "release", "done"}, true, true},
		{"the client declines it", true, true, false, []string{"dup", "done"}, true, true},
		{"a client of an older build", true, false, false, []string{"done"}, false, false},
		{"a server of an older build", false, true, true, []string{"done"}, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			sock, ctlPath, ctl := controlRig(t, c.server)
			var passed net.Listener
			var gotPath string
			var opts []TakeoverOption
			if c.ask {
				opts = append(opts, WithControl(func(f *os.File, path string) {
					gotPath = path
					if f != nil {
						passed, _ = net.FileListener(f)
					}
				}, func() bool { return c.keep }))
			}
			if taken, err := RequestTakeover(t.Context(), sock, NewHello(), adoptWith(&fakeAdopted{}), opts...); !taken || err != nil {
				t.Fatalf("RequestTakeover = %v, %v", taken, err)
			}
			if seen := ctl.seen(len(c.want)); !slices.Equal(seen, c.want) || (passed != nil) != c.got || gotPath != map[bool]string{true: ctlPath}[c.wantPath] {
				t.Fatalf("the old process called %v, the client got a listener %v and the path %q, want %v", seen, passed != nil, gotPath, c.want)
			}
			if passed != nil {
				defer passed.Close()
				conn, err := net.Dial("unix", ctlPath)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				if a, err := passed.Accept(); err != nil {
					t.Fatalf("the passed listener did not hold the connection to the control path: %v", err)
				} else {
					a.Close()
				}
			}
		})
	}
}

func TestTheOldProcessServesControlAgainWhenTheNewOneDiesAfterGO(t *testing.T) {
	t.Parallel()
	sock, ctlPath, ctl := controlRig(t, true)
	conn, err := net.Dial("unixpacket", sock)
	if err != nil {
		t.Fatal(err)
	}
	c := conn.(*net.UnixConn)
	hello := NewHello()
	hello.Listener = true
	b, _ := json.Marshal(hello)
	_, err = c.Write(b)
	if err == nil {
		err = expect(c, "OK "+ctlPath)
	}
	files, _, rerr := recvHandoff(c, 3, 3)
	for _, f := range files {
		defer f.Close()
	}
	if err == nil && rerr != nil {
		err = rerr
	}
	if _, werr := c.Write([]byte("READY listener")); err == nil && werr != nil {
		err = werr
	}
	if err == nil {
		err = expect(c, "GO")
	}
	_ = c.Close()
	if got := ctl.seen(3); err != nil || !slices.Equal(got, []string{"dup", "quiesce", "resume"}) {
		t.Fatalf("the old process called %v after the new one died (%v), want it to resume", got, err)
	}
}

func TestAnOldProcessThatCannotStopAcceptingAbortsTheTakeoverAndResumes(t *testing.T) {
	t.Parallel()
	sock, _, ctl := controlRig(t, true)
	ctl.quiesceErr = context.DeadlineExceeded
	keep := func() bool { return true }
	taken, err := RequestTakeover(t.Context(), sock, NewHello(), adoptWith(&fakeAdopted{}), WithControl(func(*os.File, string) {}, keep))
	if got := ctl.seen(3); taken || err == nil || !slices.Equal(got, []string{"dup", "quiesce", "resume"}) {
		t.Fatalf("taken %v, error %v, the old process called %v, want a failed takeover and a resume", taken, err, got)
	}
}

func TestProbeTakeoverRecognisesATakeoverServerWithoutAnyDrain(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	sock := filepath.Join(dir, "handoff.sock")
	if _, ok, err := ProbeTakeover(t.Context(), sock); ok || err != nil {
		t.Fatalf("ProbeTakeover with nobody at the path = %v, %v, want false and no error", ok, err)
	}
	ln, err := listenTakeover(sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	srv := &TakeoverServer{Hello: NewHello(), Export: func(context.Context) (Handoff, error) {
		t.Error("the probe made the server drain")
		return nil, context.Canceled
	}}
	go func() { _ = srv.Serve(t.Context(), ln) }()
	if pid, ok, err := ProbeTakeover(t.Context(), sock); !ok || err != nil || pid != os.Getpid() {
		t.Fatalf("ProbeTakeover at a takeover server = %v, %v, want true", ok, err)
	}
}

func TestATakeoverRequestFromAPeerThatIsNotTheProvedProcessFailsBeforeAnyDrain(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		pid  int
		gone bool
	}{{"another process", os.Getpid() + 1, false}, {"the proved process has ended", os.Getpid(), true}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			sock := filepath.Join(privateDir(t), "handoff.sock")
			ln, err := listenTakeover(sock)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ln.Close() })
			srv := &TakeoverServer{Hello: NewHello(), Export: func(context.Context) (Handoff, error) {
				t.Error("a request from a mismatched peer made the server drain")
				return nil, context.Canceled
			}}
			go func() { _ = srv.Serve(t.Context(), ln) }()
			taken, err := RequestTakeover(t.Context(), sock, NewHello(), adoptWith(&fakeAdopted{}), WithPeer(c.pid, func() bool { return c.gone }))
			if taken || !errors.Is(err, ErrTakeoverFailed) {
				t.Fatalf("taken %v, error %v, want a failure before the HELLO", taken, err)
			}
		})
	}
}
