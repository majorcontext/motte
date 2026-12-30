//go:build linux && (amd64 || arm64)

package fuseresume

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/worldstop"
)

func TestMain(m *testing.M) {
	worldstop.Limit()
	os.Exit(m.Run())
}

const (
	opGetattr   = 3
	opRead      = 15
	opInit      = 26
	opInterrupt = 36
)

type kernel struct {
	fd     int
	unique atomic.Uint64
	once   sync.Once
}

func (k *kernel) close() { k.once.Do(func() { unix.Close(k.fd) }) }

func newPair(t *testing.T) (*kernel, int) {
	t.Helper()
	p, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.SetNonblock(p[1], true); err != nil {
		t.Fatal(err)
	}
	if err := unix.SetsockoptTimeval(p[0], unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Sec: 30}); err != nil {
		t.Fatal(err)
	}
	k := &kernel{fd: p[0]}
	t.Cleanup(k.close)
	return k, p[1]
}

func (k *kernel) send(t *testing.T, op uint32, node uint64, body []byte) uint64 {
	t.Helper()
	u := k.unique.Add(1)
	msg := make([]byte, 40+len(body))
	binary.LittleEndian.PutUint32(msg[0:], uint32(len(msg)))
	binary.LittleEndian.PutUint32(msg[4:], op)
	binary.LittleEndian.PutUint64(msg[8:], u)
	binary.LittleEndian.PutUint64(msg[16:], node)
	copy(msg[40:], body)
	if err := sendFrame(k.fd, msg); err != nil {
		t.Fatal(err)
	}
	return u
}

func readFD(fd int, buf []byte) (int, error) {
	for {
		n, err := unix.Read(fd, buf)
		if err != unix.EINTR {
			return n, err
		}
	}
}

func sendFrame(fd int, msg []byte) error {
	for {
		_, err := unix.SendmsgN(fd, msg, nil, nil, 0)
		if err != unix.EINTR {
			return err
		}
	}
}

func (k *kernel) recv(t *testing.T) (unique uint64, errno int32, body []byte) {
	t.Helper()
	buf := make([]byte, 1<<20)
	n, err := readFD(k.fd, buf)
	if err == unix.EAGAIN {
		t.Fatal("recv: no reply within 30 s, a reply was lost")
	}
	if err != nil || n < 16 {
		t.Fatalf("recv: %d bytes, %v", n, err)
	}
	if declared := binary.LittleEndian.Uint32(buf); int(declared) != n {
		t.Fatalf("frame declares %d bytes and has %d", declared, n)
	}
	return binary.LittleEndian.Uint64(buf[8:]), int32(binary.LittleEndian.Uint32(buf[4:])), buf[16:n]
}

func initBody() []byte {
	b := make([]byte, 64)
	binary.LittleEndian.PutUint32(b[0:], 7)
	binary.LittleEndian.PutUint32(b[4:], 40)
	binary.LittleEndian.PutUint32(b[8:], 1<<20)
	return b
}

func readBody() []byte {
	b := make([]byte, 40)
	binary.LittleEndian.PutUint32(b[16:], 64)
	return b
}

type fs struct {
	fuse.RawFileSystem
	hold      chan struct{}
	entered   chan struct{}
	cancelled chan struct{}
	unmounts  atomic.Int32
	getattrs  atomic.Int32
	initPanic bool
}

func newFS(held bool) *fs {
	f := &fs{RawFileSystem: fuse.NewDefaultRawFileSystem(), entered: make(chan struct{}, 64), cancelled: make(chan struct{}, 64)}
	if held {
		f.hold = make(chan struct{})
	}
	return f
}

func (f *fs) String() string { return "test" }
func (f *fs) Init(*fuse.Server) {
	if f.initPanic {
		panic("init")
	}
}
func (f *fs) OnUnmount() { f.unmounts.Add(1) }

func (f *fs) GetAttr(cancel <-chan struct{}, in *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	f.getattrs.Add(1)
	out.Mode = syscall.S_IFREG | 0o444
	return fuse.OK
}

func (f *fs) Read(cancel <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	if f.hold != nil {
		f.entered <- struct{}{}
		select {
		case <-f.hold:
		case <-cancel:
			f.cancelled <- struct{}{}
			return nil, fuse.EINTR
		}
	}
	return fuse.ReadResultData([]byte("data")), fuse.OK
}

func opts() *fuse.MountOptions {
	return &fuse.MountOptions{MaxWrite: 1 << 20, MaxReadAhead: 1 << 20, MaxBackground: 64, DisableSplice: true}
}

func start(t *testing.T, f fuse.RawFileSystem, k *kernel, sfd int) *fuse.Server {
	t.Helper()
	k.send(t, opInit, 0, initBody())
	srv, err := fuse.NewServerOnFD(context.Background(), f, sfd, opts())
	if err != nil {
		t.Fatal(err)
	}
	if _, errno, _ := k.recv(t); errno != 0 {
		t.Fatalf("INIT answered %d", errno)
	}
	return srv
}

type probeCtx struct {
	context.Context
	once sync.Once
	seen chan struct{}
}

func (p *probeCtx) Done() <-chan struct{} {
	p.once.Do(func() { close(p.seen) })
	return p.Context.Done()
}

func TestResumeReadsAndSendsNoInit(t *testing.T) {
	t.Parallel()
	k1, s1 := newPair(t)
	prof := start(t, newFS(false), k1, s1).Profile()

	k2, s2 := newPair(t)
	srv, err := fuse.ResumeServerOnFD(newFS(false), s2, prof, opts())
	if err != nil {
		t.Fatal(err)
	}
	go srv.ServeFD()
	if err := unix.SetNonblock(k2.fd, true); err != nil {
		t.Fatal(err)
	}
	if n, err := readFD(k2.fd, make([]byte, 64)); err != unix.EAGAIN {
		t.Fatalf("a resumed server wrote %d bytes (%v) before any request", n, err)
	}
	if err := unix.SetNonblock(k2.fd, false); err != nil {
		t.Fatal(err)
	}
	u := k2.send(t, opGetattr, 1, make([]byte, 16))
	got, errno, _ := k2.recv(t)
	if got != u || errno != 0 {
		t.Fatalf("GETATTR answered unique %d error %d", got, errno)
	}
}

func TestResumeRefusesAnotherReply(t *testing.T) {
	t.Parallel()
	k1, s1 := newPair(t)
	prof := start(t, newFS(false), k1, s1).Profile()

	_, s2 := newPair(t)
	o := opts()
	o.MaxBackground = 32
	if _, err := fuse.ResumeServerOnFD(newFS(false), s2, prof, o); err == nil {
		t.Fatal("a build that negotiates differently resumed")
	}
	if _, err := unix.FcntlInt(uintptr(s2), unix.F_GETFL, 0); err != nil {
		t.Fatalf("the refused descriptor was closed: %v", err)
	}
}

func TestQuiesceWaitsForTheRequestItRead(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(true)
	srv := start(t, f, k, sfd)
	go srv.ServeFD()
	u := k.send(t, opRead, 2, readBody())
	<-f.entered

	pc := &probeCtx{Context: context.Background(), seen: make(chan struct{})}
	type res struct {
		fd  int
		err error
	}
	done := make(chan res, 1)
	go func() {
		fd, err := srv.Quiesce(pc)
		done <- res{fd, err}
	}()
	<-pc.seen
	if err := srv.WaitParked(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		t.Fatalf("Quiesce returned %v before the request was answered", r.err)
	default:
	}
	close(f.hold)
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	defer unix.Close(r.fd)
	if got, errno, body := k.recv(t); got != u || errno != 0 || string(body) != "data" {
		t.Fatalf("reply unique %d error %d body %q", got, errno, body)
	}
	if f.unmounts.Load() != 0 {
		t.Fatal("Quiesce called OnUnmount")
	}
}

func TestQuiesceEndedByItsContextKeepsServing(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(true)
	srv := start(t, f, k, sfd)
	go srv.ServeFD()
	u := k.send(t, opRead, 2, readBody())
	<-f.entered

	ctx, cancel := context.WithCancel(context.Background())
	pc := &probeCtx{Context: ctx, seen: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := srv.Quiesce(pc)
		done <- err
	}()
	<-pc.seen
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	close(f.hold)
	if got, errno, _ := k.recv(t); got != u || errno != 0 {
		t.Fatalf("held request answered unique %d error %d", got, errno)
	}
	v := k.send(t, opGetattr, 1, make([]byte, 16))
	if got, errno, _ := k.recv(t); got != v || errno != 0 {
		t.Fatalf("the server did not keep serving: unique %d error %d", got, errno)
	}
}

func TestHandoffAnswersEveryRequestOnce(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	a := start(t, newFS(false), k, sfd)
	prof := a.Profile()
	go a.ServeFD()
	fb := newFS(false)

	const total = 400
	sent := make(chan uint64, total)
	// The queue of replies on a socket pair is bounded, and a full queue fails a write with EAGAIN, which the server
	// counts as an unclean connection; this test does not read while it hands the server over.
	window := make(chan struct{}, 32)
	go func() {
		defer close(sent)
		for range total {
			select {
			case window <- struct{}{}:
			case <-t.Context().Done():
				return
			}
			sent <- k.send(t, opGetattr, 1, make([]byte, 16))
		}
	}()
	seen := map[uint64]int{}
	var b *fuse.Server
	for len(seen) < total {
		u, errno, _ := k.recv(t)
		if errno != 0 {
			t.Fatalf("error %d", errno)
		}
		if seen[u]++; seen[u] > 1 {
			t.Fatalf("unique %d answered %d times", u, seen[u])
		}
		select {
		case <-window:
		default:
		}
		if len(seen) == total/4 && b == nil {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second) //lint:allow wallclock The drain waits for kernel socket readers.
			fd, err := a.Quiesce(ctx)
			cancel()
			if err != nil {
				t.Fatalf("Quiesce after %d replies: %v", len(seen), err)
			}
			b, err = fuse.ResumeServerOnFD(fb, fd, prof, opts())
			if err != nil {
				t.Fatal(err)
			}
			go b.ServeFD()
		}
	}
	for u := range sent {
		if seen[u] != 1 {
			t.Fatalf("unique %d answered %d times", u, seen[u])
		}
		delete(seen, u)
	}
	if len(seen) != 0 {
		t.Fatalf("replies for requests that were never sent: %v", seen)
	}
	if b == nil || fb.getattrs.Load() == 0 {
		t.Fatal("the resumed server answered nothing")
	}
}

func TestUncleanReplyRefusesHandoff(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	srv := start(t, newFS(false), k, sfd)
	if err := unix.Shutdown(k.fd, unix.SHUT_RD); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.ServeFD() }()
	k.send(t, opGetattr, 1, make([]byte, 16))
	if err := <-served; !errors.Is(err, fuse.ErrUnclean) {
		t.Fatalf("ServeFD returned %v", err)
	}
	if _, err := srv.Quiesce(context.Background()); !errors.Is(err, fuse.ErrUnclean) {
		t.Fatalf("Quiesce returned %v", err)
	}
}

func TestDisconnectEndsTheServerAndUnmountsOnce(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(false)
	srv := start(t, f, k, sfd)
	served := make(chan error, 1)
	go func() { served <- srv.ServeFD() }()
	k.close()
	<-served
	if n := f.unmounts.Load(); n != 1 {
		t.Fatalf("OnUnmount ran %d times", n)
	}
}

func TestInterruptIsAnsweredWithENOSYS(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(true)
	srv := start(t, f, k, sfd)
	go srv.ServeFD()
	u := k.send(t, opRead, 2, readBody())
	<-f.entered
	body := make([]byte, 8)
	binary.LittleEndian.PutUint64(body, u)
	iu := k.send(t, opInterrupt, 0, body)
	if got, errno, _ := k.recv(t); got != iu || errno != -int32(syscall.ENOSYS) {
		t.Fatalf("interrupt answered unique %d error %d, want %d and ENOSYS", got, errno, iu)
	}
	close(f.hold)
	if got, errno, _ := k.recv(t); got != u || errno != 0 {
		t.Fatalf("the interrupted read answered unique %d error %d", got, errno)
	}
}

func TestOptionsWithoutEffectAreRefused(t *testing.T) {
	t.Parallel()
	for _, mutate := range []func(*fuse.MountOptions){
		func(o *fuse.MountOptions) { o.SingleThreaded = true },
		func(o *fuse.MountOptions) { o.MaxInflightRequestBytes = 1 << 20 },
	} {
		k, sfd := newPair(t)
		_ = k
		o := opts()
		mutate(o)
		if _, err := fuse.NewServerOnFD(context.Background(), newFS(false), sfd, o); !errors.Is(err, fuse.ErrUnsupportedOption) {
			t.Fatalf("got %v", err)
		}
	}
}

func TestAFirstRequestThatIsNotInitConsumesTheConnection(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	k.send(t, opGetattr, 1, make([]byte, 16))
	if _, err := fuse.NewServerOnFD(context.Background(), newFS(false), sfd, opts()); !errors.Is(err, fuse.ErrInitConsumed) {
		t.Fatalf("got %v", err)
	}
}

func TestDestroyEndsTheServerCleanly(t *testing.T) {
	t.Parallel()
	f := newFS(false)
	k, sfd := newPair(t)
	srv := start(t, f, k, sfd)
	res := make(chan error, 1)
	go func() { res <- srv.ServeFD() }()
	u := k.send(t, 38, 0, nil)
	if got, errno, _ := k.recv(t); got != u || errno != 0 {
		t.Fatalf("DESTROY answered unique %d error %d", got, errno)
	}
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	if n := f.unmounts.Load(); n != 1 {
		t.Fatalf("OnUnmount ran %d times", n)
	}
	if _, err := srv.Quiesce(context.Background()); !errors.Is(err, fuse.ErrDisconnected) {
		t.Fatalf("Quiesce after DESTROY: %v", err)
	}
}

func TestNotificationsAreRefused(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	srv := start(t, newFS(false), k, sfd)
	go srv.ServeFD()
	if st := srv.EntryNotify(1, "x"); st != fuse.ENOSYS {
		t.Fatalf("EntryNotify returned %v", st)
	}
}

type fdFS struct {
	*fs
	fd uintptr
}

func (f *fdFS) Read(cancel <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	return fuse.ReadResultFd(f.fd, 0, 4), fuse.OK
}

func TestAReadResultThatIsNotMemoryIsAnError(t *testing.T) {
	t.Parallel()
	file, err := os.CreateTemp(t.TempDir(), "r")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	file.WriteString("data")
	k, sfd := newPair(t)
	srv := start(t, &fdFS{newFS(false), file.Fd()}, k, sfd)
	go srv.ServeFD()
	u := k.send(t, opRead, 2, readBody())
	if got, errno, _ := k.recv(t); got != u || errno != -int32(syscall.EIO) {
		t.Fatalf("answered unique %d error %d", got, errno)
	}
}

func TestInitPanicStillCleansUp(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(false)
	srv := start(t, f, k, sfd)
	f.initPanic = true
	func() {
		defer func() {
			if recover() == nil {
				t.Error("no panic")
			}
		}()
		srv.ServeFD()
	}()
	if n := f.unmounts.Load(); n != 1 {
		t.Fatalf("OnUnmount ran %d times", n)
	}
	if err := srv.CloseFD(); err == nil {
		t.Fatal("CloseFD accepted a finished server")
	}
}

func TestAShortFirstFrameConsumesTheConnection(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	if err := sendFrame(k.fd, make([]byte, 20)); err != nil {
		t.Fatal(err)
	}
	if _, err := fuse.NewServerOnFD(context.Background(), newFS(false), sfd, opts()); !errors.Is(err, fuse.ErrInitConsumed) {
		t.Fatalf("got %v", err)
	}
}

func TestADescriptorWithoutPollSupportIsRefused(t *testing.T) {
	t.Parallel()
	fd, err := unix.Open("/dev/null", unix.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	_, err = fuse.NewServerOnFD(context.Background(), newFS(false), fd, opts())
	if !errors.Is(err, fuse.ErrBlockingFD) {
		t.Fatalf("got %v", err)
	}
}

func TestWaitParkedReturnsWhileAHandlerStillRuns(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(true)
	srv := start(t, f, k, sfd)
	go srv.ServeFD()
	k.send(t, opRead, 2, readBody())
	<-f.entered
	drained := make(chan error, 1)
	go func() {
		fd, err := srv.Quiesce(t.Context())
		if err == nil {
			unix.Close(fd)
		}
		drained <- err
	}()
	if err := srv.WaitParked(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-drained:
		t.Fatalf("Quiesce finished with a handler running: %v", err)
	default:
	}
	close(f.hold)
	k.recv(t)
	if err := <-drained; err != nil {
		t.Fatal(err)
	}
}

func TestAnAbortDuringADrainEndsAHandlerThatWaitsOnlyForCancel(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(true)
	srv := start(t, f, k, sfd)
	served := make(chan error, 1)
	go func() { served <- srv.ServeFD() }()
	k.send(t, opRead, 2, readBody())
	<-f.entered
	drained := make(chan error, 1)
	go func() {
		_, err := srv.Quiesce(context.Background())
		drained <- err
	}()
	if err := srv.WaitParked(t.Context()); err != nil {
		t.Fatal(err)
	}
	k.close()
	<-f.cancelled
	if err := <-drained; !errors.Is(err, fuse.ErrDisconnected) {
		t.Fatalf("Quiesce after an abort gave %v, want ErrDisconnected", err)
	}
	if err := <-served; err != nil {
		t.Fatalf("ServeFD after an abort gave %v", err)
	}
	if n := f.unmounts.Load(); n != 1 {
		t.Fatalf("OnUnmount ran %d times", n)
	}
}

func TestQuiesceOnAServerThatHasNotStartedWaitsForIt(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	f := newFS(false)
	srv := start(t, f, k, sfd)
	type res struct {
		fd  int
		err error
	}
	drained := make(chan res, 1)
	go func() {
		fd, err := srv.Quiesce(t.Context())
		drained <- res{fd, err}
	}()
	for srv.WaitingToQuiesce() == 0 {
		select {
		case r := <-drained:
			t.Fatalf("Quiesce ended before ServeFD started: fd %d, %v", r.fd, r.err)
		default:
			runtime.Gosched()
		}
	}
	go srv.ServeFD()
	r := <-drained
	if r.err != nil {
		t.Fatalf("a Quiesce that raced ServeFD gave %v", r.err)
	}
	unix.Close(r.fd)
}

func TestCloseFDWakesAQuiesceThatWaitsForTheStart(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	srv := start(t, newFS(false), k, sfd)
	drained := make(chan error, 1)
	go func() {
		_, err := srv.Quiesce(context.Background())
		drained <- err
	}()
	for srv.WaitingToQuiesce() == 0 {
		select {
		case err := <-drained:
			t.Fatalf("Quiesce ended before CloseFD: %v", err)
		default:
			runtime.Gosched()
		}
	}
	if err := srv.CloseFD(); err != nil {
		t.Fatal(err)
	}
	if err := <-drained; !errors.Is(err, fuse.ErrDisconnected) {
		t.Fatalf("Quiesce after CloseFD gave %v, want ErrDisconnected", err)
	}
}

func TestPollIsAnsweredWithENOSYSAndTheEpollHackLookupIsServed(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	srv := start(t, newFS(false), k, sfd)
	go srv.ServeFD()
	u := k.send(t, 40, 2, make([]byte, 24))
	if got, errno, _ := k.recv(t); got != u || errno != -int32(syscall.ENOSYS) {
		t.Fatalf("POLL answered unique %d error %d, want ENOSYS", got, errno)
	}
	u = k.send(t, 1, 1, []byte(".go-fuse-epoll-hack\x00"))
	if got, errno, body := k.recv(t); got != u || errno != 0 || binary.LittleEndian.Uint64(body) != ^uint64(0) {
		t.Fatalf("the hack LOOKUP answered unique %d error %d body %x", got, errno, body)
	}
}

func TestHandlersThatWaitDoNotStopAdmissionAndIdleReadersLeaveAtQuiesce(t *testing.T) {
	t.Parallel()
	const held = 40
	k, sfd := newPair(t)
	f := newFS(true)
	srv := start(t, f, k, sfd)
	go srv.ServeFD()
	for range held {
		k.send(t, opRead, 2, readBody())
		<-f.entered
	}
	u := k.send(t, opGetattr, 1, make([]byte, 16))
	if got, errno, _ := k.recv(t); got != u || errno != 0 {
		t.Fatalf("with %d handlers waiting, GETATTR answered unique %d error %d", held, got, errno)
	}
	close(f.hold)
	for range held {
		k.recv(t)
	}
	fd, err := srv.Quiesce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	if fl, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0); err != nil || fl&unix.O_NONBLOCK == 0 {
		t.Fatalf("the descriptor has flags %#x (%v), want O_NONBLOCK", fl, err)
	}
	u = k.send(t, opGetattr, 1, make([]byte, 16))
	buf := make([]byte, 1<<10)
	if n, err := readFD(fd, buf); err != nil || n < 16 || binary.LittleEndian.Uint64(buf[8:]) != u {
		t.Fatalf("a request after Quiesce is not on the descriptor: %d bytes, %v", n, err)
	}
}

func TestAServerClearsANonblockFlagThatAnotherHolderSet(t *testing.T) {
	t.Parallel()
	k, sfd := newPair(t)
	other, err := unix.Dup(sfd)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(other)
	srv := start(t, newFS(false), k, sfd)
	go srv.ServeFD()
	k.send(t, opGetattr, 1, make([]byte, 16))
	k.recv(t)
	if err := unix.SetNonblock(other, true); err != nil {
		t.Fatal(err)
	}
	for fl := unix.O_NONBLOCK; fl&unix.O_NONBLOCK != 0; {
		k.send(t, opGetattr, 1, make([]byte, 16))
		k.recv(t)
		if fl, err = unix.FcntlInt(uintptr(other), unix.F_GETFL, 0); err != nil {
			t.Fatal(err)
		}
	}
}
