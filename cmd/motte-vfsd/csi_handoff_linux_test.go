//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/stage"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

type nop struct {
	transport.Transport
	inDone, proceed chan struct{}
}

func (n *nop) Meta() []byte             { return nil }
func (n *nop) Items() []lower.GroupItem { return nil }
func (n *nop) Rollback() error          { return nil }
func (n *nop) Start()                   {}
func (n *nop) Abandon() error           { return nil }
func (n *nop) Done() error {
	if n.inDone != nil {
		close(n.inDone)
		<-n.proceed
	}
	return nil
}
func (n *nop) ExportGroup(context.Context) (lower.GroupExport, error) { return n, nil }
func (n *nop) AdoptGroup(context.Context, []byte, []lower.GroupItem, func(string) (transport.Workspace, error)) (lower.Adopted, map[string]transport.Attachment, error) {
	return n, nil, nil
}

type handoffRig struct {
	t                      *testing.T
	dir, endpoint, handoff string
	cacheDir               string
}

func newHandoffRig(t *testing.T) *handoffRig {
	dir := shortDir(t)
	return &handoffRig{t: t, dir: dir, endpoint: filepath.Join(dir, "csi.sock"), handoff: filepath.Join(dir, "h.sock"), cacheDir: filepath.Join(dir, "cache")}
}

func (r *handoffRig) plugin(tr transport.Transport) *csi.NodePlugin {
	return &csi.NodePlugin{DriverName: "d", NodeID: "n", StateDir: r.dir, Transport: tr, Logger: slog.New(slog.DiscardHandler),
		UID: uint32(os.Getuid()), GID: uint32(os.Getgid()), AllowedNamespaces: []string{"ns"}}
}

func (r *handoffRig) probe() bool { _, ok := probeTakeover(r.t.Context(), r.handoff); return ok }

func (r *handoffRig) refused() bool {
	c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: r.handoff, Net: "unixpacket"})
	if err == nil {
		_ = c.Close()
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

func (r *handoffRig) follow(exited <-chan struct{}) *csi.Follow {
	scratch, err := store.NewFollowerScratch(r.cacheDir)
	if err != nil {
		r.t.Fatal(err)
	}
	return &csi.Follow{Scratch: scratch, Report: func(string, time.Duration, error) {}, Exited: func(c context.Context) error {
		select {
		case <-exited:
			return nil
		case <-c.Done():
			return c.Err()
		}
	}}
}

type served struct {
	h      *csiHandoff
	ctx    context.Context
	cancel context.CancelFunc
	ended  chan error
	wait   func() error
	ran    bool
}

func (r *handoffRig) stage(p *csi.NodePlugin) *served {
	s := &served{ended: make(chan error, 1)}
	s.ctx, s.cancel = context.WithCancel(r.t.Context())
	var err error
	if s.h, err = newCSIHandoff(r.handoff, p.TakeoverServer(nil), s.cancel); err != nil {
		r.t.Fatal(err)
	}
	s.wait = sync.OnceValue(func() error { return <-s.ended })
	r.t.Cleanup(func() {
		s.cancel()
		if s.ran {
			_ = s.wait()
		}
		s.h.stop()
	})
	return s
}

func (r *handoffRig) run(s *served, p *csi.NodePlugin, exited func(context.Context) error) {
	s.h.exited, s.ran = exited, true
	listening := make(chan struct{})
	p.Bound = func() error { defer close(listening); return s.h.bound(s.ctx) }
	p.Ending = s.h.fence
	go func() { s.ended <- p.Serve(s.ctx, r.endpoint) }()
	<-listening
}

func TestTheHandoffNameIsPublishedByAColdStartAtOnceAndByAFollowerOnlyAfterTheOldProcessExited(t *testing.T) {
	t.Parallel()
	r := newHandoffRig(t)
	gate := &nop{inDone: make(chan struct{}), proceed: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.proceed) })
	p1 := r.plugin(gate)
	s1 := r.stage(p1)
	r.run(s1, p1, nil)
	if !r.probe() {
		t.Fatal("a cold start does not answer at the handoff name once it holds the endpoint")
	}
	oldExited := make(chan struct{})
	p2 := r.plugin(&nop{})
	p2.Follow = r.follow(oldExited)
	s2 := r.stage(p2)
	if taken, err := p2.RequestTakeover(s2.ctx, r.handoff, r.endpoint, p2.NewRebuilder()); err != nil || !taken {
		t.Fatalf("taken %v, error %v", taken, err)
	}
	<-gate.inDone
	if !r.refused() {
		release()
		t.Fatal("the old plugin still accepts at its handoff name when Done runs, so GO did not close the listener first")
	}
	release()
	if err := s1.wait(); err != nil {
		t.Fatalf("the old plugin ended with %v", err)
	}
	third := csiStartEnv{canFollow: func() error { return nil }, prove: func() *store.OwnerProof {
		return store.ProveOwner(r.cacheDir, func() (int, bool) { return probeTakeover(t.Context(), r.handoff) })
	},
		endpointLive: func() (bool, error) { return csi.EndpointLive(r.endpoint) }, cacheHeld: func() (bool, error) { return store.NodeCacheHeld(r.cacheDir) }}
	err := startCSI(t.Context(), true, third, r.plugin(&nop{}), r.cacheDir, nil, func(context.Context, int) error { t.Error("a third start served in the window"); return nil })
	if err == nil || !strings.Contains(err.Error(), "no takeover server") {
		t.Fatalf("a third start between GO and the exit of the old process gave %v", err)
	}
	published := make(chan struct{})
	s2.h.published = func() { close(published) }
	r.run(s2, p2, p2.Follow.Exited)
	if !r.refused() {
		t.Fatal("the follower accepts at the handoff name before the old process exited")
	}
	close(oldExited)
	<-published
	if !r.probe() {
		t.Fatal("the follower does not answer at the handoff name after the old process exited")
	}
}

func TestAFollowerThatEndsBeforeTheOldProcessExitedNeverRenamesOverTheNameOfALaterProcess(t *testing.T) {
	t.Parallel()
	r := newHandoffRig(t)
	p1 := r.plugin(&nop{})
	s1 := r.stage(p1)
	r.run(s1, p1, nil)
	oldExited := make(chan struct{})
	p2 := r.plugin(&nop{})
	p2.Follow = r.follow(oldExited)
	s2 := r.stage(p2)
	if taken, err := p2.RequestTakeover(s2.ctx, r.handoff, r.endpoint, p2.NewRebuilder()); err != nil || !taken {
		t.Fatalf("taken %v, error %v", taken, err)
	}
	_ = s1.wait()
	r.run(s2, p2, p2.Follow.Exited)
	s2.cancel()
	_ = s2.wait()
	select {
	case <-s2.h.fenced:
	default:
		t.Fatal("Serve returned and gave the node up while the follower could still publish")
	}
	p3 := r.plugin(&nop{})
	s3 := r.stage(p3)
	r.run(s3, p3, nil)
	was, err := os.Stat(r.handoff)
	if err != nil {
		t.Fatal(err)
	}
	close(oldExited)
	s2.h.stop()
	if now, err := os.Stat(r.handoff); err != nil || !os.SameFile(was, now) || !r.probe() {
		t.Fatalf("the ended follower replaced the name of the process that serves: %v", err)
	}
}

func TestAHandoffNameIsReplacedOnlyWhenItIsMissingOrAStaleSocketOfThisUser(t *testing.T) {
	t.Parallel()
	r := newHandoffRig(t)
	s := r.stage(r.plugin(&nop{}))
	check := func() error { return s.h.st.CheckTarget(os.Getuid()) }
	if err := check(); err != nil {
		t.Fatalf("a name that is not there is refused: %v", err)
	}
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: r.handoff, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	if err := check(); err == nil || !strings.Contains(err.Error(), "serves") {
		t.Fatalf("a live socket is replaceable: %v", err)
	}
	_ = ln.Close()
	if err := check(); err != nil {
		t.Fatalf("a stale socket of this user is refused: %v", err)
	}
	if err := errors.Join(os.Remove(r.handoff), os.WriteFile(r.handoff, nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	if err := check(); err == nil {
		t.Fatal("a plain file is replaceable")
	}
}

func TestACommitIsRefusedWhenTheConfiguredParentNoLongerIsTheDirectoryOfTheStage(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	real1, real2, link := filepath.Join(dir, "r1"), filepath.Join(dir, "r2"), filepath.Join(dir, "l")
	if err := errors.Join(os.Mkdir(real1, 0o700), os.Mkdir(real2, 0o700), os.Symlink(real1, link)); err != nil {
		t.Fatal(err)
	}
	h, err := newCSIHandoff(filepath.Join(link, "h.sock"), &lower.GroupServer{}, func() {})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.stop)
	if err := errors.Join(os.Remove(link), os.Symlink(real2, link)); err != nil {
		t.Fatal(err)
	}
	if err := h.commit(); err == nil || !strings.Contains(err.Error(), "no longer") {
		t.Fatalf("the commit after the parent link moved gave %v", err)
	}
	for _, d := range []string{real1, real2} {
		if _, err := os.Lstat(filepath.Join(d, "h.sock")); err == nil {
			t.Fatalf("the refused commit published a name in %s", d)
		}
	}
}

func TestTheEndOfThePluginBeforeAndDuringTheOpenOfTheServerLeavesNothingRunning(t *testing.T) {
	t.Parallel()
	r := newHandoffRig(t)
	before := r.stage(r.plugin(&nop{}))
	before.h.exited = func(context.Context) error { t.Error("the waiter ran after the end"); return nil }
	before.h.fence()
	if err := before.h.bound(before.ctx); err == nil {
		t.Fatal("the server opened after the end of the plugin")
	}
	before.h.stop()
	if _, err := os.Lstat(r.handoff); err == nil {
		t.Fatal("a name was published after the end of the plugin")
	}
	during := r.stage(r.plugin(&nop{}))
	inside, release, fenceDone, bound := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan error, 1)
	during.h.published = func() { close(inside); <-release }
	go func() { bound <- during.h.bound(during.ctx) }()
	<-inside
	go func() { during.h.fence(); close(fenceDone) }()
	close(release)
	if err := <-bound; err != nil {
		t.Fatal(err)
	}
	<-fenceDone
	during.h.stop()
	select {
	case <-during.h.done:
	default:
		t.Fatal("the server goroutine outlived stop")
	}
}

func TestAFatalAcceptErrorFencesThePublicationBeforeTheListenerCloses(t *testing.T) {
	t.Parallel()
	r := newHandoffRig(t)
	p1 := r.plugin(&nop{})
	s1 := r.stage(p1)
	r.run(s1, p1, nil)
	oldExited := make(chan struct{})
	p2 := r.plugin(&nop{})
	p2.Follow = r.follow(oldExited)
	s2 := r.stage(p2)
	if taken, err := p2.RequestTakeover(s2.ctx, r.handoff, r.endpoint, p2.NewRebuilder()); err != nil || !taken {
		t.Fatalf("taken %v, error %v", taken, err)
	}
	_ = s1.wait()
	r.run(s2, p2, p2.Follow.Exited)
	was, err := os.Stat(r.handoff)
	if err != nil {
		t.Fatal(err)
	}
	s2.h.srv.OnFatal()
	select {
	case <-s2.h.fenced:
	default:
		t.Fatal("OnFatal does not fence the publication")
	}
	close(oldExited)
	s2.h.stop()
	if now, err := os.Stat(r.handoff); err != nil || !os.SameFile(was, now) {
		t.Fatalf("a follower whose server died published its name: %v", err)
	}
}

func TestAHandoffSocketThatNamesTheEndpointIsRefusedAtTheFlagsAlsoThroughAParentLink(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	real := filepath.Join(dir, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "alias")); err != nil {
		t.Fatal(err)
	}
	for name, handoff := range map[string]string{"the same text": filepath.Join(real, "s"), "a parent link": filepath.Join(dir, "alias", "s")} {
		if err := checkCSITakeoverFlags(true, true, filepath.Join(real, "s"), handoff); err == nil || !strings.Contains(err.Error(), "same file") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := checkCSITakeoverFlags(true, true, filepath.Join(real, "s"), filepath.Join(real, "h")); err != nil {
		t.Errorf("two files of one directory: %v", err)
	}
}

func TestTheLongestHandoffBaseNameIsAdmittedAndDialedOverAStaleSocketAndOneByteMoreIsRefused(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("/tmp", "h")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock, endpoint := filepath.Join(dir, strings.Repeat("a", stage.MaxProbeBase)), filepath.Join(dir, "csi.sock")
	if err := checkCSITakeoverFlags(true, true, endpoint, sock); err != nil {
		t.Fatalf("the longest base name is refused: %v", err)
	}
	if err := checkCSITakeoverFlags(true, true, endpoint, sock+"a"); err == nil || !strings.Contains(err.Error(), "at most") {
		t.Fatalf("one byte more is admitted: %v", err)
	}
	for _, start := range []string{"first start", "restart over the stale name"} {
		h, err := newCSIHandoff(sock, &lower.GroupServer{}, func() {})
		if err != nil {
			t.Fatalf("%s: %v", start, err)
		}
		if err := h.commit(); err != nil {
			t.Fatalf("%s: %v", start, err)
		}
		_ = h.st.UnixListener.Close()
	}
}

func TestTheWaitingLineRepeatsEveryPeriodUntilTheOldPluginExits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		gone := make(chan struct{})
		lines := 0
		done := make(chan error, 1)
		go func() {
			done <- awaitExit(t.Context(), waitingEvery, func(context.Context) error { <-gone; return nil }, func() { lines++ })
		}()
		time.Sleep(3*waitingEvery + waitingEvery/2)
		synctest.Wait()
		if lines != 4 {
			t.Fatalf("%d waiting lines after three and a half periods, want 4", lines)
		}
		close(gone)
		if err := <-done; err != nil || lines != 4 {
			t.Fatalf("err=%v lines=%d: the wait ended with a line more", err, lines)
		}
	})
}
