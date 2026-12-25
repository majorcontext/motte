//go:build linux && (amd64 || arm64)

package lower

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

type fakeGroup struct {
	mu               sync.Mutex
	n                int
	exports          int
	meta             []byte
	rolledBack, done int
	opened           []*os.File
	// path is the file that Items opens; the default is the null device.
	path string
}

func (g *fakeGroup) Meta() []byte {
	if g.meta != nil {
		return g.meta
	}
	return []byte(`{"m":1}`)
}
func (g *fakeGroup) Items() []GroupItem {
	var items []GroupItem
	for i := range g.n {
		var fs []*os.File
		for range 2 {
			f, _ := os.Open(cmp.Or(g.path, os.DevNull))
			fs = append(fs, f)
			g.opened = append(g.opened, f)
		}
		items = append(items, GroupItem{Files: fs, State: []byte{byte(i), 1}})
	}
	return items
}

func (g *fakeGroup) end(n *int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	*n++
	for _, f := range g.opened {
		_ = f.Close()
	}
	return nil
}
func (g *fakeGroup) Rollback() error { return g.end(&g.rolledBack) }
func (g *fakeGroup) Done() error     { return g.end(&g.done) }

type parkGroup struct {
	*fakeGroup
	parks, unparks int
	// block makes Park wait until its context ends.
	block bool
}

func (g *parkGroup) Park(ctx context.Context) error {
	g.mu.Lock()
	g.parks++
	block := g.block
	g.mu.Unlock()
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (g *parkGroup) Unpark() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.unparks++
}

func (g *parkGroup) parkCounts() (int, int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.parks, g.unparks
}

func (g *fakeGroup) counts() (exports, rolledBack, done int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.exports, g.rolledBack, g.done
}

func groupServer(t *testing.T, g *fakeGroup) (string, chan bool) {
	t.Helper()
	return groupServerOf(t, g)
}

func groupServerOf(t *testing.T, g GroupExport) (string, chan bool) {
	t.Helper()
	sock := filepath.Join(privateDir(t), "g.sock")
	ln, err := listenTakeover(sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	s := &GroupServer{Hello: NewGroupHello(), Export: func(context.Context, bool) (GroupExport, error) {
		if f, ok := g.(*fakeGroup); ok {
			f.mu.Lock()
			f.exports++
			f.mu.Unlock()
		}
		return g, nil
	}}
	ended := make(chan bool, 1)
	go func() { ended <- s.Serve(t.Context(), ln) == nil }()
	return sock, ended
}

func adoptNothing(_ context.Context, _ []byte, _ []GroupItem) (Adopted, error) {
	return &fakeAdopted{}, nil
}

func TestAGroupMovesMoreDescriptorsThanOneMessageCarriesAndTheOldSideEndsAfterSERVING(t *testing.T) {
	t.Parallel()
	g := &fakeGroup{n: 130}
	sock, ended := groupServer(t, g)
	a := &fakeAdopted{}
	taken, err := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), func(ctx context.Context, meta []byte, items []GroupItem) (Adopted, error) {
		if dl, ok := ctx.Deadline(); !ok || dl.IsZero() {
			t.Error("the adopt context has no deadline")
		}
		if string(meta) != `{"m":1}` || len(items) != 130 {
			t.Errorf("meta %q, %d items", meta, len(items))
		}
		for i, it := range items {
			if len(it.Files) != 2 || it.State[0] != byte(i) {
				t.Errorf("item %d: %d files, state %v", i, len(it.Files), it.State)
			}
		}
		return a, nil
	})
	if !taken || err != nil || !a.started {
		t.Fatalf("taken %v, err %v, started %v", taken, err, a.started)
	}
	if !<-ended {
		t.Fatal("the old side did not end")
	}
	if _, rb, done := g.counts(); rb != 0 || done != 1 {
		t.Fatalf("rollbacks %d, dones %d", rb, done)
	}
}

func TestAGroupServerAndAOneMountServerRefuseEachOthersHelloBeforeAnyExport(t *testing.T) {
	t.Parallel()
	g := &fakeGroup{n: 1}
	sock, _ := groupServer(t, g)
	_, err := RequestGroupTakeover(t.Context(), sock, NewHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { t.Fatal("adopted"); return nil, nil })
	if !errors.Is(err, ErrTakeoverRefused) {
		t.Fatalf("a group server answered a one-mount hello with %v", err)
	}
	if exports, _, _ := g.counts(); exports != 0 {
		t.Fatal("the group server exported for a refused hello")
	}

	exported := make(chan struct{}, 1)
	sock2 := filepath.Join(privateDir(t), "o.sock")
	ln, err := listenTakeover(sock2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	one := &TakeoverServer{Hello: NewHello(), Export: func(context.Context) (Handoff, error) { exported <- struct{}{}; return nil, errors.New("no") }}
	go func() { _ = one.Serve(t.Context(), ln) }()
	_, err = RequestGroupTakeover(t.Context(), sock2, NewGroupHello(), adoptNothing)
	if !errors.Is(err, ErrTakeoverRefused) {
		t.Fatalf("a one-mount server answered a group hello with %v", err)
	}
	select {
	case <-exported:
		t.Fatal("the one-mount server exported for a group hello")
	default:
	}
}

func recvItems(t *testing.T, c *net.UnixConn, n int) {
	t.Helper()
	_, _ = readMsg(c)
	_, _, err := recvHandoff(c, 0, 0)
	must(t, err)
	for range n {
		fs, _, err := recvHandoff(c, 0, groupMaxItemFDs)
		must(t, err)
		for _, f := range fs {
			_ = f.Close()
		}
	}
}

func TestAGroupTakeoverThatBreaksAtAnyStepRollsTheOldSideBackExactlyOnceAndItDoesNotEnd(t *testing.T) {
	t.Parallel()
	steps := map[string]func(t *testing.T, c *net.UnixConn){
		"after the hello": func(*testing.T, *net.UnixConn) {},
		"in the items":    func(t *testing.T, c *net.UnixConn) { recvItems(t, c, 1) },
		"before READY":    func(t *testing.T, c *net.UnixConn) { recvItems(t, c, 2) },
	}
	for name, script := range steps {
		t.Run(name, func(t *testing.T) {
			pg := &parkGroup{fakeGroup: &fakeGroup{n: 2}}
			g := pg.fakeGroup
			sock := filepath.Join(privateDir(t), "g.sock")
			ln, err := listenTakeover(sock)
			must(t, err)
			defer ln.Close()
			rolled := make(chan struct{})
			s := &GroupServer{Hello: NewGroupHello(), Export: func(context.Context, bool) (GroupExport, error) { return pg, nil }}
			go func() {
				c, err := ln.AcceptUnix()
				if err != nil {
					return
				}
				defer close(rolled)
				if s.once(t.Context(), c) {
					t.Error("the old side ended after a failed takeover")
				}
				_ = c.Close()
			}()
			c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: sock, Net: "unixpacket"})
			must(t, err)
			hb, _ := json.Marshal(NewGroupHello())
			_, _ = c.Write(hb)
			script(t, c)
			_ = c.Close()
			<-rolled
			if _, rb, done := g.counts(); rb != 1 || done != 0 {
				t.Fatalf("rollbacks %d, dones %d, want 1 and 0", rb, done)
			}
			if parks, unparks := pg.parkCounts(); unparks != 1 || parks > 1 {
				t.Fatalf("parks %d, unparks %d: a failure before GO unparks once", parks, unparks)
			}
		})
	}
}

func TestANewProcessThatFailsToAdoptAbortsTheOldSideWhichThenServesTheNextOne(t *testing.T) {
	t.Parallel()
	g := &fakeGroup{n: 1}
	sock, ended := groupServer(t, g)
	_, err := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { return nil, errors.New("no") })
	if err == nil {
		t.Fatal("an adoption that failed reported success")
	}
	taken, err := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), adoptNothing)
	if !taken || err != nil {
		t.Fatalf("the takeover after a failed one: %v, %v", taken, err)
	}
	<-ended
	if _, rb, done := g.counts(); rb != 1 || done != 1 {
		t.Fatalf("rollbacks %d, dones %d, want 1 and 1", rb, done)
	}
}

func afterREADY(t *testing.T, script func(c *net.UnixConn)) (sock string, readied chan struct{}) {
	t.Helper()
	sock = filepath.Join(privateDir(t), "d.sock")
	ln, err := listenTakeover(sock)
	must(t, err)
	readied = make(chan struct{})
	finished := make(chan struct{})
	t.Cleanup(func() { _ = ln.Close(); <-finished })
	go func() {
		defer close(finished)
		c, err := ln.AcceptUnix()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = readMsg(c)
		_, _ = c.Write([]byte("OK"))
		_ = sendHandoff(c, nil, []byte(`{"items":0,"meta":null}`))
		_, _ = readMsg(c)
		close(readied)
		script(c)
	}()
	return sock, readied
}

func cancelAfterREADY(ctx context.Context, cancel context.CancelFunc, readied, proceed chan struct{}) {
	fired := make(chan struct{})
	context.AfterFunc(ctx, func() { close(fired) })
	<-readied
	cancel()
	<-fired
	close(proceed)
}

func TestACancelAfterREADYDoesNotDiscardAQueuedGOAndTheEndOfTheConnectionWithoutGOAbandons(t *testing.T) {
	t.Parallel()
	for _, goes := range []bool{true, false} {
		proceed := make(chan struct{})
		sock, readied := afterREADY(t, func(c *net.UnixConn) {
			<-proceed
			if goes {
				_, _ = c.Write([]byte("GO"))
				_, _ = readMsg(c)
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		go cancelAfterREADY(ctx, cancel, readied, proceed)
		a := &fakeAdopted{}
		taken, err := RequestGroupTakeover(ctx, sock, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { return a, nil })
		if taken != goes || (err == nil) != goes || a.started != goes || a.abandoned == goes {
			t.Fatalf("GO %v: taken %v, err %v, started %v, abandoned %v", goes, taken, err, a.started, a.abandoned)
		}
	}
}

func TestANewProcessThatCannotWriteSERVINGAfterGOStillServesAndTheOldSideEnds(t *testing.T) {
	t.Parallel()
	g := &fakeGroup{n: 1}
	sock, ended := groupServer(t, g)
	var logged bool
	a := &fakeAdopted{}
	ctx := context.WithValue(t.Context(), groupWriteHook{}, func(c *net.UnixConn) { _ = c.Close() })
	taken, err := RequestGroupTakeover(ctx, sock, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { return a, nil }, WithGroupLog(func(string, ...any) { logged = true }))
	if !taken || err != nil || !a.started || !logged || !<-ended {
		t.Fatalf("taken %v, err %v, started %v, logged %v", taken, err, a.started, logged)
	}
	if _, rb, done := g.counts(); rb != 0 || done != 1 {
		t.Fatalf("rollbacks %d, dones %d", rb, done)
	}
}

func TestAGroupTakeoverThatFailsOnEitherSideLeavesNoDescriptor(t *testing.T) {
	t.Parallel()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	must(t, err)
	marker := filepath.Join(dir, "marker")
	must(t, os.WriteFile(marker, nil, 0o600))
	g := &fakeGroup{n: 20, path: marker}
	sock, ended := groupServer(t, g)
	sock2 := filepath.Join(privateDir(t), "p.sock")
	ln, err := listenTakeover(sock2)
	must(t, err)
	defer ln.Close()
	go func() {
		c, _ := ln.AcceptUnix()
		_, _ = readMsg(c)
		_, _ = c.Write([]byte("OK"))
		_ = sendHandoff(c, nil, []byte(`{"items":3,"meta":null}`))
		f, _ := os.Open(marker)
		_ = sendHandoff(c, []int{int(f.Fd()), int(f.Fd())}, []byte("s"))
		_ = f.Close()
		_ = c.Close()
	}()
	if taken, err := RequestGroupTakeover(t.Context(), sock2, NewGroupHello(), adoptNothing); taken || err == nil {
		t.Fatalf("a group that broke after one item: taken %v, err %v", taken, err)
	}
	_, err = RequestGroupTakeover(t.Context(), sock, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { return nil, errors.New("no") })
	if err == nil {
		t.Fatal("the takeover succeeded")
	}
	taken, err := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), adoptNothing)
	if !taken || err != nil {
		t.Fatalf("the next takeover: %v, %v", taken, err)
	}
	<-ended
	if n := markerFDs(t, marker); n != 0 {
		t.Fatalf("%d descriptors of the moved file are still open", n)
	}
}

// markerFDs counts only descriptors of the one file this test made, because other tests of the process open and close their own.
func markerFDs(t *testing.T, path string) int {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	must(t, err)
	n := 0
	for _, e := range ents {
		if l, err := os.Readlink("/proc/self/fd/" + e.Name()); err == nil && l == path {
			n++
		}
	}
	return n
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestAContextThatEndsBeforeGOSendsNoREADYAbandonsAndRollsTheOldSideBack(t *testing.T) {
	t.Parallel()
	g := &fakeGroup{}
	sock, ended := groupServer(t, g)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a := &fakeAdopted{}
	taken, err := RequestGroupTakeover(ctx, sock, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { cancel(); return a, nil })
	if taken || !errors.Is(err, context.Canceled) || !a.abandoned || a.started {
		t.Fatalf("taken %v, err %v, abandoned %v, started %v", taken, err, a.abandoned, a.started)
	}
	taken, err = RequestGroupTakeover(t.Context(), sock, NewGroupHello(), adoptNothing)
	if !taken || err != nil {
		t.Fatalf("the next takeover: %v, %v", taken, err)
	}
	<-ended
	if _, rb, done := g.counts(); rb != 1 || done != 1 {
		t.Fatalf("rollbacks %d, dones %d, want 1 and 1", rb, done)
	}
}

func TestMetadataOverTheLimitIsRefusedByTheServerBeforeOKAndByTheClientBeforeItAdopts(t *testing.T) {
	t.Parallel()
	g := &fakeGroup{meta: make([]byte, GroupMetaMax+1)}
	sock, _ := groupServer(t, g)
	if _, err := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), adoptNothing); err == nil {
		t.Fatal("a group with too much metadata was taken")
	}
	g.mu.Lock()
	g.meta = nil
	g.mu.Unlock()
	if taken, err := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), adoptNothing); !taken || err != nil {
		t.Fatalf("the next takeover: %v, %v", taken, err)
	}
	if _, rb, _ := g.counts(); rb != 1 {
		t.Fatalf("%d rollbacks, want 1", rb)
	}

	sock2 := filepath.Join(privateDir(t), "m.sock")
	ln, err := listenTakeover(sock2)
	must(t, err)
	defer ln.Close()
	go func() {
		c, _ := ln.AcceptUnix()
		_, _ = readMsg(c)
		_, _ = c.Write([]byte("OK"))
		head, _ := json.Marshal(groupHeader{Meta: make([]byte, GroupMetaMax+1)})
		_ = sendHandoff(c, nil, head)
		_ = c.Close()
	}()
	if _, err := RequestGroupTakeover(t.Context(), sock2, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { t.Error("adopted"); return nil, nil }); !errors.Is(err, ErrHandoffState) {
		t.Fatalf("a client that received too much metadata: %v", err)
	}
}

func TestAContextThatEndsWhileTheNewProcessWaitsForTheHeaderEndsTheCallAndHangsUpOnTheOldSide(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stalled, hungUp := make(chan struct{}), make(chan error, 1)
		sock2 := filepath.Join(privateDir(t), "s.sock")
		ln, err := listenTakeover(sock2)
		must(t, err)
		defer ln.Close()
		go func() {
			c, _ := ln.AcceptUnix()
			_, _ = readMsg(c)
			_, _ = c.Write([]byte("OK"))
			close(stalled)
			_, err := readMsg(c)
			hungUp <- err
			_ = c.Close()
		}()
		done := make(chan error, 1)
		go func() {
			_, err := RequestGroupTakeover(ctx, sock2, NewGroupHello(), adoptNothing)
			done <- err
		}()
		<-stalled
		cancel()
		if err := <-done; err == nil {
			t.Fatal("a cancelled takeover reported success")
		}
		if err := <-hungUp; err == nil {
			t.Fatal("the old side saw no hangup")
		}
	})
}

type bareGroup struct{ *fakeGroup }

func (b bareGroup) Items() []GroupItem {
	f, _ := os.Open(os.DevNull)
	b.opened = append(b.opened, f)
	return []GroupItem{{Files: []*os.File{f}}}
}

func TestAnItemWithOneDescriptorAndNoStateTravelsAndTheListenersAskReachesTheExport(t *testing.T) {
	t.Parallel()
	for _, want := range []bool{false, true} {
		asked := make(chan bool, 1)
		sock := filepath.Join(privateDir(t), "g.sock")
		ln, err := listenTakeover(sock)
		must(t, err)
		defer ln.Close()
		s := &GroupServer{Hello: NewGroupHello(), Export: func(_ context.Context, listeners bool) (GroupExport, error) {
			asked <- listeners
			return bareGroup{&fakeGroup{}}, nil
		}}
		go func() { _ = s.Serve(t.Context(), ln) }()
		h := NewGroupHello()
		h.Listener = want
		taken, err := RequestGroupTakeover(t.Context(), sock, h, func(_ context.Context, _ []byte, items []GroupItem) (Adopted, error) {
			if len(items) != 1 || len(items[0].Files) != 1 || len(items[0].State) != 0 {
				t.Errorf("items %+v", items)
			}
			return &fakeAdopted{}, nil
		})
		if !taken || err != nil || <-asked != want {
			t.Fatalf("listener ask %v: taken %v, err %v", want, taken, err)
		}
	}
}

func TestAParkThatOutlastsTheBoundAndAGOThatCannotBeWrittenRollBackAndUnpark(t *testing.T) {
	t.Parallel()
	for _, hang := range []bool{true, false} {
		pg := &parkGroup{fakeGroup: &fakeGroup{n: 1}, block: hang}
		sock := filepath.Join(privateDir(t), "g.sock")
		ln, err := listenTakeover(sock)
		must(t, err)
		defer ln.Close()
		client := make(chan *net.UnixConn, 1)
		s := &GroupServer{Hello: NewGroupHello(), ParkWait: 50 * time.Millisecond, Export: func(context.Context, bool) (GroupExport, error) { return pg, nil }}
		s.OnStep = func(step string) {
			if step == "parked" {
				_ = (<-client).Close()
			}
		}
		ended := make(chan bool, 1)
		go func() {
			c, err := ln.AcceptUnix()
			if err != nil {
				return
			}
			defer c.Close()
			ended <- s.once(t.Context(), c)
		}()
		c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: sock, Net: "unixpacket"})
		must(t, err)
		defer c.Close()
		hb, _ := json.Marshal(NewGroupHello())
		_, _ = c.Write(hb)
		recvItems(t, c, 1)
		client <- c
		_, _ = c.Write([]byte("READY"))
		if <-ended {
			t.Fatalf("hang %v: the old side committed", hang)
		}
		if _, rb, done := pg.counts(); rb != 1 || done != 0 {
			t.Fatalf("hang %v: rollbacks %d, dones %d", hang, rb, done)
		}
		if _, unparks := pg.parkCounts(); unparks != 1 {
			t.Fatalf("hang %v: unparks %d", hang, unparks)
		}
	}
}

func TestACancelThatLandsInsideTheCommitStepLosesAndTheGOIsHonored(t *testing.T) {
	t.Parallel()
	sock, _ := afterREADY(t, func(c *net.UnixConn) {
		_, _ = c.Write([]byte("GO"))
		_, _ = readMsg(c)
	})
	ctx, cancel := context.WithCancel(t.Context())
	ctx = context.WithValue(ctx, groupCommitHook{}, func() { cancel() })
	a := &fakeAdopted{}
	taken, err := RequestGroupTakeover(ctx, sock, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { return a, nil })
	if !taken || err != nil || !a.started {
		t.Fatalf("taken %v, err %v, started %v", taken, err, a.started)
	}
}

func TestOnlyAKernelWithoutThePeerHandleFallsBackToTheNumber(t *testing.T) {
	t.Parallel()
	if fd, err := pidfdOrFallback(9, nil); fd != 9 || err != nil {
		t.Fatalf("a handle: %d, %v", fd, err)
	}
	if fd, err := pidfdOrFallback(0, unix.ENOPROTOOPT); fd != -1 || err != nil {
		t.Fatalf("a kernel without the option: %d, %v", fd, err)
	}
	if fd, err := pidfdOrFallback(0, unix.EPERM); fd != -1 || err == nil {
		t.Fatalf("a failure that is no missing option: %d, %v", fd, err)
	}
}

func TestATemporaryAcceptErrorIsRetriedAndAnyOtherClosesTheListenerSoAConnectIsRefused(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		err     error
		serving bool
	}{{"too many files", unix.EMFILE, true}, {"an aborted connection", unix.ECONNABORTED, true}, {"a bad descriptor", unix.EBADF, false}} {
		sock := filepath.Join(privateDir(t), "g.sock")
		ln, err := listenTakeover(sock)
		if err != nil {
			t.Fatal(err)
		}
		fail := true
		logged := make(chan struct{}, 1)
		s := &GroupServer{Hello: NewGroupHello(), acceptPause: func(context.Context, int) bool { return true },
			accept: func(l *net.UnixListener) (*net.UnixConn, error) {
				if fail {
					fail = false
					return nil, c.err
				}
				return l.AcceptUnix()
			},
			Logf: func(string, ...any) {
				select {
				case logged <- struct{}{}:
				default:
				}
			}}
		var openAtFatal bool
		s.OnFatal = func() {
			if cc, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: sock, Net: "unixpacket"}); err == nil {
				openAtFatal = true
				_ = cc.Close()
			}
		}
		ended := make(chan error, 1)
		go func() { ended <- s.Serve(t.Context(), ln) }()
		if !c.serving {
			if err := <-ended; !errors.Is(err, c.err) {
				t.Fatalf("%s: Serve returned %v", c.name, err)
			}
			<-logged
			if !openAtFatal {
				t.Fatalf("%s: the listener was closed before OnFatal ran", c.name)
			}
			if _, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: sock, Net: "unixpacket"}); !errors.Is(err, unix.ECONNREFUSED) {
				t.Fatalf("%s: a connect after the failure gave %v, want a refusal", c.name, err)
			}
			continue
		}
		cc, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: sock, Net: "unixpacket"})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		_, _ = cc.Write([]byte("{}"))
		buf := make([]byte, 16)
		if n, _ := cc.Read(buf); string(buf[:n]) != "REFUSE" {
			t.Fatalf("%s: the server did not answer after the temporary error: %q", c.name, buf[:n])
		}
		_ = cc.Close()
		_ = ln.Close()
		<-ended
	}
}

func TestTheChartGraceCoversTheTerminationGrace(t *testing.T) {
	t.Parallel()
	b, err := os.ReadFile("../../../charts/motte-vfsd/templates/driver.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`terminationGracePeriodSeconds: (\d+)`).FindSubmatch(b)
	if m == nil {
		t.Fatal("the chart sets no terminationGracePeriodSeconds")
	}
	if n, _ := strconv.Atoi(string(m[1])); time.Duration(n)*time.Second < TerminationGrace {
		t.Fatalf("the chart gives %ds, less than TerminationGrace %v", n, TerminationGrace)
	}
}

func TestTheChartNamesTheWireVersionOfThisBuild(t *testing.T) {
	t.Parallel()
	b, err := os.ReadFile("../../../charts/motte-vfsd/templates/driver.yaml")
	must(t, err)
	if want := fmt.Sprintf("motte.dev/takeover-wire: \"%d\"\n", groupVersion); !strings.Contains(string(b), want) {
		t.Fatalf("the chart does not label the plugin pod with %s", want)
	}
}

func TestABeforeGOFailureRollsBackAndTheOldProcessServesOn(t *testing.T) {
	t.Parallel()
	for _, fail := range []bool{true, false} {
		g := &fakeGroup{n: 1}
		sock := filepath.Join(privateDir(t), "g.sock")
		ln, err := listenTakeover(sock)
		must(t, err)
		defer ln.Close()
		before := 0
		s := &GroupServer{Hello: NewGroupHello(), Export: func(context.Context, bool) (GroupExport, error) { return g, nil },
			BeforeGO: func() error {
				before++
				if fail {
					return errors.New("disk full")
				}
				return nil
			}}
		ended := make(chan bool, 1)
		go func() {
			c, err := ln.AcceptUnix()
			if err != nil {
				ended <- false
				return
			}
			defer c.Close()
			ended <- s.once(t.Context(), c)
		}()
		taken, _ := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), adoptNothing)
		oldEnded := <-ended
		if _, rb, done := g.counts(); before != 1 || taken == fail || oldEnded == fail || (rb == 1) != fail || (done == 1) == fail {
			t.Fatalf("fail=%v before=%d rollbacks=%d dones=%d taken=%v oldEnded=%v", fail, before, rb, done, taken, oldEnded)
		}
	}
}

// Catches a warning for each probe, and a real refusal that is lost with them.
func TestAGroupServerWarnsForARefusalButNotForAProbe(t *testing.T) {
	t.Parallel()
	sock := filepath.Join(privateDir(t), "g.sock")
	ln, err := listenTakeover(sock)
	must(t, err)
	warned, debugged := make(chan string, 8), make(chan string, 8)
	to := func(c chan string) func(string, ...any) {
		return func(f string, args ...any) { c <- fmt.Sprintf(f, args...) }
	}
	s := &GroupServer{Hello: NewGroupHello(), Logf: to(warned), Debugf: to(debugged)}
	ended := make(chan error, 1)
	go func() { ended <- s.Serve(t.Context(), ln) }()
	for range 3 {
		if _, ok, err := ProbeTakeover(t.Context(), sock); !ok || err != nil {
			t.Fatalf("the probe got no refusal: %v", err)
		}
	}
	// The version 101 is that of the releases that do not know that a pod serves a node once.
	old := NewGroupHello()
	old.Version = 101
	for _, h := range []Hello{NewHello(), {Version: -1, Listener: true}, old} {
		if _, err := RequestGroupTakeover(t.Context(), sock, h, adoptNothing); !errors.Is(err, ErrTakeoverRefused) {
			t.Fatalf("the hello %+v got %v", h, err)
		}
	}
	must(t, ln.Close())
	<-ended
	if len(debugged) != 1 || len(warned) != 3 || !strings.Contains(<-warned, "refused: hello") {
		t.Fatalf("%d debug lines and %d more warnings, want one line for the first probe and one warning for each refusal", len(debugged), len(warned))
	}
}
