//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
)

type fakeGroup struct {
	mu               sync.Mutex
	n                int
	exports          int
	meta             []byte
	rolledBack, done int
	opened           []*os.File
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
			f, _ := os.Open(os.DevNull)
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

func (g *fakeGroup) counts() (exports, rolledBack, done int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.exports, g.rolledBack, g.done
}

func groupServer(t *testing.T, g *fakeGroup) (string, chan bool) {
	t.Helper()
	sock := filepath.Join(privateDir(t), "g.sock")
	ln, err := listenTakeover(sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	s := &GroupServer{Hello: NewGroupHello(), Export: func(context.Context) (GroupExport, error) {
		g.mu.Lock()
		g.exports++
		g.mu.Unlock()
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
		"after READY": func(t *testing.T, c *net.UnixConn) {
			recvItems(t, c, 2)
			_, _ = c.Write([]byte("READY"))
		},
		"after GO": func(t *testing.T, c *net.UnixConn) {
			recvItems(t, c, 2)
			_, _ = c.Write([]byte("READY"))
			_, _ = readMsg(c)
		},
	}
	for name, script := range steps {
		t.Run(name, func(t *testing.T) {
			g := &fakeGroup{n: 2}
			sock := filepath.Join(privateDir(t), "g.sock")
			ln, err := listenTakeover(sock)
			must(t, err)
			defer ln.Close()
			rolled := make(chan struct{})
			s := &GroupServer{Hello: NewGroupHello(), Export: func(context.Context) (GroupExport, error) { return g, nil }}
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

func TestANewProcessThatSeesTheOldOneDieWhereGOShouldComeServes(t *testing.T) {
	t.Parallel()
	sock := filepath.Join(privateDir(t), "d.sock")
	ln, err := listenTakeover(sock)
	must(t, err)
	defer ln.Close()
	go func() {
		c, _ := ln.AcceptUnix()
		_, _ = readMsg(c)
		_, _ = c.Write([]byte("OK"))
		_ = sendHandoff(c, nil, []byte(`{"items":0,"meta":null}`))
		_, _ = readMsg(c)
		_ = c.Close()
	}()
	a := &fakeAdopted{}
	taken, err := RequestGroupTakeover(t.Context(), sock, NewGroupHello(), func(context.Context, []byte, []GroupItem) (Adopted, error) { return a, nil })
	if !taken || err != nil || !a.started {
		t.Fatalf("taken %v, err %v, started %v", taken, err, a.started)
	}
}

func TestAGroupTakeoverThatFailsOnEitherSideLeavesNoDescriptor(t *testing.T) {
	g := &fakeGroup{n: 20}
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
		f, _ := os.Open(os.DevNull)
		_ = sendHandoff(c, []int{int(f.Fd()), int(f.Fd())}, []byte("s"))
		_ = f.Close()
		_ = c.Close()
	}()
	before, err := os.ReadDir("/proc/self/fd")
	must(t, err)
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
	after, err := os.ReadDir("/proc/self/fd")
	must(t, err)
	if len(after) != len(before) {
		t.Fatalf("%d descriptors before, %d after", len(before), len(after))
	}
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
