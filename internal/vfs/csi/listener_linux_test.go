//go:build linux && (amd64 || arm64)

package csi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/sockguard"
	"go.majorcontext.com/motte/internal/vfs/store"
	volattr "go.majorcontext.com/motte/volume"
)

type endpoints struct {
	p1, p2 *NodePlugin
	sock   string
	ctl    string
	forge  func(*takeoverPlan, *[]lower.GroupItem)
	// afterPark runs when the forged export has parked every endpoint, and stopServe ends the context of the group server.
	afterPark func()
	stopServe context.CancelFunc
	handoff   string
	served1   chan error
	mu        sync.Mutex
	onStep    func(string)
	ctx2      context.Context
	cancel2   context.CancelFunc
	cancel1   context.CancelFunc
	// held is whether the node cache was still locked when the old process ended its Serve.
	held atomic.Bool
}

func servePlugin(t *testing.T, p *NodePlugin, name, sock string) chan error {
	return servePluginCtx(t.Context(), t, p, name, sock, func() {})
}

func servePluginCtx(ctx context.Context, t *testing.T, p *NodePlugin, name, sock string, after func()) chan error {
	t.Helper()
	p.DriverName, p.SweepCache = name, func(string) {}
	done := make(chan error, 1)
	go func() { err := p.Serve(ctx, sock); after(); done <- err }()
	return done
}

func nameOn(ctx context.Context, conn *grpc.ClientConn) (string, error) {
	r, err := csi.NewIdentityClient(conn).GetPluginInfo(ctx, &csi.GetPluginInfoRequest{}, grpc.WaitForReady(true))
	if err != nil {
		return "", err
	}
	return r.Name, nil
}

func clientTo(t *testing.T, sock string, pre net.Conn) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///csi", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			if c := pre; c != nil {
				pre = nil
				return c, nil
			}
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		}))
	must(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func newEndpoints(t *testing.T) *endpoints { return newEndpointsSampling(t, false) }

// newEndpointsSampling, when sample is set, records in e.held whether the node cache was still locked when the old
// process ended its Serve. The sampler never touches t, and the test that asks for it waits for that Serve to return.
func newEndpointsSampling(t *testing.T, sample bool) *endpoints {
	t.Helper()
	e := &endpoints{}
	e.p1, _ = groupPlugin(t)
	e.p2, _ = groupPlugin(t)
	e.p2.StateDir = e.p1.StateDir
	must(t, publishVol(e.p1, "v1", "w1", filepath.Join(e.p1.StateDir, "t1"), "ws"))
	e.ctl = e.p1.vols["v1"].lay.host.Sock
	t.Cleanup(func() {
		thaw(e.p1)
		for _, p := range []*NodePlugin{e.p1, e.p2} {
			for _, v := range p.vols {
				if v.lay != nil {
					v.lay.host.Stop()
					v.lay.host.Close()
				}
			}
		}
	})
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	e.sock, e.handoff = filepath.Join(dir, "csi.sock"), filepath.Join(dir, "g.sock")
	var p1ctx context.Context
	p1ctx, e.cancel1 = context.WithCancel(t.Context())
	e.served1 = servePluginCtx(p1ctx, t, e.p1, "old", e.sock, func() {
		if sample {
			e.held.Store(lockHeldIn(e.p1.StateDir))
		}
	})
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
		t.Fatalf("the old process answers %q, %v", n, err)
	}
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: e.handoff, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	srv := e.p1.TakeoverServer(nil)
	export := srv.Export
	srv.Export = func(ctx context.Context, listeners bool) (lower.GroupExport, error) {
		x, err := export(ctx, listeners)
		e.mu.Lock()
		f := e.forge
		e.mu.Unlock()
		if err != nil || f == nil {
			return x, err
		}
		fx := newForged(x.(*groupExport), f)
		fx.after = e.afterPark
		return fx, nil
	}
	srv.OnStep = func(s string) {
		e.mu.Lock()
		f := e.onStep
		e.mu.Unlock()
		if f != nil {
			f(s)
		}
	}
	sctx, stopServe := context.WithCancel(t.Context())
	e.stopServe = stopServe
	go func() { _ = srv.Serve(sctx, ln) }()
	e.ctx2, e.cancel2 = context.WithCancel(t.Context())
	return e
}

func baseTreeOn(sock string) (string, error) {
	c, err := net.Dial("unix", sock)
	if err != nil {
		return "", err
	}
	return tokenOver(c), nil
}

func instanceOn(sock string) string {
	c, err := net.Dial("unix", sock)
	if err != nil {
		return ""
	}
	defer c.Close()
	if _, err := c.Write([]byte("{\"op\":\"whoami\"}\n")); err != nil {
		return ""
	}
	var a struct {
		Instance string `json:"instance"`
	}
	_ = json.NewDecoder(c).Decode(&a)
	return a.Instance
}

func tokenOver(c net.Conn) string {
	defer c.Close()
	if _, err := c.Write([]byte("{\"op\":\"token\"}\n")); err != nil {
		return ""
	}
	var a struct {
		BaseTree string `json:"base_tree"`
	}
	_ = json.NewDecoder(c).Decode(&a)
	return a.BaseTree
}

func (e *endpoints) step(f func(string)) {
	e.mu.Lock()
	e.onStep = f
	e.mu.Unlock()
}

func (l *parkListener) isParked() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.parked
}

func (p *NodePlugin) hasPassed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.passed != nil
}

func (e *endpoints) request(path string) (bool, error) { return e.requestAs(path, e.sock, nil) }

func (e *endpoints) requestAs(path, sock string, before func()) (bool, error) {
	inner := e.p2.NewRebuilder().(*planRebuilder)
	inner.bindOf = func(string, string) error { return nil }
	return e.p2.RequestTakeover(e.ctx2, path, sock, &rebuilt{Rebuilder: inner, before: before})
}

// forged is an export whose plan and items a test rewrites, so that the wire carries what a sender of another build
// could send.
type forged struct {
	*groupExport
	meta  []byte
	items []lower.GroupItem
	after func()
}

func (f *forged) Park(ctx context.Context) error {
	err := f.groupExport.Park(ctx)
	if f.after != nil {
		f.after()
	}
	return err
}

func newForged(x *groupExport, f func(*takeoverPlan, *[]lower.GroupItem)) *forged {
	var pl takeoverPlan
	_ = json.Unmarshal(x.Meta(), &pl)
	items := slices.Clone(x.Items())
	f(&pl, &items)
	meta, _ := json.Marshal(pl)
	return &forged{groupExport: x, meta: meta, items: items}
}

func (f *forged) Meta() []byte             { return f.meta }
func (f *forged) Items() []lower.GroupItem { return f.items }

func TestAConnectDuringTheParkIsAnsweredOnceByTheNewProcessAndAnOldConnectionReconnectsToIt(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	old := clientTo(t, e.sock, nil)
	if n, err := nameOn(t.Context(), old); n != "old" || err != nil {
		t.Fatalf("before the takeover: %q, %v", n, err)
	}
	queued := make(chan string, 1)
	var parked bool
	e.step(func(s string) {
		if s != "parked" {
			return
		}
		parked = e.p1.ln.isParked()
		c, err := net.Dial("unix", e.sock)
		must(t, err)
		go func() { n, _ := nameOn(t.Context(), clientTo(t, e.sock, c)); queued <- n }()
	})
	taken, err := e.request(e.handoff)
	if !taken || err != nil || !parked {
		t.Fatalf("taken %v, err %v, parked %v", taken, err, parked)
	}
	e.served1Ended(t)
	servePlugin(t, e.p2, "new", e.sock)
	nameOn(t.Context(), old)
	if n, err := nameOn(t.Context(), old); n != "new" || err != nil {
		t.Fatalf("the connection that the old process had accepted reached %q, %v", n, err)
	}
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "new" || err != nil {
		t.Fatalf("a new connection reached %q, %v", n, err)
	}
	if n := <-queued; n != "new" {
		t.Fatalf("the connect that waited in the backlog was answered by %q", n)
	}
}

func TestAControlConnectDuringTheParkIsAnsweredOnceByTheNewHostWithTheSameInstanceAndTheWorkspaceOfAPublish(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	bound := instanceOn(e.ctl)
	if len(bound) != 32 {
		t.Fatalf("the old host reports the instance %q", bound)
	}
	queued := make(chan string, 1)
	e.step(func(s string) {
		if s != "parked" {
			return
		}
		c, err := net.Dial("unix", e.ctl)
		must(t, err)
		go func() { queued <- tokenOver(c) }()
	})
	taken, err := e.request(e.handoff)
	if !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	if n := <-queued; n != "new" {
		t.Fatalf("the connect that waited in the backlog was answered by %q", n)
	}
	if n, err := baseTreeOn(e.ctl); n != "new" || err != nil {
		t.Fatalf("a new connection reached %q, %v", n, err)
	}
	if got := instanceOn(e.ctl); got != bound {
		t.Fatalf("a client that bound the instance %s reconnected to %q", bound, got)
	}
	if _, ok := e.p2.vols["v1"].lay.host.Srv.Workspace.(*servedWS); !ok {
		t.Fatalf("the adopted host serves %T, not the workspace that the attachment serves", e.p2.vols["v1"].lay.host.Srv.Workspace)
	}
}

func TestAControlPathReplacedAfterGOIsLeftAloneAndNothingServesThere(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	var stranger fileID
	taken, err := e.requestAs(e.handoff, e.sock, func() {
		tmp := e.ctl + ".new"
		l, err := net.Listen("unix", tmp)
		must(t, err)
		t.Cleanup(func() { _ = l.Close() })
		must(t, os.Rename(tmp, e.ctl))
		stranger, _ = idOf(e.ctl)
	})
	if !taken || err != nil {
		t.Fatalf("taken %v, err %v: the takeover committed at GO", taken, err)
	}
	if id, _ := idOf(e.ctl); id != stranger || stranger == (fileID{}) {
		t.Fatalf("the control path holds %v, not the file that replaced it (%v)", id, stranger)
	}
	h := e.p2.vols["v1"].lay.host
	if h.ID() != (ctlhost.FileID{}) || !h.Lost() {
		t.Fatal("the new host kept a listener for a path that another file holds")
	}
	must(t, unpublishVol(e.p2, "v1", filepath.Join(e.p1.StateDir, "t1")))
	if id, _ := idOf(e.ctl); id != stranger {
		t.Fatalf("the unpublish removed the file that replaced the control socket: %v, want %v", id, stranger)
	}
}

func TestABoundThatEndsAsTheLastEndpointParksWritesNoGOAndEveryEndpointServesAgain(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	e.forge = func(*takeoverPlan, *[]lower.GroupItem) {}
	e.afterPark = e.stopServe
	if taken, err := e.request(e.handoff); taken || err == nil {
		t.Fatalf("a takeover whose bound ended at the last park committed: %v, %v", taken, err)
	}
	<-e.p1.Transport.(*groupTransport).rolled
	if n, err := baseTreeOn(e.ctl); n != "treehex" || err != nil {
		t.Fatalf("the old control host answers %q, %v", n, err)
	}
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
		t.Fatalf("the old process answers %q, %v", n, err)
	}
}

func TestAParkThatRunsOutOfItsBoundAfterOneEndpointRollsBackEveryEndpoint(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	must(t, publishVol(e.p1, "v2", "w2", filepath.Join(e.p1.StateDir, "t2"), "ws"))
	ctl2 := e.p1.vols["v2"].lay.host.Sock
	x, err := e.p1.exportGroup(t.Context(), true)
	must(t, err)
	g := x.(*groupExport)
	ctx, cancel := context.WithCancel(t.Context())
	parked := g.eps[1].park
	g.eps[1].park = func(c context.Context) error { defer cancel(); return parked(c) }
	reached := false
	g.eps[2].park = func(context.Context) error { reached = true; return nil }
	if err := g.Park(ctx); err == nil || reached {
		t.Fatalf("a park that ran out of its bound returned %v and went on to the next endpoint: %v", err, reached)
	}
	g.Unpark()
	must(t, g.Rollback())
	for _, sock := range []string{e.ctl, ctl2} {
		if n, err := baseTreeOn(sock); n != "treehex" || err != nil {
			t.Fatalf("after the rollback %s answers %q, %v", sock, n, err)
		}
	}
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
		t.Fatalf("after the rollback csi.sock answers %q, %v", n, err)
	}
	t.Cleanup(func() { _ = unpublishVol(e.p1, "v2", filepath.Join(e.p1.StateDir, "t2")) })
}

func (e *endpoints) served1Ended(t *testing.T) {
	t.Helper()
	if err := <-e.served1; err != nil {
		t.Fatalf("the old process ended with %v", err)
	}
}

func closeRights(oob []byte) {
	msgs, _ := syscall.ParseSocketControlMessage(oob)
	for i := range msgs {
		fds, _ := syscall.ParseUnixRights(&msgs[i])
		for _, fd := range fds {
			_ = syscall.Close(fd)
		}
	}
}

// relay copies messages and descriptors and replaces the message drop, which makes the peer see a protocol error. It
// closes the descriptors that it received once they are forwarded.
func relay(from, to *net.UnixConn, drop string) {
	buf, oob := make([]byte, 1<<16), make([]byte, 1024)
	for {
		n, on, _, _, err := from.ReadMsgUnix(buf, oob)
		if err != nil {
			_ = to.Close()
			return
		}
		msg := buf[:n]
		if bytes.Equal(msg, []byte(drop)) {
			msg = []byte("BOGUS")
		}
		_, _, err = to.WriteMsgUnix(msg, oob[:on], nil)
		closeRights(oob[:on])
		if err != nil {
			_ = from.Close()
			return
		}
	}
}

// proxyDropping relays the handoff conversation and replaces the message drop. cut closes the connection to the old
// process, so that its next write fails.
func proxyDropping(t *testing.T, target, drop string) (path string, cut func()) {
	t.Helper()
	path = filepath.Join(filepath.Dir(target), "p.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	server := make(chan *net.UnixConn, 1)
	go func() {
		c, err := ln.AcceptUnix()
		if err != nil {
			return
		}
		defer c.Close()
		s, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: target, Net: "unixpacket"})
		if err != nil {
			return
		}
		defer s.Close()
		server <- s
		go relay(c, s, drop)
		relay(s, c, "")
	}()
	return path, func() { _ = (<-server).Close() }
}

func TestATakeoverThatFailsBeforeGOLeavesTheOldProcessAcceptingAndTheSocketInPlace(t *testing.T) {
	t.Parallel()
	cases := map[string]func(e *endpoints) string{
		"the adoption fails": func(e *endpoints) string {
			e.p2.Transport.(*groupTransport).adoptErr = context.DeadlineExceeded
			return e.handoff
		},
		"the new process gives up before READY": func(e *endpoints) string {
			e.p2.Transport.(*groupTransport).afterAdopt = e.cancel2
			return e.handoff
		},
		"READY is lost": func(e *endpoints) string { p, _ := proxyDropping(t, e.handoff, "READY"); return p },
		"GO cannot be written after the park": func(e *endpoints) string {
			p, cut := proxyDropping(t, e.handoff, "")
			e.step(func(s string) {
				if s == "parked" {
					cut()
				}
			})
			return p
		},
		"the old process serves no listener": func(e *endpoints) string {
			e.p1.mu.Lock()
			e.p1.ln = nil
			e.p1.mu.Unlock()
			return e.handoff
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEndpoints(t)
			if taken, err := e.request(setup(e)); taken || err == nil {
				t.Fatalf("a takeover that failed before GO: taken %v, err %v", taken, err)
			}
			if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
				t.Fatalf("after the rollback the socket is answered by %q, %v", n, err)
			}
			if n, err := baseTreeOn(e.ctl); n != "treehex" || err != nil {
				t.Fatalf("after the rollback the control socket is answered by %q, %v", n, err)
			}
			if e.p2.hasPassed() || e.p1.ln != nil && e.p1.ln.isParked() {
				t.Fatal("the rollback left a listener passed or parked")
			}
		})
	}
}

func TestAnOldProcessThatNeverReadSERVINGStaysParkedAndAnswersNothing(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	p, _ := proxyDropping(t, e.handoff, "SERVING")
	taken, err := e.request(p)
	if !taken || err != nil {
		t.Fatalf("taken %v, err %v: the new process committed at GO", taken, err)
	}
	e.served1Ended(t)
	servePlugin(t, e.p2, "new", e.sock)
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "new" || err != nil {
		t.Fatalf("after a lost SERVING the socket is answered by %q, %v", n, err)
	}
	if n, err := baseTreeOn(e.ctl); n != "new" || err != nil {
		t.Fatalf("after a lost SERVING the control socket is answered by %q, %v", n, err)
	}
}

func TestAPlanThatPassesAnUnfitListenerRefusesTheTakeoverBeforeREADYAndTheOldProcessServes(t *testing.T) {
	t.Parallel()
	replaced := func(e *endpoints, path string, regular bool) {
		tmp := path + ".new"
		if regular {
			must(t, os.WriteFile(tmp, nil, 0o600))
		} else {
			l, err := net.Listen("unix", tmp)
			must(t, err)
			t.Cleanup(func() { _ = l.Close() })
		}
		must(t, os.Rename(tmp, path))
	}
	rows := []struct {
		name             string
		csiGone, ctlGone bool
		forge            func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem)
	}{
		{name: "another csi path", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { pl.Listeners[0].Path = "/elsewhere.sock" }},
		{name: "another control path", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { pl.Listeners[1].Path = e.sock }},
		{name: "another item", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { pl.Listeners[1].Item = 1 }},
		{name: "a second csi entry", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { pl.Listeners[1].Kind = listenerCSI }},
		{name: "a control entry first", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) {
			pl.Listeners[0], pl.Listeners[1] = pl.Listeners[1], pl.Listeners[0]
			pl.Listeners[0].Item, pl.Listeners[1].Item = 2, 3
			(*it)[2], (*it)[3] = (*it)[3], (*it)[2]
		}},
		{name: "no listening socket", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) {
			f, err := os.Open(os.DevNull)
			must(t, err)
			t.Cleanup(func() { _ = f.Close() })
			(*it)[3] = lower.GroupItem{Files: []*os.File{f}}
		}},
		{name: "a control entry for no record", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { pl.Listeners[1].Volume = "zz" }},
		{name: "a control entry for a control record", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) {
			v := pl.Volumes[0]
			pl.Volumes = append(pl.Volumes, VolumeRecord{ID: "c1", Target: "/c1", Attrs: volattr.CtlAttributes("w1"), CtlDir: v.CtlDir})
			pl.Listeners[1].Volume = "c1"
		}},
		{name: "two control entries for one volume", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) {
			f, err := e.p1.vols["v1"].lay.host.Dup()
			must(t, err)
			t.Cleanup(func() { _ = f.Close() })
			pl.Listeners = append(pl.Listeners, pl.Listeners[1])
			pl.Listeners[2].Item = 4
			*it = append(*it, lower.GroupItem{Files: []*os.File{f}})
		}},
		{name: "a workspace record with no entry", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) {
			pl.Listeners, *it = pl.Listeners[:1], (*it)[:3]
		}},
		{name: "a receiver that asks and gets none", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) {
			pl.Listeners, *it = nil, (*it)[:2]
		}},
		{name: "a control entry with no instance", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { pl.Listeners[1].Instance = "" }},
		{name: "a control entry with another inode", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { pl.Listeners[1].Ino++ }},
		{name: "a csi entry that records no file", forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) {
			pl.Listeners[0].Dev, pl.Listeners[0].Ino = 0, 0
		}},
		{name: "another socket at the control path", ctlGone: true, forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { replaced(e, e.ctl, false) }},
		{name: "a regular file at the control path", ctlGone: true, forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { replaced(e, e.ctl, true) }},
		{name: "another socket at the csi path", csiGone: true, forge: func(e *endpoints, pl *takeoverPlan, it *[]lower.GroupItem) { replaced(e, e.sock, false) }},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			t.Parallel()
			e := newEndpoints(t)
			if r.forge != nil {
				e.forge = func(pl *takeoverPlan, it *[]lower.GroupItem) { r.forge(e, pl, it) }
			}
			if taken, err := e.requestAs(e.handoff, e.sock, nil); taken || err == nil {
				t.Fatalf("accepted: taken %v, err %v", taken, err)
			}
			<-e.p1.Transport.(*groupTransport).rolled
			if !r.ctlGone {
				if n, err := baseTreeOn(e.ctl); n != "treehex" || err != nil {
					t.Fatalf("the old control host answers %q, %v", n, err)
				}
			}
			if !r.csiGone {
				if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
					t.Fatalf("the old process answers %q, %v", n, err)
				}
			}
			if e.p2.hasPassed() {
				t.Fatal("a refused takeover left a passed listener")
			}
		})
	}
}

func TestAReceiverThatAskedForNoListenerRefusesAPlanThatHoldsOne(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	if _, _, _, err := p.takeEndpoints("", takeoverPlan{Listeners: []listenerEntry{{Kind: listenerCSI}}}, make([]lower.GroupItem, 1)); err == nil {
		t.Fatal("a receiver that asked for none accepted a listener")
	}
}

func TestARefusalAfterTheListenersWereAdoptedClosesTheDescriptorsItConverted(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	dir, err := os.MkdirTemp("", "pv")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cdir := filepath.Join(e.p1.StateDir, "ctl", strings.Repeat("b", 32))
	must(t, os.MkdirAll(cdir, 0o700))
	csock, lsock := filepath.Join(dir, "csi.sock"), filepath.Join(cdir, "ctl.sock")
	var files []*os.File
	idOfFile := func(path string) (*os.File, uint64, uint64) {
		l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		must(t, err)
		l.SetUnlinkOnClose(false)
		f, err := l.File()
		must(t, err)
		must(t, l.Close())
		files = append(files, f)
		id, err := idOf(path)
		must(t, err)
		return f, id.dev, id.ino
	}
	e.forge = func(pl *takeoverPlan, it *[]lower.GroupItem) {
		fc, cd, ci := idOfFile(csock)
		fl, ld, li := idOfFile(lsock)
		pl.Volumes[0].CtlDir = cdir
		pl.Listeners[0].Path, pl.Listeners[0].Dev, pl.Listeners[0].Ino = csock, cd, ci
		pl.Listeners[1].Path, pl.Listeners[1].Dev, pl.Listeners[1].Ino = lsock, ld, li
		pl.Listeners = append(pl.Listeners, pl.Listeners[1])
		pl.Listeners[2].Item = 4
		*it = append((*it)[:2], lower.GroupItem{Files: []*os.File{fc}}, lower.GroupItem{Files: []*os.File{fl}}, lower.GroupItem{Files: []*os.File{fl}})
	}
	if taken, err := e.requestAs(e.handoff, csock, nil); taken || err == nil {
		t.Fatalf("a duplicate control entry was accepted: %v, %v", taken, err)
	}
	<-e.p1.Transport.(*groupTransport).rolled
	for _, f := range files {
		_ = f.Close()
	}
	for _, path := range []string{csock, lsock} {
		if c, err := net.Dial("unix", path); err == nil {
			_ = c.Close()
			t.Fatalf("a listener at %s is still open after the refusal", path)
		}
	}
}

func TestANewProcessThatStartsWhileTheOldOneServesNeitherUnlinksNorRebindsTheSocket(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	if l, err := e.p2.listenEndpoint(e.sock); err == nil {
		_ = l.Close()
		t.Fatal("a process bound the socket that another process serves")
	}
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
		t.Fatalf("the old process lost its socket: %q, %v", n, err)
	}
}

func TestAStartThatFindsTheEndpointGuardHeldLeavesAStaleSocketAloneAndServesAfterTheRelease(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "csi.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	must(t, err)
	stale.SetUnlinkOnClose(false)
	must(t, stale.Close())
	guard, err := sockguard.Lock(sock)
	must(t, err)
	done := servePlugin(t, p, "old", sock)
	probe := make(chan string, 1)
	go func() { n, _ := nameOn(t.Context(), clientTo(t, sock, nil)); probe <- n }()
	select {
	case err := <-done:
		if !errors.Is(err, sockguard.ErrBusy) || !exists(sock) {
			t.Fatalf("Serve = %v, socket exists %v", err, exists(sock))
		}
	case n := <-probe:
		t.Fatalf("a start bound while the guard was held: %q", n)
	}
	must(t, guard.Close())
	servePlugin(t, p, "old", sock)
	if n := <-probe; n != "old" {
		t.Fatalf("after the release the socket is answered by %q", n)
	}
}

func TestAPassedListenerServesOnlyAtTheSocketThatTheTakeoverValidated(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	if taken, err := e.request(e.handoff); !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	if err := e.p2.Serve(t.Context(), filepath.Join(filepath.Dir(e.sock), "other.sock")); err == nil || !e.p2.hasPassed() {
		t.Fatalf("Serve at another path = %v, passed %v", err, e.p2.hasPassed())
	}
	e.served1Ended(t)
	servePlugin(t, e.p2, "new", e.sock)
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "new" || err != nil {
		t.Fatalf("%q, %v", n, err)
	}
}

func TestAnEndpointWithAFullBacklogIsNotUnlinkedByAColdStart(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "csi.sock")
	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	must(t, err)
	t.Cleanup(func() { _ = unix.Close(fd) })
	must(t, unix.Bind(fd, &unix.SockaddrUnix{Name: sock}))
	must(t, unix.Listen(fd, 0))
	for range 8 {
		c, err := net.Dial("unix", sock)
		if err != nil {
			break
		}
		t.Cleanup(func() { _ = c.Close() })
	}
	if err := p.Serve(t.Context(), sock); err == nil || !exists(sock) {
		t.Fatalf("Serve = %v, socket exists %v: a start unlinked an endpoint that it could not probe", err, exists(sock))
	}
}

func TestAShutdownRemovesTheSocketOnlyWhileItIsTheFileThatTheProcessBound(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "csi.sock")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p.DriverName, p.SweepCache = "old", func(string) {}
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, sock) }()
	if n, err := nameOn(ctx, clientTo(t, sock, nil)); n != "old" || err != nil {
		t.Fatalf("%q, %v", n, err)
	}
	must(t, os.Remove(sock))
	successor, err := net.Listen("unix", sock)
	must(t, err)
	t.Cleanup(func() { _ = successor.Close() })
	cancel()
	<-done
	if !exists(sock) {
		t.Fatal("the shutdown removed the socket of a successor")
	}
}

func TestAHandshakeThatNeverStartsIsClosedAtTheBoundSoItCannotHoldTheEndOfTheServer(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	p.connTimeout = 100 * time.Millisecond
	sock := filepath.Join(p.StateDir, "csi.sock")
	servePlugin(t, p, "old", sock)
	if n, err := nameOn(t.Context(), clientTo(t, sock, nil)); n != "old" || err != nil {
		t.Fatalf("%q, %v", n, err)
	}
	idle, err := net.Dial("unix", sock)
	must(t, err)
	t.Cleanup(func() { _ = idle.Close() })
	_, err = io.Copy(io.Discard, idle)
	if err != nil {
		t.Fatal(err)
	}
}

func TestAPassedListenerIsRefusedWhenAnotherFileHoldsTheSocketPath(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	if taken, err := e.request(e.handoff); !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	e.served1Ended(t)
	must(t, os.Remove(e.sock))
	stranger, err := net.Listen("unix", e.sock)
	must(t, err)
	t.Cleanup(func() { _ = stranger.Close() })
	if err := e.p2.Serve(t.Context(), e.sock); err == nil {
		t.Fatal("Serve took a passed listener for a path that another file holds")
	}
}

func TestTheEndpointIsLiveOnlyWhereAProcessAnswers(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "e.sock")
	if live, err := EndpointLive(path); live || err != nil {
		t.Fatalf("no socket: live %v, error %v", live, err)
	}
	ln, err := net.Listen("unix", path)
	must(t, err)
	if live, err := EndpointLive(path); !live || err != nil {
		t.Fatalf("a served socket: live %v, error %v", live, err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	must(t, ln.Close())
	if live, err := EndpointLive(path); live || err != nil {
		t.Fatalf("a stale socket: live %v, error %v", live, err)
	}
	file := filepath.Join(dir, "f")
	must(t, os.WriteFile(file, nil, 0o600))
	if _, err := EndpointLive(file); err == nil {
		t.Fatal("a file that is no socket answered no error")
	}
}

func TestEndingRunsOnceWhileThePluginStillHoldsTheCacheAndTheEndpoint(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	sock := filepath.Join(p.StateDir, "s.sock")
	runs, held, live := 0, false, false
	p.Ending = func() {
		runs++
		held, _ = store.NodeCacheHeld(filepath.Join(p.StateDir, "cache"))
		live, _ = EndpointLive(sock)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := servePluginCtx(ctx, t, p, "d", sock, func() {})
	conn := clientTo(t, sock, nil)
	if _, err := nameOn(ctx, conn); err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
	if runs != 1 || !held || !live {
		t.Fatalf("Ending ran %d times, with the cache held %v and the endpoint live %v", runs, held, live)
	}
}
