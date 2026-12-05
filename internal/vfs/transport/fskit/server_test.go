package fskit_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
)

func lookup(cl *client, dir uint64, n string) uint64 {
	cl.t.Helper()
	return cl.ok(fskitwire.Request{Op: fskitwire.OpLookup, Dir: dir, Name: name(n)}, nil).node()
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	for !cond() {
		if ctx.Err() != nil {
			t.Fatal("the condition never held")
		}
		runtime.Gosched()
	}
}

// A server that runs one request at a time keeps the getattr behind a create that is stalled at a point of
// merged.FS, so it never answers it.
func TestAnswersComeInAnyOrder(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	armed := make(chan struct{}, 1)
	armed <- struct{}{}
	d := startDaemon(t, func(p merged.Point) {
		select {
		case <-armed:
			close(entered)
			<-release
		default:
		}
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	cl := newClient(t, d.dial())
	cl.hello()
	create := cl.start(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeFile, Name: name("n")}, nil)
	<-entered
	if r := cl.call(fskitwire.Request{Op: fskitwire.OpGetAttr, Node: 2, Want: []string{"type"}}, nil); r.hdr["err"] != nil {
		t.Fatalf("getattr answers %v", r.hdr)
	}
	close(release)
	if r := wait(t, create); r.hdr["err"] != nil {
		t.Fatalf("create answers %v", r.hdr)
	}
}

// A connection that ends drops its handles and no other connection's. A server that drops every handle of the
// table, or none, fails one of the two checks.
func TestConnectionEndDropsItsOwnHandles(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, nil)
	a, b := d.dial(), d.dial()
	ca, cb := newClient(t, a), newClient(t, b)
	ca.hello()
	cb.hello()
	lookup(ca, 2, "a")
	lookup(ca, 2, "b")
	h := lookup(cb, 2, "d")
	if d.fs.Handles() != 4 {
		t.Fatalf("the table holds %d handles, want the root and three", d.fs.Handles())
	}
	_ = a.Close()
	eventually(t, func() bool { return d.fs.Handles() == 2 })
	if r := cb.call(fskitwire.Request{Op: fskitwire.OpGetAttr, Node: h, Want: []string{"type"}}, nil); r.hdr["err"] != nil {
		t.Fatalf("the other connection lost its handle: %v", r.hdr)
	}
	if r := cb.call(fskitwire.Request{Op: fskitwire.OpGetAttr, Node: 3, Want: []string{"type"}}, nil); r.hdr["err"] != "ESTALE" {
		t.Fatalf("a connection used a handle of another: %v", r.hdr)
	}
}

func passes(cl *client, n int) ([]uint64, uint64) {
	cl.t.Helper()
	var hs []uint64
	var v float64
	for range n {
		h := lookup(cl, 2, "d")
		v = cl.ok(fskitwire.Request{Op: fskitwire.OpReadDir, Node: h, Budget: 1}, nil).hdr["verifier"].(float64)
		hs = append(hs, h)
	}
	return hs, uint64(v)
}

func resume(cl *client, h, verifier uint64) any {
	return cl.call(fskitwire.Request{Op: fskitwire.OpReadDir, Node: h, Cookie: 1, Verifier: verifier, Budget: 1}, nil).hdr["err"]
}

// The server keeps 64 listings and drops the oldest first. A cache that is unbounded keeps the first one.
func TestListingCacheKeepsSixtyFour(t *testing.T) {
	t.Parallel()
	cl := newClient(t, startDaemon(t, nil).dial())
	cl.hello()
	hs, v := passes(cl, 65)
	if got := resume(cl, hs[0], v); got != "EBADCOOKIE" {
		t.Fatalf("the oldest of 65 listings answers %v, want EBADCOOKIE", got)
	}
	if got := resume(cl, hs[1], v); got != nil {
		t.Fatalf("the second listing answers %v, want it kept", got)
	}
}

// Forget of a directory drops its listing. A cache that keeps it evicts the oldest live listing too early.
func TestForgetDropsItsListing(t *testing.T) {
	t.Parallel()
	cl := newClient(t, startDaemon(t, nil).dial())
	cl.hello()
	hs, v := passes(cl, 64)
	cl.ok(fskitwire.Request{Op: fskitwire.OpForget, Node: hs[63]}, nil)
	passes(cl, 1)
	if got := resume(cl, hs[0], v); got != nil {
		t.Fatalf("the oldest listing answers %v after a forget made room, want it kept", got)
	}
}

// The parent of a handle follows a rename and a remove. A server that keeps the parent of the lookup answers the
// old directory.
func TestParentFollowsRenameAndRemove(t *testing.T) {
	t.Parallel()
	cl := newClient(t, startDaemon(t, nil).dial())
	cl.hello()
	root := attrOf(cl.ok(fskitwire.Request{Op: fskitwire.OpActivate}, nil))["ino"]
	e := lookup(cl, 2, "e")
	eino := attrOf(cl.ok(fskitwire.Request{Op: fskitwire.OpGetAttr, Node: e, Want: []string{"ino"}}, nil))["ino"]
	y := lookup(cl, e, "y")
	parent := func() any {
		return attrOf(cl.ok(fskitwire.Request{Op: fskitwire.OpGetAttr, Node: y, Want: []string{"parent"}}, nil))["parent"]
	}
	if got := parent(); got != eino {
		t.Fatalf("parent of e/y is %v, want %v", got, eino)
	}
	cl.ok(fskitwire.Request{Op: fskitwire.OpRename, Dir: e, Name: name("y"), ToDir: 2, ToName: name("z")}, nil)
	if got := parent(); got != root {
		t.Fatalf("parent after the rename is %v, want the root %v", got, root)
	}
	cl.ok(fskitwire.Request{Op: fskitwire.OpRemove, Dir: 2, Name: name("z"), Type: fskitwire.TypeFile}, nil)
	if got := parent(); got != float64(0) {
		t.Fatalf("parent after the remove is %v, want 0", got)
	}
}

// A reply that nobody reads must not hold a lock that another connection needs. A server that wrote its reply
// under a lock of the directory state or of the handle table stalls the second connection.
func TestUnreadReplyDoesNotBlockAnotherConnection(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, nil)
	slow, fast := d.dial(), newClient(t, d.dial())
	fast.hello()
	send := func(req fskitwire.Request, body []byte) {
		t.Helper()
		h, _ := json.Marshal(req)
		if err := fskitwire.WriteFrame(slow, h, body); err != nil {
			t.Fatal(err)
		}
	}
	answer := func() {
		t.Helper()
		if _, _, err := fskitwire.ReadFrame(slow); err != nil {
			t.Fatal(err)
		}
	}
	send(fskitwire.Request{ID: 1, Op: fskitwire.OpHello, Proto: 1, API: "v2"}, nil)
	answer()
	send(fskitwire.Request{ID: 2, Op: fskitwire.OpLookup, Dir: 2, Name: name("a")}, nil)
	answer()
	send(fskitwire.Request{ID: 3, Op: fskitwire.OpWrite, Node: 3}, make([]byte, 4<<20))
	answer()
	send(fskitwire.Request{ID: 4, Op: fskitwire.OpRead, Node: 3, Length: 4 << 20}, nil)
	<-d.big
	n := fast.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeFile, Name: name("n")}, nil).node()
	fast.ok(fskitwire.Request{Op: fskitwire.OpReadDir, Node: 2, Budget: 100}, nil)
	fast.ok(fskitwire.Request{Op: fskitwire.OpForget, Node: n}, nil)
}

func page(cl *client, h, cookie, verifier uint64) reply {
	cl.t.Helper()
	return cl.call(fskitwire.Request{Op: fskitwire.OpReadDir, Node: h, Cookie: cookie, Verifier: verifier, Budget: 25}, nil)
}

func firstName(r reply) any {
	es, _ := r.hdr["entries"].([]any)
	if len(es) == 0 {
		return nil
	}
	n, _ := base64.StdEncoding.DecodeString(es[0].(map[string]any)["name"].(string))
	return string(n)
}

// Listings belong to the connection that made them. The root handle is the same for every connection, so a
// listing keyed by handle alone is replaced, and dropped, by another connection.
func TestListingBelongsToItsConnection(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, nil)
	a, b := newClient(t, d.dial()), newClient(t, d.dial())
	a.hello()
	b.hello()
	v := page(a, 2, 0, 0).hdr["verifier"].(float64)
	page(b, 2, 0, 0)
	_ = b.c.Close()
	eventually(t, func() bool { return d.srv.Live() == 1 })
	if r := page(a, 2, 1, uint64(v)); r.hdr["err"] != nil || firstName(r) != "b" {
		t.Fatalf("after the other connection ended, the listing answers %v %v, want its own entry b", r.hdr["err"], firstName(r))
	}
}

// The verifier and the entries of a pass come from one read. A pass whose verifier was taken before the read has
// the verifier of the pass before it, replaces that listing, and shifts its cookies.
func TestVerifierAndEntriesComeFromOneRead(t *testing.T) {
	t.Parallel()
	var armed atomic.Pointer[func()]
	d := startDaemon(t, func(p merged.Point) {
		if p != merged.PointRead {
			return
		}
		if f := armed.Swap(nil); f != nil {
			(*f)()
		}
	})
	a, b := newClient(t, d.dial()), newClient(t, d.dial())
	a.hello()
	b.hello()
	v := page(a, 2, 0, 0).hdr["verifier"].(float64)
	act := func() {
		b.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeFile, Name: name("0new")}, nil)
	}
	armed.Store(&act)
	second := page(a, 2, 0, 0)
	if second.hdr["verifier"] == v {
		t.Fatalf("a pass that read a changed directory answers the verifier %v of the pass before", v)
	}
	if r := page(a, 2, 1, uint64(v)); firstName(r) != "b" {
		t.Fatalf("the first listing continues with %v, want b", firstName(r))
	}
}

// A forget that overtakes a readdir leaves no listing behind: the readdir answers ESTALE.
func TestForgetOvertakingReadDirPublishesNothing(t *testing.T) {
	t.Parallel()
	var armed atomic.Pointer[func()]
	d := startDaemon(t, func(p merged.Point) {
		if p != merged.PointRead {
			return
		}
		if f := armed.Swap(nil); f != nil {
			(*f)()
		}
	})
	cl := newClient(t, d.dial())
	cl.hello()
	h := cl.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeDir, Name: name("nd")}, nil).node()
	act := func() { cl.ok(fskitwire.Request{Op: fskitwire.OpForget, Node: h}, nil) }
	armed.Store(&act)
	if got := page(cl, h, 0, 0).hdr["err"]; got != "ESTALE" {
		t.Fatalf("a readdir overtaken by forget answers %v, want ESTALE", got)
	}
}

// The parent of a handle is that of its node: another connection sees a rename, a rename onto the same name keeps
// it, and a detached handle stays detached when another name goes.
func TestParentIsThatOfTheNode(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, nil)
	a, b := newClient(t, d.dial()), newClient(t, d.dial())
	a.hello()
	b.hello()
	parent := func(cl *client, h uint64) any {
		return attrOf(cl.ok(fskitwire.Request{Op: fskitwire.OpGetAttr, Node: h, Want: []string{"parent"}}, nil))["parent"]
	}
	root := attrOf(a.ok(fskitwire.Request{Op: fskitwire.OpActivate}, nil))["ino"]
	by := lookup(b, lookup(b, 2, "e"), "y")
	a.ok(fskitwire.Request{Op: fskitwire.OpRename, Dir: lookup(a, 2, "e"), Name: name("y"), ToDir: 2, ToName: name("z")}, nil)
	if got := parent(b, by); got != root {
		t.Fatalf("another connection sees the parent %v after the rename, want the root %v", got, root)
	}
	hf := lookup(a, 2, "f")
	a.ok(fskitwire.Request{Op: fskitwire.OpRename, Dir: 2, Name: name("f"), ToDir: 2, ToName: name("f")}, nil)
	if got := parent(a, hf); got != root {
		t.Fatalf("a rename onto the same name leaves the parent %v, want the root %v", got, root)
	}
	hg := lookup(a, 2, "g")
	a.ok(fskitwire.Request{Op: fskitwire.OpRemove, Dir: 2, Name: name("g"), Type: fskitwire.TypeFile}, nil)
	a.ok(fskitwire.Request{Op: fskitwire.OpRemove, Dir: 2, Name: name("z"), Type: fskitwire.TypeFile}, nil)
	if got := parent(a, hg); got != float64(0) {
		t.Fatalf("a detached handle has the parent %v after another remove, want 0", got)
	}
}

// A continuation that a forget overtakes after its ownership check answers ESTALE, as a request after the forget
// does, and never EBADCOOKIE.
func TestForgetOvertakingAContinuationAnswersESTALE(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, nil)
	cl := newClient(t, d.dial())
	cl.hello()
	nd := cl.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeDir, Name: name("nd")}, nil).node()
	for _, n := range []string{"p", "q"} {
		cl.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: nd, Type: fskitwire.TypeFile, Name: name(n)}, nil)
	}
	for range 300 {
		h := lookup(cl, 2, "nd")
		first := page(cl, h, 0, 0)
		next := cl.start(fskitwire.Request{Op: fskitwire.OpReadDir, Node: h, Cookie: 1,
			Verifier: uint64(first.hdr["verifier"].(float64)), Budget: 25}, nil)
		gone := cl.start(fskitwire.Request{Op: fskitwire.OpForget, Node: h}, nil)
		if got := wait(t, next).hdr["err"]; got == "EBADCOOKIE" {
			t.Fatalf("a continuation that a forget overtook answers %v, want ESTALE", got)
		}
		wait(t, gone)
	}
}

// Close ends the requests of every connection. A request that waits for a slot of a full connection is never
// started, though a running request that returns frees the slot.
func TestCloseDoesNotStartRequestsThatWaitForASlot(t *testing.T) {
	t.Parallel()
	const slots = 32
	var reads atomic.Int32
	var armed atomic.Bool
	entered, release := make(chan struct{}, slots+1), make(chan struct{})
	d := startDaemon(t, func(p merged.Point) {
		if p == merged.PointRead && armed.Load() {
			reads.Add(1)
			entered <- struct{}{}
			<-release
		}
	})
	setup := newClient(t, d.dial())
	setup.hello()
	nd := setup.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeDir, Name: name("nd")}, nil).node()
	setup.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: nd, Type: fskitwire.TypeFile, Name: name("p")}, nil)
	cl := newClient(t, d.dial())
	cl.hello()
	nd = lookup(cl, 2, "nd")
	armed.Store(true)
	for range slots + 1 {
		cl.start(fskitwire.Request{Op: fskitwire.OpReadDir, Node: nd, Budget: 25}, nil)
	}
	for range slots {
		recv(t, entered)
	}
	closed := make(chan struct{})
	go func() { d.srv.Close(); close(closed) }()
	recv(t, cl.ended)
	close(release)
	recv(t, closed)
	if n := reads.Load(); n != slots {
		t.Fatalf("%d requests ran, want the %d that held a slot when Close began", n, slots)
	}
}

// A peer that dies while every slot of its connection is busy and a request waits for one still ends the connection
// at once: recovery does not wait for the store reads.
func TestPeerDeathWithAllSlotsBusyCountsAtOnce(t *testing.T) {
	t.Parallel()
	const slots = 32
	var armed atomic.Bool
	entered, release := make(chan struct{}, slots), make(chan struct{})
	d := startDaemon(t, func(p merged.Point) {
		if p == merged.PointRead && armed.Load() {
			entered <- struct{}{}
			<-release
		}
	})
	setup := newClient(t, d.dial())
	setup.hello()
	nd := setup.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeDir, Name: name("nd")}, nil).node()
	setup.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: nd, Type: fskitwire.TypeFile, Name: name("p")}, nil)
	cl := newClient(t, d.dial())
	cl.hello()
	nd = lookup(cl, 2, "nd")
	armed.Store(true)
	for range slots + 1 {
		cl.start(fskitwire.Request{Op: fskitwire.OpReadDir, Node: nd, Budget: 25}, nil)
	}
	for range slots {
		recv(t, entered)
	}
	before := d.srv.Ended()
	_ = cl.c.Close()
	eventually(t, func() bool { return d.srv.Ended() > before })
	close(release)
}
