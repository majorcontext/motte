package fskit_test

import (
	"context"
	"encoding/json"
	"runtime"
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

func passes(cl *client, n int) []uint64 {
	cl.t.Helper()
	var hs []uint64
	for range n {
		h := lookup(cl, 2, "d")
		cl.ok(fskitwire.Request{Op: fskitwire.OpReadDir, Node: h, Budget: 1}, nil)
		hs = append(hs, h)
	}
	return hs
}

func resume(cl *client, h uint64) any {
	return cl.call(fskitwire.Request{Op: fskitwire.OpReadDir, Node: h, Cookie: 1, Verifier: 1, Budget: 1}, nil).hdr["err"]
}

// The server keeps 64 listings and drops the oldest first. A cache that is unbounded keeps the first one.
func TestListingCacheKeepsSixtyFour(t *testing.T) {
	t.Parallel()
	cl := newClient(t, startDaemon(t, nil).dial())
	cl.hello()
	hs := passes(cl, 65)
	if got := resume(cl, hs[0]); got != "EBADCOOKIE" {
		t.Fatalf("the oldest of 65 listings answers %v, want EBADCOOKIE", got)
	}
	if got := resume(cl, hs[1]); got != nil {
		t.Fatalf("the second listing answers %v, want it kept", got)
	}
}

// Forget of a directory drops its listing. A cache that keeps it evicts the oldest live listing too early.
func TestForgetDropsItsListing(t *testing.T) {
	t.Parallel()
	cl := newClient(t, startDaemon(t, nil).dial())
	cl.hello()
	hs := passes(cl, 64)
	cl.ok(fskitwire.Request{Op: fskitwire.OpForget, Node: hs[63]}, nil)
	passes(cl, 1)
	if got := resume(cl, hs[0]); got != nil {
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
