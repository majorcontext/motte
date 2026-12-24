//go:build linux

package repos_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/attach"
	"go.majorcontext.com/motte/internal/vfs/repos"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// next is the file system of the process that takes over from h, which then ends.
func (h *harness) next(state []byte) {
	h.t.Helper()
	f, raw, err := repos.Restore(h.t.Context(), h.cfg, state)
	if err != nil {
		h.t.Fatal(err)
	}
	h.fs.Close()
	h.fs, h.raw = f, raw
}

func (h *harness) export() []byte {
	h.t.Helper()
	state, err := h.fs.Export(h.t.Context(), h.raw)
	if err != nil {
		h.t.Fatal(err)
	}
	return state
}

func (h *harness) open(id uint64) uint64 {
	h.t.Helper()
	var o fuse.OpenOut
	if st := h.raw.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: id}}, &o); st != 0 {
		h.t.Fatalf("open: %v", st)
	}
	return o.Fh
}

func (h *harness) read(id, fh uint64) (string, syscall.Errno) {
	buf := make([]byte, 64)
	res, st := h.raw.Read(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: id}, Fh: fh, Size: 64}, buf)
	if st != 0 {
		return "", syscall.Errno(st)
	}
	b, st := res.Bytes(buf)
	res.Done()
	return string(b), syscall.Errno(st)
}

// list reads the directory from off with the handle fh, a few entries for each call, and stops after stop calls.
func (h *harness) list(id, fh, off uint64, stop int) (names []string, next uint64) {
	h.t.Helper()
	for range stop {
		buf := make([]byte, 100)
		l := fuse.NewDirEntryList(buf, off)
		if st := h.raw.ReadDir(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: id}, Fh: fh, Offset: off}, l); st != 0 {
			h.t.Fatalf("readdir at %d: %v", off, st)
		}
		if l.Offset == off {
			return names, off
		}
		off = l.Offset
		for _, w := range bytes.FieldsFunc(buf, func(r rune) bool { return r < ' ' || r > '~' }) {
			if bytes.HasPrefix(w, []byte("file-")) {
				names = append(names, string(w[:7]))
			}
		}
	}
	return names, off
}

func movable(t *testing.T) *harness {
	leaves := map[string]string{"README": "hello", "d/deep/x": "X"}
	for i := range 20 {
		leaves[fmt.Sprintf("many/file-%02d", i)] = "m"
	}
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": leaves, "acme/gadgets": {"a": "A"}, "beta/late": {"b": "B"}})
	h.raw = h.fs.Raw()
	for _, n := range []string{"acme/widgets", "acme/gadgets", "beta/late"} {
		h.ready(n)
	}
	h.att.Set("acme/secret", attach.Response{Status: attach.Denied})
	return h
}

func TestAMovedFileSystemKeepsEveryNodeHandleAndAnswerAndAttachesOnlyNewNames(t *testing.T) {
	t.Parallel()
	h := movable(t)
	acme := h.wantLookup(1, "acme", 0)
	widgets, gadgets := h.wantLookup(acme, "widgets", 0), h.wantLookup(acme, "gadgets", 0)
	h.wantLookup(acme, "secret", syscall.EACCES)
	h.wantLookup(acme, "gone", syscall.ENOENT)
	readme, many := h.wantLookup(widgets, "README", 0), h.wantLookup(widgets, "many", 0)
	deep := h.wantLookup(h.wantLookup(widgets, "d", 0), "deep", 0)
	x, a := h.wantLookup(deep, "x", 0), h.wantLookup(gadgets, "a", 0)
	fh := h.open(readme)
	var dir fuse.OpenOut
	if st := h.raw.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: many}}, &dir); st != 0 {
		t.Fatal(st)
	}
	names, off := h.list(many, dir.Fh, 0, 2)
	_, _, before := h.lookup(deep, "x")

	for range 3 {
		h.next(h.export())
	}
	if n := h.opened["acme/widgets"]; n != 1 {
		t.Fatalf("three takeovers without a request opened the repository %d times, want once at the first attach", n)
	}
	if got, errno := h.read(readme, fh); got != "hello" || errno != 0 {
		t.Fatalf("a read through the held descriptor = %q, %v", got, errno)
	}
	rest, _ := h.list(many, dir.Fh, off, 100)
	if names = append(names, rest...); len(names) != 20 || !slices.IsSorted(names) || len(slices.Compact(names)) != 20 {
		t.Fatalf("a listing across the takeovers gave %v, want each of 20 names once", names)
	}
	if id, _, after := h.lookup(deep, "x"); id != x || after.Ino != before.Ino {
		t.Fatalf("d/deep/x is the node %d with the inode %d, want %d and %d", id, after.Ino, x, before.Ino)
	}
	for name, want := range map[string]uint64{"widgets": widgets, "gadgets": gadgets} {
		if id := h.wantLookup(acme, name, 0); id != want {
			t.Fatalf("%s is the node %d, want %d", name, id, want)
		}
	}
	if got, errno := h.read(a, h.open(a)); got != "A" || errno != 0 {
		t.Fatalf("a held node of the second repository = %q, %v", got, errno)
	}
	h.wantLookup(acme, "secret", syscall.EACCES)
	h.wantLookup(acme, "gone", syscall.ENOENT)
	late := h.wantLookup(h.wantLookup(1, "beta", 0), "late", 0)
	h.wantLookup(late, "b", 0)
	for _, n := range []string{"acme/widgets", "acme/gadgets", "acme/secret", "acme/gone", "beta/late"} {
		if c := h.att.Calls(n); c != 1 {
			t.Errorf("the control plane was asked %d times for %s, want once", c, n)
		}
	}
	h.raw.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: readme}, Fh: fh})
	h.next(h.export())
	if h.open(readme) == fh {
		t.Error("a new handle has the number of an earlier one")
	}
}

func TestTheStateOfAMoveHoldsNoGrant(t *testing.T) {
	t.Parallel()
	h := movable(t)
	h.wantLookup(h.wantLookup(1, "acme", 0), "widgets", 0)
	state := h.export()
	for _, part := range strings.Split(h.grantFor("acme/widgets"), ".") {
		if bytes.Contains(state, []byte(part)) {
			t.Fatalf("the state holds the part %q of the attach grant", part)
		}
	}
}

func TestARepositoryThatCannotOpenAfterAMoveAnswersEIOAloneAndRecovers(t *testing.T) {
	t.Parallel()
	h := movable(t)
	acme := h.wantLookup(1, "acme", 0)
	readme := h.wantLookup(h.wantLookup(acme, "widgets", 0), "README", 0)
	a := h.wantLookup(h.wantLookup(acme, "gadgets", 0), "a", 0)
	fh, afh := h.open(readme), h.open(a)
	h.storeAway.Store(true)
	h.next(h.export())
	if _, errno := h.read(readme, fh); errno != syscall.EIO {
		t.Fatalf("a read while the store is away answers %v, want EIO", errno)
	}
	h.wantLookup(acme, "widgets", syscall.EIO)
	if got, errno := h.read(a, afh); got != "A" || errno != 0 {
		t.Fatalf("the other repository answers %q, %v", got, errno)
	}
	h.next(h.export())
	h.storeAway.Store(false)
	h.refuseOpen.Store(true)
	if _, errno := h.read(readme, fh); errno != syscall.EACCES {
		t.Fatalf("a read that the store refuses answers %v, want EACCES", errno)
	}
	h.refuseOpen.Store(false)
	if got, errno := h.read(readme, fh); got != "hello" || errno != 0 {
		t.Fatalf("a read after the store came back = %q, %v", got, errno)
	}
	if c := h.att.Calls("acme/widgets"); c != 1 {
		t.Fatalf("the control plane was asked %d times, want once", c)
	}
}

func TestAPendingAttachPausesForAMoveAndGoesOnAfterARollback(t *testing.T) {
	t.Parallel()
	h := movable(t)
	h.att.Set("acme/widgets", attach.Response{Status: attach.Pending, RetryAfterMS: 5000})
	acme := h.wantLookup(1, "acme", 0)
	trap := h.clk.Trap().NewTimer()
	defer trap.Close()
	out := make(chan syscall.Errno, 1)
	go func() {
		_, errno, _ := h.lookup(acme, "widgets")
		out <- errno
	}()
	for range 2 {
		trap.MustWait(t.Context()).MustRelease(t.Context())
	}
	trap.Close()
	if err := h.fs.Settle(t.Context()); err != nil {
		t.Fatalf("a pending attach kept the takeover waiting: %v", err)
	}
	h.export()
	if errno := <-out; errno != syscall.EAGAIN {
		t.Fatalf("the waiting lookup answers %v during the move, want EAGAIN", errno)
	}
	h.ready("acme/widgets")
	h.clk.Advance(5 * time.Second).MustWait(t.Context())
	if c := h.att.Calls("acme/widgets"); c != 1 {
		t.Fatalf("the control plane was asked %d times while the move held the file system, want once", c)
	}
	h.fs.Rollback()
	h.wantLookup(acme, "widgets", 0)
	if c := h.att.Calls("acme/widgets"); c != 2 {
		t.Fatalf("the control plane was asked %d times, want 2: the attach goes on after a rollback", c)
	}
}

func TestAMoveWaitsForAnAttachCallAndCarriesItsAnswer(t *testing.T) {
	t.Parallel()
	h := movable(t)
	entered, release := make(chan struct{}), make(chan struct{})
	h.att.Delay = func(context.Context, string) error {
		close(entered)
		<-release
		return nil
	}
	acme := h.wantLookup(1, "acme", 0)
	cancel := make(chan struct{})
	out := make(chan fuse.Status, 1)
	go func() {
		var e fuse.EntryOut
		out <- h.raw.Lookup(cancel, &fuse.InHeader{NodeId: acme}, "widgets", &e)
	}()
	<-entered
	close(cancel)
	if st := <-out; syscall.Errno(st) != syscall.EINTR {
		t.Fatalf("an interrupted lookup answers %v, want EINTR", st)
	}
	ended, end := context.WithCancel(t.Context())
	end()
	if _, err := h.fs.Export(ended, h.raw); !errors.Is(err, context.Canceled) {
		t.Fatalf("an export during a call returned %v, want the end of its context", err)
	}
	h.fs.Rollback()
	got := make(chan []byte, 1)
	go func() {
		state, _ := h.fs.Export(t.Context(), h.raw)
		got <- state
	}()
	close(release)
	h.next(<-got)
	h.wantLookup(acme, "widgets", 0)
	if c := h.att.Calls("acme/widgets"); c != 1 {
		t.Fatalf("the control plane was asked %d times, want once: the answer of the call moved", c)
	}
}

func TestAParentTreeThatCannotBeReadAfterAMoveIsNoStaleHandle(t *testing.T) {
	t.Parallel()
	h := movable(t)
	acme := h.wantLookup(1, "acme", 0)
	deep := h.wantLookup(h.wantLookup(h.wantLookup(acme, "widgets", 0), "d", 0), "deep", 0)
	x := h.wantLookup(deep, "x", 0)
	fh := h.open(x)
	h.next(h.export())
	h.wantLookup(acme, "widgets", 0)
	for want, err := range map[syscall.Errno]error{syscall.EACCES: store.ErrGrantRefused, syscall.EIO: errors.New("away")} {
		h.treeErr.Store(&err)
		if _, errno := h.read(x, fh); errno != want {
			t.Errorf("a read of the held file answers %v, want %v", errno, want)
		}
		if _, errno, _ := h.lookup(deep, "x"); errno != want {
			t.Errorf("a lookup in the held directory answers %v, want %v", errno, want)
		}
	}
	h.treeErr.Store(nil)
	if got, errno := h.read(x, fh); got != "X" || errno != 0 {
		t.Fatalf("a read of the held file after the store came back = %q, %v", got, errno)
	}
	h.wantLookup(deep, "x", 0)
}

func TestAnEndedContextStopsTheStateOfASettledFileSystemOnBothSides(t *testing.T) {
	t.Parallel()
	h := movable(t)
	h.wantLookup(h.wantLookup(1, "acme", 0), "widgets", 0)
	state := h.export()
	ended, end := context.WithCancel(t.Context())
	end()
	if _, err := h.fs.Export(ended, h.raw); !errors.Is(err, context.Canceled) {
		t.Errorf("an export after its deadline returned %v, want the end of its context", err)
	}
	f, _, err := repos.Restore(ended, h.cfg, state)
	if f.Close(); !errors.Is(err, context.Canceled) {
		t.Errorf("an adoption after its deadline returned %v, want the end of its context", err)
	}
}

func TestADamagedStateIsRefused(t *testing.T) {
	t.Parallel()
	h := movable(t)
	acme := h.wantLookup(1, "acme", 0)
	h.wantLookup(h.wantLookup(h.wantLookup(acme, "widgets", 0), "d", 0), "deep", 0)
	h.wantLookup(acme, "gadgets", 0)
	h.wantLookup(acme, "gone", syscall.ENOENT)
	state := h.export()
	sub := func(old, repl string) []byte {
		if len(old) != len(repl) || !bytes.Contains(state, []byte(old)) {
			t.Fatalf("the case %q does not fit the state", old)
		}
		return bytes.Replace(bytes.Clone(state), []byte(old), []byte(repl), 1)
	}
	for name, s := range map[string][]byte{
		"empty": nil, "cut": state[:len(state)-1], "trailing": append(bytes.Clone(state), 0),
		"no head": state[:1], "a gap in the numbers": sub(`"number":2`, `"number":3`), "number twice": sub(`"number":1`, `"number":2`), "number 0": sub(`"number":1`, `"number":0`),
		"name twice": sub(`"acme/widgets"`, `"acme/gadgets"`), "status": sub(`"ready"`, `"later"`), "owner": sub(`["acme"]`, `["a/me"]`),
	} {
		f, _, err := repos.Restore(h.t.Context(), h.cfg, s)
		if f.Close(); err == nil {
			t.Errorf("%s: the state was accepted", name)
		}
	}
}
