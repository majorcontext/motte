package merged_test

import (
	"errors"
	"syscall"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// A handle that keeps the blob after a promotion reads A, and a resolution of the base path after the unlink
// finds the base file again.
func TestHandlesShareThePromotedNode(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "A", "r": "R"})
	h1, h2 := x.walk("a"), x.walk("a")
	ok(t, x.fs.Open(t.Context(), h1.Handle, 0))
	ok(t, x.fs.Open(t.Context(), h2.Handle, 0))
	if h1.Handle == h2.Handle {
		t.Fatal("two lookups gave one handle")
	}
	x.write(h1.Handle, 0, "B")
	if got := x.read(h2.Handle); got != "B" {
		t.Fatalf("the second handle reads %q after a write through the first, want B", got)
	}
	if a, _ := x.fs.GetAttr(t.Context(), h2.Handle); a.Unode == 0 {
		t.Fatal("the node of the second handle has no unode after the promotion")
	}
	old := x.walk("a").Unode
	ok(t, x.fs.Unlink(t.Context(), merged.RootHandle, "a"))
	fresh := x.create("a", "new")
	if got := x.read(h1.Handle); got != "B" {
		t.Fatalf("the open handle reads %q after the unlink and a create, want B", got)
	}
	if e := x.walk("a"); e.Unode == old || x.read(e.Handle) != "new" {
		t.Fatalf("a lookup of a returns unode %d (old %d) with %q", e.Unode, old, x.read(e.Handle))
	}
	r := x.walk("r")
	ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "r", merged.RootHandle, "s"))
	if got := x.read(r.Handle); got != "R" {
		t.Fatalf("the handle of a renamed file reads %q", got)
	}
	x.crash(upperstore.KeepAll, 0)
	if e := x.walk("a"); e.Unode != fresh.Unode || x.read(e.Handle) != "new" {
		t.Fatalf("after a restart a has unode %d and %q, want %d and new", e.Unode, x.read(e.Handle), fresh.Unode)
	}
}

func TestReclaimedFileKeepsItsBytes(t *testing.T) {
	t.Parallel()
	x := newFx(t, nil)
	e := x.create("f", "bytes")
	x.fs.Forget(e.Handle)
	for round := range 2 {
		again := x.walk("f")
		if got := x.read(again.Handle); got != "bytes" || again.Unode != e.Unode {
			t.Fatalf("round %d: %q with unode %d, want bytes with %d", round, got, again.Unode, e.Unode)
		}
		x.fs.Forget(again.Handle)
		ok(t, x.fs.Sync(t.Context()))
		x.crash(upperstore.DropUnflushed, 1)
	}
}

func TestRefusedCallsChangeNothing(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"big": "x", "f": "F", "d/k": "K"})
	long := string(make([]byte, 256))
	ctx := t.Context()
	f := x.walk("f")
	for name, call := range map[string]func() error{
		"link":            func() error { return x.fs.Link(ctx, f.Handle, merged.RootHandle, "g") },
		"long name":       func() error { _, err := x.fs.Create(ctx, merged.RootHandle, long, 0o644); return err },
		"exists":          func() error { _, err := x.fs.Create(ctx, merged.RootHandle, "f", 0o644); return err },
		"mkdir exists":    func() error { _, err := x.fs.Mkdir(ctx, merged.RootHandle, "d", 0o755); return err },
		"rmdir of a file": func() error { return x.fs.Rmdir(ctx, merged.RootHandle, "f") },
		"unlink of a dir": func() error { return x.fs.Unlink(ctx, merged.RootHandle, "d") },
		"rmdir not empty": func() error { return x.fs.Rmdir(ctx, merged.RootHandle, "d") },
		"missing":         func() error { return x.fs.Unlink(ctx, merged.RootHandle, "nothing") },
		"past the limit":  func() error { _, err := x.fs.Write(ctx, f.Handle, merged.MaxFileSize, []byte("z")); return err },
	} {
		before := x.token()
		err := call()
		if err == nil || x.token() != before {
			t.Errorf("%s: err %v, token %q then %q", name, err, before, x.token())
		}
	}
	if err := x.fs.Link(ctx, f.Handle, merged.RootHandle, "g"); !errors.Is(err, syscall.ENOTSUP) {
		t.Errorf("link answers %v, want ENOTSUP", err)
	}
	if got := x.text("f"); got != "F" {
		t.Errorf("f reads %q", got)
	}
}
