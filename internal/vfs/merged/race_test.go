package merged_test

import (
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// interleave runs fn once, at the first PointProbed after the call arms it.
func (x *fx) interleave(fn func()) {
	armed, fired := true, false
	x.hook = func(p merged.Point) {
		if p == merged.PointProbed && armed && !fired {
			fired = true
			fn()
		}
	}
	x.t.Cleanup(func() { x.hook = nil })
}

// A concurrent rename puts the non-empty base directory a at the name e between the checks of Rmdir and its
// removal. The call must see the directory that is there.
func TestRmdirChecksTheDirectoryItRemoves(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a/x": "X"})
	_, err := x.fs.Mkdir(t.Context(), merged.RootHandle, "e", 0o755)
	ok(t, err)
	x.interleave(func() {
		ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "a", merged.RootHandle, "e"))
	})
	if err := x.fs.Rmdir(t.Context(), merged.RootHandle, "e"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("Rmdir of the directory that now holds a/x answered %v, want ENOTEMPTY", err)
	}
	if got := x.text("e/x"); got != "X" {
		t.Fatalf("e/x reads %q", got)
	}
}

func TestReplacingRenameChecksTheDirectoryItReplaces(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a/x": "X"})
	for _, n := range []string{"e", "s"} {
		_, err := x.fs.Mkdir(t.Context(), merged.RootHandle, n, 0o755)
		ok(t, err)
	}
	x.interleave(func() {
		ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "a", merged.RootHandle, "e"))
	})
	if err := x.fs.Rename(t.Context(), merged.RootHandle, "s", merged.RootHandle, "e"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("a rename over the directory that now holds a/x answered %v, want ENOTEMPTY", err)
	}
	if got := x.text("e/x"); got != "X" {
		t.Fatalf("e/x reads %q", got)
	}
	if _, err := x.try("s"); err != nil {
		t.Fatalf("s is gone: %v", err)
	}
}

// Changes pairs the bytes it hashes with the token it returns.
func TestChangesPairsBytesAndTokenFromOneSequence(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "one"})
	a := x.walk("a").Handle
	x.write(a, 0, "two")
	x.hook = func(p merged.Point) {
		if p == merged.PointHashing {
			x.hook = nil
			x.write(a, 0, "XXX")
		}
	}
	es, tok, err := x.fs.Changes(t.Context())
	ok(t, err)
	if got, want := tok.String("b"), x.token(); got != want {
		t.Fatalf("the answer carries token %s while the view is at %s", got, want)
	}
	want := gitpack.Hash(gitpack.Blob, []byte("XXX")).String()
	if len(es) != 1 || es[0].NewSHA != want {
		t.Fatalf("changes %+v, want one entry with the hash of XXX", es)
	}
}

// A copy-up that fails leaves no promotion record behind.
func TestFailedCopyUpAppendsNothing(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"d/e/f": "FF"})
	f := x.walk("d/e/f").Handle
	tok, dirty := x.token(), x.dirty()
	x.disk.FailSyncDir("/u/data", syscall.ENOSPC)
	one := int64(1)
	for name, call := range map[string]func() error{
		"write":    func() error { _, err := x.fs.Write(t.Context(), f, 0, []byte("z")); return err },
		"truncate": func() error { _, err := x.fs.SetAttr(t.Context(), f, merged.SetAttr{Size: &one}); return err },
	} {
		if err := call(); !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("%s: answered %v, want ENOSPC", name, err)
		}
		if got := x.token(); got != tok {
			t.Fatalf("%s: token %s after a failed call, was %s", name, got, tok)
		}
		if got := x.dirty(); got != dirty {
			t.Fatalf("%s: dirty %q after a failed call, was %q", name, got, dirty)
		}
	}
	x.disk.FailSyncDir("/u/data", nil)
	x.write(f, 0, "z")
	if got := x.dirty(); got != "d/e/f:file" {
		t.Fatalf("dirty %q after the retry", got)
	}
}

func TestRenameOntoItselfIsANoOp(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"d/x": "X", "f": "F"})
	tok := x.token()
	for _, name := range []string{"d", "f"} {
		if err := x.fs.Rename(t.Context(), merged.RootHandle, name, merged.RootHandle, name); err != nil {
			t.Fatalf("rename %s onto itself answered %v", name, err)
		}
	}
	if err := x.fs.Rename(t.Context(), merged.RootHandle, "none", merged.RootHandle, "none"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("rename of a missing name onto itself answered %v, want ENOENT", err)
	}
	if got := x.token(); got != tok {
		t.Fatalf("token %s after no-op renames, was %s", got, tok)
	}
}

// A writer that lands in every optimistic pass cannot starve Changes: the last pass holds the writers off, and
// the answer pairs the bytes and the token of one sequence.
func TestChangesCompletesUnderAWriterThatNeverStops(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "one"})
	a := x.walk("a").Handle
	x.write(a, 0, "two")
	var last string
	var held, wrote chan struct{}
	var heldToken string
	passes := 0
	x.hook = func(p merged.Point) {
		switch p {
		case merged.PointHashing:
			passes++
			last = string(rune('a' + passes%26))
			x.write(a, 0, "w"+last+"w")
			last = "w" + last + "w"
		case merged.PointHeld:
			heldToken = x.tokenNoWait()
			held, wrote = make(chan struct{}), make(chan struct{})
			go func() {
				close(held)
				_, _ = x.fs.Write(t.Context(), a, 0, []byte("zzz"))
				close(wrote)
			}()
			<-held
		}
	}
	es, tok, err := x.fs.Changes(t.Context())
	ok(t, err)
	if tok.String("b") != heldToken {
		t.Fatalf("the answer carries token %s, want the %s at which the writers were held off", tok.String("b"), heldToken)
	}
	want := gitpack.Hash(gitpack.Blob, []byte(last)).String()
	if len(es) != 1 || es[0].NewSHA != want {
		t.Fatalf("changes %+v, want one entry that hashes %q", es, last)
	}
	<-wrote
	if got := x.text("a"); got != "zzz" {
		t.Fatalf("the held-off write did not land afterwards: %q", got)
	}
}

// A handle to a directory that was removed answers ENOENT for every name. The base tree must not show the
// entry that the removal whited out.
func TestRemovedDirectoryNeverShowsTheBaseAgain(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"d/x": "X"})
	d := x.walk("d").Handle
	ok(t, x.fs.Unlink(t.Context(), d, "x"))
	ok(t, x.fs.Rmdir(t.Context(), merged.RootHandle, "d"))
	for _, name := range []string{"x", "y"} {
		if e, err := x.fs.Lookup(t.Context(), d, name); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("lookup of %s through the removed directory answered %+v, %v, want ENOENT", name, e, err)
		}
	}
	if _, err := x.fs.Create(t.Context(), d, "z", 0o644); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("create in the removed directory answered %v, want ENOENT", err)
	}
}

// A lookup that probed the base child of d while another call unlinked it and removed d must not hand out a
// handle to the base child of the removed directory.
func TestLookupRacingTheRemovalOfItsParentAnswersENOENT(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"d/x": "X"})
	d := x.walk("d").Handle
	x.interleave(func() {
		ok(t, x.fs.Unlink(t.Context(), d, "x"))
		ok(t, x.fs.Rmdir(t.Context(), merged.RootHandle, "d"))
	})
	if e, err := x.fs.Lookup(t.Context(), d, "x"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("lookup racing the removal of d answered %+v, %v, want ENOENT", e, err)
	}
}

// A replacing rename lands between the read of an entry and the read of its attributes. The name existed
// throughout, so the lookup finds it.
func TestLookupRacingAReplacingRenameFindsTheName(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"c": "3"})
	for _, n := range []string{"f", "g"} {
		x.fs.Forget(x.create(n, "").Handle)
	}
	fired := false
	x.hook = func(p merged.Point) {
		if p == merged.PointRead && !fired {
			fired = true
			ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "g", merged.RootHandle, "f"))
		}
	}
	t.Cleanup(func() { x.hook = nil })
	if e, err := x.fs.Lookup(t.Context(), merged.RootHandle, "f"); err != nil {
		t.Fatalf("lookup of f, which existed throughout, answered %+v, %v", e, err)
	}
}

// A name that an upper entry or a whiteout hides needs no base tree below it: with every tree but the root
// unavailable, the upper file over a base directory is found and the whiteouted name answers ENOENT.
func TestUpperAnswersNeedNoBaseTree(t *testing.T) {
	t.Parallel()
	leaves := map[string]string{"a/x": "1", "b/y": "2", "c": "3"}
	x := newFx(t, leaves)
	for _, p := range []string{"a/x", "b/y"} {
		d, name := x.parent(p)
		ok(t, x.fs.Unlink(t.Context(), d, name))
	}
	for _, n := range []string{"a", "b"} {
		ok(t, x.fs.Rmdir(t.Context(), merged.RootHandle, n))
	}
	x.fs.Forget(x.create("a", "").Handle)
	x.base = coldBase(t, leaves)
	x.crash(upperstore.KeepAll, 0)
	if e, err := x.fs.Lookup(t.Context(), merged.RootHandle, "a"); err != nil || e.Kind != merged.KindFile {
		t.Fatalf("lookup of the upper file a over the base directory answered %+v, %v", e, err)
	}
	if e, err := x.fs.Lookup(t.Context(), merged.RootHandle, "b"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("lookup of the whiteouted b answered %+v, %v, want ENOENT", e, err)
	}
}

// A promoted directory is resolved from the entry of its parent: with every tree but the root unavailable, the
// lookup of d finds it.
func TestPromotedDirectoryNeedsNoOwnTree(t *testing.T) {
	t.Parallel()
	leaves := map[string]string{"d/x": "1"}
	x := newFx(t, leaves)
	mode := uint32(0o700)
	_, err := x.fs.SetAttr(t.Context(), x.walk("d").Handle, merged.SetAttr{Mode: &mode})
	ok(t, err)
	x.base = coldBase(t, leaves)
	x.crash(upperstore.KeepAll, 0)
	if e, err := x.fs.Lookup(t.Context(), merged.RootHandle, "d"); err != nil || e.Kind != merged.KindDir {
		t.Fatalf("lookup of the promoted directory d answered %+v, %v", e, err)
	}
}

// Renaming a name onto itself needs its source and no tree of the directory below it.
func TestRenameOntoItselfNeedsNoOwnTree(t *testing.T) {
	t.Parallel()
	leaves := map[string]string{"e/y": "2"}
	x := newFx(t, leaves)
	x.base = coldBase(t, leaves)
	x.crash(upperstore.KeepAll, 0)
	if err := x.fs.Rename(t.Context(), merged.RootHandle, "e", merged.RootHandle, "e"); err != nil {
		t.Fatalf("rename of e onto itself answered %v", err)
	}
	if err := x.fs.Rename(t.Context(), merged.RootHandle, "nope", merged.RootHandle, "nope"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("rename of a missing name onto itself answered %v, want ENOENT", err)
	}
}

// A replacing rename lands between the read of the entries of a directory and the read of their attributes. The
// listing is the directory as it was before the rename or as it is after it, and never lacks an entry that exists
// in both.
func TestListingRacingAReplacingRenameIsOneState(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"c": "3"})
	for _, n := range []string{"f", "g"} {
		x.fs.Forget(x.create(n, "").Handle)
	}
	fired := false
	x.hook = func(p merged.Point) {
		if p == merged.PointRead && !fired {
			fired = true
			ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "g", merged.RootHandle, "f"))
		}
	}
	t.Cleanup(func() { x.hook = nil })
	es, err := x.fs.ReadDir(t.Context(), merged.RootHandle)
	ok(t, err)
	var names []string
	for _, e := range es {
		names = append(names, e.Name)
	}
	slices.Sort(names)
	if got := strings.Join(names, " "); got != "c f g" && got != "c f" {
		t.Fatalf("the listing racing the rename is %q, want the state before (c f g) or after (c f)", got)
	}
}

// Renaming a lower symlink onto itself needs the name and nothing else: its target blob is not read.
func TestRenameOfASymlinkOntoItselfReadsNoTarget(t *testing.T) {
	t.Parallel()
	leaves := map[string]string{"l@": "target"}
	x := newFx(t, leaves)
	x.base = coldBase(t, leaves)
	x.crash(upperstore.KeepAll, 0)
	if err := x.fs.Rename(t.Context(), merged.RootHandle, "l", merged.RootHandle, "l"); err != nil {
		t.Fatalf("rename of the symlink l onto itself answered %v", err)
	}
}

// Renaming an upper directory onto itself needs its name only: the base directory that it stands for is not
// resolved, so an unavailable tree above that directory does not matter.
func TestRenameOfAMovedDirectoryOntoItselfResolvesNoOrigin(t *testing.T) {
	t.Parallel()
	leaves := map[string]string{"a/b/x": "1"}
	x := newFx(t, leaves)
	a := x.walk("a").Handle
	ok(t, x.fs.Rename(t.Context(), a, "b", merged.RootHandle, "moved"))
	x.base = coldBase(t, leaves)
	x.crash(upperstore.KeepAll, 0)
	if err := x.fs.Rename(t.Context(), merged.RootHandle, "moved", merged.RootHandle, "moved"); err != nil {
		t.Fatalf("rename of the moved directory onto itself answered %v", err)
	}
}

// An upper entry proves that its name exists: renaming it onto itself reads nothing of the base tree below its
// directory, so the unavailable tree of that directory does not matter.
func TestRenameOfAnUpperEntryOntoItselfReadsNoBase(t *testing.T) {
	t.Parallel()
	leaves := map[string]string{"d/x": "1"}
	x := newFx(t, leaves)
	x.fs.Forget(x.create("d/upper", "").Handle)
	x.base = coldBase(t, leaves)
	x.crash(upperstore.KeepAll, 0)
	d := x.walk("d").Handle
	if err := x.fs.Rename(t.Context(), d, "upper", d, "upper"); err != nil {
		t.Fatalf("rename of d/upper onto itself answered %v", err)
	}
}

// A promotion commits to the store and then records the unode of its directory. A listing that reads the
// sequence between the two must not pair the new sequence with the base entries: one sequence names one listing.
func TestOneSequenceNamesOneListing(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"d/keep": "k"})
	d := x.walk("d").Handle
	list := func() (uint64, string) {
		es, seq, err := x.fs.ReadDirSeq(t.Context(), d)
		ok(t, err)
		var names []string
		for _, e := range es {
			names = append(names, e.Name)
		}
		slices.Sort(names)
		return seq, strings.Join(names, ",")
	}
	type listed struct {
		seq uint64
		sig string
	}
	got, ready, resume := make(chan listed, 1), make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)
	x.hook = func(p merged.Point) {
		switch p {
		case merged.PointListing:
			if armed.CompareAndSwap(true, false) {
				close(ready)
				<-resume
			}
		case merged.PointPromoted:
			close(resume)
			for range 20000 {
				if len(got) > 0 {
					return
				}
				runtime.Gosched()
			}
		}
	}
	go func() { seq, sig := list(); got <- listed{seq, sig} }()
	<-ready
	_, err := x.fs.Create(t.Context(), d, "new", 0o644)
	ok(t, err)
	mid := <-got
	if seq, sig := list(); seq == mid.seq && sig != mid.sig {
		t.Fatalf("sequence %d answered %q during the promotion and %q after it", seq, mid.sig, sig)
	}
}

// A parent that a rename-out, a forget and an rmdir remove right after Parent captured it is still the parent that
// Parent reports: the node was in it when the call began.
func TestParentSurvivesItsRemovalDuringTheCall(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"k": "v"})
	p, err := x.fs.Mkdir(t.Context(), merged.RootHandle, "p", 0o755)
	ok(t, err)
	c, err := x.fs.Create(t.Context(), p.Handle, "c", 0o644)
	ok(t, err)
	var armed atomic.Bool
	armed.Store(true)
	moved := make(chan error, 1)
	x.hook = func(pt merged.Point) {
		if pt != merged.PointParent || !armed.CompareAndSwap(true, false) {
			return
		}
		go func() {
			err := x.fs.Rename(t.Context(), p.Handle, "c", merged.RootHandle, "c2")
			if err == nil {
				x.fs.Forget(p.Handle)
				err = x.fs.Rmdir(t.Context(), merged.RootHandle, "p")
			}
			moved <- err
		}()
		for range 20000 {
			if len(moved) > 0 {
				return
			}
			runtime.Gosched()
		}
	}
	id, err := x.fs.Parent(c.Handle)
	if err != nil || id == 0 {
		t.Fatalf("Parent answered %d, %v for a node whose parent was removed during the call", id, err)
	}
	ok(t, <-moved)
}
