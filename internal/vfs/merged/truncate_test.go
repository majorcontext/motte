package merged_test

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func once(d *upperstore.FakeDisk, point string, f func()) {
	var done atomic.Bool
	d.Hook(func(name string) {
		if name == point && done.CompareAndSwap(false, true) {
			f()
		}
	})
}

func (x *fx) expect(h func() merged.Handle, want, step string) {
	x.t.Helper()
	if got := x.read(h()); got != want {
		x.t.Fatalf("%s: %q, want %q", step, got, want)
	}
}

// A swap that installs the compacted file with the later extents only reads ABCZ.
func TestTruncateAboveTheCutoffHolds(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		point string
		ops   func(x *fx, h merged.Handle)
	}{
		{"cut then write after the capture", upperstore.PointAfterCapture, func(x *fx, h merged.Handle) { x.size(h, 1); x.write(h, 3, "Z") }},
		{"extend, cut, write", upperstore.PointAfterCapture, func(x *fx, h merged.Handle) { x.size(h, 8); x.size(h, 1); x.write(h, 3, "Z") }},
		{"cut and write while the files are written", upperstore.PointBeforeVersionFsync, func(x *fx, h merged.Handle) { x.size(h, 1); x.write(h, 3, "Z") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			x := newFx(t, nil)
			n := x.create("n", "ABCD")
			once(x.disk, c.point, func() { c.ops(x, n.Handle) })
			ok(t, x.fs.Checkpoint())
			get := func() merged.Handle { return x.walk("n").Handle }
			for i, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed, upperstore.DropUnflushed} {
				x.expect(get, "A\x00\x00Z", fmt.Sprint("step ", i))
				ok(t, x.fs.Sync(t.Context()))
				x.crash(mode, 1)
				if i == 1 {
					x.create("y", "1")
					ok(t, x.fs.Checkpoint())
				}
			}
			x.expect(get, "A\x00\x00Z", "after the last restart")
		})
	}
}

func TestFloorSurvivesASecondCheckpoint(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"n": "ABCD", "m": "ABCD"})
	n, m := x.walk("n"), x.walk("m")
	x.size(n.Handle, 1)
	x.size(n.Handle, 4)
	x.write(n.Handle, 3, "Z")
	x.size(m.Handle, 1)
	x.size(m.Handle, 4)
	check := func(step string) {
		t.Helper()
		for name, want := range map[string]string{"n": "A\x00\x00Z", "m": "A\x00\x00\x00"} {
			if got := x.text(name); got != want {
				t.Fatalf("%s: %s reads %q, want %q", step, name, got, want)
			}
		}
	}
	check("before")
	ok(t, x.fs.Checkpoint())
	check("after the first checkpoint")
	x.crash(upperstore.DropUnflushed, 1)
	check("after a restart")
	x.create("k", "1")
	ok(t, x.fs.Checkpoint())
	check("after the second checkpoint")
	x.crash(upperstore.DropUnflushed, 2)
	check("after the second restart")
}

// A copy-up that runs at the first write, after the cuts, reads ABCZ. A crash after the copyup record leaves the
// node as it was, with the blob.
func TestTruncateOfAnOriginFileCopiesUpFirst(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"f": "ABCD"})
	f := x.walk("f")
	x.size(f.Handle, 1)
	x.size(f.Handle, 4)
	x.write(f.Handle, 3, "Z")
	ok(t, x.fs.Sync(t.Context()))
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		x.crash(mode, 1)
		if got := x.text("f"); got != "A\x00\x00Z" {
			t.Fatalf("mode %d: %q, want A\\0\\0Z", mode, got)
		}
	}
	y := newFx(t, map[string]string{"f": "ABCD"})
	h := y.walk("f").Handle
	ok(t, y.fs.Sync(t.Context()))
	var appended atomic.Int32
	y.disk.Hook(func(name string) {
		if name == upperstore.PointAfterAppend && appended.Add(1) == 2 {
			y.disk.Crash(upperstore.KeepAll, 1)
		}
	})
	one := int64(1)
	if _, err := y.fs.SetAttr(t.Context(), h, merged.SetAttr{Size: &one}); !errors.Is(err, upperstore.ErrCrashed) {
		t.Fatalf("the crash after the copyup record answered %v", err)
	}
	y.disk.Restart()
	y.open()
	if got := y.text("f"); got != "ABCD" {
		t.Fatalf("after a crash inside the first cut the file reads %q, want ABCD", got)
	}
	if d := y.dirty(); d != "" {
		t.Fatalf("dirty %q after a crash inside the first cut", d)
	}
}
