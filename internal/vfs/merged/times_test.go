package merged_test

import (
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func (x *fx) attr(p string) merged.Attr {
	x.t.Helper()
	a, err := x.fs.GetAttr(x.t.Context(), x.walk(p).Handle)
	ok(x.t, err)
	return a
}

func (x *fx) tick() int64 {
	x.t.Helper()
	if d, ok := x.clk.Peek(); ok {
		x.clk.Advance(d).MustWait(x.t.Context())
	}
	x.clk.Advance(time.Hour).MustWait(x.t.Context())
	return x.clk.Now().UnixNano()
}

// A same-size edit must change the mtime and the ctime, or make and jj read the file as unchanged.
func TestTimesFollowTheClock(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "AAA", "b": "B"})
	base := x.attr("a")
	if base.Ctime != base.Mtime || base.Mtime == 0 {
		t.Fatalf("a base file has mtime %d and ctime %d, want one nonzero base time", base.Mtime, base.Ctime)
	}
	a := x.walk("a").Handle
	mode := uint32(0o755)
	mtime := base.Mtime
	steps := []struct {
		name  string
		do    func()
		path  string
		moves bool
	}{
		{"same-size write", func() { x.write(a, 0, "XXX") }, "a", true},
		{"chmod", func() { _, err := x.fs.SetAttr(t.Context(), a, merged.SetAttr{Mode: &mode}); ok(t, err) }, "a", false},
		{"truncate to the same size", func() { x.size(a, 3) }, "a", true},
		{"xattr", func() { ok(t, x.fs.SetXattr(t.Context(), a, "user.k", []byte("v"))) }, "a", false},
		{"rename", func() { ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "b", merged.RootHandle, "c")) }, "c", false},
		{"create", func() { x.create("n", "") }, "n", true},
	}
	for _, s := range steps {
		now := x.tick()
		s.do()
		got := x.attr(s.path)
		switch {
		case s.moves:
			mtime = now
		case s.path == "c":
			mtime = base.Mtime
		}
		if got.Mtime != mtime || got.Ctime != now {
			t.Fatalf("%s: mtime %d ctime %d, want %d and %d", s.name, got.Mtime, got.Ctime, mtime, now)
		}
	}
	now := x.tick()
	given := now - 5
	_, err := x.fs.SetAttr(t.Context(), a, merged.SetAttr{Mtime: &given})
	ok(t, err)
	if got := x.attr("a"); got.Mtime != given || got.Ctime != now {
		t.Fatalf("an explicit mtime: mtime %d ctime %d, want %d and %d", got.Mtime, got.Ctime, given, now)
	}
	want := map[string]merged.Attr{"a": x.attr("a"), "c": x.attr("c"), "n": x.attr("n")}
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		ok(t, x.fs.Sync(t.Context()))
		x.crash(mode, 1)
		ok(t, x.fs.Checkpoint())
		x.crash(mode, 1)
		for p, w := range want {
			if got := x.attr(p); got.Mtime != w.Mtime || got.Ctime != w.Ctime {
				t.Fatalf("mode %d: %s has mtime %d ctime %d after a restart, want %d and %d", mode, p, got.Mtime, got.Ctime, w.Mtime, w.Ctime)
			}
		}
	}
}

// A mtime of zero that the caller sets is the epoch, not the time of the base commit.
func TestAnExplicitEpochMtimeReadsBack(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "A"})
	zero := int64(0)
	_, err := x.fs.SetAttr(t.Context(), x.walk("a").Handle, merged.SetAttr{Mtime: &zero})
	ok(t, err)
	check := func(when string) {
		t.Helper()
		if got := x.attr("a"); got.Mtime != 0 || got.Ctime == 0 {
			t.Errorf("%s: mtime %d ctime %d, want mtime 0 and a ctime", when, got.Mtime, got.Ctime)
		}
	}
	check("live")
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		ok(t, x.fs.Sync(t.Context()))
		x.crash(mode, 1)
		check("after a restart")
		ok(t, x.fs.Checkpoint())
		x.crash(mode, 1)
		check("after a checkpoint")
	}
}
