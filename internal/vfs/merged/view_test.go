package merged_test

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func (x *fx) changes() string {
	x.t.Helper()
	cs, _, err := x.fs.Changes(x.t.Context())
	ok(x.t, err)
	var out []string
	for _, c := range cs {
		out = append(out, fmt.Sprintf("%s %s %s/%d", c.Path, c.Status, c.NewSHA, c.Size))
	}
	return strings.Join(out, ";")
}

// A hash of the data file alone gives the blob of ABCD.
func TestChangesHashesTheLogicalView(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "ABCD"})
	a := x.walk("a")
	x.size(a.Handle, 1)
	x.write(a.Handle, 3, "Z")
	want := fmt.Sprintf("a modified %s/4", gitpack.Hash(gitpack.Blob, []byte("A\x00\x00Z")))
	check := func(step string) {
		t.Helper()
		if got := x.changes(); got != want {
			t.Fatalf("%s: changes %q, want %q", step, got, want)
		}
		if got := x.dirty(); got != "a:file" {
			t.Fatalf("%s: dirty %q", step, got)
		}
	}
	check("before a checkpoint")
	ok(t, x.fs.Checkpoint())
	check("after a checkpoint")
	x.crash(upperstore.KeepAll, 0)
	check("after a restart")
}

func TestTokenTextRisesWithEachMutation(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "A", "d/k": "K"})
	ctx := t.Context()
	tok := x.token()
	if _, _, err := x.fs.Dirty(ctx, nil); err != nil {
		t.Fatal(err)
	}
	_, ct, _ := x.fs.Changes(ctx)
	if x.token() != tok || ct.String("b") != tok {
		t.Fatalf("token, dirty and changes in a row gave %q then %q", tok, ct.String("b"))
	}
	a := x.walk("a")
	mode := uint32(0o755)
	steps := map[string]func() error{
		"write of the same bytes": func() error { _, err := x.fs.Write(ctx, a.Handle, 0, []byte("A")); return err },
		"chmod":                   func() error { _, err := x.fs.SetAttr(ctx, a.Handle, merged.SetAttr{Mode: &mode}); return err },
		"create":                  func() error { _, err := x.fs.Create(ctx, merged.RootHandle, "n", 0o644); return err },
		"mkdir":                   func() error { _, err := x.fs.Mkdir(ctx, merged.RootHandle, "m", 0o755); return err },
		"symlink":                 func() error { _, err := x.fs.Symlink(ctx, merged.RootHandle, "l", "a"); return err },
		"xattr":                   func() error { return x.fs.SetXattr(ctx, a.Handle, "user.k", []byte("v")) },
		"rename":                  func() error { return x.fs.Rename(ctx, merged.RootHandle, "n", merged.RootHandle, "n2") },
		"unlink":                  func() error { return x.fs.Unlink(ctx, merged.RootHandle, "n2") },
		"rmdir":                   func() error { return x.fs.Rmdir(ctx, merged.RootHandle, "m") },
	}
	for _, name := range []string{"write of the same bytes", "chmod", "create", "mkdir", "symlink", "xattr", "rename", "unlink", "rmdir"} {
		before := x.token()
		ok(t, steps[name]())
		if after := x.token(); after == before {
			t.Errorf("%s left the token %q", name, after)
		}
	}
	before := x.token()
	x.text("a")
	if _, err := x.fs.GetXattr(ctx, a.Handle, "user.k"); err != nil || x.token() != before {
		t.Errorf("a read changed the token: %v", err)
	}
}

type state struct {
	seq     uint64
	content string
}

func seqOf(t *testing.T, tok string) uint64 {
	t.Helper()
	n, err := strconv.ParseUint(tok[strings.LastIndexByte(tok, ':')+1:], 10, 64)
	ok(t, err)
	return n
}

// seq after the restart is the last seq of the last complete operation that replay applied, plus 1.
func TestRestartToken(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		mode upperstore.CrashMode
		seed int64
	}{{"kill", upperstore.KeepAll, 0}, {"power loss", upperstore.DropUnflushed, 0}, {"power loss, random subset 1", upperstore.RandomSubset, 1}, {"power loss, random subset 2", upperstore.RandomSubset, 2}, {"power loss, random subset 3", upperstore.RandomSubset, 3}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			x := newFx(t, map[string]string{"a": "AAAA"})
			states := []state{{seqOf(t, x.token()), "AAAA"}}
			var flushed state
			f := x.walk("a")
			steps := []func(){
				func() { x.write(f.Handle, 0, "B") },
				func() { x.write(f.Handle, 1, strings.Repeat("c", 2<<20)) },
				func() { x.size(f.Handle, 3) },
				func() { x.write(f.Handle, 3, "d") },
			}
			for i, step := range steps {
				step()
				states = append(states, state{seqOf(t, x.token()), x.read(f.Handle)})
				if i == 1 {
					ok(t, x.fs.Sync(t.Context()))
					flushed = states[len(states)-1]
				}
			}
			old := x.token()
			x.crash(c.mode, c.seed)
			now := x.token()
			got, seq := x.text("a"), seqOf(t, now)
			if strings.HasPrefix(now, "b1:") || now == old {
				t.Fatalf("token %q after the restart, was %q", now, old)
			}
			j := -1
			for i, s := range states {
				if s.seq+1 == seq && s.content == got {
					j = i
				}
			}
			if j < 0 {
				t.Fatalf("seq %d and content of %d bytes after the restart match no complete operation of %v", seq, len(got), states)
			}
			switch c.mode {
			case upperstore.KeepAll:
				if j != len(states)-1 {
					t.Fatalf("a kill kept state %d of %d", j, len(states)-1)
				}
			default:
				if states[j].seq < flushed.seq {
					t.Fatalf("a power loss lost the flushed state at seq %d: kept seq %d", flushed.seq, states[j].seq)
				}
			}
			again := x.dirty()
			x.crash(upperstore.KeepAll, 0)
			if x.dirty() != again {
				t.Fatalf("a restart with no change moved dirty from %q to %q", again, x.dirty())
			}
		})
	}
}

func TestRestartKeepsNoOperationCutInsideItsGroup(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "ABCD"})
	a := x.walk("a")
	ok(t, x.fs.Sync(t.Context()))
	big := bytes.Repeat([]byte("z"), 3<<20)
	var n int
	x.disk.Hook(func(name string) {
		if name == upperstore.PointAfterAppend {
			if n++; n == 3 {
				x.disk.Crash(upperstore.KeepAll, 1)
			}
		}
	})
	if _, err := x.fs.Write(t.Context(), a.Handle, 0, big); err == nil {
		t.Fatal("the write survived a crash inside its group")
	}
	x.disk.Restart()
	x.open()
	if got := x.text("a"); got != "ABCD" {
		t.Fatalf("a write cut inside its group shows %d bytes", len(got))
	}
}

func TestCaseSensitiveNamesStayApart(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"README": "1", "readme": "2"})
	if got := fmt.Sprint(x.names("")); got != "[README readme]" {
		t.Fatalf("listing %s", got)
	}
	x.create("Readme", "3")
	for name, want := range map[string]string{"README": "1", "readme": "2", "Readme": "3"} {
		if got := x.text(name); got != want {
			t.Errorf("%s reads %q, want %q", name, got, want)
		}
	}
	x.write(x.walk("README").Handle, 0, "x")
	x.write(x.walk("readme").Handle, 0, "y")
	if got := x.dirty(); got != "README:file Readme:file readme:file" {
		t.Fatalf("dirty %q", got)
	}
	ok(t, x.fs.Checkpoint())
	var files int
	for _, shard := range listing(t, x.disk, "/u/data") {
		files += len(listing(t, x.disk, "/u/data/"+shard))
	}
	if files != 3 {
		t.Fatalf("the store holds %d version files for 3 nodes", files)
	}
}

func listing(t *testing.T, d *upperstore.FakeDisk, dir string) []string {
	t.Helper()
	es, err := d.ReadDir(dir)
	ok(t, err)
	var out []string
	for _, e := range es {
		out = append(out, e.Name)
	}
	return out
}

var _ ctl.Workspace = (*merged.FS)(nil)
