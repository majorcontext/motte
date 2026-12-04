package merged_test

import (
	"github.com/coder/quartz"

	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
)

func (x *fx) versionFiles() int {
	x.t.Helper()
	n := 0
	shards, err := x.disk.ReadDir("/u/data")
	if err != nil {
		return 0
	}
	for _, s := range shards {
		n += len(listing(x.t, x.disk, "/u/data/"+s.Name))
	}
	return n
}

func TestMergeRules(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for _, c := range []struct {
		name   string
		leaves map[string]string
		run    func(x *fx)
		want   string
	}{
		{"a whiteout hides a base entry", map[string]string{"d/a": "A", "d/b": "B"}, func(x *fx) {
			ok(t, x.fs.Unlink(ctx, x.walk("d").Handle, "a"))
			if _, err := x.try("d/a"); !errors.Is(err, syscall.ENOENT) {
				t.Errorf("lookup of a removed name: %v", err)
			}
			if got := fmt.Sprint(x.names("d")); got != "[b]" {
				t.Errorf("listing %s", got)
			}
		}, "d/a:deleted"},
		{"a directory over a removed one is opaque", map[string]string{"d/a": "A"}, func(x *fx) {
			ok(t, x.fs.Unlink(ctx, x.walk("d").Handle, "a"))
			ok(t, x.fs.Rmdir(ctx, merged.RootHandle, "d"))
			_, err := x.fs.Mkdir(ctx, merged.RootHandle, "d", 0o755)
			ok(t, err)
			if got := x.names("d"); len(got) != 0 {
				t.Errorf("the new directory shows %v", got)
			}
		}, "d:dir:opaque"},
		{"a renamed base directory keeps its children", map[string]string{"d/a": "A", "d/s/t": "T"}, func(x *fx) {
			ok(t, x.fs.Rename(ctx, merged.RootHandle, "d", merged.RootHandle, "e"))
			if got := fmt.Sprint(x.names("e")) + x.text("e/s/t"); got != "[a s]T" {
				t.Errorf("renamed directory shows %s", got)
			}
			if n := x.versionFiles(); n != 0 {
				t.Errorf("a rename copied %d files", n)
			}
		}, "d:deleted e/a:file e/s/t:file"},
		{"a renamed base file copies no bytes", map[string]string{"f": "F"}, func(x *fx) {
			ok(t, x.fs.Rename(ctx, merged.RootHandle, "f", merged.RootHandle, "g"))
			if x.text("g") != "F" || x.versionFiles() != 0 {
				t.Errorf("g reads %q with %d version files", x.text("g"), x.versionFiles())
			}
		}, "f:deleted g:file"},
		{"a chmod of a base file copies no bytes and a restore of the mode is clean", map[string]string{"f": "F"}, func(x *fx) {
			mode := uint32(0o755)
			_, err := x.fs.SetAttr(ctx, x.walk("f").Handle, merged.SetAttr{Mode: &mode})
			ok(t, err)
			if x.versionFiles() != 0 || x.dirty() != "f:file" {
				t.Errorf("version files %d, dirty %q", x.versionFiles(), x.dirty())
			}
			mode = 0o644
			_, err = x.fs.SetAttr(ctx, x.walk("f").Handle, merged.SetAttr{Mode: &mode})
			ok(t, err)
		}, ""},
		{"a symlink of the base renames with its target", map[string]string{"l@": "target"}, func(x *fx) {
			ok(t, x.fs.Rename(ctx, merged.RootHandle, "l", merged.RootHandle, "m"))
			got, err := x.fs.ReadLink(ctx, x.walk("m").Handle)
			if err != nil || got != "target" {
				t.Errorf("readlink %q %v", got, err)
			}
		}, "l:deleted m:symlink"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			x := newFx(t, c.leaves)
			c.run(x)
			if got := x.dirty(); got != c.want {
				t.Fatalf("dirty %q, want %q", got, c.want)
			}
		})
	}
}

func TestCopyUpOfALargeBlobStreamsAndChecksIt(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("0123456789abcdef", (17<<20)/16)
	x := &fx{t: t, clk: quartz.NewMock(t), base: buildBase(t, map[string]string{"big": body, "bad": body, "huge": "x"}, map[string]int64{"bad": int64(len(body)) + 1, "huge": merged.MaxFileSize + 1})}
	x.disk = newDisk()
	x.open()
	ctx := t.Context()
	big := x.walk("big")
	x.write(big.Handle, 0, "Z")
	a, _ := x.fs.GetAttr(ctx, big.Handle)
	tail, err := x.fs.Read(ctx, big.Handle, a.Size-4, 8)
	if a.Size != int64(len(body)) || err != nil || string(tail) != body[len(body)-4:] || x.read2(big.Handle, 0, 2) != "Z1" {
		t.Fatalf("size %d tail %q err %v head %q", a.Size, tail, err, x.read2(big.Handle, 0, 2))
	}
	one := int64(1)
	for _, name := range []string{"bad", "huge"} {
		h := x.walk(name).Handle
		before := x.token()
		_, werr := x.fs.Write(ctx, h, 0, []byte("z"))
		_, serr := x.fs.SetAttr(ctx, h, merged.SetAttr{Size: &one})
		if werr == nil || serr == nil || x.token() != before {
			t.Errorf("%s: write %v, cut %v, token %q then %q", name, werr, serr, before, x.token())
		}
		if name == "huge" && (!errors.Is(werr, syscall.EFBIG) || !errors.Is(serr, syscall.EFBIG)) {
			t.Errorf("huge answers %v and %v, want EFBIG", werr, serr)
		}
	}
}
