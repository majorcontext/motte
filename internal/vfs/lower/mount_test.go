//go:build linux

package lower

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var mountEntries = []struct {
	name  string
	mount func(*VFS, context.Context, string) error
}{
	{"MountFUSE", func(v *VFS, ctx context.Context, mnt string) error {
		_, err := v.MountFUSE(ctx, mnt, MountOpts{Bridge: "nfs"})
		return err
	}},
}

func TestAMountRefusesATempDirOnTheMount(t *testing.T) {
	v := newRawTree(t).open(t, "")
	mnt, other := t.TempDir(), t.TempDir()
	if err := os.Mkdir(filepath.Join(mnt, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := func(name, target string) string {
		p := filepath.Join(other, name)
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	into := link("into", filepath.Join(mnt, "nested"))
	mntLink := link("mnt", mnt)
	for name, c := range map[string]struct{ tmp, mnt string }{
		"the mount point":                     {mnt, mnt},
		"a directory below it":                {filepath.Join(mnt, "tmp", "x"), mnt},
		"a link to it":                        {link("to", mnt), mnt},
		"below a link to it":                  {filepath.Join(link("below", mnt), "x"), mnt},
		"a dot-dot after a link into it":      {into + "/../tmp", mnt},
		"the directory above a link into it":  {into + "/..", mnt},
		"a link to a missing directory in it": {link("missing", filepath.Join(mnt, "missing")), mnt},
		"a directory below a mount link":      {filepath.Join(mnt, "tmp"), mntLink},
	} {
		t.Setenv("TMPDIR", c.tmp)
		for _, e := range mountEntries {
			if err := e.mount(v, t.Context(), c.mnt); !errors.Is(err, ErrTempOnMount) {
				t.Errorf("TMPDIR is %s: %s returned %v, want ErrTempOnMount", name, e.name, err)
			}
		}
	}
	t.Setenv("TMPDIR", filepath.Join(other, "m", "tmp"))
	if _, err := v.MountFUSE(t.Context(), into+"/../m", MountOpts{Bridge: "nfs"}); !errors.Is(err, ErrTempOnMount) {
		t.Errorf("MountFUSE mounts the cleaned path: a mount argument with a dot-dot after a link returned %v, want ErrTempOnMount", err)
	}
	for name, tmp := range map[string]string{
		"elsewhere":                      other,
		"the directory above the mount":  filepath.Dir(mnt),
		"a sibling with the same prefix": mnt + "x",
	} {
		t.Setenv("TMPDIR", tmp)
		_, err := v.MountFUSE(t.Context(), mnt, MountOpts{Bridge: "nfs"})
		if err == nil || errors.Is(err, ErrTempOnMount) || !strings.Contains(err.Error(), "unknown FUSE bridge") {
			t.Errorf("TMPDIR is %s: MountFUSE returned %v, want the bridge error", name, err)
		}
	}
}

func TestAMountPointIsNeverLookedUpItself(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mnt := filepath.Join(dir, "m")
	if err := os.Mkdir(mnt, 0o700); err != nil {
		t.Fatal(err)
	}
	var seen []string
	got := mountPointWith(func(p string) (os.FileInfo, error) {
		seen = append(seen, p)
		return os.Lstat(p)
	}, mnt)
	want := filepath.Join(resolvePath(dir), "m")
	if got != want {
		t.Fatalf("mountPoint = %q, want %q", got, want)
	}
	for _, p := range seen {
		if p == mnt || p == got {
			t.Fatalf("the lookup reached the mount point %q: %v", p, seen)
		}
	}
}

func TestAMountWithoutAListedIDIsAnError(t *testing.T) {
	t.Parallel()
	if _, err := requireMountID(func(string) (mountRef, bool) { return mountRef{}, false }, "/x"); err == nil {
		t.Fatal("a mount that mountinfo does not list has no error")
	}
	if r, err := requireMountID(func(string) (mountRef, bool) { return mountRef{id: "7"}, true }, "/x"); err != nil || r.id != "7" {
		t.Fatalf("requireMountID = %+v, %v, want 7", r, err)
	}
}

const reusedIDInfo = `36 25 0:30 / /srv/other rw - tmpfs tmpfs rw
422 25 0:51 / /srv/mnt ro,nosuid - fuse motte-vfs ro
`

func TestAMountThatReusedTheIDOfAnEndedMountIsNotThatMount(t *testing.T) {
	t.Parallel()
	ours, ok := mountRefIn(reusedIDInfo, "/srv/mnt")
	if !ok || ours.id != "422" || !ours.listedIn(reusedIDInfo) {
		t.Fatalf("mountRefIn = %+v, %v", ours, ok)
	}
	for name, info := range map[string]string{
		"same ID at another path": "422 25 0:51 / /srv/elsewhere ro - fuse motte-vfs ro\n",
		"same ID, another device": "422 25 0:77 / /srv/mnt ro - fuse motte-vfs ro\n",
		"our line gone":           "36 25 0:30 / /srv/mnt rw - tmpfs tmpfs rw\n",
	} {
		if ours.listedIn(info) {
			t.Errorf("%s: the mount is reported as still listed", name)
		}
	}
}
