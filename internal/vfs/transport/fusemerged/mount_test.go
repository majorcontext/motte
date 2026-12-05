//go:build linux

package fusemerged_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/vfs/transport/fusemerged"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
)

func TestMountRefusesWhatTheViewCannotKeep(t *testing.T) {
	t.Parallel()
	requireKernelMount(t)
	att, err := fusemerged.Transport{DirectMount: true}.Attach(t.Context(), transporttest.NewWorkspace(t, map[string]string{"a": "A"}))
	if err != nil {
		t.Fatal(err)
	}
	p := func(n string) string { return filepath.Join(att.Path(), n) }
	if err := unix.Mkfifo(p("fifo"), 0o644); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	if err := unix.Mknod(p("sock"), unix.S_IFSOCK|0o644, 0); !errors.Is(err, unix.EPERM) {
		t.Fatalf("mknod of a socket = %v, want EPERM", err)
	}
	if _, err := os.Lstat(p("sock")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused socket exists: %v", err)
	}
	if err := os.Chown(p("a"), os.Getuid()+1, -1); !errors.Is(err, unix.EPERM) && !errors.Is(err, unix.EINVAL) {
		t.Fatalf("chown to another user = %v, want EPERM", err)
	}
	if err := os.Chown(p("a"), os.Getuid(), os.Getgid()); err != nil {
		t.Fatalf("chown to the same owner: %v", err)
	}
	const attr = "user.k"
	if err := unix.Setxattr(p("a"), attr, []byte("1"), unix.XATTR_REPLACE); !errors.Is(err, unix.ENODATA) {
		t.Fatalf("XATTR_REPLACE of a missing attribute = %v, want ENODATA", err)
	}
	if err := unix.Setxattr(p("a"), attr, []byte("1"), unix.XATTR_CREATE); err != nil {
		t.Fatal(err)
	}
	if err := unix.Setxattr(p("a"), attr, []byte("2"), unix.XATTR_CREATE); !errors.Is(err, unix.EEXIST) {
		t.Fatalf("XATTR_CREATE of an existing attribute = %v, want EEXIST", err)
	}
	buf := make([]byte, 8)
	if n, err := unix.Getxattr(p("a"), attr, buf); err != nil || string(buf[:n]) != "1" {
		t.Fatalf("the attribute is %q, %v, want 1", buf[:n], err)
	}
	if err := att.Detach(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestSmallFilesNeedFewRequests(t *testing.T) {
	t.Parallel()
	requireKernelMount(t)
	att, err := fusemerged.Transport{DirectMount: true}.Attach(t.Context(), transporttest.NewWorkspace(t, map[string]string{"a": "A"}))
	if err != nil {
		t.Fatal(err)
	}
	const n = 20
	for i := range n {
		p := filepath.Join(att.Path(), "f"+string(rune('a'+i)))
		for range 2 {
			if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("lstat of a missing name = %v", err)
			}
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if b, err := os.ReadFile(p); err != nil || string(b) != "x" {
			t.Fatalf("read back %q, %v", b, err)
		}
	}
	got := att.(*fusemerged.Attachment).Requests()
	for op, max := range map[string]uint64{"LOOKUP": n + 2, "FLUSH": 1, "OPEN": 1} {
		if got[op] > max {
			t.Errorf("%s requests = %d, want at most %d (all: %v)", op, got[op], max, got)
		}
	}
	if err := att.Detach(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDirtyAndTokenSeeAWriteWithoutAnExplicitBarrier(t *testing.T) {
	t.Parallel()
	requireKernelMount(t)
	att, err := fusemerged.Transport{DirectMount: true}.Attach(t.Context(), transporttest.NewWorkspace(t, map[string]string{"a": "A"}))
	if err != nil {
		t.Fatal(err)
	}
	before, err := att.Token()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(att.Path(), "n"), []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	es, after, err := att.Dirty(t.Context())
	if err != nil || len(es) != 1 || es[0].Path != "n" {
		t.Fatalf("Dirty = %+v, %v, want n", es, err)
	}
	if after == before {
		t.Fatal("the token did not move after a write")
	}
	if err := att.Detach(t.Context()); err != nil {
		t.Fatal(err)
	}
}
