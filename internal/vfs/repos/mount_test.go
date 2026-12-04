//go:build linux

package repos_test

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
)

func kernelMountAllowed(t *testing.T) {
	t.Helper()
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_FUSE", "the test needs /dev/fuse: "+err.Error())
	} else {
		_ = f.Close()
	}
	b, _ := os.ReadFile("/proc/self/status")
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "CapEff:"); ok {
			if n, err := strconv.ParseUint(strings.TrimSpace(v), 16, 64); err == nil && n&(1<<unix.CAP_SYS_ADMIN) != 0 {
				return
			}
		}
	}
	transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_FUSE", "the test needs CAP_SYS_ADMIN")
}

func TestAKernelMountShowsOnlyWhatTheAttachAllows(t *testing.T) {
	t.Parallel()
	kernelMountAllowed(t)
	h := newHarness(t, time.Minute, map[string]map[string]string{"acme/widgets": {"README": "hello", "d/x": "X"}, "acme/gadgets": {"a": "A"}})
	h.ready("acme/widgets")
	h.ready("acme/gadgets")
	h.att.Set("acme/secret", attach.Response{Status: attach.Denied})
	target := t.TempDir()
	srv, err := h.fs.Mount(target, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Unmount() })
	if b, err := os.ReadFile(filepath.Join(target, "acme", "widgets", "README")); err != nil || string(b) != "hello" {
		t.Fatalf("README = %q, %v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(target, "acme", "widgets", "d", "x")); err != nil || string(b) != "X" {
		t.Fatalf("d/x = %q, %v", b, err)
	}
	for _, dir := range []string{target, filepath.Join(target, "acme")} {
		if _, err := os.ReadDir(dir); !errors.Is(err, syscall.ENOTSUP) {
			t.Fatalf("a listing of %s answers %v, want ENOTSUP", dir, err)
		}
	}
	if b, err := os.ReadFile(filepath.Join(target, "acme", "gadgets", "a")); err != nil || string(b) != "A" {
		t.Fatalf("a name that was not asked before the failed listings = %q, %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(target, "acme", "secret")); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("a denied name answers %v, want EACCES", err)
	}
	if _, err := os.Stat(filepath.Join(target, "acme", "gone")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an unknown name answers %v, want ENOENT", err)
	}
	if err := os.WriteFile(filepath.Join(target, "acme", "widgets", "new"), []byte("x"), 0o644); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("a write answers %v, want EROFS", err)
	}
	if err := os.Mkdir(filepath.Join(target, "acme", "sneaky"), 0o755); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("a mkdir under an owner answers %v, want EROFS", err)
	}
}
