package sockguard

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestAGuardPathThatIsNotAPlainFileIsRefusedAndNothingIsFollowed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	link, pipe := filepath.Join(dir, "link.lock"), filepath.Join(dir, "pipe.lock")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(pipe, 0o600); err != nil {
		t.Fatal(err)
	}
	if f, err := LockFile(link); err == nil {
		_ = f.Close()
		t.Fatal("a symbolic link was followed")
	}
	if f, err := LockFile(pipe); !errors.Is(err, ErrNotRegular) {
		if f != nil {
			_ = f.Close()
		}
		t.Fatalf("a pipe was used: %v", err)
	}
	if b, _ := os.ReadFile(target); string(b) != "x" {
		t.Fatalf("the target of the link changed to %q", b)
	}
}
