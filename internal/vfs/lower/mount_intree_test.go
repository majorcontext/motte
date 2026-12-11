//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func init() {
	mountEntries = append(mountEntries, struct {
		name  string
		mount func(*VFS, context.Context, string) error
	}{"MountIntree", func(v *VFS, ctx context.Context, mnt string) error {
		_, err := v.MountIntree(ctx, mnt, MountOpts{})
		return err
	}})
}

func TestAnIntreeMountRefusesASymlinkBeforeItMounts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	link := filepath.Join(dir, "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	var v *VFS
	if _, err := v.mountIntree(t.Context(), link, MountOpts{}, nil); !errors.Is(err, ErrMountSymlink) {
		t.Fatalf("mountIntree of a symlink returned %v, want ErrMountSymlink", err)
	}
}

func TestAnIntreeMountRefusesADotDotAndATrailingSlashBeforeItMounts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var v *VFS
	for _, mnt := range []string{filepath.Join(dir, "a") + "/../b", dir + "/", dir + "/x/.."} {
		if _, err := v.mountIntree(t.Context(), mnt, MountOpts{}, nil); !errors.Is(err, ErrMountPathForm) {
			t.Errorf("mountIntree(%q) returned %v, want ErrMountPathForm", mnt, err)
		}
	}
}

func TestAMountIDIsOnlyOfAListedMount(t *testing.T) {
	t.Parallel()
	if _, ok := mountIDAt(t.TempDir()); ok {
		t.Fatal("a directory that no mount covers has a mount ID")
	}
	if _, ok := mountIDAt("/"); !ok {
		t.Fatal("the root mount has no mount ID")
	}
}
