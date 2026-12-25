//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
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

type noAttr struct {
	fuse.RawFileSystem
	unmounted chan struct{}
}

func (f *noAttr) OnUnmount() { close(f.unmounted) }

// Catches a mount that fails after its server started and keeps the server for itself: the caller then frees the file
// system below a server that still serves. A file system without GETATTR makes the lookup of DisablePoll fail.
func TestAnIntreeMountThatFailsLateGivesItsServerToTheCaller(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	mnt, fsys := t.TempDir(), &noAttr{fuse.NewDefaultRawFileSystem(), make(chan struct{})}
	m, err := MountFS(t.Context(), mnt, "motte-test", fsys, MountOpts{DefaultPermission: true})
	if m != nil {
		t.Cleanup(func() { _ = m.UnmountUnused(time.Now()) })
	}
	if err == nil || m == nil {
		t.Fatalf("MountFS = %v, %v, want the server with an error", m, err)
	}
	if !mountListed(m.ref) || m.unmountedByUs() {
		t.Fatalf("the mount is gone and its server is left to the caller: %v", err)
	}
	if err := m.UnmountUnused(time.Now().Add(UnmountWait)); err != nil {
		t.Fatal(err)
	}
	<-fsys.unmounted
	if mountListed(m.ref) {
		t.Fatal("the mount stays after its unmount")
	}
}
