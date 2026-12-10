//go:build linux

package lower

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

type fakeServer struct {
	end        chan struct{}
	mountErr   error
	unmountErr error
	unmounted  bool
	raw        fuse.RawFileSystem
	once       sync.Once
}

func (f *fakeServer) stop() { f.once.Do(func() { close(f.end) }) }

func (f *fakeServer) Serve()           { <-f.end }
func (f *fakeServer) WaitMount() error { return f.mountErr }
func (f *fakeServer) Unmount() error   { f.unmounted = true; return f.unmountErr }

func logVFS(t *testing.T, log string, f *fakeServer) *VFS {
	t.Helper()
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), NodeLog: log})
	if err != nil {
		t.Fatal(err)
	}
	v.startServer = func(raw fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (rawServer, error) {
		f.raw = raw
		return f, nil
	}
	t.Cleanup(func() { f.stop(); v.Close(); <-v.Closed() })
	return v
}

func allocate(t *testing.T, f *fakeServer) {
	t.Helper()
	var out fuse.EntryOut
	if st := f.raw.Lookup(nil, &fuse.InHeader{NodeId: 1}, "sub", &out); st != fuse.OK {
		t.Fatalf("a lookup that allocates a directory id answered %v", st)
	}
}

func loggedSlots(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, tbl, err := nodeid.Replay(data)
	if err != nil {
		t.Fatal(err)
	}
	return tbl.Len()
}

func privateDir(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	if err := os.Chmod(d, 0o700); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestAMountNeverReplacesAnExistingLog(t *testing.T) {
	t.Parallel()
	path := filepath.Join(privateDir(t), "nodes.log")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	v := logVFS(t, path, &fakeServer{end: make(chan struct{})})
	if _, err := v.mountRaw("/mnt", &fuse.MountOptions{}, time.Hour); err == nil {
		t.Fatal("a mount over an existing log succeeded")
	}
	if b, _ := os.ReadFile(path); string(b) != "old" {
		t.Fatalf("the existing log now holds %q", b)
	}
}

func TestACloseAfterAnUnmountWaitsForServeNotForever(t *testing.T) {
	t.Parallel()
	path := filepath.Join(privateDir(t), "nodes.log")
	f := &fakeServer{end: make(chan struct{})}
	v := logVFS(t, path, f)
	if _, err := v.mountRaw("/mnt", &fuse.MountOptions{}, time.Hour); err != nil {
		t.Fatal(err)
	}
	v.Close()
	select {
	case <-v.Closed():
		t.Fatal("the teardown ran while the server was serving")
	default:
	}
	allocate(t, f)
	if _, err := v.mountRaw("/mnt", &fuse.MountOptions{}, time.Hour); err == nil {
		t.Fatal("a mount started on a closed VFS")
	}
	f.stop()
	<-v.Closed()
	if loggedSlots(t, path) == 0 {
		t.Fatal("the allocation after Close never reached the log")
	}
}

func TestAFailedUnmountKeepsTheLogAndItsReservationUntilServeEnds(t *testing.T) {
	t.Parallel()
	path := filepath.Join(privateDir(t), "nodes.log")
	f := &fakeServer{end: make(chan struct{}), mountErr: os.ErrInvalid, unmountErr: os.ErrPermission}
	v := logVFS(t, path, f)
	srv, err := v.mountRaw("/mnt", &fuse.MountOptions{}, time.Hour)
	if err == nil || srv == nil || !f.unmounted {
		t.Fatalf("a failed mount returned %v, %v, unmount attempted %v", srv, err, f.unmounted)
	}
	allocate(t, f)
	if _, err := createLog(path, nodeid.Header{}); err == nil || !strings.Contains(err.Error(), "live mount") {
		t.Fatalf("a second owner of the held log got %v", err)
	}
	v.Close()
	f.stop()
	<-v.Closed()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	lg, err := createLog(path, nodeid.Header{})
	if err != nil {
		t.Fatalf("the reservation outlived the server: %v", err)
	}
	lg.close()
}

func TestAMountThatFailsBeforeServingRemovesOnlyItsOwnLogAndMayRetry(t *testing.T) {
	t.Parallel()
	root := privateDir(t)
	dir := filepath.Join(root, "d")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "nodes.log")
	f := &fakeServer{end: make(chan struct{})}
	v := logVFS(t, path, f)
	good := v.startServer
	v.startServer = func(fuse.RawFileSystem, string, *fuse.MountOptions) (rawServer, error) {
		moved := filepath.Join(root, "moved")
		if err := os.Rename(dir, moved); err != nil {
			t.Error(err)
		}
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Error(err)
		}
		if err := os.WriteFile(path, []byte("decoy"), 0o600); err != nil {
			t.Error(err)
		}
		return nil, os.ErrClosed
	}
	if _, err := v.mountRaw("/mnt", &fuse.MountOptions{}, time.Hour); err == nil {
		t.Fatal("the mount did not fail")
	}
	if b, _ := os.ReadFile(path); string(b) != "decoy" {
		t.Fatalf("the rollback touched the file at the original path: %q", b)
	}
	if _, err := os.Stat(filepath.Join(root, "moved", "nodes.log")); err == nil {
		t.Fatal("the rollback left the log in the moved directory")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	v.startServer = good
	if _, err := v.mountRaw("/mnt", &fuse.MountOptions{}, time.Hour); err != nil {
		t.Fatalf("a retry after a failure before serving: %v", err)
	}
}

func TestTheLogIsOpenedWhereTheKernelResolvesItsParent(t *testing.T) {
	t.Parallel()
	root := privateDir(t)
	inner := filepath.Join(root, "a", "b")
	if err := os.MkdirAll(inner, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(inner, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	lg, err := createLog(root+"/link/../nodes.log", nodeid.Header{})
	if err != nil {
		t.Fatal(err)
	}
	defer lg.close()
	if _, err := os.Stat(filepath.Join(root, "a", "nodes.log")); err != nil {
		t.Fatalf("the log is not beside the target of the link: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "nodes.log")); err == nil {
		t.Fatal("the log was created where the path reads without its links")
	}
	if err := os.Symlink(filepath.Join(root, "a"), filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	if _, err := createLog(filepath.Join(root, "alias", "nodes.log"), nodeid.Header{}); err == nil || !strings.Contains(err.Error(), "live mount") {
		t.Fatalf("a second name of the directory did not share the reservation: %v", err)
	}
	open := filepath.Join(root, "open")
	if err := os.Mkdir(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := createLog(filepath.Join(open, "nodes.log"), nodeid.Header{}); err == nil {
		t.Fatal("a log was created in a directory that others can enter")
	}
}
