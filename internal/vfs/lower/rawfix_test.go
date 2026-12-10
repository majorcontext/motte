//go:build linux

package lower

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type downStore struct{ bodies }

func (downStore) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	return nil, errors.New("store down")
}

func TestFsyncAndXattrAnswerWithoutTheStoreAfterTheTreeLeftTheCache(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	b := newRawFS(rt.open(t, ""), time.Hour, nil)
	s := &side{name: "raw", fs: b, ids: map[string]uint64{"": 1}}
	s.walk(t, []string{"sub", "sub/a.txt", "sub/deep"})
	rt.cache.Trees = store.NewTreeCache(store.DefaultTreeEntries)
	rt.cache.Store = downStore{rt.cache.Store.(bodies)}
	file, dir := s.ids["sub/a.txt"], s.ids["sub/deep"]
	h := hdr(file)
	for name, got := range map[string]fuse.Status{
		"Fsync":     b.Fsync(nil, &fuse.FsyncIn{InHeader: h}),
		"FsyncDir":  b.FsyncDir(nil, &fuse.FsyncIn{InHeader: hdr(dir)}),
		"Flush":     b.Flush(nil, &fuse.FlushIn{InHeader: h}),
		"ListXAttr": func() fuse.Status { _, st := b.ListXAttr(nil, &h, nil); return st }(),
	} {
		if got != fuse.OK {
			t.Errorf("%s = %v, want OK", name, got)
		}
	}
	if _, st := b.GetXAttr(nil, &h, "user.x", nil); st != fuse.ENOATTR {
		t.Errorf("GetXAttr = %v, want ENOATTR", st)
	}
	sub, _ := nodeid.Decode(nodeid.ID(s.ids["sub"]))
	for name, idx := range map[string]uint32{"past the end": 99, "a directory entry": 1} {
		id, err := nodeid.EntryID(sub.Slot, idx)
		if err != nil {
			t.Fatal(err)
		}
		if st := b.Fsync(nil, &fuse.FsyncIn{InHeader: hdr(uint64(id))}); st != fuse.Status(syscall.ESTALE) {
			t.Errorf("Fsync of an id %s = %v, want ESTALE", name, st)
		}
	}
}

func TestAnAbortWithOpenHandlesReleasesTheSegmentsTheyHold(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	b := newRawFS(rt.open(t, ""), time.Hour, nil)
	s := &side{name: "raw", fs: b, ids: map[string]uint64{"": 1}}
	s.walk(t, []string{"README", "sub", "sub/a.txt"})
	for _, p := range []string{"README", "sub/a.txt"} {
		var out fuse.OpenOut
		if st := b.Open(nil, &fuse.OpenIn{InHeader: hdr(s.ids[p])}, &out); st != fuse.OK || out.Fh == 0 {
			t.Fatalf("Open %s = %v, fh %d", p, st, out.Fh)
		}
	}
	var backing []*os.File
	for _, f := range b.files {
		backing = append(backing, f.h.f.F)
	}
	if len(backing) != 2 {
		t.Fatalf("the bridge holds %d open handles, want 2", len(backing))
	}
	if err := rt.cache.Close(); err != nil {
		t.Fatal(err)
	}
	for _, f := range backing {
		if _, err := f.Stat(); err != nil {
			t.Fatalf("a handle lost its file before the connection ended: %v", err)
		}
	}
	b.OnUnmount()
	for _, f := range backing {
		if _, err := f.Stat(); err == nil {
			t.Fatal("a segment file stays open after the connection ended")
		}
	}
}

func TestAnIdPastTheEntriesIsStaleAfterALookupAloneAndAnEviction(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	b := newRawFS(rt.open(t, ""), time.Hour, nil)
	s := &side{name: "raw", fs: b, ids: map[string]uint64{"": 1}}
	s.walk(t, []string{"sub"})
	rt.cache.Trees = store.NewTreeCache(store.DefaultTreeEntries)
	rt.cache.Store = downStore{rt.cache.Store.(bodies)}
	sub, _ := nodeid.Decode(nodeid.ID(s.ids["sub"]))
	id, err := nodeid.EntryID(sub.Slot, 99)
	if err != nil {
		t.Fatal(err)
	}
	if st := b.Fsync(nil, &fuse.FsyncIn{InHeader: hdr(uint64(id))}); st != fuse.Status(syscall.ESTALE) {
		t.Errorf("Fsync = %v, want ESTALE", st)
	}
}

func logVFS(t *testing.T, path string) *VFS {
	t.Helper()
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), InodeSalt: "s", NodeLog: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	return v
}

func TestAnExistingNodeLogIsNeverTouched(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	if err := os.WriteFile(path, []byte("earlier connection"), 0o600); err != nil {
		t.Fatal(err)
	}
	v := logVFS(t, path)
	if _, err := v.MountFUSE(t.Context(), t.TempDir(), MountOpts{}); err == nil || !strings.Contains(err.Error(), "the caller retires it") {
		t.Fatalf("got %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "earlier connection" {
		t.Fatalf("the old log is %q, %v", got, err)
	}
}

func TestAFailedMountRemovesItsOwnLogAndFreesThePath(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	v := logVFS(t, path)
	if _, err := v.MountFUSE(t.Context(), filepath.Join(t.TempDir(), "missing", "mnt"), MountOpts{}); err == nil {
		t.Fatal("the mount worked")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the failed mount left its log: %v", err)
	}
	_, txn, err := v.newRaw(time.Hour)
	if err != nil {
		t.Fatalf("the path stayed claimed after the failure: %v", err)
	}
	txn.rollback()
}

func TestOneVFSAndOnePathServeOneConnectionWhateverTheDirectoryIsCalled(t *testing.T) {
	t.Parallel()
	real := t.TempDir()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Fatal(err)
	}
	a, b := logVFS(t, filepath.Join(real, "nodes.log")), logVFS(t, filepath.Join(alias, "nodes.log"))
	_, txn, err := a.newRaw(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.newRaw(time.Hour); err == nil {
		t.Fatal("a VFS started a second logged connection")
	}
	if _, _, err := b.newRaw(time.Hour); err == nil || !strings.Contains(err.Error(), "still open") {
		t.Fatalf("another VFS took the path through an alias: %v", err)
	}
	txn.commit()
	a.Close()
	if _, _, err := a.newRaw(time.Hour); err == nil {
		t.Fatal("a closed VFS started a connection")
	}
	if err := os.Remove(filepath.Join(real, "nodes.log")); err != nil {
		t.Fatal(err)
	}
	if _, txn, err := b.newRaw(time.Hour); err != nil {
		t.Fatalf("the path stayed claimed after Close: %v", err)
	} else {
		txn.rollback()
	}
}

func TestCloseWaitsForAMountInProgress(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		v := logVFS(t, filepath.Join(t.TempDir(), "nodes.log"))
		_, txn, err := v.newRaw(time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		closed := make(chan struct{})
		go func() { v.Close(); close(closed) }()
		synctest.Wait()
		select {
		case <-closed:
			t.Fatal("Close returned while a mount was in progress")
		default:
		}
		txn.commit()
		synctest.Wait()
		<-closed
	})
}

func TestALeakedLogStaysOpenAndClaimedAfterClose(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	a := logVFS(t, path)
	_, txn, err := a.newRaw(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	txn.leak()
	a.Close()
	if _, _, err := logVFS(t, path).newRaw(time.Hour); err == nil || !strings.Contains(err.Error(), "still open") {
		t.Fatalf("a leaked log was released: %v", err)
	}
	if err := txn.l.Close(); err != nil {
		t.Fatalf("Close closed the log under a server that may run: %v", err)
	}
}
