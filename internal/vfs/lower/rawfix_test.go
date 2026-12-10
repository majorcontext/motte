//go:build linux

package lower

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"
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
