//go:build linux

package lower

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

func loggedRaw(t *testing.T, v *VFS) (*rawFS, string) {
	t.Helper()
	h := nodeid.Header{Salt: v.cfg.InodeSalt}
	copy(h.Base[:], v.base[:])
	if _, err := rand.Read(h.Key[:]); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "nodes.log")
	l, err := nodeid.CreateFileLog(path, h)
	if err != nil {
		t.Fatal(err)
	}
	b := newRawFS(v, time.Hour, l)
	b.fileLog, b.hdr = l, h
	t.Cleanup(func() { _ = l.Close() })
	return b, path
}

func takeover(t *testing.T, a *rawFS, path string) *rawFS {
	t.Helper()
	h, err := a.release(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	b, err := a.v.resumeRaw(path, time.Hour, h)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func attrOf(t *testing.T, b fuse.RawFileSystem, id uint64) fuse.AttrOut {
	t.Helper()
	var out fuse.AttrOut
	if st := b.GetAttr(nil, &fuse.GetAttrIn{InHeader: hdr(id)}, &out); st != fuse.OK {
		t.Fatalf("GetAttr(%d) = %v", id, st)
	}
	return out
}

func TestIdsOfTheOldBridgeAnswerBeforeAnyLookup(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	v := rt.open(t, "salt")
	a, path := loggedRaw(t, v)
	sa := &side{name: "a", fs: a, ids: map[string]uint64{"": 1}}
	sa.walk(t, rt.paths[:len(rt.paths)-1])
	want := map[string]fuse.AttrOut{}
	for p, id := range sa.ids {
		want[p] = attrOf(t, a, id)
	}

	b := takeover(t, a, path)
	for p, id := range sa.ids {
		if got := attrOf(t, b, id); got != want[p] {
			t.Errorf("%s: id %d answers %+v on the next bridge, was %+v", p, id, got, want[p])
		}
	}
	sb := &side{name: "b", fs: b, ids: sa.ids}
	fh := sb.openDir("sub/deep")
	if st, ents, _ := sb.page("sub/deep", fh, 0, 4096, false); st != fuse.OK || len(ents) == 0 {
		t.Fatalf("listing a saved nested directory: %v, %d entries", st, len(ents))
	}
	var open fuse.OpenOut
	if st := b.Open(nil, &fuse.OpenIn{InHeader: hdr(sa.ids["sub/deep/b.txt"])}, &open); st != fuse.OK {
		t.Fatalf("open of a saved nested file: %v", st)
	}
}

func TestIdsIssuedAfterTakeoverSurviveTheOldOwnersClose(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	v := rt.open(t, "")
	a, path := loggedRaw(t, v)
	sa := &side{name: "a", fs: a, ids: map[string]uint64{"": 1}}
	sa.walk(t, []string{"sub"})
	before := a.tbl.Len()

	b := takeover(t, a, path)
	sb := &side{name: "b", fs: b, ids: sa.ids}
	sb.walk(t, []string{"many", "sub/deep"})
	if err := a.fileLog.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, tbl, err := nodeid.Replay(data); err != nil || tbl.Len() != before+2 {
		t.Fatalf("the log holds %d slots after the old owner closed, want %d (%v)", tbl.Len(), before+2, err)
	}
	if sb.ids["sub/deep"] == 0 || sb.ids["many"] == 0 {
		t.Fatal("no ids")
	}
}

func TestHandlesOfAnEarlierIncarnationNeverMeetANewOne(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	v := rt.open(t, "")
	a, path := loggedRaw(t, v)
	sa := &side{name: "a", fs: a, ids: map[string]uint64{"": 1}}
	sa.walk(t, []string{"README"})
	id := sa.ids["README"]
	var oa fuse.OpenOut
	if st := a.Open(nil, &fuse.OpenIn{InHeader: hdr(id)}, &oa); st != fuse.OK {
		t.Fatal(st)
	}

	b := takeover(t, a, path)
	var ob fuse.OpenOut
	if st := b.Open(nil, &fuse.OpenIn{InHeader: hdr(id)}, &ob); st != fuse.OK {
		t.Fatal(st)
	}
	if oa.Fh>>fhCounterBits == ob.Fh>>fhCounterBits {
		t.Fatalf("both bridges number handles in incarnation %d", oa.Fh>>fhCounterBits)
	}
	b.Release(nil, &fuse.ReleaseIn{InHeader: hdr(id), Fh: oa.Fh})
	res, st := b.Read(nil, &fuse.ReadIn{InHeader: hdr(id), Fh: ob.Fh, Size: 5}, make([]byte, 5))
	if st != fuse.OK {
		t.Fatalf("read through the new handle after a release of the old one: %v", st)
	}
	buf, _ := res.Bytes(make([]byte, 5))
	if string(buf) != "hello" {
		t.Fatalf("read %q", buf)
	}
	if res, st := b.Read(nil, &fuse.ReadIn{InHeader: hdr(id), Fh: oa.Fh, Size: 5}, make([]byte, 5)); st != fuse.OK || res == nil {
		t.Fatalf("read through a handle of the old incarnation: %v", st)
	}
}

func TestResumeRefusesAnotherTree(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	v := rt.open(t, "one")
	a, path := loggedRaw(t, v)
	h, err := a.release(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	other := rt.open(t, "two")
	if _, err := other.resumeRaw(path, time.Hour, h); err == nil {
		t.Fatal("a bridge of another tree resumed")
	}
}
