//go:build linux

package lower

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/store"
)

var update = flag.Bool("update", false, "rewrite the golden files")

type rawTree struct {
	root  gitpack.SHA
	cache *store.Cache
	files map[string][]byte
	paths []string
}

func newRawTree(t testing.TB) *rawTree {
	t.Helper()
	rt := &rawTree{cache: store.NewCache(nil, t.TempDir()), files: map[string][]byte{}}
	blobs := map[gitpack.SHA][]byte{}
	blob := func(name, body string, mode uint32) store.Entry {
		e := store.Entry{Name: name, Mode: mode, SHA: gitpack.Hash(gitpack.Blob, []byte(body)), Size: int64(len(body))}
		blobs[e.SHA] = []byte(body)
		return e
	}
	tree := func(es []store.Entry) gitpack.SHA {
		sort.Slice(es, func(i, j int) bool { return es[i].Name < es[j].Name })
		sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		putTree(rt.cache, store.NewTree(sha, es))
		return sha
	}
	dir := func(name string, sha gitpack.SHA) store.Entry {
		return store.Entry{Name: name, Mode: 0o40000, SHA: sha}
	}
	var many []store.Entry
	for i := range 300 {
		many = append(many, blob(fmt.Sprintf("f%03d", i), fmt.Sprintf("body %d", i), 0o100644))
	}
	deep := tree([]store.Entry{blob("b.txt", strings.Repeat("deep ", 100), 0o100644)})
	sub := tree([]store.Entry{blob("a.txt", "alpha", 0o100644), dir("deep", deep)})
	root := []store.Entry{
		blob("README", "hello readme\n", 0o100644), blob("run.sh", "#!/bin/sh\n", 0o100755), blob("link", "README", 0o120000),
		blob("empty.txt", "", 0o100644), dir("empty", tree(nil)), dir("sub", sub), dir("many", tree(many)),
		{Name: "mod", Mode: 0o160000, SHA: gitpack.Hash(gitpack.Blob, []byte("mod"))},
	}
	rt.root = tree(root)
	rt.cache.Store = bodies{m: blobs}
	if err := rt.cache.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.cache.Close() })
	rt.paths = []string{"README", "run.sh", "link", "empty.txt", "empty", "sub", "sub/a.txt", "sub/deep", "sub/deep/b.txt", "many", "many/f000", "many/f299", "mod"}
	return rt
}

func (rt *rawTree) open(t testing.TB, salt string) *VFS {
	t.Helper()
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8, InodeSalt: salt})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	return v
}

func oldBridge(v *VFS) fuse.RawFileSystem {
	ttl := time.Hour
	return fs.NewNodeFS(v.Root(), &fs.Options{EntryTimeout: &ttl, AttrTimeout: &ttl, NegativeTimeout: &ttl})
}

func hdr(id uint64) fuse.InHeader { return fuse.InHeader{NodeId: id} }

type side struct {
	name string
	fs   fuse.RawFileSystem
	ids  map[string]uint64
}

func (s *side) lookup(parent, name string) (fuse.Status, fuse.EntryOut) {
	var out fuse.EntryOut
	h := hdr(s.ids[parent])
	st := s.fs.Lookup(nil, &h, name, &out)
	return st, out
}

func (s *side) walk(t *testing.T, paths []string) {
	for _, p := range paths {
		parent, name := split(p)
		st, out := s.lookup(parent, name)
		if st != fuse.OK {
			t.Fatalf("%s: lookup %s = %v", s.name, p, st)
		}
		s.ids[p] = out.NodeId
	}
}

func noID(e fuse.EntryOut) fuse.EntryOut {
	e.NodeId = 0
	return e
}

type dirent struct {
	ino, off uint64
	typ      uint32
	name     string
	entry    fuse.EntryOut
}

func parseDirents(buf []byte, last uint64, off uint64, plus bool) []dirent {
	var out []dirent
	pos := 0
	for last != off && pos < len(buf) {
		var d dirent
		if plus {
			d.entry = noID(*(*fuse.EntryOut)(bytesPtr(buf[pos:])))
			pos += 128
		}
		d.ino = binary.LittleEndian.Uint64(buf[pos:])
		d.off = binary.LittleEndian.Uint64(buf[pos+8:])
		n := int(binary.LittleEndian.Uint32(buf[pos+16:]))
		d.typ = binary.LittleEndian.Uint32(buf[pos+20:])
		d.name = string(buf[pos+24 : pos+24+n])
		pos += 24 + (n+7)&^7
		out = append(out, d)
		off = d.off
	}
	return out
}

func (s *side) page(id string, fh, off uint64, size int, plus bool) (fuse.Status, []dirent, uint64) {
	buf := bytes.Repeat([]byte{0xEE}, size)
	l := fuse.NewDirEntryList(buf, off)
	in := fuse.ReadIn{InHeader: hdr(s.ids[id]), Fh: fh, Offset: off, Size: uint32(size)}
	var st fuse.Status
	if plus {
		st = s.fs.ReadDirPlus(nil, &in, l)
	} else {
		st = s.fs.ReadDir(nil, &in, l)
	}
	return st, parseDirents(buf, l.Offset, off, plus), l.Offset
}

func (s *side) openDir(id string) uint64 {
	var o fuse.OpenOut
	in := fuse.OpenIn{InHeader: hdr(s.ids[id])}
	if st := s.fs.OpenDir(nil, &in, &o); st != fuse.OK {
		panic(st)
	}
	return o.Fh
}

func TestRawBridgeAnswersLikeTheNodeBridge(t *testing.T) {
	t.Parallel()
	for _, salt := range []string{"", "layer"} {
		t.Run("salt="+salt, func(t *testing.T) {
			t.Parallel()
			rt := newRawTree(t)
			v := rt.open(t, salt)
			sides := []*side{{name: "old", fs: oldBridge(v), ids: map[string]uint64{"": 1}}, {name: "new", fs: newRawFS(v, time.Hour, nil), ids: map[string]uint64{"": 1}}}
			for _, s := range sides {
				s.walk(t, rt.paths)
			}
			compare := func(what string, f func(s *side) any) {
				t.Helper()
				a, b := f(sides[0]), f(sides[1])
				if !reflect.DeepEqual(a, b) {
					t.Errorf("%s:\nold %+v\nnew %+v", what, a, b)
				}
			}
			all := append([]string{""}, rt.paths...)
			for _, p := range all {
				compare("getattr "+p, func(s *side) any {
					var o fuse.AttrOut
					h := hdr(s.ids[p])
					st := s.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: h}, &o)
					return []any{st, o}
				})
				compare("readlink "+p, func(s *side) any {
					h := hdr(s.ids[p])
					b, st := s.fs.Readlink(nil, &h)
					return []any{b, st}
				})
				compare("open/read "+p, func(s *side) any {
					var res []any
					var o fuse.OpenOut
					in := fuse.OpenIn{InHeader: hdr(s.ids[p])}
					st := s.fs.Open(nil, &in, &o)
					res = append(res, st, o.OpenFlags)
					if st == fuse.OK {
						for _, off := range []uint64{0, 1, 5, 9, 12, 13, 400, 1 << 20} {
							buf := make([]byte, 64)
							r, st := s.fs.Read(nil, &fuse.ReadIn{InHeader: in.InHeader, Fh: o.Fh, Offset: off, Size: 64}, buf)
							var data []byte
							if r != nil {
								data, _ = r.Bytes(buf)
								data = append([]byte(nil), data...)
							}
							res = append(res, st, data)
						}
						for _, w := range []uint32{3, 4, 9} {
							var lo fuse.LseekOut
							st := s.fs.Lseek(nil, &fuse.LseekIn{InHeader: in.InHeader, Fh: o.Fh, Offset: 2, Whence: w}, &lo)
							res = append(res, st, lo.Offset)
						}
						res = append(res, s.fs.Flush(nil, &fuse.FlushIn{InHeader: in.InHeader, Fh: o.Fh}))
						s.fs.Release(nil, &fuse.ReleaseIn{InHeader: in.InHeader, Fh: o.Fh})
					}
					buf := make([]byte, 64)
					r, st := s.fs.Read(nil, &fuse.ReadIn{InHeader: hdr(s.ids[p]), Offset: 1, Size: 64}, buf)
					var data []byte
					if r != nil {
						data, _ = r.Bytes(buf)
						data = append([]byte(nil), data...)
					}
					var lo fuse.LseekOut
					ls := s.fs.Lseek(nil, &fuse.LseekIn{InHeader: hdr(s.ids[p]), Offset: 2, Whence: 3}, &lo)
					return append(res, st, data, ls, lo.Offset)
				})
				compare("misc "+p, func(s *side) any {
					h := hdr(s.ids[p])
					var sf fuse.StatfsOut
					st := s.fs.StatFs(nil, &h, &sf)
					_, xa := s.fs.GetXAttr(nil, &h, "user.x", nil)
					_, xl := s.fs.ListXAttr(nil, &h, nil)
					var res []any
					res = append(res, st, sf.Bsize, sf.Frsize, sf.NameLen, xa, xl,
						s.fs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: h}, "a", nil), s.fs.RemoveXAttr(nil, &h, "a"),
						s.fs.Fsync(nil, &fuse.FsyncIn{InHeader: h}), s.fs.FsyncDir(nil, &fuse.FsyncIn{InHeader: h}))
					for _, mask := range []uint32{1, 2, 4, 6} {
						for _, uid := range []uint32{0, 7, 9} {
							a := fuse.AccessIn{InHeader: fuse.InHeader{NodeId: h.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: uid, Gid: 8}}}, Mask: mask}
							res = append(res, s.fs.Access(nil, &a))
						}
					}
					return res
				})
				compare("erofs "+p, func(s *side) any {
					h := hdr(s.ids[p])
					var e fuse.EntryOut
					return []any{
						s.fs.Mkdir(nil, &fuse.MkdirIn{InHeader: h}, "n", &e), s.fs.Symlink(nil, &h, "t", "n", &e),
						s.fs.Create(nil, &fuse.CreateIn{InHeader: h}, "n", &fuse.CreateOut{}), s.fs.Unlink(nil, &h, "n"),
						s.fs.Rmdir(nil, &h, "n"), s.fs.Rename(nil, &fuse.RenameIn{InHeader: h, Newdir: 1}, "a", "b"),
						s.fs.SetAttr(nil, &fuse.SetAttrIn{InHeader: h}, &fuse.AttrOut{}),
						s.fs.Fallocate(nil, &fuse.FallocateIn{InHeader: h}), s.fs.Mknod(nil, &fuse.MknodIn{InHeader: h}, "n", &e),
						s.fs.Link(nil, &fuse.LinkIn{InHeader: h, Oldnodeid: h.NodeId}, "n", &e), s.fs.GetLk(nil, &fuse.LkIn{InHeader: h}, &fuse.LkOut{}),
						s.fs.SetLk(nil, &fuse.LkIn{InHeader: h}), s.fs.SetLkw(nil, &fuse.LkIn{InHeader: h}),
						s.fs.Ioctl(nil, &fuse.IoctlIn{InHeader: h}, nil, &fuse.IoctlOut{}, nil),
					}
				})
				compare("lookup "+p, func(s *side) any {
					var res []any
					for _, name := range []string{"README", "a.txt", "nothing", "f007", "deep"} {
						st, e := s.lookup(p, name)
						res = append(res, st, noID(e))
					}
					return res
				})
				compare("write "+p, func(s *side) any {
					n, st := s.fs.Write(nil, &fuse.WriteIn{InHeader: hdr(s.ids[p])}, []byte("x"))
					return []any{n, st}
				})
			}
			for _, p := range all {
				for _, plus := range []bool{false, true} {
					for _, size := range []int{150, 400, 1024, 4096, 1 << 16} {
						compare(fmt.Sprintf("readdir %q plus=%v size=%d", p, plus, size), func(s *side) any {
							fh := s.openDir(p)
							var res []any
							var off uint64
							for range 600 {
								st, ds, next := s.page(p, fh, off, size, plus)
								res = append(res, st, ds)
								if st != fuse.OK || len(ds) == 0 {
									break
								}
								off = next
							}
							for _, seek := range []uint64{5, 299, 300, 301, 9999} {
								st, ds, _ := s.page(p, s.openDir(p), seek, size, plus)
								res = append(res, "seek", seek, st, ds)
							}
							s.fs.ReleaseDir(&fuse.ReleaseIn{InHeader: hdr(s.ids[p]), Fh: fh})
							return res
						})
					}
				}
			}
		})
	}
}

func TestAnIdThatWasNeverIssuedAnswersESTALENotAPanic(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	v := rt.open(t, "")
	b := newRawFS(v, time.Hour, nil)
	stale, _ := nodeid.EntryID(nodeid.RootSlot, nodeid.MaxIndex)
	fileAsDir, _ := nodeid.EntryID(nodeid.RootSlot, 0)
	for _, id := range []uint64{0, 2, 3, 4, 1 << 40, 1<<63 + 1, ^uint64(0), uint64(stale), uint64(fileAsDir) + 2*1<<24} {
		h := hdr(id)
		var e fuse.EntryOut
		var a fuse.AttrOut
		var o fuse.OpenOut
		got := []fuse.Status{
			b.Lookup(nil, &h, "sub", &e), b.GetAttr(nil, &fuse.GetAttrIn{InHeader: h}, &a),
			b.Open(nil, &fuse.OpenIn{InHeader: h}, &o), b.OpenDir(nil, &fuse.OpenIn{InHeader: h}, &o),
			b.ReadDir(nil, &fuse.ReadIn{InHeader: h}, fuse.NewDirEntryList(make([]byte, 256), 0)),
			b.Mkdir(nil, &fuse.MkdirIn{InHeader: h}, "x", &e), b.StatFs(nil, &h, &fuse.StatfsOut{}),
		}
		_, rl := b.Readlink(nil, &h)
		_, rd := b.Read(nil, &fuse.ReadIn{InHeader: h, Size: 8}, make([]byte, 8))
		got = append(got, rl, rd)
		for i, st := range got {
			if st != fuse.Status(syscall.ESTALE) {
				t.Errorf("id %d, call %d answered %v, want ESTALE", id, i, st)
			}
		}
	}
}

func TestTwoPathsWithOneInodeNumberKeepTheirOwnBytes(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	v := rt.open(t, "")
	v.inoFn = func(p string) uint64 {
		if p == "sub/a.txt" || p == "README" {
			return 4242
		}
		return inoOf(p)
	}
	b := newRawFS(v, time.Hour, nil)
	read := func(parent uint64, name string) (uint64, uint64, string) {
		h := hdr(parent)
		var e fuse.EntryOut
		if st := b.Lookup(nil, &h, name, &e); st != fuse.OK {
			t.Fatalf("lookup %s = %v", name, st)
		}
		var o fuse.OpenOut
		in := fuse.OpenIn{InHeader: hdr(e.NodeId)}
		if st := b.Open(nil, &in, &o); st != fuse.OK {
			t.Fatal(st)
		}
		buf := make([]byte, 64)
		r, st := b.Read(nil, &fuse.ReadIn{InHeader: in.InHeader, Fh: o.Fh, Size: 64}, buf)
		if st != fuse.OK {
			t.Fatal(st)
		}
		data, _ := r.Bytes(buf)
		return e.NodeId, e.Ino, string(data)
	}
	id1, ino1, d1 := read(1, "README")
	var e fuse.EntryOut
	h := hdr(1)
	b.Lookup(nil, &h, "sub", &e)
	id2, ino2, d2 := read(e.NodeId, "a.txt")
	if ino1 != 4242 || ino2 != 4242 {
		t.Fatalf("the hook did not force a collision: %d %d", ino1, ino2)
	}
	if id1 == id2 || d1 != "hello readme\n" || d2 != "alpha" {
		t.Errorf("ids %d %d, bytes %q %q: the colliding files must keep distinct ids and their own bytes", id1, id2, d1, d2)
	}
}

func TestAHandleThatTheTableDoesNotKnowReleasesAndReadsFromTheNode(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	b := newRawFS(rt.open(t, ""), time.Hour, nil)
	h := hdr(1)
	var e fuse.EntryOut
	b.Lookup(nil, &h, "README", &e)
	b.Release(nil, &fuse.ReleaseIn{InHeader: hdr(e.NodeId), Fh: 99})
	buf := make([]byte, 64)
	r, st := b.Read(nil, &fuse.ReadIn{InHeader: hdr(e.NodeId), Fh: 99, Size: 64}, buf)
	if data, _ := r.Bytes(buf); st != fuse.OK || string(data) != "hello readme\n" {
		t.Errorf("read with an unknown handle = %q, %v", data, st)
	}
}

func TestInodeNumbersMatchTheGoldenFile(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	gen := func(mk func(*VFS) fuse.RawFileSystem) string {
		var got strings.Builder
		for _, salt := range []string{"", "layer"} {
			b := mk(rt.open(t, salt))
			ids := map[string]uint64{"": 1}
			for _, p := range append([]string{""}, rt.paths...) {
				var a fuse.AttrOut
				if p != "" {
					parent, name := split(p)
					var e fuse.EntryOut
					h := hdr(ids[parent])
					if st := b.Lookup(nil, &h, name, &e); st != fuse.OK {
						t.Fatal(st)
					}
					ids[p] = e.NodeId
				}
				b.GetAttr(nil, &fuse.GetAttrIn{InHeader: hdr(ids[p])}, &a)
				fmt.Fprintf(&got, "%q %q %d\n", salt, p, a.Ino)
			}
		}
		return got.String()
	}
	const golden = "testdata/ino.golden"
	if *update {
		if err := os.WriteFile(golden, []byte(gen(oldBridge)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	for name, mk := range map[string]func(*VFS) fuse.RawFileSystem{"node bridge": oldBridge, "raw bridge": func(v *VFS) fuse.RawFileSystem { return newRawFS(v, time.Hour, nil) }} {
		if got := gen(mk); got != string(want) {
			t.Errorf("%s: st_ino changed:\n%s\nwant:\n%s", name, got, want)
		}
	}
}

func TestAnUnknownBridgeIsRefusedBeforeTheMount(t *testing.T) {
	t.Parallel()
	v := newRawTree(t).open(t, "")
	if _, err := v.MountFUSE(t.Context(), t.TempDir(), MountOpts{Bridge: "nfs"}); err == nil {
		t.Error("a mount with an unknown bridge went on")
	}
}

func TestAReplayWithASmallerBufferSkipsNoEntry(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	s := &side{name: "new", fs: newRawFS(rt.open(t, ""), time.Hour, nil), ids: map[string]uint64{"": 1}}
	s.walk(t, []string{"many"})
	fh := s.openDir("many")
	_, first, next := s.page("many", fh, 0, 4096, false)
	if len(first) < 4 {
		t.Fatalf("first page holds %d entries", len(first))
	}
	if st, again, _ := s.page("many", fh, first[0].off, 150, false); st != fuse.OK || len(again) == 0 {
		t.Fatalf("replay = %v, %d entries", st, len(again))
	}
	seen := map[string]bool{}
	for _, d := range first {
		seen[d.name] = true
	}
	for off := next; ; {
		st, ds, n := s.page("many", fh, off, 4096, false)
		if st != fuse.OK || len(ds) == 0 {
			break
		}
		for _, d := range ds {
			seen[d.name] = true
		}
		off = n
	}
	if len(seen) != 300 {
		t.Errorf("a listing after a replay holds %d names, want 300", len(seen))
	}
}

type countingLog struct{ appends int }

func (c *countingLog) Append([]nodeid.Record) error { c.appends++; return nil }

func TestAReadDirPlusReplyTakesItsSlotsWithOneAppend(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	log := &countingLog{}
	b := newRawFS(rt.open(t, ""), time.Hour, log)
	h := fuse.InHeader{NodeId: 1}
	var o fuse.OpenOut
	b.OpenDir(nil, &fuse.OpenIn{InHeader: h}, &o)
	buf := make([]byte, 1<<16)
	if st := b.ReadDirPlus(nil, &fuse.ReadIn{InHeader: h, Fh: o.Fh, Size: uint32(len(buf))}, fuse.NewDirEntryList(buf, 0)); st != fuse.OK {
		t.Fatal(st)
	}
	if log.appends != 1 {
		t.Errorf("the first reply made %d appends for its 4 directories, want 1", log.appends)
	}
}

func TestAListingNeedsNoDirectoryHandle(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	s := &side{name: "new", fs: newRawFS(rt.open(t, ""), time.Hour, nil), ids: map[string]uint64{"": 1}}
	s.walk(t, []string{"many"})
	for _, off := range []uint64{0, 10} {
		if st, ds, _ := s.page("many", 777, off, 4096, false); st != fuse.OK || len(ds) == 0 || ds[0].off != off+1 {
			t.Errorf("offset %d with an unknown handle: %v, %d entries", off, st, len(ds))
		}
	}
}

func TestAHandleOfAnotherNodeIsNotUsed(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	s := &side{name: "new", fs: newRawFS(rt.open(t, ""), time.Hour, nil), ids: map[string]uint64{"": 1}}
	s.walk(t, []string{"README", "sub", "sub/a.txt"})
	var o fuse.OpenOut
	in := fuse.OpenIn{InHeader: hdr(s.ids["README"])}
	s.fs.Open(nil, &in, &o)
	buf := make([]byte, 64)
	r, st := s.fs.Read(nil, &fuse.ReadIn{InHeader: hdr(s.ids["sub/a.txt"]), Fh: o.Fh, Size: 64}, buf)
	if data, _ := r.Bytes(buf); st != fuse.OK || string(data) != "alpha" {
		t.Errorf("read of a.txt through the handle of README = %q, %v", data, st)
	}
	s.fs.Release(nil, &fuse.ReleaseIn{InHeader: hdr(s.ids["sub/a.txt"]), Fh: o.Fh})
	if s.fs.(*rawFS).handle(t.Context(), o.Fh, s.ids["README"]) == nil {
		t.Error("the handle of README was released by another node")
	}
}

func TestAnOverflowEntryJoinsTheNextReplysAppend(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	log := &countingLog{}
	b := newRawFS(rt.open(t, ""), time.Hour, log)
	h := fuse.InHeader{NodeId: 1}
	var o fuse.OpenOut
	b.OpenDir(nil, &fuse.OpenIn{InHeader: h}, &o)
	small := fuse.NewDirEntryList(make([]byte, 32), 0)
	b.ReadDir(nil, &fuse.ReadIn{InHeader: h, Fh: o.Fh, Size: 32}, small)
	buf := make([]byte, 1<<16)
	b.ReadDirPlus(nil, &fuse.ReadIn{InHeader: h, Fh: o.Fh, Offset: small.Offset, Size: uint32(len(buf))}, fuse.NewDirEntryList(buf, small.Offset))
	if log.appends != 1 {
		t.Errorf("the reply made %d appends, want 1", log.appends)
	}
}
