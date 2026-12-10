//go:build linux

package lower

import (
	"fmt"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type benchTree struct {
	root  gitpack.SHA
	cache *store.Cache
	paths []string
	dirs  []string
	jsons []string
}

func buildBenchTree(b *testing.B, nRoots, nPkgs int) *benchTree {
	bt := &benchTree{cache: store.NewCache(nil, b.TempDir())}
	blobs := map[gitpack.SHA][]byte{}
	file := func(name string, n int) store.Entry {
		data := []byte(fmt.Sprintf("%s %0*d", name, n, len(blobs)))
		e := store.Entry{Name: name, Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, data), Size: int64(len(data))}
		blobs[e.SHA] = data
		return e
	}
	tree := func(es []store.Entry) gitpack.SHA {
		sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		putTree(bt.cache, store.NewTree(sha, es))
		return sha
	}
	var roots []store.Entry
	for ri := range nRoots {
		rname := fmt.Sprintf("root%02d", ri)
		var pkgs []store.Entry
		for pi := range nPkgs {
			pname := fmt.Sprintf("pkg%04d", pi)
			base := path.Join(rname, pname)
			top := []store.Entry{file("LICENSE", 1100), file("README.md", 300), file("index.js", 300), file("package.json", 200)}
			for _, f := range top {
				bt.paths = append(bt.paths, path.Join(base, f.Name))
			}
			bt.jsons = append(bt.jsons, path.Join(base, "package.json"))
			for _, sub := range []string{"dist", "lib"} {
				var es []store.Entry
				for fi := range layerFiles {
					name := fmt.Sprintf("m%02d.js", fi)
					es = append(es, file(name, 300))
					bt.paths = append(bt.paths, path.Join(base, sub, name))
				}
				top = append(top, store.Entry{Name: sub, Mode: 0o40000, SHA: tree(es)})
				bt.dirs = append(bt.dirs, path.Join(base, sub))
			}
			pkgs = append(pkgs, store.Entry{Name: pname, Mode: 0o40000, SHA: tree(top)})
			bt.dirs = append(bt.dirs, base)
		}
		roots = append(roots, store.Entry{Name: rname, Mode: 0o40000, SHA: tree(pkgs)})
		bt.dirs = append(bt.dirs, rname)
	}
	bt.root = tree(roots)
	bt.cache.Store = bodies{m: blobs}
	if err := bt.cache.UseSegments(); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = bt.cache.Close() })
	var sampled []string
	for i := 0; i < len(bt.paths); i += 5 {
		sampled = append(sampled, bt.paths[i])
	}
	bt.paths = sampled
	return bt
}

type benchBridge struct {
	name string
	mk   func(b *testing.B, v *VFS) fuse.RawFileSystem
}

var benchBridges = []benchBridge{
	{"node", func(b *testing.B, v *VFS) fuse.RawFileSystem { return oldBridge(v) }},
	{"raw", func(b *testing.B, v *VFS) fuse.RawFileSystem { return newRawFS(v, time.Hour, nil) }},
	{"raw-filelog", func(b *testing.B, v *VFS) fuse.RawFileSystem {
		l, err := nodeid.CreateFileLog(filepath.Join(b.TempDir(), "nodes.log"), nodeid.Header{})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = l.Close() })
		return newRawFS(v, time.Hour, l)
	}},
}

type benchWalker struct {
	fs  fuse.RawFileSystem
	ids map[string]uint64
}

func (w *benchWalker) lookupPath(b *testing.B, p string) uint64 {
	if id, ok := w.ids[p]; ok {
		return id
	}
	parent, name := split(p)
	pid := w.lookupPath(b, parent)
	var e fuse.EntryOut
	h := fuse.InHeader{NodeId: pid}
	if st := w.fs.Lookup(nil, &h, name, &e); st != fuse.OK {
		b.Fatalf("lookup %s: %v", p, st)
	}
	w.ids[p] = e.NodeId
	return e.NodeId
}

func BenchmarkRawBridge(b *testing.B) {
	bt := buildBenchTree(b, layerRoots, layerPkgs)
	v, err := New(b.Context(), Config{Store: bt.cache.Store, Cache: bt.cache, Tree: bt.root, TreeTime: time.Unix(1, 0)})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(v.Close)
	fresh := func(br benchBridge) *benchWalker {
		return &benchWalker{fs: br.mk(b, v), ids: map[string]uint64{"": 1}}
	}
	for _, br := range benchBridges {
		b.Run("lookup-first/"+br.name, func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				w := fresh(br)
				b.StartTimer()
				for _, p := range bt.paths {
					w.lookupPath(b, p)
				}
			}
		})
		b.Run("lookup-warm/"+br.name, func(b *testing.B) {
			w := fresh(br)
			for _, p := range bt.paths {
				w.lookupPath(b, p)
			}
			b.ResetTimer()
			for range b.N {
				for _, p := range bt.paths {
					parent, name := split(p)
					var e fuse.EntryOut
					h := fuse.InHeader{NodeId: w.ids[parent]}
					if st := w.fs.Lookup(nil, &h, name, &e); st != fuse.OK {
						b.Fatal(st)
					}
				}
			}
		})
		b.Run("getattr/"+br.name, func(b *testing.B) {
			w := fresh(br)
			ids := make([]uint64, len(bt.paths))
			for i, p := range bt.paths {
				ids[i] = w.lookupPath(b, p)
			}
			b.ResetTimer()
			for range b.N {
				for _, id := range ids {
					var o fuse.AttrOut
					if st := w.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: id}}, &o); st != fuse.OK {
						b.Fatal(st)
					}
				}
			}
		})
		b.Run("readdirplus/"+br.name, func(b *testing.B) {
			buf := make([]byte, 1<<16)
			for range b.N {
				b.StopTimer()
				w := fresh(br)
				b.StartTimer()
				for _, d := range bt.dirs {
					id := w.lookupPath(b, d)
					var o fuse.OpenOut
					if st := w.fs.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: id}}, &o); st != fuse.OK {
						b.Fatal(st)
					}
					for off := uint64(0); ; {
						l := fuse.NewDirEntryList(buf, off)
						in := fuse.ReadIn{InHeader: fuse.InHeader{NodeId: id}, Fh: o.Fh, Offset: off, Size: uint32(len(buf))}
						if st := w.fs.ReadDirPlus(nil, &in, l); st != fuse.OK {
							b.Fatal(st)
						}
						if l.Offset == off {
							break
						}
						off = l.Offset
					}
					w.fs.ReleaseDir(&fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: id}, Fh: o.Fh})
				}
			}
		})
		b.Run("read-small/"+br.name, func(b *testing.B) {
			w := fresh(br)
			ids := make([]uint64, len(bt.jsons))
			for i, p := range bt.jsons {
				ids[i] = w.lookupPath(b, p)
			}
			buf := make([]byte, 4096)
			b.ResetTimer()
			for range b.N {
				for _, id := range ids {
					var o fuse.OpenOut
					h := fuse.InHeader{NodeId: id}
					if st := w.fs.Open(nil, &fuse.OpenIn{InHeader: h}, &o); st != fuse.OK {
						b.Fatal(st)
					}
					if _, st := w.fs.Read(nil, &fuse.ReadIn{InHeader: h, Fh: o.Fh, Size: 4096}, buf); st != fuse.OK {
						b.Fatal(st)
					}
					w.fs.Release(nil, &fuse.ReleaseIn{InHeader: h, Fh: o.Fh})
				}
			}
		})
	}
}
