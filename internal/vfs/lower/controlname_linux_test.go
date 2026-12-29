package lower

import (
	"io/fs"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

// controlTree is a commit tree that names directories of a version control tool at the root and below it.
func controlTree(t *testing.T) (*store.Cache, gitpack.SHA) {
	t.Helper()
	c := store.NewCache(nil, t.TempDir())
	tree := func(es ...store.Entry) gitpack.SHA {
		sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		putTree(c, store.NewTree(sha, es))
		return sha
	}
	dir := func(name string, sha gitpack.SHA) store.Entry {
		return store.Entry{Name: name, Mode: 0o40000, SHA: sha}
	}
	leaf := tree(blobEntry("config", "x"))
	d := tree(dir(".GIT", leaf), blobEntry("a", "a"), dir("git~1", leaf), dir("k", leaf), blobEntry("z", "z"))
	return c, tree(dir(".git", leaf), dir(".jj", leaf), dir("d", d), blobEntry("f", "f"))
}

func names(ds []dirent) (out []string) {
	for _, d := range ds {
		out = append(out, d.name)
	}
	return out
}

func TestAMountOfACommitLeavesOutTheDirectoriesOfTheTools(t *testing.T) {
	t.Parallel()
	c, root := controlTree(t)
	for _, layer := range []bool{false, true} {
		v, err := New(t.Context(), Config{Cache: c, Tree: root, Layer: layer})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		wantRoot, wantDir := []string{"d", "f"}, []string{"a", "k", "z"}
		if layer {
			wantRoot, wantDir = []string{".git", ".jj", "d", "f"}, []string{".GIT", "a", "git~1", "k", "z"}
		}
		for _, s := range []*side{{name: "node", fs: oldBridge(v)}, {name: "raw", fs: newRawFS(v, time.Hour, nil)}} {
			s.ids = map[string]uint64{"": 1}
			s.walk(t, []string{"d", "d/k"})
			for _, p := range []string{".git", ".jj", "d/.GIT", "d/git~1"} {
				parent, name := split(p)
				if st, out := s.lookup(parent, name); (st == fuse.OK && out.NodeId != 0) != layer {
					t.Errorf("layer %v: %s: lookup of %s = %v, node %d", layer, s.name, p, st, out.NodeId)
				}
			}
			for _, plus := range []bool{false, true} {
				for dir, want := range map[string][]string{"": wantRoot, "d": wantDir} {
					var got []string
					fh, size := s.openDir(dir), 40
					if plus {
						size = 170
					}
					for off := uint64(0); ; {
						st, ds, next := s.page(dir, fh, off, size, plus)
						if st != fuse.OK {
							t.Fatalf("layer %v: %s: page of %q at %d = %v", layer, s.name, dir, off, st)
						}
						if len(ds) == 0 {
							break
						}
						got, off = append(got, names(ds)...), next
					}
					if !reflect.DeepEqual(got, want) {
						t.Errorf("layer %v: %s: listing of %q (plus %v) = %q, want %q", layer, s.name, dir, plus, got, want)
					}
				}
			}
		}
		kids, err := v.BaseChildren(t.Context(), v.BaseRoot())
		if _, cerr := v.BaseChild(t.Context(), v.BaseRoot(), ".git"); err != nil || len(kids) != len(wantRoot) || (cerr == nil) != layer {
			t.Errorf("layer %v: %d children of the base, child .git = %v: %v", layer, len(kids), cerr, err)
		}
	}
}

func TestAMovedDirectoryHoldsOnlyTheEntriesThatTheMountShows(t *testing.T) {
	t.Parallel()
	c, root := controlTree(t)
	u := upperdir.NewMemFS()
	u.Put("moved", upperdir.MemNode{Mode: fs.ModeDir | 0o755, Xattr: map[string]string{upperdir.XattrRedirect: "/d"}})
	es, err := upperdir.Scan(t.Context(), u, "", UpperBase(c, root), nil)
	want := []ctl.DirtyEntry{{Path: "moved/a", Kind: "file"}, {Path: "moved/k/config", Kind: "file"}, {Path: "moved/z", Kind: "file"}}
	if got := DirtyFromUpper(es); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, %v\nwant %+v", got, err, want)
	}
	u = upperdir.NewMemFS()
	u.Put("d", upperdir.MemNode{Mode: fs.ModeDir | 0o755})
	u.Put("d/.GIT", upperdir.MemNode{Mode: fs.ModeDir | 0o755})
	u.Put("d/.GIT/mine", upperdir.MemNode{Mode: 0o644})
	u.Put("d/k", upperdir.MemNode{Mode: fs.ModeDir | 0o755})
	u.Put("d/k/mine", upperdir.MemNode{Mode: 0o644})
	es, err = upperdir.Scan(t.Context(), u, "", UpperBase(c, root), nil)
	want = []ctl.DirtyEntry{{Path: "d/.GIT", Kind: "dir", Opaque: true}, {Path: "d/.GIT/mine", Kind: "file"}, {Path: "d/k/mine", Kind: "file"}}
	if got := DirtyFromUpper(es); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("a directory over a left-out one: got %+v, %v\nwant %+v", got, err, want)
	}
}

func TestARecordedPathOfALeftOutEntryResolvesAndItsIdIsStale(t *testing.T) {
	t.Parallel()
	c, root := controlTree(t)
	open := func(layer bool) *VFS {
		v, err := New(t.Context(), Config{Cache: c, Tree: root, Layer: layer})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		return v
	}
	v := open(false)
	if n, err := v.BaseResolve(t.Context(), "d/git~1/config"); err != nil || n.Size() != 1 {
		t.Errorf("the recorded origin = %+v, %v", n, err)
	}
	was, next := newRawFS(open(true), time.Hour, nil), newRawFS(v, time.Hour, nil)
	old := &side{name: "old", fs: was, ids: map[string]uint64{"": 1}}
	old.walk(t, []string{".git", ".git/config", "d", "d/k", "d/k/config"})
	next.tbl, next.moved = was.tbl, true
	for p, want := range map[string]fuse.Status{".git": fuse.Status(syscall.ESTALE), ".git/config": fuse.Status(syscall.ESTALE), "d/k": fuse.OK, "d/k/config": fuse.OK} {
		var out fuse.AttrOut
		if st := next.GetAttr(nil, &fuse.GetAttrIn{InHeader: hdr(old.ids[p])}, &out); st != want {
			t.Errorf("the id of %s in the next process = %v, want %v", p, st, want)
		}
	}
}
