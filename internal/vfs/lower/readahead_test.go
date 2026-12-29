package lower

import (
	"errors"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

func TestReadAheadOfAFileInASmallDirectoryGoesOnWithTheFilesThatFollowIt(t *testing.T) {
	t.Parallel()
	c := store.NewCache(nil, t.TempDir())
	c.PrefetchN, c.PrefetchB = 4, 1<<20
	small := store.NewTree(gitpack.Hash(gitpack.Tree, []byte("small")), []store.Entry{blobEntry("a", "a"), blobEntry("b", "b")})
	putTree(c, small)
	es := []store.Entry{{Name: "small", Mode: 0o40000, SHA: small.SHA}}
	for _, n := range []string{"c", "d", "e", "f", "g", "h"} {
		es = append(es, blobEntry(n, n))
	}
	v := &VFS{c: c, rootTree: store.NewTree(gitpack.Hash(gitpack.Tree, []byte("root")), es), statMemo: map[gitpack.SHA]subStats{}}
	n := 0
	v.readAhead(t.Context(), "small/a")(func(store.Entry) bool { n++; return true })
	if n != 8 {
		t.Errorf("%d candidates, want the 2 files of the small directory and the 6 files after it", n)
	}
}

// doubled is a directory that names one subtree twice at each of 60 levels, over the entries of the last one.
func doubled(c *store.Cache, last ...store.Entry) gitpack.SHA {
	sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(last))
	putTree(c, store.NewTree(sha, last))
	for range 60 {
		es := []store.Entry{{Name: "a", Mode: 0o40000, SHA: sha}, {Name: "b", Mode: 0o40000, SHA: sha}}
		sha = gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		putTree(c, store.NewTree(sha, es))
	}
	return sha
}

func TestAWalkOfTheBaseEndsWhenATreeNamesOneSubtreeManyTimes(t *testing.T) {
	t.Parallel()
	for name, last := range map[string][]store.Entry{
		"no file":                 nil,
		"a file":                  {blobEntry("x", "x")},
		"a subtree not in memory": {{Name: "x", Mode: 0o40000, SHA: gitpack.Hash(gitpack.Tree, []byte("gone"))}},
	} {
		c := store.NewCache(nil, t.TempDir())
		es := []store.Entry{blobEntry("a", "a"), {Name: "b", Mode: 0o40000, SHA: doubled(c, last...)}}
		v := &VFS{c: c, rootTree: store.NewTree(gitpack.Hash(gitpack.Tree, store.EncodeTree(es)), es), statMemo: map[gitpack.SHA]subStats{}}
		n := 0
		v.readAhead(t.Context(), "a")(func(store.Entry) bool { n++; return n < 100 })
		if want := map[string]int{"a file": 100}[name]; n != want {
			t.Errorf("%s: %d candidates, want %d", name, n, want)
		}
	}
	c := store.NewCache(nil, t.TempDir())
	err := (&VFS{c: c}).baseLeaves(t.Context(), doubled(c, blobEntry("x", "x")), "d", upperdir.NewBudget(1<<20), map[string]store.Entry{})
	if !errors.Is(err, upperdir.ErrTooManyPaths) {
		t.Errorf("the files of the directory = %v, want ErrTooManyPaths", err)
	}
}
