package lower

import (
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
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
