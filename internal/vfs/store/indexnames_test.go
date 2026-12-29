package store_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/treeindex"
	"go.majorcontext.com/motte/internal/vfs/store"
)

func TestATreeIndexWithANameThatIsNoFileNameIsRefused(t *testing.T) {
	t.Parallel()
	for _, names := range [][]string{{"."}, {".."}, {"a/b"}} {
		var es []treeindex.Entry
		for _, n := range names {
			es = append(es, treeindex.Entry{Name: n, Mode: 0o100644, ID: gitpack.Hash(gitpack.Blob, nil)})
		}
		root := gitpack.Hash(gitpack.Tree, treeindex.TreeBytes(es))
		obj, err := treeindex.Encode(root, []treeindex.Tree{{ID: root, Entries: es}}, time.Unix(1, 0))
		if err != nil {
			t.Fatalf("%q: %v", names, err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(obj) }))
		ts, err := (&store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g")}).TreeIndex(t.Context(), root, 10)
		srv.Close()
		if !errors.Is(err, treeindex.ErrCorrupt) || ts != nil {
			t.Errorf("%q: %d trees, %v, want ErrCorrupt", names, len(ts), err)
		}
	}
}
