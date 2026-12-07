package server

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/treeindex"
)

type contended struct {
	objects
	raw  []byte
	tree gitpack.SHA
	blob []byte
}

func (c *contended) TryReserve(int64) (func(), bool) { return nil, false }

func (c *contended) Reserve(context.Context, int64) (func(), error) { return func() {}, nil }

func (c *contended) Commit(_ context.Context, _ store.Repo, _ gitpack.SHA, grow func(int64) error) (store.CommitInfo, error) {
	return store.CommitInfo{Tree: c.tree}, grow(300)
}

func (c *contended) TreeIndex(_ context.Context, _ store.Repo, _ gitpack.SHA, ensure func(int64) error, idle func()) ([]byte, error) {
	idle()
	if err := ensure(8 << 10); err != nil {
		return nil, err
	}
	return c.raw, ensure(int64(len(c.raw)))
}

func (c *contended) BlobsEach(_ context.Context, _ store.Repo, shas []gitpack.SHA, grow func(int64) error, fn func(gitpack.SHA, []byte) error) error {
	for _, sha := range shas {
		if err := grow(int64(len(c.blob))); err != nil {
			return err
		}
		if err := fn(sha, c.blob); err != nil {
			return err
		}
	}
	return nil
}

func TestASearchThatBuildsItsTreeIndexBehindAQueueKeepsTheMemoryItWaitedFor(t *testing.T) {
	t.Parallel()
	blob := []byte("alpha\n")
	es := []treeindex.Entry{{Name: "a.go", Mode: 0o100644, ID: gitpack.Hash(gitpack.Blob, blob), Size: int64(len(blob))}}
	tree := gitpack.Hash(gitpack.Tree, treeindex.TreeBytes(es))
	raw, err := treeindex.Encode(tree, []treeindex.Tree{{ID: tree, Entries: es}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{objects: &contended{raw: raw, tree: tree, blob: blob}, limits: Limits{}.withDefaults(), clock: clock.Real(), logger: slog.Default()}
	rec := httptest.NewRecorder()
	body := `{"commit":"` + strings.Repeat("1", 40) + `","pattern":"alpha"}`
	err = s.searchTree(rec, httptest.NewRequest(http.MethodPost, "/v1/vcs/search", strings.NewReader(body)), call{})
	if err != nil || rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"a.go"`) {
		t.Errorf("a search whose every non-blocking reservation fails: %v %d %s", err, rec.Code, rec.Body.String())
	}
}
