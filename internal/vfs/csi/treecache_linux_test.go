//go:build linux

package csi

import (
	"path/filepath"
	"testing"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	telemetry "go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	volattr "go.majorcontext.com/motte/volume"
)

func TestWorkspacesKeepTreeCachesOfRepositoriesSeparate(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	caches := make([]*store.Cache, 0, 3)
	for _, repo := range []string{"a", "a", "b"} {
		ws, _, _ := p.assemble(p.workspaceOf(repo, "", telemetry.Telemetry{}), filepath.Join(p.StateDir, "ctl"), volattr.Publication{Repo: p.StateDir + repo}, gitpack.SHA{}, telemetry.Telemetry{})
		caches = append(caches, ws.Cache)
	}
	checkRepositoryTreeCaches(t, caches)
}

func TestReposConfigsKeepTreeCachesOfRepositoriesSeparate(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	w := transporttest.NewWorkspace(t, map[string]string{"README": "hello"})
	caches := make([]*store.Cache, 0, 3)
	for _, repo := range []string{"a", "a", "b"} {
		cfg, err := p.reposConfig(t.Context(), w.Cache.Store, grant.Claims{Repo: p.StateDir + repo, Commit: w.Base.String()}, telemetry.Telemetry{})
		if err != nil {
			t.Fatal(err)
		}
		c := store.NewCache(cfg.Store, cfg.CacheDir)
		c.Trees = cfg.Trees
		caches = append(caches, c)
	}
	checkRepositoryTreeCaches(t, caches)
}

func checkRepositoryTreeCaches(t *testing.T, caches []*store.Cache) {
	t.Helper()
	entries := []store.Entry{{Name: "file", Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(t.Name()))}}
	tree := store.NewTree(gitpack.Hash(gitpack.Tree, store.EncodeTree(entries)), entries)
	caches[0].AddTree(tree)
	if got := caches[1].CachedTree(t.Context(), tree.SHA); got != tree {
		t.Error("another workspace of the repository did not share its cached tree")
	}
	if got := caches[2].CachedTree(t.Context(), tree.SHA); got != nil {
		t.Fatal("another repository received the cached tree")
	}
	caches[2].AddTree(tree)
	if got := caches[2].CachedTree(t.Context(), tree.SHA); got != tree {
		t.Error("the second repository did not keep its own tree")
	}
}
