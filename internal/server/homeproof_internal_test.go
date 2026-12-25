package server

import (
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
)

// TestAProofStoresOneCommitAMinute covers a proof of many steps that would add a row for each.
func TestAProofStoresOneCommitAMinute(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sqlite.Open(ctx, sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	path := "repo_" + strings.Repeat("a", 26)
	if err := db.CreateRepo(ctx, meta.Repo{Path: path, Name: "n", Owner: "o", Home: "east", Guards: &meta.HomeGuards{}}, "main", strings.Repeat("b", 40)); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1700000000, 0)
	p := &proof{s: &Server{index: db}, h: &homePeer{ctx: ctx, now: func() time.Time { return at }}, repo: store.Repo{Prefix: repos.Prefix, Path: path}, kept: at}
	var want []string
	for i := range 10 {
		at = at.Add(25 * time.Second)
		sha := gitpack.SHA{byte(i + 1)}
		if err := p.add(sha); err != nil {
			t.Fatal(err)
		}
		if i%3 == 2 {
			want = append(want, sha.String())
		}
	}
	got, err := db.ProvenCommits(ctx, p.repo.String())
	if err != nil || !slices.Equal(got, want) || len(p.proven) != 10 {
		t.Errorf("stored = %v, %v after 10 steps in 250 s, want %v", got, err, want)
	}
}
