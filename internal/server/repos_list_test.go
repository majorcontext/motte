package server_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"testing"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
)

func listedPaths(t *testing.T, c *client.Client) []string {
	t.Helper()
	repos, err := c.Repos(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, len(repos))
	for i, r := range repos {
		paths[i] = r.Path
	}
	slices.Sort(paths)
	return paths
}

func listedTexts(t *testing.T, c *client.Client) []string {
	t.Helper()
	repos, err := c.Repos(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	texts := make([]string, len(repos))
	for i, r := range repos {
		texts[i] = r.Repo
	}
	slices.Sort(texts)
	return texts
}

func contractListReposAnswersWhatTheCredentialNames(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	ctx := context.Background()
	op := e.Client(e.operator())
	var paths []string
	for _, name := range []string{"a", "b", "c"} {
		p, err := op.CreateRepo(ctx, name, "o1")
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
	}
	all := slices.Sorted(slices.Values(paths))
	if got := listedPaths(t, op); !slices.Equal(got, all) {
		t.Errorf("operator sees %v, want all of %v", got, all)
	}
	for name, token := range map[string]string{"read": e.readGrant("native:" + paths[0]), "write": e.WriteGrant(t, "native:"+paths[1]), "merge": e.MergeGrant(t, "native:"+paths[2]), "import": e.importGrant("native:" + paths[0])} {
		want := []string{paths[0]}
		switch name {
		case "write":
			want = []string{paths[1]}
		case "merge":
			want = []string{paths[2]}
		}
		if got := listedPaths(t, e.Client(token)); !slices.Equal(got, want) {
			t.Errorf("%s grant sees %v, want %v", name, got, want)
		}
	}
	two, err := op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "dev@example.test", Scope: "read", Repos: []string{"native:" + paths[0], "native:" + paths[2]}})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := listedPaths(t, e.Client(two.Token)), slices.Sorted(slices.Values([]string{paths[0], paths[2]})); !slices.Equal(got, want) {
		t.Errorf("a token of two repositories sees %v, want %v", got, want)
	}
	admin, err := op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "admin@example.test", Scope: "admin"})
	if err != nil {
		t.Fatal(err)
	}
	if got := listedPaths(t, e.Client(admin.Token)); !slices.Equal(got, all) {
		t.Errorf("an admin token sees %v, want all of %v", got, all)
	}

	if _, err := op.Claim(ctx, "ws1", api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: "native:" + paths[0]}); err != nil {
		t.Fatal(err)
	}
	if got := listedPaths(t, e.Client(e.NodeGrant(t, "ws1", 1, "native:"+paths[0]))); !slices.Equal(got, []string{paths[0]}) {
		t.Errorf("a node grant sees %v, want %v", got, []string{paths[0]})
	}
	_, err = e.Client(e.NodeGrant(t, "ws1", 2, "native:"+paths[0])).Repos(ctx)
	refuses(t, err, client.ErrClaimLost, 409)

	pack, idx, _ := gitpack.Build([]gitpack.Object{{Type: gitpack.Blob, Data: []byte("hello")}})
	sum := sha256.Sum256(pack)
	if err := e.Client(e.importGrant(repoText)).ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	if got := listedTexts(t, e.Client(e.readGrant(repoText))); !slices.Equal(got, []string{repoText}) {
		t.Errorf("a read grant of an imported repository sees %v, want %v", got, []string{repoText})
	}
	if got := listedTexts(t, e.Client(e.readGrant("gh:acme/missing"))); len(got) != 0 {
		t.Errorf("a grant of a repository that holds nothing sees %v", got)
	}
	if got := listedTexts(t, op); len(got) != 4 || !slices.Contains(got, repoText) {
		t.Errorf("the operator sees %v, want the three native repositories and %s", got, repoText)
	}

	for _, size := range []int{1, 3} {
		var seen []string
		pages := 0
		for cursor := ""; ; pages++ {
			page, next, err := op.ReposPage(ctx, cursor, size)
			if err != nil || len(page) > size || pages > 4 {
				t.Fatalf("limit %d page %d: %d repositories, %v", size, pages, len(page), err)
			}
			for _, r := range page {
				seen = append(seen, r.Repo)
			}
			if next == "" {
				break
			}
			cursor = next
		}
		if want := (4 + size - 1) / size; pages+1 != want || len(seen) != 4 || len(slices.Compact(slices.Sorted(slices.Values(seen)))) != 4 || seen[3] != repoText {
			t.Errorf("limit %d: %d pages and %v: want %d pages, each repository once, the imported one last", size, pages+1, seen, want)
		}
	}
	for _, bad := range []string{"cursor=!!", "cursor=e30", "cursor=eyJwIjoieCJ9", "limit=0", "limit=1001", "limit=x"} {
		if r := e.call("GET", "/v1/repos?"+bad, e.operator(), nil); r.status != 400 || r.code != "invalid_body" {
			t.Errorf("%s answered %d %s, want 400 invalid_body", bad, r.status, r.code)
		}
	}
	if r := e.call("GET", "/v1/repos", "", nil); r.status != 401 {
		t.Errorf("no credential answered %d, want 401", r.status)
	}
	gone, kept := paths[2], paths[0]
	token, err := op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "dev@example.test", Scope: "read", Repos: []string{"native:" + gone, "native:" + kept, "gh:acme/widgets"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := op.DeleteRepo(ctx, gone); err != nil {
		t.Fatal(err)
	}
	if got, want := listedTexts(t, e.Client(token.Token)), []string{"gh:acme/widgets", "native:" + kept}; !slices.Equal(got, want) {
		t.Errorf("a token sees %v after one repository was deleted, want %v", got, want)
	}
}
