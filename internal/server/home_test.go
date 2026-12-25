package server_test

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

// TestARepoWithAHomeElsewhereRefusesEveryRouteOfItsRefs covers a home that the server knows and one that it does not:
// neither may make this server act as the home.
func TestARepoWithAHomeElsewhereRefusesEveryRouteOfItsRefs(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(t.Context(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	e := newEnvFrom(t, testserver.Start(t, testserver.WithMeta(db), testserver.WithHomes("known"), testserver.WithSmallCommit()))
	for i, home := range []string{"known", "unknown"} {
		path := fmt.Sprintf("repo_%026d", i)
		if err := db.CreateRepo(t.Context(), meta.Repo{Path: path, Name: "n", Owner: "o1", Home: home}, repos.Text(path), ""); err != nil {
			t.Fatal(err)
		}
		repo, ws := repos.Text(path), fmt.Sprintf("ws%d", i)
		e.want(e.claim(ws, 1, repo), 200, "")
		node := e.NodeGrant(t, ws, 1, repo)
		op, read, write, merge, imp := e.operator(), e.readGrant(repo), e.WriteGrant(t, repo), e.MergeGrant(t, repo), e.importGrant(repo)
		swap := map[string]any{"expect": 0, "commit": commitA}
		landBody := map[string]any{"ref": "main", "base": commitA, "head": commitB}
		trial := map[string]any{"tip": commitA, "changes": []map[string]any{{"head": commitB, "base": commitA}}}
		for _, c := range []struct {
			method, path, token string
			body                any
		}{
			{"GET", "/v1/vcs/refs", node, nil},
			{"GET", "/v1/vcs/refs", read, nil},
			{"GET", "/v1/vcs/refs/main", node, nil},
			{"GET", "/v1/vcs/refs/main", merge, nil},
			{"PUT", "/v1/vcs/refs/main", node, swap},
			{"PUT", "/v1/vcs/refs/main", merge, swap},
			{"PUT", "/v1/vcs/refs/main", merge, map[string]any{"expect": 3, "commit": commitA}},
			{"PUT", "/v1/vcs/refs/refs/upstream/main", node, swap},
			{"DELETE", "/v1/vcs/refs/main?expect=1", node, nil},
			{"DELETE", "/v1/vcs/refs/main?expect=1", merge, nil},
			{"GET", "/v1/vcs/upstream/main", imp, nil},
			{"PUT", "/v1/vcs/upstream/main", imp, map[string]any{"commit": commitA}},
			{"PUT", "/v1/vcs/packs/" + strings.Repeat("0", 64), imp, map[string]any{}},
			{"PUT", "/v1/vcs/blobs/" + commitA, imp, map[string]any{}},
			{"PUT", "/v1/vcs/history-mark", imp, map[string]any{"commit": commitA}},
			{"GET", "/v1/repos/" + repo + "/protected-refs", op, nil},
			{"PUT", "/v1/repos/" + repo + "/protected-refs", op, map[string]any{"patterns": []string{"main"}}},
			{"GET", "/v1/repos/" + repo + "/positions/main/1", read, nil},
			{"GET", "/v1/repos/" + repo + "/commits/" + commitA + "/position?ref=main", read, nil},
			{"POST", "/v1/repos/" + repo + "/lands", merge, landBody},
			{"POST", "/v1/repos/" + repo + "/lands", write, landBody},
			{"POST", "/v1/repos/" + repo + "/lands:trial", merge, trial},
			{"DELETE", "/v1/repos/" + repo + "/lands/land_00000001", merge, nil},
		} {
			r := e.call(c.method, c.path, c.token, c.body)
			details, _ := r.body["error"].(map[string]any)["details"].(map[string]any)
			if r.status != 409 || r.code != "vcs_home_elsewhere" || details["home"] != home {
				t.Errorf("%s %s of a repo at %s = %d %v", c.method, c.path, home, r.status, r.body)
			}
		}
		for _, c := range []struct{ method, path string }{
			{"GET", "/info/refs?service=git-upload-pack"},
			{"GET", "/info/refs?service=git-receive-pack"},
			{"POST", "/git-upload-pack"},
			{"POST", "/git-receive-pack"},
		} {
			req, _ := http.NewRequestWithContext(t.Context(), c.method, e.url+"/git/native/"+path+".git"+c.path, nil)
			req.SetBasicAuth("x", write)
			req.Header.Set("Git-Protocol", "version=2")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			text, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != 409 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") || !strings.Contains(string(text), `"`+home+`"`) {
				t.Errorf("git %s %s of a repo at %s = %d %q", c.method, c.path, home, resp.StatusCode, text)
			}
		}

		tree := gitpack.Object{Type: gitpack.Tree}
		commit := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nauthor a <a@x> 1 +0000\ncommitter a <a@x> 1 +0000\n\nm\n", gitpack.Hash(tree.Type, nil))}
		sha := gitpack.Hash(commit.Type, commit.Data).String()
		cl := e.Client(node)
		if _, err := cl.PutObjects(t.Context(), []client.Object{{Type: "tree", Data: tree.Data}, {Type: "commit", Data: commit.Data}}); err != nil {
			t.Fatal(err)
		}
		if _, err := cl.SwapOpHeads(t.Context(), 0, []string{"aaaaaaaaaaaaaaaa"}); err != nil {
			t.Error(err)
		}
		e.want(e.call("PUT", "/v1/vcs/workspace", node, map[string]any{"op": "aaaaaaaaaaaaaaaa", "commit": sha, "generation": 1}), 204, "")
		e.want(e.call("GET", "/v1/vcs/commits/"+sha, read, nil), 200, "")
		if got := e.call("GET", "/v1/repos/"+path, op, nil); got.body["home"] != home {
			t.Errorf("repo = %v, want the home %s", got.body, home)
		}
	}
}

func TestAClaimNamesTheCreatorThatAHomeKnowsByAnID(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	op := e.Client(e.operator())
	claim := func(ws, creator string) error {
		_, err := op.Claim(t.Context(), ws, api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: repoText, Creator: creator})
		return err
	}
	for ws, creator := range map[string]string{"ws1": "ada@example.com", "ws2": ""} {
		if err := claim(ws, creator); err != nil {
			t.Fatal(err)
		}
		id, err := e.Meta.HomeActorID(t.Context(), "east", ws)
		if err != nil {
			t.Fatal(err)
		}
		want := api.HomeActor{ID: id, Home: "east", Creator: creator}
		if creator == "" {
			want.Workspace = ws
		}
		if got, err := op.HomeActor(t.Context(), id); err != nil || got != want {
			t.Errorf("the actor %s = %+v, %v, want %+v", id, got, err, want)
		}
		_, err = e.Client(e.MergeGrant(t, repoText)).HomeActor(t.Context(), id)
		failsWith(t, err, 403, api.CodeRepoForbidden)
	}
	for _, bad := range []string{"a\nb", "a\xff", strings.Repeat("a", 257)} {
		failsWith(t, claim("ws1", bad), 400, api.CodeInvalidBody)
	}
	_, err := op.HomeActor(t.Context(), "ha_none")
	failsWith(t, err, 404, api.CodeNotFound)
}

func TestPutRepoCreatesTheGivenPathOnce(t *testing.T) {
	t.Parallel()
	e := newEnvFrom(t, testserver.Start(t, testserver.InMemory(), testserver.WithHomes("east", "west")))
	op := e.Client(e.operator())
	here, there := "repo_"+strings.Repeat("a", 26), "repo_"+strings.Repeat("B", 26)
	put := func(path, name, owner, home string) error {
		var guards *api.HomeGuards
		if home != "" {
			guards = &api.HomeGuards{Forward: []string{"main"}}
		}
		return op.PutRepo(t.Context(), path, api.PutRepoRequest{Name: name, Owner: owner, Home: home, Guards: guards})
	}
	for range 2 {
		if err := put(here, "n", "o1", ""); err != nil {
			t.Fatal(err)
		}
		if err := put(there, "n", "o1", "east"); err != nil {
			t.Fatal(err)
		}
	}
	if ref, err := e.Client(e.readGrant(repos.Text(here))).Ref(t.Context(), "main"); err != nil || ref.Commit == "" {
		t.Errorf("main of a repo of this server = %+v, %v", ref, err)
	}
	if r := e.call("GET", "/v1/repos/"+here, e.operator(), nil); r.status != 200 || len(r.body) != 5 {
		t.Errorf("repo of this server = %d %v, want the five fields and no home", r.status, r.body)
	}
	for _, c := range [][4]string{{here, "m", "o1", ""}, {here, "n", "o2", ""}, {here, "n", "o1", "east"}, {there, "n", "o1", ""}, {there, "n", "o1", "west"}} {
		failsWith(t, put(c[0], c[1], c[2], c[3]), 409, api.CodeGenerationConflict)
	}
	byID := api.CreateRepoRequest{Name: "n", Owner: "o1", ID: "create-01"}
	if err := put(repos.PathOf(byID.ID), "n", "o1", "east"); err != nil {
		t.Fatal(err)
	}
	if r := e.call("POST", "/v1/repos", e.operator(), byID); r.status != 400 {
		t.Errorf("create by an id whose path has a home elsewhere = %d %v, want 400", r.status, r.body)
	}
	other := "repo_" + strings.Repeat("c", 26)
	for _, c := range [][4]string{{other, "n", "o1", "north"}, {other, "", "o1", ""}, {other, "n", "", ""}, {"repo_short", "n", "o1", ""}, {"x" + other, "n", "o1", ""}} {
		failsWith(t, put(c[0], c[1], c[2], c[3]), 400, api.CodeInvalidBody)
	}
	for _, req := range []api.PutRepoRequest{{Home: "east"}, {Guards: &api.HomeGuards{}}, {Home: "east", Guards: &api.HomeGuards{Fixed: []string{"a*b"}}}} {
		req.Name, req.Owner = "n", "o1"
		failsWith(t, op.PutRepo(t.Context(), other, req), 400, api.CodeInvalidBody)
	}
	if err := op.SetHomeGuards(t.Context(), there, api.HomeGuards{Fixed: []string{"v*"}}); err != nil {
		t.Fatal(err)
	}
	if err := put(there, "n", "o1", "east"); err != nil {
		t.Errorf("a repeat of the create after a change of the guards: %v", err)
	}
	if r, err := op.Repo(t.Context(), there); err != nil || r.Guards == nil || len(r.Guards.Forward) != 0 || !slices.Equal(r.Guards.Fixed, []string{"v*"}) {
		t.Errorf("the repo after the repeat = %+v, %v, want the guards of the operator", r, err)
	}
	failsWith(t, op.SetHomeGuards(t.Context(), there, api.HomeGuards{Forward: []string{"a*b"}}), 400, api.CodeInvalidBody)
	failsWith(t, op.SetHomeGuards(t.Context(), here, api.HomeGuards{}), 404, api.CodeNotFound)
	for _, path := range []string{here, there} {
		if _, err := op.DeleteRepo(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	failsWith(t, put(here, "n", "o1", ""), 410, api.CodeRepoDeleted)
	failsWith(t, put(there, "n", "o1", "east"), 410, api.CodeRepoDeleted)
	failsWith(t, e.Client(e.WriteGrant(t, repos.Text(other))).PutRepo(t.Context(), other, api.PutRepoRequest{Name: "n", Owner: "o1"}), 403, api.CodeRepoForbidden)
}
