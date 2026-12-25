package server_test

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/identity/identitytest"
	"go.majorcontext.com/motte/identity/oidc"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/servertest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

const otherRepoText = "gh:acme/other"

func TestAPersonWithAReadGrantReadsTheRepositoryOverThePersonRoutes(t *testing.T) {
	t.Parallel()
	iss := identitytest.NewIssuer(t, "k1")
	v, _ := oidc.New(oidc.Config{Issuer: "https://t.test", Audience: "a", KeysURL: iss.URL, Header: "Cf-Access-Jwt-Assertion"})
	rules := identity.Rules{{Principals: []string{"r@x.test"}, Repos: []string{repoText}, Scope: "read"}, {Principals: []string{"w@x.test"}, Repos: []string{repoText}, Scope: "write"}, {Principals: []string{"a@x.test"}, Scope: "admin"}}
	ts := testserver.Start(t, testserver.WithRun(), testserver.WithSearch(), testserver.WithHistory(), testserver.WithIdentity(v, rules))
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o, p objSet
	c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
	o.upload(t, e, repoText)
	p.upload(t, e, otherRepoText)
	if err := e.Client(e.operator()).SetProtectedRefs(t.Context(), repoText, []string{"main"}); err != nil {
		t.Fatal(err)
	}
	_, _ = l.land(l.merge, "main", l.root, c1)
	servertest.WaitForPosition(t, ts, repoText, "main", c1)
	_, _ = e.Client(e.MergeGrant(t, otherRepoText)).SwapRef(t.Context(), "main", 0, p.commit(nil, "", "root"))
	commit, _ := l.reader.Commit(t.Context(), c1)
	blob := gitpack.Hash(gitpack.Blob, []byte("1")).String()
	tok, _ := l.Client(e.operator()).CreateUserToken(t.Context(), api.CreateUserTokenRequest{Principal: "d@x.test", Scope: "read", Repos: []string{repoText}})
	fill := func(path, repo string) string {
		r := strings.NewReplacer("/trees/{sha}", "/trees/"+commit.Tree, "/tree-index/{sha}", "/tree-index/"+commit.Tree, "/blobs/{sha}", "/blobs/"+blob, "{sha}", c1, "{commit}", c1, "{name...}", "main", "{ref}", "main", "{n}", "1", "{path...}", "a", "{repo}", url.PathEscape(repo))
		query := "?ref=main&repo="
		switch {
		case strings.Contains(path, "/diff"):
			query = "?to=" + c1 + "&first_parent=1&repo="
		case strings.Contains(path, "/log/"):
			query = "?first_parent=1&repo="
		}
		return r.Replace(path) + query + url.QueryEscape(repo)
	}
	body := map[string]any{"shas": []string{blob}, "commit": c1, "pattern": "1"}
	src, err := os.ReadFile("../../docs/architecture.md")
	listed := regexp.MustCompile("(?m)^Person routes: .*$").FindString(string(src))
	routes := regexp.MustCompile("`((?:GET|POST) [^`]+)`").FindAllStringSubmatch(listed, -1)
	if err != nil || len(routes) != 18 {
		t.Fatalf("the spec lists %d person routes, %v, want 18", len(routes), err)
	}
	for _, m := range routes {
		method, path, _ := strings.Cut(m[1], " ")
		for repo, want := range map[string]int{repoText: 200, otherRepoText: 403} {
			send := any(body)
			if strings.Contains(path, "merge-base") {
				send = map[string]any{"commits": []string{c1, c1}}
			}
			if r := e.call(method, fill(path, repo), tok.Token, send); r.status != want {
				t.Errorf("%s of %s answered %d, want %d", m[1], repo, r.status, want)
			}
		}
		if r := e.call(method, strings.Split(fill(path, ""), "?")[0], tok.Token, body); !strings.Contains(path, "{repo}") && r.status != 401 {
			t.Errorf("%s with no repository answered %d, want 401", m[1], r.status)
		}
	}
	for _, bad := range []string{"PUT /v1/vcs/refs/x", "POST /v1/vcs/objects", "PUT /v1/vcs/op-heads", "POST /v1/repos/{repo}/lands", "GET /v1/tokens"} {
		method, path, _ := strings.Cut(bad, " ")
		if r := e.call(method, fill(path, repoText), tok.Token, body); r.status != 401 && r.status != 403 {
			t.Errorf("%s answered %d, want 401 or 403", bad, r.status)
		}
	}
	if ev := fmt.Sprint(e.call("GET", fill("/v1/events", repoText), tok.Token, nil).body); !strings.Contains(ev, "repo:"+repoText) || strings.Contains(ev, otherRepoText) {
		t.Errorf("the events of the repository: %s", ev)
	}
	for who, want := range map[string]int{"r": 200, "w": 200, "a": 403} {
		req, _ := http.NewRequest("GET", e.url+fill("/v1/vcs/refs", repoText), nil)
		req.Header.Set("Cf-Access-Jwt-Assertion", iss.Sign(t, map[string]any{"iss": "https://t.test", "aud": "a", "email": who + "@x.test", "exp": time.Now().Add(time.Hour).Unix()}))
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != want {
			t.Errorf("person %s: %v %v, want %d", who, resp, err, want)
		}
	}
	if r := e.call("GET", fill("/v1/vcs/refs", otherRepoText), e.readGrant(repoText), nil); r.status != 403 {
		t.Errorf("a signed grant that names another repository answered %d, want 403", r.status)
	}
}
