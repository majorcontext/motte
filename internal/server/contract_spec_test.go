package server_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

type specRoute struct {
	pattern string
	scopes  []grant.Scope
	family  string
	open    bool
}

func specSection(t *testing.T, heading string) []string {
	t.Helper()
	raw, err := os.ReadFile("../../docs/architecture.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, ok := strings.Cut(string(raw), "\n"+heading+"\n")
	if !ok {
		t.Fatalf("docs/architecture.md has no section %q", heading)
	}
	if i := strings.Index(rest, "\n#"); i >= 0 {
		rest = rest[:i]
	}
	var rows []string
	for _, line := range strings.Split(rest, "\n") {
		if strings.HasPrefix(line, "| `") {
			rows = append(rows, line)
		}
	}
	if len(rows) == 0 {
		t.Fatalf("section %q has no table rows", heading)
	}
	return rows
}

func cells(row string) []string {
	parts := strings.Split(strings.Trim(row, "| "), "|")
	for i := range parts {
		parts[i] = strings.Trim(strings.TrimSpace(parts[i]), "`")
	}
	return parts
}

func specRoutes(t *testing.T) []specRoute {
	t.Helper()
	var out []specRoute
	for _, row := range specSection(t, "### Routes and scopes") {
		c := cells(row)
		if len(c) != 3 {
			t.Fatalf("route row %q has %d cells, want 3", row, len(c))
		}
		r := specRoute{pattern: c[0], family: c[2], open: c[1] == "none"}
		if !r.open && c[1] != "key of another server" {
			for _, s := range strings.Split(c[1], ",") {
				r.scopes = append(r.scopes, grant.Scope(strings.Trim(strings.TrimSpace(s), "`")))
			}
		}
		out = append(out, r)
	}
	return out
}

func sorted(s []grant.Scope) []grant.Scope {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}

func TestSpecRouteTableMatchesTheRegisteredRoutes(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(context.Background(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	srv := server.New(server.Config{Search: true, SmallCommit: true, HistoryPack: true, History: true, NodeKeys: true, DeviceKeys: &devicekey.Verifier{Keys: db}, Meta: db})
	t.Cleanup(srv.Close)
	registered := map[string][]grant.Scope{}
	for _, r := range server.Routes(srv) {
		registered[r.Pattern] = sorted(r.Scopes)
	}
	documented := map[string][]grant.Scope{}
	for _, r := range specRoutes(t) {
		if _, dup := documented[r.pattern]; dup {
			t.Errorf("route %s has two rows", r.pattern)
		}
		documented[r.pattern] = sorted(r.scopes)
	}
	edge, err := os.ReadFile("../../deploy/gcp/tofu/edge.tf")
	if err != nil {
		t.Fatal(err)
	}
	motte := string(regexp.MustCompile(`paths +=.*`).Find(edge))
	for p, scopes := range registered {
		top, _, below := strings.Cut(p[strings.Index(p, "/")+1:], "/")
		if !strings.Contains(motte, `"/`+top+`"`) || below && !strings.Contains(motte, `"/`+top+`/*"`) {
			t.Errorf("the URL map in edge.tf sends route %s to the other backend", p)
		}
		got, ok := documented[p]
		switch {
		case !ok:
			t.Errorf("route %s is registered with scopes %v and has no row in the spec table", p, scopes)
		case !slices.Equal(got, scopes):
			t.Errorf("route %s accepts %v, the spec table says %v", p, scopes, got)
		}
	}
	for p := range documented {
		if _, ok := registered[p]; !ok {
			t.Errorf("the spec table names route %s, which the service does not register", p)
		}
	}
}

func TestSpecErrorTableMatchesTheWireCodes(t *testing.T) {
	t.Parallel()
	src, err := os.ReadFile("../../api/api.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := map[string]bool{}
	for _, m := range regexp.MustCompile(`Code\w+\s+Code = "([^"]+)"`).FindAllStringSubmatch(string(src), -1) {
		declared[m[1]] = true
	}
	documented := map[string]bool{}
	for _, row := range specSection(t, "### Error codes") {
		c := cells(row)
		status, err := strconv.Atoi(c[1])
		if err != nil {
			t.Fatalf("row %q: %v", row, err)
		}
		documented[c[0]] = true
		if got := api.Code(c[0]).Status(); got != status {
			t.Errorf("code %s answers %d, the spec table says %d", c[0], got, status)
		}
	}
	for code := range declared {
		if !documented[code] {
			t.Errorf("code %s has no row in the spec error table", code)
		}
	}
	for code := range documented {
		if !declared[code] {
			t.Errorf("the spec error table names code %s, which api does not declare", code)
		}
	}
}

var pathValue = map[string]string{
	"sha": strings.Repeat("0", 40), "name": "main", "kind": "view", "id": "nosuchid", "key": strings.Repeat("0", 64),
	"pack_id": strings.Repeat("0", 64), "path": "nosuchrepo", "repo": url.PathEscape(repoText), "commit": commitA, "ref": "main", "n": "1", "branch": "main", "kid": "dk_" + strings.Repeat("0", 32),
}

func routePath(t *testing.T, pattern string) string {
	t.Helper()
	_, p, _ := strings.Cut(pattern, " ")
	return regexp.MustCompile(`\{(\w+)(\.\.\.)?\}`).ReplaceAllStringFunc(p, func(m string) string {
		v, ok := pathValue[strings.Trim(m, "{}.")]
		if !ok {
			t.Fatalf("route %s has the path parameter %s, which pathValue does not fill", pattern, m)
		}
		return v
	})
}

func routerMiss(r reply) bool {
	errBody, _ := r.body["error"].(map[string]any)
	msg, _ := errBody["message"].(string)
	return r.status == http.StatusNotFound && msg == "Not Found" || r.code == string(api.CodeMethodNotAllowed)
}

var matrixScopes = []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeWrite, grant.ScopeImport, grant.ScopeOperator, grant.ScopeMerge, grant.ScopeBind, grant.ScopeNodeKey}

func TestEveryRouteAcceptsExactlyTheScopesOfTheSpecTable(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithSearch(), testserver.WithSmallCommit(), testserver.WithHistoryPack(), testserver.WithHistory(), testserver.WithNodeKeys())
	})
	e.want(e.claim("ws1", 1, repoText), 200, "")
	unbound := grant.Claims{Scope: grant.ScopeBind, WS: pathValue["id"], Epoch: 1, Placement: 1, Repo: repoText}
	e.want(e.place(unbound.WS, 1, 1, "", repoText), 200, "")
	ticket := e.mint(e.Operator, unbound)
	unbound.Scope = grant.ScopeNode
	ofNodeKey := e.mint(e.nodeOf("n1"), unbound)
	tokens := map[grant.Scope]string{
		grant.ScopeNode: e.nodeGrant("ws1", 1), grant.ScopeRead: e.readGrant(repoText), grant.ScopeWrite: e.WriteGrant(t, repoText),
		grant.ScopeImport: e.importGrant(repoText), grant.ScopeOperator: e.operator(), grant.ScopeMerge: e.MergeGrant(t, repoText),
		grant.ScopeBind: ticket, grant.ScopeNodeKey: e.mint(e.Operator, grant.Claims{Scope: grant.ScopeNodeKey}),
	}
	for _, r := range specRoutes(t) {
		method, _, _ := strings.Cut(r.pattern, " ")
		path := routePath(t, r.pattern)
		if strings.HasPrefix(path, "/git/") {
			path = "/git/" + repoText + "/info/refs?service=git-upload-pack"
		}
		var body any
		if method != http.MethodGet {
			body = map[string]any{}
		}
		if r.open {
			t.Run(r.pattern+" with no grant", func(t *testing.T) {
				if got := e.call(method, path, "", body); routerMiss(got) || got.status >= 400 {
					t.Errorf("open route answered %d %s", got.status, got.code)
				}
			})
			continue
		}
		for _, sc := range matrixScopes {
			t.Run(fmt.Sprintf("%s with a %s grant", r.pattern, sc), func(t *testing.T) {
				token := tokens[sc]
				if r.pattern == "GET /v1/repos/{path}" && sc == grant.ScopeRead {
					token = e.readGrant("native:" + pathValue["path"])
				}
				if r.pattern == "PUT /v1/workspaces/{id}/binding" && sc == grant.ScopeNode {
					token = ofNodeKey
				}
				got := e.call(method, path, token, body)
				if routerMiss(got) {
					t.Fatalf("%s with a %s grant did not reach its handler: %d %s", r.pattern, sc, got.status, got.code)
				}
				if slices.Contains(r.scopes, sc) {
					if got.status == http.StatusUnauthorized || got.status == http.StatusForbidden && got.code == string(api.CodeRepoForbidden) {
						t.Errorf("%d %s %s with a %s grant, which the spec table allows", got.status, got.code, r.pattern, sc)
					}
				} else if got.status != http.StatusForbidden || got.code != string(api.CodeRepoForbidden) {
					t.Errorf("%d %s %s with a %s grant, want 403 vcs_repo_forbidden", got.status, got.code, r.pattern, sc)
				} else if text := fmt.Sprint(got.body); !strings.Contains(text, "message:the scope of the grant does not allow this call") {
					t.Errorf("%s with a %s grant = %s", r.pattern, sc, text)
				}
			})
		}
		t.Run(r.pattern+" with no grant", func(t *testing.T) {
			if got := e.call(method, path, "", body); got.status != http.StatusUnauthorized || got.code != string(api.CodeUnauthorized) {
				t.Errorf("%d %s, want 401 unauthorized", got.status, got.code)
			}
		})
	}
}
