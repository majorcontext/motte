package server_test

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/identity/identitytest"
	"go.majorcontext.com/motte/identity/oidc"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/server/servertest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
)

const otherKeyRepo = "native:other"

type countedKeys struct {
	meta.KeyStore
	fail  atomic.Bool
	calls atomic.Int64
}

func (c *countedKeys) Keys(ctx context.Context) ([]meta.Key, error) {
	c.calls.Add(1)
	if c.fail.Load() {
		return nil, fmt.Errorf("the registry is down")
	}
	return c.KeyStore.Keys(ctx)
}

type keyRig struct {
	*servertest.GitEnv
	store  meta.Store
	keys   *countedKeys
	v      *devicekey.Verifier
	client *http.Client
	root   string
	// serve, when set, answers in place of the server of the test, in process, so that a synctest bubble holds it.
	serve http.Handler
	// header is added to every request.
	header http.Header
}

// inProcess serves the requests of the rig from a server in the calling goroutine's bubble, over the stores of the
// test server, with no network.
func (r *keyRig) inProcess() {
	r.T.Helper()
	st := testhook.Of(r.Server)
	srv := server.New(server.Config{Meta: st.Meta, Bucket: st.Bucket, Verifier: st.Verifier, DeviceKeys: r.v})
	r.T.Cleanup(srv.Close)
	r.serve = srv.Handler()
}

func newKeyRig(t *testing.T, extra ...testserver.Option) *keyRig {
	t.Helper()
	v := &devicekey.Verifier{Now: time.Now}
	ts := testserver.Start(t, append(extra, testserver.WithDeviceKeys(v))...)
	e := servertest.EnvOf(t, ts)
	hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	path, err := e.Client(e.OperatorToken(), client.WithHTTPClient(hc)).CreateRepo(t.Context(), "widgets", "o1")
	if err != nil {
		t.Fatal(err)
	}
	r := &keyRig{GitEnv: &servertest.GitEnv{Env: e, Path: path, Text: "native:" + path}, store: testhook.Of(ts).Meta, v: v}
	r.keys = &countedKeys{KeyStore: r.store}
	v.Keys = r.keys
	ref, err := e.Client(e.ReadToken(r.Text), client.WithHTTPClient(hc)).Ref(t.Context(), "main")
	if err != nil {
		t.Fatal(err)
	}
	r.root = ref.Commit
	r.client = hc
	return r
}

func (r *keyRig) device(class meta.KeyClass, principal string, repos ...string) (*signing.Private, string) {
	r.T.Helper()
	priv, err := signing.Generate()
	if err != nil {
		r.T.Fatal(err)
	}
	k := meta.Key{Kid: signing.KeyID("dk_", priv.Public()), Principal: principal, Public: priv.Public().Raw(), Class: class, Scopes: []string{"read", "write"}, Repos: repos}
	if err := r.store.CreateKey(r.T.Context(), k, meta.Actor{}); err != nil {
		r.T.Fatal(err)
	}
	if err := r.v.Reload(r.T.Context()); err != nil {
		r.T.Fatal(err)
	}
	return priv, k.Kid
}

func keyGrant(t *testing.T, priv *signing.Private, prefix, scope, repo string) string {
	t.Helper()
	tok, err := grant.Signer{Kid: signing.KeyID(prefix, priv.Public()), Key: priv}.Mint(grant.Claims{Scope: grant.Scope(scope), Repo: repo, Exp: time.Now().Add(time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func delegate(t *testing.T, device, signer, agent *signing.Private, principal string, scopes, repos []string, iat, exp time.Time) string {
	t.Helper()
	d := grant.Delegation{Kid: signing.KeyID("dk_", device.Public()), AgentKey: base64.StdEncoding.EncodeToString(agent.Public().Raw()), AgentKid: signing.KeyID("ak_", agent.Public()), Principal: principal, Scopes: scopes, Repos: repos, Label: "box 7", Iat: iat.Unix(), Exp: exp.Unix()}
	body, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	payload := base64.RawURLEncoding.EncodeToString(body)
	sig, err := signer.Sign(grant.DelegationContext, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	return grant.DelegationPrefix + payload + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func (r *keyRig) gitURL(rest string) string {
	return "/git/native/" + r.Path + ".git/" + rest
}

// ask sends the credential as git does: the grant, then a space and the delegation, as the password of Basic.
func (r *keyRig) ask(method, path string, token string, body io.Reader) (int, string) {
	r.T.Helper()
	if r.serve != nil {
		req := httptest.NewRequest(method, path, body)
		req.SetBasicAuth("git", token)
		maps.Copy(req.Header, r.header)
		rec := httptest.NewRecorder()
		r.serve.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	req, err := http.NewRequest(method, r.URL+path, body)
	if err != nil {
		r.T.Fatal(err)
	}
	req.SetBasicAuth("git", token)
	maps.Copy(req.Header, r.header)
	resp, err := r.client.Do(req)
	if err != nil {
		r.T.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

func (r *keyRig) advertise(token string) int {
	r.T.Helper()
	status, _ := r.ask("GET", r.gitURL("info/refs?service=git-receive-pack"), token, nil)
	return status
}

func (r *keyRig) push(token, branch string) (int, string) {
	r.T.Helper()
	line := fmt.Sprintf("%s %s refs/heads/%s\x00report-status\n", strings.Repeat("0", 40), r.root, branch)
	head := "PACK\x00\x00\x00\x02\x00\x00\x00\x00"
	sum := sha1.Sum([]byte(head))
	return r.ask("POST", r.gitURL("git-receive-pack"), token, strings.NewReader(fmt.Sprintf("%04x%s0000%s%s", len(line)+4, line, head, sum[:])))
}

func (r *keyRig) audit(principal string) []meta.AuditEntry {
	r.T.Helper()
	rows, _, err := r.store.Audit(r.T.Context(), meta.AuditFilter{Principal: principal}, "", 10)
	if err != nil {
		r.T.Fatal(err)
	}
	return rows
}

func withDelegation(grantText, delegation string) string { return grantText + " " + delegation }

func TestDeviceKeyRoutesAndRights(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	now := time.Now()
	both := []string{r.Text, otherKeyRepo}
	cases := []struct {
		name   string
		want   int
		device meta.KeyClass
		repos  []string
		token  func(t *testing.T, device *signing.Private, p string) string
		audit  func(t *testing.T, rows []meta.AuditEntry, kid string)
	}{
		{name: "a device grant of write pushes a branch and the audit row names the device", want: 200, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string { return keyGrant(t, d, "dk_", "write", r.Text) },
			audit: func(t *testing.T, rows []meta.AuditEntry, kid string) {
				if len(rows) != 1 || rows[0].Actor.Device != kid || rows[0].Actor.Class != meta.KeyFile || rows[0].Actor.Agent != "" {
					t.Errorf("audit = %+v, want one row of the device %s with class file", rows, kid)
				}
			}},
		{name: "a device grant on a repository outside its entry", want: 401, device: meta.KeyFile, repos: []string{otherKeyRepo},
			token: func(t *testing.T, d *signing.Private, p string) string { return keyGrant(t, d, "dk_", "write", r.Text) }},
		{name: "a device grant of the scope operator", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string { return keyGrant(t, d, "dk_", "operator", "") }},
		{name: "an agent grant with its delegation pushes and the audit row names the agent and the label", want: 200, device: meta.KeyEnclave, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, d, a, p, []string{"read", "write"}, []string{r.Text}, now, now.Add(time.Hour)))
			},
			audit: func(t *testing.T, rows []meta.AuditEntry, kid string) {
				if len(rows) != 1 || rows[0].Actor.Device != kid || !strings.HasPrefix(rows[0].Actor.Agent, "ak_") || rows[0].Actor.Label != "box 7" || rows[0].Actor.Class != meta.KeyEnclave {
					t.Errorf("audit = %+v, want one row of device %s, an agent and the label", rows, kid)
				}
			}},
		{name: "an agent grant beyond the repositories of its delegation", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, d, a, p, []string{"write"}, []string{otherKeyRepo}, now, now.Add(time.Hour)))
			}},
		{name: "an agent grant with a delegation past its exp", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, d, a, p, []string{"write"}, []string{r.Text}, now.Add(-2*time.Hour), now.Add(-time.Hour)))
			}},
		{name: "an agent grant whose delegation an agent key signed", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, a, a, p, []string{"write"}, []string{r.Text}, now, now.Add(time.Hour)))
			}},
		{name: "an agent grant whose kid is not the agent kid of its delegation", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				tok, err := grant.Signer{Kid: fmt.Sprintf("ak_%032x", 7), Key: a}.Mint(grant.Claims{Scope: grant.ScopeWrite, Repo: r.Text, Exp: now.Add(time.Minute).Unix()})
				if err != nil {
					t.Fatal(err)
				}
				return withDelegation(tok, delegate(t, d, d, a, p, []string{"write"}, []string{r.Text}, now, now.Add(time.Hour)))
			}},
		{name: "a delegation whose principal is not the principal of the device entry", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, _ string) string {
				a := newPrivate(t)
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, d, a, "someone-else@x.test", []string{"write"}, []string{r.Text}, now, now.Add(time.Hour)))
			}},
		{name: "a delegation of a repository outside the device entry", want: 401, device: meta.KeyFile, repos: []string{r.Text},
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, d, a, p, []string{"write"}, []string{r.Text, otherKeyRepo}, now, now.Add(time.Hour)))
			}},
		{name: "a delegation of a scope outside the device entry", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, d, a, p, []string{"write", "land"}, []string{r.Text}, now, now.Add(time.Hour)))
			}},
		{name: "an agent whose kid an operator revoked", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, d *signing.Private, p string) string {
				a := newPrivate(t)
				if err := r.store.RevokeKey(t.Context(), signing.KeyID("ak_", a.Public()), meta.Actor{}); err != nil {
					t.Fatal(err)
				}
				if err := r.v.Reload(t.Context()); err != nil {
					t.Fatal(err)
				}
				return withDelegation(keyGrant(t, a, "ak_", "write", r.Text), delegate(t, d, d, a, p, []string{"write"}, []string{r.Text}, now, now.Add(time.Hour)))
			}},
		{name: "a registry entry whose kid is not the kid of its public key", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, _ *signing.Private, p string) string {
				named, signer := newPrivate(t), newPrivate(t)
				kid := signing.KeyID("dk_", named.Public())
				bad := meta.Key{Kid: kid, Principal: p, Public: signer.Public().Raw(), Class: meta.KeyFile, Scopes: []string{"read", "write"}, Repos: both}
				if err := r.store.CreateKey(t.Context(), bad, meta.Actor{}); err != nil {
					t.Fatal(err)
				}
				if err := r.v.Reload(t.Context()); err != nil {
					t.Fatal(err)
				}
				tok, err := grant.Signer{Kid: kid, Key: signer}.Mint(grant.Claims{Scope: grant.ScopeWrite, Repo: r.Text, Exp: now.Add(time.Minute).Unix()})
				if err != nil {
					t.Fatal(err)
				}
				return tok
			}},
		{name: "an agent grant with no delegation", want: 401, device: meta.KeyFile, repos: both,
			token: func(t *testing.T, _ *signing.Private, _ string) string {
				return keyGrant(t, newPrivate(t), "ak_", "write", r.Text)
			}},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			principal := fmt.Sprintf("row%d@x.test", i)
			device, kid := r.device(c.device, principal, c.repos...)
			status, body := r.push(c.token(t, device, principal), fmt.Sprintf("row%d", i))
			if status != c.want || c.want == 200 && !strings.Contains(body, fmt.Sprintf("ok refs/heads/row%d", i)) {
				t.Fatalf("push answered %d %q, want %d", status, body, c.want)
			}
			rows := r.audit(principal)
			if c.audit != nil {
				c.audit(t, rows, kid)
			} else if len(rows) != 0 {
				t.Errorf("a refused push wrote the audit rows %+v", rows)
			}
		})
	}
}

func newPrivate(t *testing.T) *signing.Private {
	t.Helper()
	p, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestDeviceKeyReachesOnlyTheReadsOfItsLine: a route that takes a registered key without a name in the spec would open
// writes or workspaces to every key that a person holds.
func TestDeviceKeyReachesOnlyTheReadsOfItsLine(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t, testserver.WithSearch(), testserver.WithHistory(), testserver.WithNodeKeys(), testserver.WithHistoryPack(), testserver.WithSmallCommit())
	var o servertest.Objects
	tip := o.Commit(map[string]string{"a": "needle"}, "", "c", r.root)
	tree, blob := o.Tree(map[string]string{"a": "needle"}), gitpack.Hash(gitpack.Blob, []byte("needle")).String()
	o.Upload(t, r.Server, r.Text)
	if _, err := r.Client(r.MergeGrant(t, r.Text)).SwapRef(t.Context(), "tip", 0, tip); err != nil {
		t.Fatal(err)
	}
	// Each answer holds a text that only a read of the right object gives.
	reads := map[string]struct{ path, body, holds string }{
		"GET /v1/vcs/refs":              {"/v1/vcs/refs", "", tip},
		"GET /v1/vcs/refs/{name...}":    {"/v1/vcs/refs/tip", "", tip},
		"GET /v1/vcs/commits/{sha}":     {"/v1/vcs/commits/" + tip, "", tree},
		"GET /v1/vcs/commit-walk/{sha}": {"/v1/vcs/commit-walk/" + tip, "", "commits"},
		"GET /v1/vcs/trees/{sha}":       {"/v1/vcs/trees/" + tree, "", blob},
		"GET /v1/vcs/tree-index/{sha}":  {"/v1/vcs/tree-index/" + tree, "", ""},
		"GET /v1/vcs/blobs/{sha}":       {"/v1/vcs/blobs/" + blob, "", "needle"},
		"POST /v1/vcs/search":           {"/v1/vcs/search", `{"commit":"` + tip + `","pattern":"needle"}`, "needle"},
	}
	ask := func(method, path, repo, token, body string) (int, string) {
		if repo != "" {
			path += "?repo=" + url.QueryEscape(repo)
		}
		return r.ask(method, path, token, strings.NewReader(body))
	}
	device, _ := r.device(meta.KeyFile, "plane@x.test", r.Text)
	read, write := keyGrant(t, device, "dk_", "read", r.Text), keyGrant(t, device, "dk_", "write", r.Text)
	past, err := grant.Signer{Kid: signing.KeyID("dk_", device.Public()), Key: device}.Mint(grant.Claims{Scope: grant.ScopeRead, Repo: r.Text, Exp: time.Now().Add(-time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	both, _ := r.device(meta.KeyFile, "both@x.test", r.Text, otherKeyRepo)
	none, _ := r.device(meta.KeyFile, "none@x.test")
	gone, goneKid := r.device(meta.KeyFile, "gone@x.test", r.Text)
	if err := r.store.RevokeKey(t.Context(), goneKid, meta.Actor{}); err != nil {
		t.Fatal(err)
	}
	if err := r.v.Reload(t.Context()); err != nil {
		t.Fatal(err)
	}
	agent, now := newPrivate(t), time.Now()
	delegated := withDelegation(keyGrant(t, agent, "ak_", "read", r.Text), delegate(t, device, device, agent, "plane@x.test", []string{"read"}, []string{r.Text}, now, now.Add(time.Hour)))

	src, err := os.ReadFile("../../docs/architecture.md")
	if err != nil {
		t.Fatal(err)
	}
	var listed []string
	for _, m := range regexp.MustCompile("`((?:GET|POST) [^`]+)`").FindAllStringSubmatch(regexp.MustCompile("(?m)^Registered key reads: .*$").FindString(string(src)), -1) {
		listed = append(listed, m[1])
	}
	slices.Sort(listed)
	if want := slices.Sorted(maps.Keys(reads)); !slices.Equal(listed, want) {
		t.Errorf("the spec lists the reads %v, want %v", listed, want)
	}
	outside := regexp.MustCompile(`^(GET|POST) /git/|^GET /v1/repos$|^GET /v1/repos/\{repo\}/(files|positions|commits)/`)
	for _, route := range specRoutes(t) {
		method, path, _ := strings.Cut(route.pattern, " ")
		c, allowed := reads[route.pattern]
		if !allowed {
			if route.open || outside.MatchString(route.pattern) {
				continue
			}
			for scope, token := range map[string]string{"read": read, "write": write} {
				if status, _ := ask(method, strings.NewReplacer("{repo}", url.PathEscape(r.Text), "{path}", r.Path, "{", "", "}", "", "...", "").Replace(path), r.Text, token, "{}"); status != 401 {
					t.Errorf("%s with a device grant of %s answered %d, want 401", route.pattern, scope, status)
				}
			}
			continue
		}
		for _, k := range []struct {
			name, repo, token string
			want              int
		}{
			{"a device", r.Text, read, 200},
			{"an agent", r.Text, delegated, 200},
			{"a grant of write", r.Text, write, 403},
			{"another repository of the key in the request", otherKeyRepo, keyGrant(t, both, "dk_", "read", r.Text), 403},
			{"a grant of a repository outside the key", otherKeyRepo, keyGrant(t, device, "dk_", "read", otherKeyRepo), 401},
			{"no repository in the request", "", read, 401},
			{"a key with no repositories", r.Text, keyGrant(t, none, "dk_", "read", r.Text), 401},
			{"a revoked key", r.Text, keyGrant(t, gone, "dk_", "read", r.Text), 401},
			{"an expired grant", r.Text, past, 401},
		} {
			if status, body := ask(method, c.path, k.repo, k.token, c.body); status != k.want || status == 200 && !strings.Contains(body, c.holds) {
				t.Errorf("%s with %s answered %d %.200q, want %d with %q", route.pattern, k.name, status, body, k.want, c.holds)
			}
		}
	}
	if status, _ := ask("GET", "/v1/repos", "", read, ""); status != 200 {
		t.Errorf("the list of repositories with a device grant answered %d, want 200", status)
	}
	// Git answers 404 for a repository that holds objects and no ref.
	o.Commit(map[string]string{"a": "needle"}, "", "c", r.root)
	o.Upload(t, r.Server, otherRepoText)
	imported, _ := r.device(meta.KeyFile, "imported@x.test", otherRepoText)
	for pattern, c := range reads {
		method, _, _ := strings.Cut(pattern, " ")
		want := 200
		switch pattern {
		case "GET /v1/vcs/refs":
			c.holds = `"refs":[]`
		case "GET /v1/vcs/refs/{name...}":
			want = 404
		}
		if status, body := ask(method, c.path, otherRepoText, keyGrant(t, imported, "dk_", "read", otherRepoText), c.body); status != want || status == 200 && !strings.Contains(body, c.holds) {
			t.Errorf("%s of a repository with no ref answered %d %.200q, want %d with %q", pattern, status, body, want, c.holds)
		}
		if status, _ := ask(method, c.path, otherRepoText, keyGrant(t, device, "dk_", "read", otherRepoText), c.body); status != 401 {
			t.Errorf("%s of a repository with no ref, outside the key, answered %d, want 401", pattern, status)
		}
	}
	if _, err := r.Client(r.OperatorToken()).DeleteRepo(t.Context(), r.Path); err != nil {
		t.Fatal(err)
	}
	for pattern, c := range reads {
		method, _, _ := strings.Cut(pattern, " ")
		if status, _ := ask(method, c.path, r.Text, keyGrant(t, device, "dk_", "read", r.Text), c.body); status != 404 {
			t.Errorf("%s of a deleted repository answered %d, want 404", pattern, status)
		}
	}
}

func TestDeviceKeyRevocationReachesAnAgentWithinOneReload(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	synctest.Test(t, func(t *testing.T) {
		r.T = t
		r.inProcess()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { r.v.Run(ctx); close(done) }()
		defer func() { cancel(); <-done }()
		device, kid := r.device(meta.KeyFile, "rev@x.test", r.Text)
		agent := newPrivate(t)
		now := time.Now()
		token := withDelegation(keyGrant(t, agent, "ak_", "write", r.Text), delegate(t, device, device, agent, "rev@x.test", []string{"write"}, []string{r.Text}, now, now.Add(time.Hour)))
		if got := r.advertise(token); got != 200 {
			t.Fatalf("the agent before the revocation answered %d, want 200", got)
		}
		if err := r.store.RevokeKey(t.Context(), kid, meta.Actor{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(6 * time.Second)
		synctest.Wait()
		token = withDelegation(keyGrant(t, agent, "ak_", "write", r.Text), delegate(t, device, device, agent, "rev@x.test", []string{"write"}, []string{r.Text}, now, now.Add(time.Hour)))
		if got := r.advertise(token); got != 401 {
			t.Errorf("the agent one reload after the revocation of its device answered %d, want 401", got)
		}
	})
}

func TestDeviceKeyRegistryOutage(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	synctest.Test(t, func(t *testing.T) {
		r.T = t
		r.inProcess()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { r.v.Run(ctx); close(done) }()
		defer func() { cancel(); <-done }()
		device, _ := r.device(meta.KeyFile, "out@x.test", r.Text)
		ask := func() int { return r.advertise(keyGrant(t, device, "dk_", "write", r.Text)) }
		if got := ask(); got != 200 {
			t.Fatalf("before the outage %d, want 200", got)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		r.keys.fail.Store(true)
		time.Sleep(59 * time.Second)
		synctest.Wait()
		if got := ask(); got != 200 {
			t.Errorf("59 s into the outage %d, want 200", got)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got := ask(); got != 401 {
			t.Errorf("61 s into the outage %d, want 401", got)
		}
		r.keys.fail.Store(false)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if got := ask(); got != 200 {
			t.Errorf("after the registry came back %d, want 200", got)
		}
	})
}

func TestDeviceKeyUnknownKidsCauseOneReloadAndAreRemembered(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	synctest.Test(t, func(t *testing.T) {
		r.T = t
		r.inProcess()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { r.v.Run(ctx); close(done) }()
		defer func() { cancel(); <-done }()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		before := r.keys.calls.Load()
		stranger := newPrivate(t)
		strangers := make([]string, 100)
		for i := range strangers {
			tok, err := grant.Signer{Kid: fmt.Sprintf("dk_%032x", i), Key: stranger}.Mint(grant.Claims{Scope: grant.ScopeWrite, Repo: r.Text, Exp: time.Now().Add(time.Minute).Unix()})
			if err != nil {
				t.Fatal(err)
			}
			strangers[i] = tok
			if got := r.advertise(strangers[i]); got != 401 {
				t.Fatalf("a stranger answered %d, want 401", got)
			}
		}
		if n := r.keys.calls.Load() - before; n > 1 {
			t.Errorf("100 unknown kids in one second caused %d reloads, want at most 1", n)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		before = r.keys.calls.Load()
		r.advertise(strangers[0])
		if n := r.keys.calls.Load() - before; n != 0 {
			t.Errorf("a kid that the last reload did not find caused %d reloads within the negative cache, want 0", n)
		}
	})
}

func TestDeviceKeyRefusedForARepositoryDoesNotMarkAnOIDCPush(t *testing.T) {
	t.Parallel()
	iss := identitytest.NewIssuer(t, "k1")
	v, _ := oidc.New(oidc.Config{Issuer: "https://t.test", Audience: "a", KeysURL: iss.URL, Header: "Cf-Access-Jwt-Assertion"})
	rules := identity.Rules{{Principals: []string{"oidc@x.test"}, Repos: []string{""}, Scope: "write"}}
	r := newKeyRig(t, testserver.WithIdentity(v, rules))
	rules[0].Repos[0] = r.Text
	device, _ := r.device(meta.KeyFile, "dev2@x.test", otherKeyRepo)
	r.header = http.Header{"Cf-Access-Jwt-Assertion": {iss.Sign(t, map[string]any{"iss": "https://t.test", "aud": "a", "email": "oidc@x.test", "exp": time.Now().Add(time.Hour).Unix()})}}
	status, body := r.push(keyGrant(t, device, "dk_", "write", otherKeyRepo), "viaoidc")
	if status != 200 || !strings.Contains(body, "ok refs/heads/viaoidc") {
		t.Fatalf("the push of the OIDC person answered %d %q, want 200", status, body)
	}
	if rows := r.audit("dev2@x.test"); len(rows) != 0 {
		t.Errorf("the push of the OIDC person wrote the audit rows %+v of the device that was refused for the repository", rows)
	}
}
