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

func TestDeviceKeyNeverReachesTheStorePlaneOrEvents(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	device, _ := r.device(meta.KeyFile, "plane@x.test", r.Text)
	list, _ := http.NewRequest("GET", r.URL+"/v1/repos", nil)
	list.Header.Set("Authorization", "Bearer "+keyGrant(t, device, "dk_", "read", r.Text))
	resp, err := r.client.Do(list)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("the list of repositories with a device grant answered %v, %v, want 200", resp, err)
	}
	resp.Body.Close()
	for _, c := range []struct{ method, path string }{
		{"GET", "/v1/vcs/refs?repo=" + url.QueryEscape(r.Text)},
		{"GET", "/v1/events?repo=" + url.QueryEscape(r.Text)},
		{"PUT", "/v1/vcs/refs/x"},
	} {
		scope := "read"
		if c.method == "PUT" {
			scope = "write"
		}
		req, _ := http.NewRequest(c.method, r.URL+c.path, strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer "+keyGrant(t, device, "dk_", scope, r.Text))
		resp, err = r.client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 401 {
			t.Errorf("%s %s with a device grant answered %d, want 401", c.method, c.path, resp.StatusCode)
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
