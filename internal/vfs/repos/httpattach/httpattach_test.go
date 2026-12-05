package httpattach_test

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/vfs/repos"
	"github.com/majorcontext/motte/internal/vfs/repos/attachtest"
	"github.com/majorcontext/motte/internal/vfs/repos/httpattach"
	"github.com/majorcontext/motte/signing"
)

type stub struct {
	mu      sync.Mutex
	answers map[string]attach.Response
	failing map[string]bool
	seen    []attach.Request
}

func (s *stub) Respond(name string, r attach.Response) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answers[name] = r
}

func (s *stub) Fail(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failing[name] = true
}

func newStub(t *testing.T, node signing.Public, env attachtest.Env) (*stub, string) {
	t.Helper()
	s := &stub{answers: map[string]attach.Response{}, failing: map[string]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sig, err := base64.RawURLEncoding.DecodeString(r.Header.Get(attach.SignatureHeader))
		if err != nil || r.Header.Get(attach.KidHeader) != "node-1" {
			http.Error(w, "bad headers", http.StatusUnauthorized)
			return
		}
		req, err := attach.VerifyRequest(node, body, sig, env.Now)
		if err != nil || req.PodUID != env.PodUID || req.VolumeID != env.VolumeID || req.Workspace != env.Workspace {
			http.Error(w, "refused", http.StatusUnauthorized)
			return
		}
		s.mu.Lock()
		s.seen = append(s.seen, req)
		ans, ok := s.answers[req.Name]
		failing := s.failing[req.Name]
		s.mu.Unlock()
		switch {
		case failing:
			http.Error(w, "down", http.StatusInternalServerError)
		case !ok:
			_ = json.NewEncoder(w).Encode(attach.Response{Status: attach.NotFound})
		default:
			_ = json.NewEncoder(w).Encode(ans)
		}
	}))
	t.Cleanup(srv.Close)
	return s, srv.URL
}

func client(t *testing.T, env attachtest.Env, key *signing.Private, url string) *httpattach.Client {
	t.Helper()
	clk := quartz.NewMock(t)
	clk.Set(env.Now)
	return &httpattach.Client{URL: url, Kid: "node-1", Key: key, Verifier: env.Verifier, PodUID: env.PodUID, VolumeID: env.VolumeID, Workspace: env.Workspace, Clock: clk}
}

func TestAttacherConformance(t *testing.T) {
	t.Parallel()
	attachtest.Run(t, func(t *testing.T, env attachtest.Env) (repos.Attacher, attachtest.Control) {
		node, err := signing.Generate()
		if err != nil {
			t.Fatal(err)
		}
		s, url := newStub(t, node.Public(), env)
		return client(t, env, node, url), s
	})
}

func TestARequestSignedWithAnotherKeyIsRefusedByTheControlPlane(t *testing.T) {
	t.Parallel()
	node, other := mustKey(t), mustKey(t)
	env := attachtest.Env{PodUID: "pod-1", VolumeID: "vol-1", Workspace: "w1", Now: nowFixed}
	_, url := newStub(t, node.Public(), env)
	if got, err := client(t, env, other, url).Attach(t.Context(), "acme/widgets"); err == nil {
		t.Fatalf("Attach answered %+v", got)
	}
}

func TestTheRequestNamesThePodVolumeAndName(t *testing.T) {
	t.Parallel()
	node := mustKey(t)
	env := attachtest.Env{PodUID: "pod-1", VolumeID: "vol-1", Workspace: "w1", Now: nowFixed}
	s, url := newStub(t, node.Public(), env)
	c := client(t, env, node, url)
	for range 2 {
		if _, err := c.Attach(t.Context(), "acme/widgets"); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.seen) != 2 || s.seen[0].Name != "acme/widgets" || s.seen[0].Nonce == s.seen[1].Nonce {
		t.Fatalf("the control plane saw %+v, want two requests with distinct nonces", s.seen)
	}
}

var nowFixed = time.Unix(1_700_000_000, 0)

func mustKey(t *testing.T) *signing.Private {
	t.Helper()
	k, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestAGrantThatExpiresWhileTheRequestRunsIsRefused(t *testing.T) {
	t.Parallel()
	node, cp := mustKey(t), mustKey(t)
	env := attachtest.Env{PodUID: "pod-1", VolumeID: "vol-1", Workspace: "w1", Now: nowFixed,
		Verifier: grant.NewVerifier(grant.Key{Kid: "cp", Public: cp.Public(), Scopes: []grant.Scope{grant.ScopeAttach}})}
	clk := quartz.NewMock(t)
	clk.Set(env.Now)
	tok, err := grant.Signer{Kid: "cp", Key: cp}.Mint(grant.Claims{Scope: grant.ScopeAttach, WS: "w1", Epoch: 1, Repo: "n:a", Commit: strings.Repeat("a", 40),
		PodUID: env.PodUID, VolumeID: env.VolumeID, Name: "acme/widgets", Exp: env.Now.Add(time.Second).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clk.Advance(2 * time.Second)
		_ = json.NewEncoder(w).Encode(attach.Response{Status: attach.Ready, Grant: tok})
	}))
	t.Cleanup(srv.Close)
	c := &httpattach.Client{URL: srv.URL, Kid: "node-1", Key: node, Verifier: env.Verifier, PodUID: env.PodUID, VolumeID: env.VolumeID, Workspace: env.Workspace, Clock: clk}
	if got, err := c.Attach(t.Context(), "acme/widgets"); err == nil {
		t.Fatalf("Attach answered %+v for a grant that expired during the request", got)
	}
}
