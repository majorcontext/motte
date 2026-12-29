package server_test

import (
	"encoding/base64"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/nodekey"
	"go.majorcontext.com/motte/signing"
)

// nodeOf registers a new key for node and returns its signer.
func (e *env) nodeOf(node string) grant.Signer {
	e.t.Helper()
	priv, err := signing.Generate()
	if err != nil {
		e.t.Fatal(err)
	}
	e.want(e.putNodeKey(priv, node, time.Now()), 201, "")
	return grant.Signer{Kid: signing.KeyID(meta.NodeKidPrefix, priv.Public()), Key: priv}
}

func (e *env) putNodeKey(priv *signing.Private, node string, at time.Time) reply {
	e.t.Helper()
	body, sig, err := nodekey.Sign(priv, node, at)
	if err != nil {
		e.t.Fatal(err)
	}
	return e.call("POST", "/v1/node-keys", e.mint(e.Operator, grant.Claims{Scope: grant.ScopeNodeKey}), api.NodeKeyRequest{Request: base64.StdEncoding.EncodeToString(body), Signature: sig})
}

func contractANodeKeyWorksOnlyForThePlacementsOfItsNode(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	ws, repo := e.nameOf("ws1"), e.repoName()
	n1, n2 := e.nodeOf(e.nameOf("n1")), e.nodeOf(e.nameOf("n2"))
	at := func(s grant.Signer, epoch, placement uint64) string {
		return e.mint(s, grant.Claims{Scope: grant.ScopeNode, WS: ws, Epoch: epoch, Placement: placement, Repo: repo})
	}
	ticket := func(change func(*grant.Claims)) string {
		c := grant.Claims{Scope: grant.ScopeBind, WS: ws, Epoch: 1, Placement: 1, Repo: repo}
		if change != nil {
			change(&c)
		}
		return e.mint(e.Operator, c)
	}
	bind := func(token, ticket string) reply {
		return e.call("PUT", "/v1/workspaces/"+ws+"/binding", token, api.BindRequest{Ticket: ticket})
	}
	read := func(token string) reply { return e.call("GET", "/v1/vcs/refs", token, nil) }

	e.want(e.place(ws, 1, 1, "", repo), 200, "")
	for _, call := range []struct{ method, path string }{{"GET", "/v1/vcs/refs"}, {"GET", "/v1/repos"}} {
		e.want(e.call(call.method, call.path, at(n1, 1, 1), nil), 409, "vcs_not_bound")
	}
	e.want(e.call("PUT", "/v1/vcs/refs/new", at(n1, 1, 1), map[string]any{"expect": 0, "commit": commitA}), 409, "vcs_not_bound")
	e.want(read(at(n1, 1, 0)), 401, "unauthorized")
	e.want(read(ticket(nil)), 403, "vcs_repo_forbidden")

	for name, bad := range map[string]string{
		"none":              "",
		"another workspace": ticket(func(c *grant.Claims) { c.WS = e.nameOf("ws2") }),
		"another epoch":     ticket(func(c *grant.Claims) { c.Epoch = 2 }),
		"another placement": ticket(func(c *grant.Claims) { c.Placement = 2 }),
		"another repo":      ticket(func(c *grant.Claims) { c.Repo = e.nameOf("gh:acme/other") }),
		"over":              ticket(func(c *grant.Claims) { c.Exp = time.Now().Add(-time.Minute).Unix() }),
		"a node grant":      at(e.node, 1, 1),
		"of a node key":     e.mint(n1, grant.Claims{Scope: grant.ScopeBind, WS: ws, Epoch: 1, Placement: 1, Repo: repo}),
	} {
		t.Run("ticket "+name, func(t *testing.T) { e.want(bind(at(n1, 1, 1), bad), 403, "vcs_ticket_refused") })
	}
	e.want(bind(at(n1, 1, 2), ticket(nil)), 409, "vcs_claim_lost")
	e.want(bind(at(e.node, 1, 1), ticket(nil)), 401, "unauthorized")
	e.want(e.call("PUT", "/v1/workspaces/"+e.nameOf("ws2")+"/binding", at(n1, 1, 1), api.BindRequest{Ticket: ticket(nil)}), 401, "unauthorized")

	got, err := e.Client(at(n1, 1, 1)).Bind(t.Context(), ws, ticket(nil))
	if want := (api.Binding{Epoch: 1, Placement: 1, Node: e.nameOf("n1")}); err != nil || got != want {
		t.Fatalf("bind = %+v, %v; want %+v", got, err, want)
	}
	e.want(bind(at(n1, 1, 1), "no ticket"), 200, "")
	e.want(bind(at(n2, 1, 1), ticket(nil)), 409, "vcs_bound_elsewhere")
	e.want(read(at(n1, 1, 1)), 200, "")
	e.want(e.call("GET", "/v1/repos", at(n1, 1, 1), nil), 200, "")
	e.want(e.call("PUT", "/v1/vcs/refs/new", at(n1, 1, 1), map[string]any{"expect": 0, "commit": commitA}), 200, "")
	e.want(read(at(n2, 1, 1)), 409, "vcs_bound_elsewhere")
	e.want(read(at(e.node, 1, 1)), 200, "")
	if entries, _, err := testhook.Of(e.Server).Meta.Audit(t.Context(), meta.AuditFilter{Kid: n1.Kid}, "", 10); err != nil || len(entries) != 0 {
		t.Errorf("audit of the key = %+v, %v; want none for the writes of a node", entries, err)
	}

	e.want(e.place(ws, 1, 2, "", repo), 200, "")
	e.want(read(at(n1, 1, 1)), 409, "vcs_claim_lost")
	e.want(bind(at(n1, 1, 1), ticket(nil)), 409, "vcs_claim_lost")
	e.want(e.place(ws, 1, 3, e.nameOf("n2"), repo), 200, "")
	e.want(read(at(n2, 1, 3)), 200, "")

	e.want(e.call("DELETE", "/v1/keys/"+n2.Kid, e.operator(), nil), 204, "")
	e.want(read(at(n2, 1, 3)), 401, "unauthorized")
}

func contractARegistrationOfANodeKey(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	kid, node := signing.KeyID(meta.NodeKidPrefix, priv.Public()), e.nameOf("n9")
	body, sig, err := nodekey.Sign(priv, node, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	registrar := e.mint(e.Operator, grant.Claims{Scope: grant.ScopeNodeKey})
	for name, bad := range map[string]api.NodeKeyRequest{
		"another signature": {Request: base64.StdEncoding.EncodeToString(body), Signature: strings.Repeat("A", len(sig))},
		"another node":      {Request: base64.StdEncoding.EncodeToString([]byte(strings.Replace(string(body), node, "x", 1))), Signature: sig},
		"no base64":         {Request: "%", Signature: sig},
	} {
		t.Run(name, func(t *testing.T) { e.want(e.call("POST", "/v1/node-keys", registrar, bad), 400, "invalid_body") })
	}
	e.want(e.putNodeKey(priv, node, time.Now().Add(-6*time.Minute)), 400, "invalid_body")
	good := api.NodeKeyRequest{Request: base64.StdEncoding.EncodeToString(body), Signature: sig}
	e.want(e.call("POST", "/v1/node-keys", e.operator(), good), 403, "vcs_repo_forbidden")

	for _, status := range []int{http.StatusCreated, http.StatusOK} {
		e.want(e.putNodeKey(priv, node, time.Now()), status, "")
	}
	e.want(e.putNodeKey(priv, e.nameOf("n8"), time.Now()), 409, "vcs_key_revoked")
	out, err := e.Client(registrar).PutNodeKey(t.Context(), body, sig)
	end, _ := time.Parse(time.RFC3339, out.ExpiresAt)
	if left := time.Until(end); err != nil || out.Kid != kid || out.Node != node || left < 167*time.Hour || left > 168*time.Hour {
		t.Fatalf("registration = %+v, %v; want %s of %s for 7 days", out, err, kid, node)
	}
	e.nodeOf(node)
	third, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	e.want(e.putNodeKey(third, node, time.Now()), 409, "vcs_node_key_limit")

	keys, err := e.Client(e.operator()).Keys(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var found api.Key
	for _, k := range keys {
		if k.Kid == kid {
			found = k
		}
	}
	if found.Class != "node" || found.Node != node || found.ExpiresAt == "" {
		t.Errorf("listed key = %+v, want class node with an end", found)
	}
	e.want(e.call("DELETE", "/v1/keys/"+kid, e.operator(), nil), 204, "")
	e.want(e.putNodeKey(priv, node, time.Now()), 409, "vcs_key_revoked")
	e.want(e.putNodeKey(third, node, time.Now()), 201, "")
}
