package server_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
)

func (e *env) place(ws string, epoch, placement uint64, node, repo string) reply {
	return e.call(http.MethodPut, "/v1/workspaces/"+ws+"/claim", e.operator(), api.ClaimRequest{Epoch: epoch, Placement: placement, Node: node, Owner: "o1", Repo: repo})
}

func (e *env) placeGrant(ws string, epoch, placement uint64) string {
	return e.mint(e.node, grant.Claims{Scope: grant.ScopeNode, WS: ws, Epoch: epoch, Placement: placement, Repo: e.repoName()})
}

func contractAHigherPlacementShutsOutTheEarlierOne(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	ws, repo := e.nameOf("ws1"), e.repoName()
	for _, c := range []struct {
		epoch, placement uint64
		node             string
		status           int
		code             string
	}{
		{1, 0, "n1", 400, "invalid_body"},
		{1, 1, "n 1", 400, "invalid_body"},
		{1, 1, strings.Repeat("n", 254), 400, "invalid_body"},
		{1, grant.MaxPlacement + 1, "", 400, "invalid_body"},
		{1, 1, "", 200, ""},
	} {
		e.want(e.place(ws, c.epoch, c.placement, c.node, repo), c.status, c.code)
	}
	first := e.placeGrant(ws, 1, 1)
	e.want(e.call("PUT", "/v1/vcs/refs/keep", first, map[string]any{"expect": 0, "commit": commitA}), 200, "")
	e.want(e.call("PUT", "/v1/vcs/refs/keep", e.placeGrant(ws, 1, 2), map[string]any{"expect": 1, "commit": commitB}), 409, "vcs_claim_lost")

	e.want(e.place(ws, 1, 2, "", repo), 200, "")
	for _, w := range []struct {
		name, method, path string
		body               any
	}{
		{"ref create", "PUT", "/v1/vcs/refs/new", map[string]any{"expect": 0, "commit": commitA}},
		{"op heads", "PUT", "/v1/vcs/op-heads", map[string]any{"expect_generation": 0, "heads": []string{"bbbbbbbbbbbbbbbb"}}},
		{"workspace report", "PUT", "/v1/vcs/workspace", map[string]any{"op": "aaaaaaaaaaaaaaaa", "commit": commitA, "generation": 1}},
		{"read", "GET", "/v1/vcs/refs", nil},
	} {
		t.Run(w.name, func(t *testing.T) { e.want(e.call(w.method, w.path, first, w.body), 409, "vcs_claim_lost") })
	}
	second := e.placeGrant(ws, 1, 2)
	e.want(e.call("GET", "/v1/vcs/refs", second, nil), 200, "")
	e.want(e.place(ws, 1, 1, "", repo), 409, "vcs_claim_lost")

	e.want(e.place(ws, 1, 2, "n1", repo), 200, "")
	e.want(e.place(ws, 1, 2, "n1", repo), 200, "")
	e.want(e.place(ws, 1, 2, "n2", repo), 409, "vcs_bound_elsewhere")

	read, err := e.Client(e.operator()).Claim(context.Background(), ws, api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: repo})
	if err != nil || read.Placement != 2 || read.Node != "n1" {
		t.Fatalf("a claim without a placement = %+v, %v; want placement 2 on n1", read, err)
	}
	e.want(e.call("GET", "/v1/vcs/refs", second, nil), 200, "")
	e.want(e.call("GET", "/v1/vcs/refs", e.nodeGrant(ws, 1), nil), 200, "")

	e.want(e.claim(ws, 2, repo), 200, "")
	e.want(e.call("GET", "/v1/vcs/refs", e.placeGrant(ws, 2, 2), nil), 409, "vcs_claim_lost")
	e.want(e.call("GET", "/v1/vcs/refs", e.nodeGrant(ws, 2), nil), 200, "")
}
