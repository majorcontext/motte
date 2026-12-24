package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

func TestAnImportRecordsAnUpstreamTipThatOnlyMovesForwardAndThatTheSearchIndexFollows(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	h := testhook.Of(ts)
	srv := server.New(server.Config{Meta: h.Meta, Bucket: h.Bucket, Verifier: h.Verifier, Search: true})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(web.Close)
	ts.URL = web.URL
	h.Settle = srv.Settle
	e := &env{Server: ts, Stack: h, t: t, url: web.URL, cp: ts.Operator, node: ts.Node}

	var o objSet
	one := o.commit(map[string]string{"a.go": "alpha\n"}, "", "one")
	two := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "alpha beta\n"}, "", "two", one)
	side := o.commit(map[string]string{"c.go": "beta\n"}, "", "side")
	o.upload(t, e, repoText)
	imp := e.importGrant(repoText)
	tip := func(commit string) reply {
		return e.call(http.MethodPut, "/v1/vcs/upstream/main", imp, map[string]any{"commit": commit})
	}
	for path, commit := range map[string]string{"main": "ABC", "refs/heads/main": one, strings.Repeat("b", 250): one} {
		e.want(e.call(http.MethodPut, "/v1/vcs/upstream/"+path, imp, map[string]any{"commit": commit}), 400, string(api.CodeInvalidBody))
	}
	e.want(tip(one), 200, "")
	r := tip(two)
	e.want(r, 200, "")
	if r.body["name"] != "refs/upstream/main" || r.body["commit"] != two {
		t.Fatalf("the upstream tip after a move forward: %v", r.body)
	}
	e.want(tip(one), 409, string(api.CodeNotFastForward))
	e.want(tip(side), 409, string(api.CodeNotFastForward))
	e.want(e.call(http.MethodPut, "/v1/vcs/upstream/main", imp, map[string]any{"commit": side, "replace": one}), 409, string(api.CodeGenerationConflict))

	gen := r.body["generation"]
	e.want(e.call(http.MethodPut, "/v1/vcs/refs/refs/upstream/main", e.MergeGrant(t, repoText), map[string]any{"expect": gen, "commit": side}), 403, string(api.CodeRefProtected))
	if _, err := e.Client(e.MergeGrant(t, repoText)).Land(context.Background(), repoText, api.LandRequest{Ref: "refs/upstream/main", Base: two, Head: side}); err == nil || !strings.Contains(err.Error(), string(api.CodeRefProtected)) {
		t.Fatalf("a land on the upstream tip: %v", err)
	}

	e.Settle()
	s := e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": two, "pattern": "beta"})
	e.want(s, 200, "")
	if s.body["index_tree"] == "" || s.body["index_tree"] != s.body["tree"] || !slices.Equal(files(s), []string{"b.go"}) {
		t.Fatalf("a search of the upstream tip: %v", s.body)
	}
	if r := e.call(http.MethodPut, "/v1/vcs/upstream/main", imp, map[string]any{"commit": side, "replace": two}); r.status != 200 || r.body["commit"] != side {
		t.Fatalf("a replace of the rewritten upstream tip: %d %v", r.status, r.body)
	}

	if err := e.Client(e.operator()).SetFixedRefs(context.Background(), repoText, []string{"refs/upstream/main"}); err != nil {
		t.Fatal(err)
	}
	three := o.commit(map[string]string{"c.go": "gamma\n"}, "", "three", side)
	o.upload(t, e, repoText)
	e.want(tip(three), 403, string(api.CodeRefFixed))
	e.want(e.call(http.MethodPut, "/v1/vcs/upstream/main", imp, map[string]any{"commit": two, "replace": side}), 403, string(api.CodeRefFixed))
	e.want(tip(side), 200, "")
	for _, commit := range []string{side, three} {
		e.want(e.call(http.MethodPut, "/v1/vcs/upstream/next", imp, map[string]any{"commit": commit}), 200, "")
	}
}
