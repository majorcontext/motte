package server_test

import (
	"context"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/servertest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

type objSet struct{ objs servertest.Objects }

func (o *objSet) add(t gitpack.Type, data []byte) string { return o.objs.Add(t, data) }

func (o *objSet) tree(files map[string]string) string { return o.objs.Tree(files) }

func (o *objSet) commit(files map[string]string, extra, msg string, parents ...string) string {
	return o.objs.Commit(files, extra, msg, parents...)
}

func (o *objSet) upload(t testing.TB, e *env, repo string) {
	t.Helper()
	o.objs.Upload(t, e.Server, repo)
}

// landEnv is a repository whose ref main is at an empty root commit.
type landEnv struct {
	*env
	repo                 string
	root                 string
	merge, write, reader *client.Client
}

func newLandEnv(t *testing.T, e *env) *landEnv { return newLandEnvOf(t, e, e.repoName()) }

func newLandEnvOf(t *testing.T, e *env, repo string) *landEnv {
	t.Helper()
	l := &landEnv{env: e, repo: repo}
	l.merge, l.write, l.reader = e.Client(e.MergeGrant(t, repo), client.WithBudget(0)), e.Client(e.WriteGrant(t, repo), client.WithBudget(0)), e.Client(e.ReadGrant(t, repo), client.WithBudget(0))
	var o objSet
	l.root = o.commit(nil, "", "root")
	o.upload(t, e, repo)
	if _, err := l.merge.SwapRef(context.Background(), "main", 0, l.root); err != nil {
		t.Fatal(err)
	}
	return l
}

func (l *landEnv) land(c *client.Client, ref, base, head string) (api.LandResponse, error) {
	return c.Land(context.Background(), l.repo, api.LandRequest{Ref: ref, Base: base, Head: head})
}

func (l *landEnv) tip(ref string) api.Ref {
	l.t.Helper()
	r, err := l.reader.Ref(context.Background(), ref)
	if err != nil {
		l.t.Fatal(err)
	}
	return r
}

func eachBackend(t *testing.T, fn func(t *testing.T, l *landEnv)) {
	t.Parallel()
	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		ts := testserver.Start(t)
		fn(t, newLandEnv(t, &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}))
	})
	t.Run("postgres", func(t *testing.T) { t.Parallel(); fn(t, newLandEnv(t, newEnv(t))) })
}
