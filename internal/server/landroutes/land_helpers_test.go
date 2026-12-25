package landroutes_test

import (
	"context"
	"encoding/base64"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/servertest"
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

func newLandEnv(t *testing.T, e *env) *landEnv { return newLandEnvOf(t, e, repoText) }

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

func (l *landEnv) commitText(sha string) string {
	l.t.Helper()
	obj, err := l.reader.Object(context.Background(), sha)
	if err != nil {
		l.t.Fatal(err)
	}
	return string(obj.Data)
}

// files returns the sorted names of the root tree of a commit, with "/" marking a directory.
func (l *landEnv) files(commit string) []string {
	l.t.Helper()
	c, err := l.reader.Commit(context.Background(), commit)
	if err != nil {
		l.t.Fatal(err)
	}
	trees, err := l.reader.Trees(context.Background(), c.Tree, 0)
	if err != nil {
		l.t.Fatal(err)
	}
	var out []string
	for _, tr := range trees.Trees[:1] {
		for _, en := range tr.Entries {
			name, _ := base64.StdEncoding.DecodeString(en.Name)
			if en.Mode == "40000" {
				name = append(name, '/')
			}
			out = append(out, string(name))
		}
	}
	slices.Sort(out)
	return out
}

func (l *landEnv) tip(ref string) api.Ref {
	l.t.Helper()
	r, err := l.reader.Ref(context.Background(), ref)
	if err != nil {
		l.t.Fatal(err)
	}
	return r
}

// parentsOf returns the parent lines of a commit text.
func parentsOf(text string) []string {
	var out []string
	for _, line := range strings.Split(text, "\n") {
		if p, ok := strings.CutPrefix(line, "parent "); ok {
			out = append(out, p)
		}
	}
	return out
}

func eachBackend(t *testing.T, fn func(t *testing.T, l *landEnv)) {
	t.Parallel()
	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		ts := testserver.Start(t)
		fn(t, newLandEnv(t, envOf(t, ts)))
	})
	t.Run("postgres", func(t *testing.T) { t.Parallel(); fn(t, newLandEnv(t, envOf(t, servertest.Postgres(t)))) })
}

// eachSharedBackend runs fn on a server of each backend that every caller of it shares, in a repository of its own.
func eachSharedBackend(t *testing.T, fn func(t *testing.T, l *landEnv)) {
	t.Parallel()
	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		ts := sharedSQLiteBackend(t)
		fn(t, newLandEnvOf(t, envOf(t, ts), servertest.UniqueRepo()))
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		ts := sharedPostgresBackend(t)
		fn(t, newLandEnvOf(t, envOf(t, ts), servertest.UniqueRepo()))
	})
}
