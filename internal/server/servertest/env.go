package servertest

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"
	"time"

	"github.com/majorcontext/motte/grant"

	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/testserver"
)

type Backend = func(testing.TB) *testserver.Server

func SQLite(t testing.TB) *testserver.Server { return testserver.Start(t) }

func Postgres(t testing.TB) *testserver.Server {
	return testserver.Start(t, testserver.WithPostgres(""))
}

func Native(t testing.TB) *testserver.Server {
	ts := testserver.Start(t, testserver.WithNativePack())
	t.Cleanup(func() {
		if repos, err := store.NativeRepos(context.Background(), testhook.Of(ts).Meta); err != nil || len(repos) == 0 {
			t.Errorf("native repositories %v, %v: the server wrote no native layer", repos, err)
		}
	})
	return ts
}

type Env struct {
	*testserver.Server
	testhook.Stack
	T *testing.T
}

func NewEnvOn(t *testing.T, b Backend) *Env { return EnvOf(t, b(t)) }

func EnvOf(t *testing.T, ts *testserver.Server) *Env {
	return &Env{Server: ts, Stack: testhook.Of(ts), T: t}
}

func (e *Env) OperatorToken() string { return e.OperatorGrant(e.T) }

func (e *Env) ReadToken(repo string) string { return e.ReadGrant(e.T, repo) }

func (e *Env) ImportToken(repo string) string { return e.ImportGrant(e.T, repo) }

func OnBothBackends(t *testing.T, cases map[string]func(*testing.T, Backend)) {
	t.Helper()
	for _, bk := range []struct {
		name string
		b    Backend
	}{{"sqlite", SQLite}, {"postgres", Postgres}} {
		t.Run(bk.name, func(t *testing.T) {
			t.Parallel()
			for name, fn := range cases {
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					fn(t, bk.b)
				})
			}
		})
	}
}

// MergeWithoutRefs signs a merge grant that names no refs, which Mint refuses to make.
func MergeWithoutRefs(s *testserver.Server, repo string) string {
	payload := base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, `{"kid":%q,"scope":"merge","repo":%q,"exp":%d}`, s.Operator.Kid, repo, time.Now().Add(time.Minute).Unix()))
	sign, _ := s.Operator.Key.Sign(grant.Context, []byte(payload))
	return "mg1." + payload + "." + base64.RawURLEncoding.EncodeToString(sign)
}
