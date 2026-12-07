package server_test

import (
	"context"
	"testing"

	"github.com/majorcontext/motte/internal/meta/d1test"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/meta/d1"
	"github.com/majorcontext/motte/testserver"
)

var (
	memBackend backend = func(t testing.TB) *testserver.Server { return testserver.Start(t, testserver.InMemory()) }
	d1Backend  backend = func(t testing.TB) *testserver.Server {
		st, err := d1.Open(context.Background(), d1test.Start(t), d1test.Token)
		if err != nil {
			t.Fatal(err)
		}
		return testserver.Start(t, testserver.WithMeta(st))
	}
)

var everyBackend = []namedBackend{{"sqlite", sqliteBackend}, {"postgres", postgresBackend}, {"d1", d1Backend}, {"mem", memBackend}}

func onEveryBackend(t *testing.T, cases map[string]func(*testing.T, backend)) {
	t.Helper()
	t.Parallel()
	runOn(t, everyBackend, cases)
}

func newEnvFrom(t *testing.T, ts *testserver.Server) *env {
	t.Helper()
	return &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
}
