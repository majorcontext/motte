package server_test

import (
	"context"
	"fmt"
	"testing"

	"go.majorcontext.com/motte/internal/meta/d1test"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta/d1"
	"go.majorcontext.com/motte/testserver"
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
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	if _, ok := sharedSet.Load(ts); ok {
		e.suffix = fmt.Sprintf("-s%d", sharedRepoSeq.Add(1))
	}
	return e
}
