package historyroutes_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const repoText = "gh:acme/widgets"

type env struct {
	*testserver.Server
	testhook.Stack
	t    *testing.T
	url  string
	cp   grant.Signer
	node grant.Signer
}

type reply struct {
	status int
	code   string
	body   map[string]any
}

type backend func(testing.TB) *testserver.Server

var sqliteBackend backend = func(t testing.TB) *testserver.Server { return testserver.Start(t) }

func newEnvOn(t *testing.T, b backend) *env {
	t.Helper()
	ts := b(t)
	return &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
}

func (e *env) operator() string { return e.OperatorGrant(e.t) }

func (e *env) nodeGrant(ws string, epoch uint64) string {
	return e.NodeGrant(e.t, ws, epoch, repoText)
}

func (e *env) readGrant(repo string) string { return e.ReadGrant(e.t, repo) }

func (e *env) importGrant(repo string) string { return e.ImportGrant(e.t, repo) }

func (e *env) call(method, path, token string, body any) reply {
	e.t.Helper()
	var rd bytes.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = *bytes.NewReader(raw)
	}
	req, _ := http.NewRequest(method, e.url+path, &rd)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	r := reply{status: resp.StatusCode}
	_ = json.NewDecoder(resp.Body).Decode(&r.body)
	if errBody, ok := r.body["error"].(map[string]any); ok {
		r.code, _ = errBody["code"].(string)
	}
	return r
}

func (e *env) claim(ws string, epoch uint64, repo string) reply {
	return e.call(http.MethodPut, "/v1/workspaces/"+ws+"/claim", e.operator(), map[string]any{"epoch": epoch, "owner": "o1", "repo": repo})
}

func (e *env) want(r reply, status int, code string) {
	e.t.Helper()
	if r.status != status || r.code != code {
		e.t.Fatalf("got %d %q %v; want %d %q", r.status, r.code, r.body, status, code)
	}
}

var (
	spans     = tracetest.NewInMemoryExporter()
	traceOnce sync.Once
)

func traceInMemory() {
	traceOnce.Do(func() { otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))) })
}
