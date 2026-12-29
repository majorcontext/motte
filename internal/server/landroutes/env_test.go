package landroutes_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"testing"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/server/servertest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

const repoText = "gh:acme/widgets"

type env struct {
	*testserver.Server
	testhook.Stack
	t *testing.T
}

type reply struct {
	status int
	code   string
	body   map[string]any
}

var (
	sharedSQLiteBackend = servertest.Share(func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithLandNames())
	})
	sharedPostgresBackend = servertest.Share(func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithPostgres(""), testserver.WithLandNames())
	})
)

func envOf(t *testing.T, ts *testserver.Server) *env {
	return &env{Server: ts, Stack: testhook.Of(ts), t: t}
}

func (e *env) operator() string { return e.OperatorGrant(e.t) }

func (e *env) nodeGrant(ws string, epoch uint64) string {
	return e.NodeGrant(e.t, ws, epoch, repoText)
}

// refuses fails unless err is the sentinel at the HTTP status.
func refuses(t *testing.T, err error, sentinel error, status int) {
	t.Helper()
	var ce *client.Error
	if !errors.Is(err, sentinel) || !errors.As(err, &ce) || ce.Status != status {
		t.Fatalf("error = %v, want %v with status %d", err, sentinel, status)
	}
}

func (e *env) call(method, path, token string, body any) reply {
	e.t.Helper()
	var rd bytes.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = *bytes.NewReader(raw)
	}
	req, _ := http.NewRequest(method, e.URL+path, &rd)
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

// isTypeID reports whether id is prefix, an underscore and a 26-character TypeID suffix, as a new mint is.
func isTypeID(id, prefix string) bool {
	return regexp.MustCompile(`^` + prefix + `_[0-7][0-9a-hjkmnp-tv-z]{25}$`).MatchString(id)
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func closing(t *testing.T, s *server.Server) *server.Server {
	t.Helper()
	t.Cleanup(s.Close)
	return s
}
