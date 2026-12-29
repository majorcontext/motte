package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/identity/usertoken"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/testserver"
)

// slowTokens is a store whose reads of the token table hang until the caller gives up.
type slowTokens struct {
	meta.Store
	slow    atomic.Bool
	entered chan struct{}
	at      atomic.Int64
	most    atomic.Int64
	reads   atomic.Int64
}

func (s *slowTokens) UserTokenByHash(ctx context.Context, hash string) (meta.UserToken, error) {
	s.reads.Add(1)
	if !s.slow.Load() {
		return s.Store.UserTokenByHash(ctx, hash)
	}
	n := s.at.Add(1)
	defer s.at.Add(-1)
	for old := s.most.Load(); n > old && !s.most.CompareAndSwap(old, n); old = s.most.Load() {
	}
	s.entered <- struct{}{}
	<-ctx.Done()
	return meta.UserToken{}, ctx.Err()
}

func TestReadsOfTheTokenTableAreFewAndEnd(t *testing.T) {
	t.Parallel()
	clk, st := quartz.NewMock(t), &slowTokens{entered: make(chan struct{}, 64)}
	ts := testserver.Start(t, testserver.WithClock(clk), testserver.WithMetaWrap(func(m meta.Store) meta.Store { st.Store = m; return st }))
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	var o objSet
	o.commit(map[string]string{"a": "1"}, "", "c1")
	o.upload(t, e, repoText)
	good, err := e.Client(e.operator()).CreateUserToken(t.Context(), api.CreateUserTokenRequest{Principal: "d@x.test", Scope: "read", Repos: []string{repoText}})
	if err != nil {
		t.Fatal(err)
	}
	routes := []struct{ method, path string }{
		{http.MethodGet, "/v1/repos"},
		{http.MethodPost, "/v1/repos"},
		{http.MethodGet, "/v1/vcs/refs?repo=" + url.QueryEscape(repoText)},
		{http.MethodGet, "/git/acme/widgets.git/info/refs?service=git-upload-pack"},
	}
	trap := clk.Trap().AfterFunc("token")
	st.slow.Store(true)
	const each = 3
	var wg sync.WaitGroup
	for _, rt := range routes {
		for range each {
			tok, _, _, _ := usertoken.New()
			wg.Go(func() {
				req, _ := http.NewRequestWithContext(t.Context(), rt.method, ts.URL+rt.path, nil)
				req.Header.Set("Authorization", "Bearer "+tok)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Error(err)
					return
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
					t.Errorf("%s %s answered %d with Retry-After %q, want 503 with one", rt.method, rt.path, resp.StatusCode, resp.Header.Get("Retry-After"))
				}
			})
		}
	}
	for range each * len(routes) {
		trap.MustWait(t.Context()).MustRelease(t.Context())
	}
	trap.Close()
	for range 3 {
		<-st.entered
	}
	if r := e.call(http.MethodGet, "/ready", "", nil); r.status != http.StatusOK {
		t.Errorf("GET /ready answered %d while the token reads hang", r.status)
	}
	clk.Advance(2 * time.Second).MustWait(t.Context())
	wg.Wait()
	if n := st.most.Load(); n != 3 {
		t.Errorf("%d reads of the token table at one time, want 3", n)
	}
	st.slow.Store(false)
	unknown, _, _, _ := usertoken.New()
	st.reads.Store(0)
	for tok, want := range map[string]int{good.Token: http.StatusOK, unknown: http.StatusUnauthorized} {
		if r := e.call(http.MethodGet, "/v1/repos", tok, nil); r.status != want {
			t.Errorf("GET /v1/repos answered %d after the store recovered, want %d", r.status, want)
		}
	}
	if n := st.reads.Load(); n != 2 {
		t.Errorf("2 requests read the token table %d times", n)
	}
	for len(st.entered) > 0 {
		<-st.entered
	}
	st.slow.Store(true)
	ctx, leave := context.WithCancel(t.Context())
	go func() { <-st.entered; leave() }()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/repos", nil)
	req.Header.Set("Authorization", "Bearer "+good.Token)
	rec := httptest.NewRecorder()
	if e.Stack.Handler.ServeHTTP(rec, req); rec.Code != 499 {
		t.Errorf("a request that its client left during the read of its token is recorded as %d, want 499", rec.Code)
	}
}
