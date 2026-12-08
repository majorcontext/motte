package server_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/search/trigram"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/testserver"
)

func starvedSearch(t *testing.T) (*env, func() reply, func(), string) {
	t.Helper()
	ts := testserver.Start(t)
	h := testhook.Of(ts)
	srv := server.New(server.Config{Meta: h.Meta, Bucket: h.Bucket, Verifier: h.Verifier, Search: true, Limits: server.Limits{SearchFiles: 2}})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(web.Close)
	ts.URL = web.URL
	h.Settle = srv.Settle
	e := &env{Server: ts, Stack: h, t: t, url: web.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	tip := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n", "c.go": "alpha beta\n"}, "", "one", l.root)
	o.upload(t, e, l.repo)
	e.Settle()
	release := server.StarveSearchJobs(t, srv)
	if _, err := l.merge.SwapRef(context.Background(), "main", 1, tip); err != nil {
		t.Fatal(err)
	}
	e.Settle()
	info, err := l.reader.Commit(context.Background(), tip)
	if err != nil {
		t.Fatal(err)
	}
	if st := searchState(t, e); st.Tree == info.Tree {
		t.Fatalf("a job without memory published %+v", st)
	}
	return e, func() reply {
		return e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": tip, "pattern": "alpha"})
	}, release, info.Tree
}

func searchState409(t *testing.T, e *env, r reply) map[string]any {
	t.Helper()
	e.want(r, 409, "vcs_search_unindexed")
	return r.body["error"].(map[string]any)["details"].(map[string]any)
}

func TestASkippedSearchJobThenARequestThenTheIndexAnswers(t *testing.T) {
	t.Parallel()
	e, ask, release, tree := starvedSearch(t)
	release()
	if det := searchState409(t, e, ask()); det["state"] != "building" || det["retry_after_s"] == nil {
		t.Fatalf("a request for the tip of a skipped job: %v", det)
	}
	e.Settle()
	r := ask()
	e.want(r, 200, "")
	if r.body["index_tree"] != tree || !slices.Equal(files(r), []string{"a.go", "c.go"}) {
		t.Fatalf("the answer over the limit of a scan: %v", r.body)
	}
	resp, err := http.Get(e.url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	text, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(text), `motte_search_answers_total{source="index"} 1`) {
		t.Errorf("the metrics count no answer from the index")
	}
}

func TestRequestsStartTheSearchJobOfATipOnce(t *testing.T) {
	t.Parallel()
	e, ask, release, tree := starvedSearch(t)
	if det := searchState409(t, e, ask()); det["state"] != "building" {
		t.Fatalf("the first request: %v", det)
	}
	e.Settle()
	release()
	if det := searchState409(t, e, ask()); det["state"] != "absent" {
		t.Fatalf("a request after the job that the first one started failed: %v", det)
	}
	e.Settle()
	if st := searchState(t, e); st.Tree == tree {
		t.Errorf("a second request started a second job: %+v", st)
	}
}

type refFails struct {
	meta.Store
	on *atomic.Bool
}

func (m refFails) Ref(ctx context.Context, repo, name string) (meta.Ref, error) {
	if m.on.Load() {
		return meta.Ref{}, errors.New("the meta store is down")
	}
	return m.Store.Ref(ctx, repo, name)
}

func TestADamagedSearchIndexScansAndAFailedRefReadIsNoRefusal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, damage := range map[string]func(e *env, st trigram.State, down *atomic.Bool){
		"a missing layer": func(e *env, st trigram.State, _ *atomic.Bool) {
			key := repoPrefix(t, e) + "/" + st.Layers[0].Key
			v, err := e.Bucket.Version(ctx, key)
			if err == nil {
				err = e.Bucket.Delete(ctx, key, v)
			}
			if err != nil {
				t.Fatal(err)
			}
		},
		"a malformed state": func(e *env, st trigram.State, _ *atomic.Bool) {
			if _, err := e.Meta.SwapSearchManifest(ctx, repoText, "main", st.Generation, []byte("{"), nil, nil, time.Now(), time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
		},
		"a failed ref read": func(_ *env, _ trigram.State, down *atomic.Bool) { down.Store(true) },
	} {
		down := new(atomic.Bool)
		ts := testserver.Start(t, testserver.WithSearch(), testserver.WithMetaWrap(func(m meta.Store) meta.Store { return refFails{m, down} }))
		e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
		l := newLandEnv(t, e)
		var o objSet
		tip := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, "", "one", l.root)
		o.upload(t, e, l.repo)
		if _, err := l.merge.SwapRef(ctx, "main", 1, tip); err != nil {
			t.Fatal(err)
		}
		e.Settle()
		damage(e, searchState(t, e), down)
		commit := tip
		if name == "a failed ref read" {
			commit = l.root
		}
		r := e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": commit, "pattern": "alpha"})
		if name == "a failed ref read" {
			if r.status != http.StatusInternalServerError {
				t.Errorf("%s: %d %v", name, r.status, r.body)
			}
			continue
		}
		if r.status != 200 || r.body["index_tree"] != "" || !slices.Equal(files(r), []string{"a.go"}) {
			t.Errorf("%s: %d %v", name, r.status, r.body)
		}
	}
}

func TestABlobReadThatFailsUnderAnIndexIsNoRefusal(t *testing.T) {
	t.Parallel()
	var armed atomic.Bool
	ts := testserver.Start(t, testserver.WithSearch(), testserver.WithLimits(testserver.Limits{SearchFiles: 1}), testserver.WithReplicas(1), testserver.WithFaults(testserver.Faults{BucketGet: func(_ context.Context, key string) error {
		if strings.Contains(key, "/search/layers/") {
			armed.Store(true)
		}
		if armed.Load() && strings.HasSuffix(key, ".pack") {
			return bucket.ErrNotFound
		}
		return nil
	}}))
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	tip := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, "", "one", l.root)
	o.upload(t, e, l.repo)
	if _, err := l.merge.SwapRef(context.Background(), "main", 1, tip); err != nil {
		t.Fatal(err)
	}
	e.Settle()
	armed.Store(false)
	e.url = ts.Replicas[0]
	r := e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": tip, "pattern": "alpha"})
	if r.status == http.StatusConflict || r.status == http.StatusOK || !armed.Load() {
		t.Errorf("a blob read that failed under an index: %d %v (index read: %v)", r.status, r.body, armed.Load())
	}
}
