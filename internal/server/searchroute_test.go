package server_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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
	damageBlock(t, e)
	if det := searchState409(t, e, ask()); det["state"] != "building" {
		t.Fatalf("a request that starts a repair of the tip: %v", det)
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

func TestADamagedBlockMidSearchScansAndARepairPublishesANewBase(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ts := testserver.Start(t, testserver.WithSearch())
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	tip := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, "", "one", l.root)
	o.upload(t, e, l.repo)
	if _, err := l.merge.SwapRef(ctx, "main", 1, tip); err != nil {
		t.Fatal(err)
	}
	e.Settle()
	st := damageBlock(t, e)
	ask := func() reply {
		return e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": tip, "pattern": "alpha"})
	}
	if r := ask(); r.status != 200 || r.body["index_tree"] != "" || !slices.Equal(files(r), []string{"a.go"}) {
		t.Fatalf("a search over a damaged block: %d %v", r.status, r.body)
	}
	e.Settle()
	if next := searchState(t, e); next.Generation <= st.Generation || next.Layers[0].Key == st.Layers[0].Key {
		t.Fatalf("no repair after the damage: %+v", next)
	}
	if r := ask(); r.status != 200 || r.body["index_tree"] != st.Tree || !slices.Equal(files(r), []string{"a.go"}) {
		t.Errorf("a search after the repair: %d %v", r.status, r.body)
	}
}

func damageBlock(t *testing.T, e *env) trigram.State {
	t.Helper()
	ctx := context.Background()
	st := searchState(t, e)
	key := repoPrefix(t, e) + "/" + st.Layers[0].Key
	data, err := e.Bucket.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	data[binary.LittleEndian.Uint64(data[len(data)-88+48:])+1] ^= 0xff
	v, err := e.Bucket.Version(ctx, key)
	if err == nil {
		err = e.Bucket.Delete(ctx, key, v)
	}
	if err == nil {
		_, err = e.Bucket.Create(ctx, key, data)
	}
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestAMalformedSearchStateIsReplacedOnAQuietRefAndByAMove(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, move := range []bool{false, true} {
		ts := testserver.Start(t, testserver.WithSearch())
		e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
		l := newLandEnv(t, e)
		var o objSet
		tip := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, "", "one", l.root)
		next := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta alpha\n"}, "", "two", tip)
		o.upload(t, e, l.repo)
		ref, err := l.merge.SwapRef(ctx, "main", 1, tip)
		if err != nil {
			t.Fatal(err)
		}
		e.Settle()
		st := searchState(t, e)
		if _, err := e.Meta.SwapSearchManifest(ctx, repoText, "main", st.Generation, []byte("{"), nil, nil, time.Now(), time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		want := tip
		if move {
			if _, err := l.merge.SwapRef(ctx, "main", ref.Generation, next); err != nil {
				t.Fatal(err)
			}
			want = next
		} else if r := e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": tip, "pattern": "alpha"}); r.status != 200 || r.body["index_tree"] != "" {
			t.Fatalf("a search over a malformed state: %d %v", r.status, r.body)
		}
		e.Settle()
		info, err := l.reader.Commit(ctx, want)
		if err != nil {
			t.Fatal(err)
		}
		if final := searchState(t, e); final.Tree != info.Tree || len(final.Layers) != 1 {
			t.Errorf("move %v: the state after a malformed one: %+v", move, final)
		}
	}
}

func searchServer2(t *testing.T, h testhook.Stack) (*server.Server, string) {
	t.Helper()
	srv := server.New(server.Config{Meta: h.Meta, Bucket: h.Bucket, Verifier: h.Verifier, Search: true})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(web.Close)
	return srv, web.URL
}

func TestARepairThatAnotherServerFinishedFirstWritesNoSecondBase(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ts := testserver.Start(t)
	h := testhook.Of(ts)
	a, aURL := searchServer2(t, h)
	b, bURL := searchServer2(t, h)
	ts.URL = aURL
	h.Settle = func() { a.Settle(); b.Settle() }
	e := &env{Server: ts, Stack: h, t: t, url: aURL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	files := manyFiles(60)
	files["a.go"] = "alpha\n"
	tip := o.commit(files, "", "one", l.root)
	files["a.go"] = "alpha beta\n"
	next := o.commit(files, "", "two", tip)
	o.upload(t, e, l.repo)
	ref, err := l.merge.SwapRef(ctx, "main", 1, tip)
	if err != nil {
		t.Fatal(err)
	}
	e.Settle()
	damageBlock(t, e)
	release := server.StarveSearchJobs(t, b)
	for _, url := range []string{bURL, aURL} {
		e.url = url
		if r := e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": tip, "pattern": "alpha"}); r.status != 200 {
			t.Fatalf("a search over a damaged block on %s: %d %v", url, r.status, r.body)
		}
		e.Settle()
	}
	repaired := searchState(t, e)
	release()
	ts.URL = bURL
	if _, err := e.Client(e.MergeGrant(t, repoText)).SwapRef(ctx, "main", ref.Generation, next); err != nil {
		t.Fatal(err)
	}
	e.Settle()
	if final := searchState(t, e); len(final.Layers) != 2 || final.Layers[0].Key != repaired.Layers[0].Key {
		t.Errorf("the move on the server whose repair was late: %+v, after the repair %+v", final, repaired)
	}
}

func TestALateRepairAfterADeltaOverTheDamagedBaseStillRepairs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ts := testserver.Start(t)
	h := testhook.Of(ts)
	a, aURL := searchServer2(t, h)
	b, bURL := searchServer2(t, h)
	ts.URL = aURL
	h.Settle = func() { a.Settle(); b.Settle() }
	e := &env{Server: ts, Stack: h, t: t, url: aURL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	files := manyFiles(60)
	var commits []string
	parent := l.root
	for i := range 3 {
		files["a.go"] = fmt.Sprintf("alpha %d\n", i)
		parent = o.commit(files, "", fmt.Sprint(i), parent)
		commits = append(commits, parent)
	}
	o.upload(t, e, l.repo)
	gen := int64(1)
	move := func(url, c string) {
		ts.URL = url
		ref, err := e.Client(e.MergeGrant(t, repoText)).SwapRef(ctx, "main", gen, c)
		if err != nil {
			t.Fatal(err)
		}
		gen = ref.Generation
		e.Settle()
	}
	move(aURL, commits[0])
	damaged := damageBlock(t, e)
	release := server.StarveSearchJobs(t, b)
	e.url = bURL
	if r := e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": commits[0], "pattern": "alpha"}); r.status != 200 {
		t.Fatalf("a search over a damaged block: %d %v", r.status, r.body)
	}
	e.Settle()
	move(aURL, commits[1])
	if st := searchState(t, e); len(st.Layers) != 2 || st.Layers[0].Key != damaged.Layers[0].Key {
		t.Fatalf("the move on the other server: %+v", st)
	}
	release()
	move(bURL, commits[2])
	if final := searchState(t, e); len(final.Layers) != 1 || final.Layers[0].Key == damaged.Layers[0].Key {
		t.Errorf("the late repair after a delta over the damaged base: %+v", final)
	}
}
