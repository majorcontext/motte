package server_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/gitpack"

	"reflect"
	"strings"
	"testing"

	"github.com/majorcontext/motte/testserver"
)

func searchOn(t testing.TB) *testserver.Server { return testserver.Start(t, testserver.WithSearch()) }

func TestSearchContract(t *testing.T) {
	t.Parallel()
	runOn(t, []namedBackend{
		{"sqlite", searchOn},
		{"postgres", func(t testing.TB) *testserver.Server {
			return testserver.Start(t, testserver.WithPostgres(""), testserver.WithSearch())
		}},
	}, map[string]func(*testing.T, backend){"path order": contractSearchAnswersInPathOrder})
}

func TestTheSearchRouteIsAbsentUnlessItIsOn(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	tok := e.readGrant(repoText)
	off := e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": commitA, "pattern": "x"})
	unknown := e.call(http.MethodPost, "/v1/vcs/searches", tok, map[string]any{"commit": commitA, "pattern": "x"})
	e.want(off, 404, "vcs_not_found")
	if !reflect.DeepEqual(off, unknown) {
		t.Errorf("the route that is off answers %v, a route that does not exist %v", off, unknown)
	}
	on := newEnvOn(t, func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithSearch(), testserver.WithLimits(testserver.Limits{SearchFiles: 2}))
	})
	var o objSet
	two := o.commit(map[string]string{"a": "x", "b": "x"}, "", "two")
	three := o.commit(map[string]string{"a": "x", "b": "x", "c": "x"}, "", "three")
	o.upload(t, on, repoText)
	on.want(on.call(http.MethodPost, "/v1/vcs/search", on.readGrant(repoText), map[string]any{"commit": two, "pattern": "x"}), 200, "")
	r := on.call(http.MethodPost, "/v1/vcs/search", on.readGrant(repoText), map[string]any{"commit": three, "pattern": "x"})
	on.want(r, 409, "vcs_search_unindexed")
	if r.body["error"].(map[string]any)["details"].(map[string]any)["state"] != "absent" {
		t.Errorf("the refusal does not say that no index will exist: %v", r.body)
	}
}

func files(r reply) []string {
	var out []string
	for _, f := range r.body["files"].([]any) {
		out = append(out, f.(map[string]any)["path"].(string))
	}
	return out
}

func contractSearchAnswersInPathOrder(t *testing.T, on backend) {
	t.Parallel()
	e := newEnvOn(t, on)
	var o objSet
	commit := o.commit(map[string]string{
		"a.go":     "package a\n\nalpha beta\n",
		"big":      strings.Repeat("alpha\n", (2<<20)/6+1),
		"bin":      "alpha\x00",
		"dir/b.go": "kappa\nalpha alpha\n",
		"dir/c.go": "nothing here\n",
	}, "", "first")
	o.upload(t, e, repoText)
	tok := e.readGrant(repoText)
	ask := func(body map[string]any) reply {
		body["commit"] = commit
		return e.call(http.MethodPost, "/v1/vcs/search", tok, body)
	}
	r := ask(map[string]any{"pattern": "alpha"})
	e.want(r, 200, "")
	if got := files(r); !reflect.DeepEqual(got, []string{"a.go", "dir/b.go"}) || r.body["skipped"] != float64(2) || r.body["complete"] != true || r.body["reason"] != "" {
		t.Errorf("alpha: %v skipped %v complete %v reason %q", got, r.body["skipped"], r.body["complete"], r.body["reason"])
	}
	line := r.body["files"].([]any)[1].(map[string]any)["lines"].([]any)[0].(map[string]any)
	if line["number"] != float64(2) || !reflect.DeepEqual(line["ranges"], []any{[]any{float64(0), float64(5)}, []any{float64(6), float64(11)}}) {
		t.Errorf("the line of dir/b.go: %v", line)
	}
	r = ask(map[string]any{"pattern": "alpha", "limit": 1})
	if got := files(r); !reflect.DeepEqual(got, []string{"a.go"}) || r.body["complete"] != false || r.body["reason"] != "limit" || r.body["skipped"] != float64(0) {
		t.Errorf("limit 1: %v %v", got, r.body)
	}
	r = ask(map[string]any{"pattern": "ALPHA", "ignore_case": true, "path": "^dir/", "exclude": []string{"dir/c.go"}})
	if got := files(r); !reflect.DeepEqual(got, []string{"dir/b.go"}) || r.body["skipped"] != float64(0) {
		t.Errorf("a path and a case fold: %v %v", got, r.body)
	}
	for _, bad := range []map[string]any{{"pattern": "(", "regex": true}, {"pattern": ""}, {"pattern": "a", "limit": 1001}, {"pattern": "a", "path": "("}, {"pattern": "a", "path": strings.Repeat("a", 1025)}, {"pattern": strings.Repeat(".{1000}", 21), "regex": true}, {"pattern": "a", "path": strings.Repeat(".{1000}", 21)}} {
		e.want(ask(bad), 400, "vcs_search_invalid")
	}
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": "nope", "pattern": "a"}), 400, "vcs_search_invalid")
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, "not an object"), 400, "vcs_search_invalid")
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": commit, "pattern": 7}), 400, "vcs_search_invalid")
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": commitB, "pattern": "a"}), 404, "vcs_not_found")
}

func TestSearchAnswersForMissingTreesLongPathsLoadAndDeadlines(t *testing.T) {
	t.Parallel()
	mock := quartz.NewMock(t)
	var armed atomic.Pointer[string]
	e := newEnvOn(t, func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithSearch(), testserver.WithClock(mock), testserver.WithFaults(testserver.Faults{
			BucketGet: func(ctx context.Context, key string) error {
				if p := armed.Load(); p != nil && strings.Contains(key, "/trees/"+*p) && armed.CompareAndSwap(p, nil) {
					mock.Advance(10 * time.Second)
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			},
		}))
	})
	var o objSet
	lost := o.add(gitpack.Commit, []byte("tree "+commitA+"\nauthor A <a@example.com> 1 +0000\ncommitter A <a@example.com> 1 +0000\n\nlost\n"))
	long := strings.Repeat("d", 2100)
	deep := o.commit(map[string]string{long + "/" + long + "/f": "x"}, "", "deep")
	many := map[string]string{}
	for i := range 300 {
		many[fmt.Sprintf("d%02d/f%03d.go", i%17, i)] = fmt.Sprintf("alpha %d\n", i)
	}
	wide := o.commit(many, "", "wide")
	fresh := map[string]string{"z": "alpha"}
	stalled := o.commit(fresh, "", "fresh")
	o.upload(t, e, repoText)
	tok := e.readGrant(repoText)
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": lost, "pattern": "x"}), 404, "vcs_not_found")
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": deep, "pattern": "x"}), 409, "vcs_search_unindexed")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			r := e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": wide, "pattern": "alpha", "limit": 1000})
			if r.status != 200 || len(r.body["files"].([]any)) != 300 || r.body["complete"] != true {
				t.Errorf("one of eight searches at once: %d %v", r.status, r.code)
			}
		})
	}
	wg.Wait()
	ctx := context.Background()
	trap := mock.Trap().AfterFunc("search")
	defer trap.Close()
	conn, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "POST /v1/vcs/search HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"commit\":", tok)
	trap.MustWait(ctx).MustRelease(ctx)
	trap.Close()
	mock.Advance(10 * time.Second).MustWait(ctx)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil || resp.StatusCode != 503 {
		t.Errorf("a body that stalls: %v %v", resp, err)
	}
	tree := o.tree(fresh)
	armed.Store(&tree)
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": stalled, "pattern": "alpha"}), 503, "vcs_search_unavailable")
	if armed.Load() != nil {
		t.Error("no read of the stalled search reached the store")
	}
}

func TestTheDeadlineOfASearchCountsFromItsStart(t *testing.T) {
	t.Parallel()
	mock := quartz.NewMock(t)
	var armed atomic.Pointer[string]
	e := newEnvOn(t, func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithSearch(), testserver.WithClock(mock), testserver.WithFaults(testserver.Faults{
			BucketGet: func(_ context.Context, key string) error {
				if p := armed.Load(); p != nil && strings.Contains(key, "/trees/"+*p) && armed.CompareAndSwap(p, nil) {
					mock.Advance(10 * time.Second)
				}
				return nil
			},
		}))
	})
	var o objSet
	two := map[string]string{"a": "alpha", "b": "alpha"}
	one := map[string]string{"c": "gamma"}
	commit := o.commit(two, "", "two")
	other := o.commit(one, "", "one")
	o.upload(t, e, repoText)
	for tree, body := range map[string]map[string]any{
		o.tree(two): {"commit": commit, "pattern": "alpha"},
		o.tree(one): {"commit": other, "pattern": "gamma", "path": "^z$"},
	} {
		armed.Store(&tree)
		e.want(e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), body), 503, "vcs_search_unavailable")
		if armed.Load() != nil {
			t.Errorf("%v: no read advanced the clock", body)
		}
	}
}

func TestSearchesThatHoldLargeCompileChargesAllAnswer(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithSearch(), testserver.WithLimits(testserver.Limits{SearchDeadline: 3 * time.Second}))
	})
	var o objSet
	commit := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, "", "two")
	o.upload(t, e, repoText)
	tok := e.readGrant(repoText)
	pattern := "alpha|" + strings.Repeat("q", 826)
	e.want(e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": commit, "pattern": "alpha"}), 200, "")
	e.Settle()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			r := e.call(http.MethodPost, "/v1/vcs/search", tok, map[string]any{"commit": commit, "pattern": pattern, "regex": true})
			if r.status != 200 || r.body["complete"] != true {
				t.Errorf("one of eight searches with a compile charge of 56 MiB: %d %v", r.status, r.code)
			}
		})
	}
	wg.Wait()
}
