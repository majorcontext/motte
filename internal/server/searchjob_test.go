package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"
	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/searchmeta"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/search"
	"github.com/majorcontext/motte/search/trigram"
	"github.com/majorcontext/motte/testserver"
)

type underPrefix struct {
	bucket.Store
	prefix string
}

func (b underPrefix) Get(ctx context.Context, key string) ([]byte, error) {
	return b.Store.Get(ctx, b.prefix+key)
}

func (b underPrefix) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.Store.GetRange(ctx, b.prefix+key, off, n)
}

func searchState(t *testing.T, e *env) trigram.State {
	t.Helper()
	st, err := (&searchmeta.Publisher{Meta: e.Meta, Repo: repoText}).Load(context.Background(), "main")
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestAMoveOfTheDefaultBranchPublishesASearchIndex(t *testing.T) {
	t.Parallel()
	for name, start := range map[string]func(testing.TB) *testserver.Server{
		"sqlite": func(t testing.TB) *testserver.Server { return testserver.Start(t, testserver.WithSearch()) },
		"postgres": func(t testing.TB) *testserver.Server {
			return testserver.Start(t, testserver.WithPostgres(""), testserver.WithSearch())
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ts := start(t)
			e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
			l := newLandEnv(t, e)
			ctx := context.Background()
			var o objSet
			c1 := o.commit(map[string]string{"a.go": "alpha\n", "dir/b.go": "beta alpha\n", "c.txt": "gamma\n"}, "", "one", l.root)
			c2 := o.commit(map[string]string{"dir/b.go": "beta alpha\n", "c.txt": "gamma alpha\n", "d/e.go": "delta\n"}, "", "two", c1)
			o.upload(t, e, l.repo)
			tree := func(c string) string {
				info, err := l.reader.Commit(ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				return info.Tree
			}
			if _, err := l.merge.SwapRef(ctx, "main", 1, c1); err != nil {
				t.Fatal(err)
			}
			e.Settle()
			st := searchState(t, e)
			first := st.Generation
			if st.Tree != tree(c1) || len(st.Layers) == 0 {
				t.Fatalf("after the first move: %+v", st)
			}
			if _, err := l.land(l.merge, "main", c1, c2); err != nil {
				t.Fatal(err)
			}
			e.Settle()
			st = searchState(t, e)
			if st.Generation != first+1 || st.Tree != tree(c2) || len(st.Layers) == 0 {
				t.Fatalf("after the land: %+v", st)
			}
			view := underPrefix{Store: e.Bucket, prefix: repoPrefix(t, e) + "/"}
			for _, layer := range st.Layers {
				if !strings.HasPrefix(layer.Key, "search/layers/") {
					t.Errorf("layer key %q", layer.Key)
				}
				if _, err := view.Get(ctx, layer.Key); err != nil {
					t.Errorf("layer %s: %v", layer.Key, err)
				}
			}
			q, err := search.Compile(search.Request{Pattern: "alpha"})
			if err != nil {
				t.Fatal(err)
			}
			stream, err := (&trigram.Index{Store: view, Pub: &searchmeta.Publisher{Meta: e.Meta, Repo: repoText}, Ref: "main"}).Candidates(ctx, st.Tree, q)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			var candidates []string
			for {
				w, err := stream.Next(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if len(w) == 0 {
					break
				}
				for _, c := range w {
					candidates = append(candidates, c.Path)
				}
			}
			r := e.call(http.MethodPost, "/v1/vcs/search", e.readGrant(repoText), map[string]any{"commit": c2, "pattern": "alpha"})
			var answer struct {
				Files []struct{ Path string } `json:"files"`
			}
			raw, _ := json.Marshal(r.body)
			_ = json.Unmarshal(raw, &answer)
			if r.status != http.StatusOK || len(answer.Files) != 2 {
				t.Fatalf("the scan answer: %d %v", r.status, r.body)
			}
			for _, f := range answer.Files {
				if !slices.Contains(candidates, f.Path) {
					t.Errorf("the index of %s misses %s, which matches (candidates %v)", c2, f.Path, candidates)
				}
			}
		})
	}
}

type searchFaults struct {
	bucket.Store
	created func(ctx context.Context, key string) error
}

func (b searchFaults) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	if strings.Contains(key, "/search/layers/") {
		if err := b.created(ctx, key); err != nil {
			return false, err
		}
	}
	return b.Store.CreateFrom(ctx, key, r)
}

func searchServer(t *testing.T, ts *testserver.Server, b bucket.Store, clk quartz.Clock, m ...meta.Store) *server.Server {
	t.Helper()
	h := testhook.Of(ts)
	if b == nil {
		b = h.Bucket
	}
	store := h.Meta
	if len(m) > 0 {
		store = m[0]
	}
	srv := server.New(server.Config{Meta: store, Bucket: b, Verifier: h.Verifier, Search: true, Clock: clk})
	t.Cleanup(srv.Close)
	return srv
}

func searchFiles(t *testing.T, e *env) (named, stored, retired []string) {
	t.Helper()
	ctx := context.Background()
	for _, l := range searchState(t, e).Layers {
		named = append(named, l.Key)
	}
	prefix := repoPrefix(t, e) + "/"
	keys, err := e.Bucket.List(ctx, prefix+"search/", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		stored = append(stored, strings.TrimPrefix(k, prefix))
	}
	rs, err := e.Meta.RetiredFiles(ctx, repoText, time.Now().Add(1000*time.Hour), time.Now().Add(1000*time.Hour), 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rs {
		if strings.HasPrefix(r.Key, "search/") {
			retired = append(retired, r.Key)
		}
	}
	slices.Sort(named)
	slices.Sort(stored)
	slices.Sort(retired)
	return named, stored, retired
}

func TestTwoReplicasThatIndexOneMovePublishOnceAndRetireTheOtherLayer(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	c1 := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, "", "one", l.root)
	o.upload(t, e, l.repo)
	ref, err := l.merge.SwapRef(context.Background(), "main", 1, c1)
	if err != nil {
		t.Fatal(err)
	}
	e.Settle()
	a, b := searchServer(t, ts, nil, nil), searchServer(t, ts, nil, nil)
	var wg sync.WaitGroup
	for _, srv := range []*server.Server{a, b} {
		wg.Go(func() {
			if err := server.IndexSearch(srv, context.Background(), repoText, "main", ref.Generation, c1); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	named, stored, retired := searchFiles(t, e)
	if len(named) != 1 {
		t.Fatalf("named layers %v", named)
	}
	for _, k := range stored {
		if !slices.Contains(named, k) && !slices.Contains(retired, k) {
			t.Errorf("layer %s is stored, not named and not retired (named %v, retired %v)", k, named, retired)
		}
	}
	if slices.Contains(retired, named[0]) {
		t.Errorf("the named layer %s is retired", named[0])
	}
}

func TestAJobThatDiesBeforeItsSwapLeavesFilesThatTheNextAttemptCollects(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	c1 := o.commit(map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, "", "one", l.root)
	o.upload(t, e, l.repo)
	ref, err := l.merge.SwapRef(context.Background(), "main", 1, c1)
	if err != nil {
		t.Fatal(err)
	}
	e.Settle()
	mock := quartz.NewMock(t)
	dying := &swapFails{Store: testhook.Of(ts).Meta}
	dying.armed.Store(true)
	srv := searchServer(t, ts, nil, mock, dying)
	if err := server.IndexSearch(srv, context.Background(), repoText, "main", ref.Generation, c1); err != nil {
		t.Fatal(err)
	}
	named, stored, retired := searchFiles(t, e)
	if len(named) != 0 || len(stored) == 0 || !slices.Equal(stored, retired) {
		t.Fatalf("after the job died: named %v, stored %v, retired %v", named, stored, retired)
	}
	dead := stored
	mock.Advance(store.DefaultGrace + time.Minute).MustWait(context.Background())
	if err := server.IndexSearch(srv, context.Background(), repoText, "main", ref.Generation, c1); err != nil {
		t.Fatal(err)
	}
	named, stored, retired = searchFiles(t, e)
	gone := func(k string) bool { return !slices.Contains(stored, k) && !slices.Contains(retired, k) }
	kept := func(k string) bool { return slices.Contains(named, k) || slices.Contains(retired, k) }
	if len(named) == 0 || !slices.ContainsFunc(stored, kept) || slices.ContainsFunc(stored, func(k string) bool { return !kept(k) }) || slices.ContainsFunc(dead, func(k string) bool { return !gone(k) }) {
		t.Errorf("after the next attempt: named %v, stored %v, retired %v; the files %v of the dead job should be gone", named, stored, retired, dead)
	}
}

func TestClosingTheServerEndsARunningSearchJob(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	mock := quartz.NewMock(t)
	reached := make(chan struct{})
	var once sync.Once
	faults := searchFaults{Store: testhook.Of(ts).Bucket, created: func(ctx context.Context, _ string) error {
		once.Do(func() { close(reached) })
		<-ctx.Done()
		return ctx.Err()
	}}
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: faults, Verifier: testhook.Of(ts).Verifier, Search: true, Clock: mock})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	ts.URL = web.URL
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	newLandEnv(t, e)
	<-reached
	trap := mock.Trap().AfterFunc()
	closed := make(chan struct{})
	go func() {
		srv.Close()
		close(closed)
	}()
	trap.MustWait(context.Background()).MustRelease(context.Background())
	trap.Close()
	mock.AdvanceNext()
	<-closed
	if named, _, _ := searchFiles(t, e); len(named) != 0 {
		t.Errorf("a job that the close ended published %v", named)
	}
}

func TestAnAttemptWithoutMaintenanceCollectsAtMost128DueFiles(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	c1 := o.commit(map[string]string{"a.go": "alpha\n"}, "", "one", l.root)
	o.upload(t, e, l.repo)
	ref, err := l.merge.SwapRef(context.Background(), "main", 1, c1)
	if err != nil {
		t.Fatal(err)
	}
	e.Settle()
	mock := quartz.NewMock(t)
	srv := searchServer(t, ts, nil, mock)
	ctx := context.Background()
	prefix := repoPrefix(t, e) + "/"
	var keys []string
	for i := range 150 {
		k := fmt.Sprintf("search/scratch/old/%03d", i)
		if _, err := e.Bucket.Create(ctx, prefix+k, []byte("x")); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	if err := e.Meta.RetireFiles(ctx, repoText, keys, mock.Now()); err != nil {
		t.Fatal(err)
	}
	mock.Advance(store.DefaultGrace + time.Minute).MustWait(ctx)
	if err := server.IndexSearch(srv, ctx, repoText, "main", ref.Generation, c1); err != nil {
		t.Fatal(err)
	}
	_, stored, _ := searchFiles(t, e)
	left := slices.DeleteFunc(stored, func(k string) bool { return !strings.HasPrefix(k, "search/scratch/old/") })
	if len(left) != 150-128 {
		t.Errorf("%d of 150 due files left after one attempt, want 22", len(left))
	}
}

func movedRepo(t *testing.T, files ...map[string]string) (*testserver.Server, *env, *landEnv, []string, int64) {
	t.Helper()
	ts := testserver.Start(t)
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	l := newLandEnv(t, e)
	var o objSet
	parent, commits := l.root, []string{}
	for i, f := range files {
		parent = o.commit(f, "", fmt.Sprint(i), parent)
		commits = append(commits, parent)
	}
	o.upload(t, e, l.repo)
	ref, err := l.merge.SwapRef(context.Background(), "main", 1, commits[0])
	if err != nil {
		t.Fatal(err)
	}
	e.Settle()
	return ts, e, l, commits, ref.Generation
}

func TestAJobIndexesATreeOfManyFiles(t *testing.T) {
	t.Parallel()
	files := map[string]string{}
	for i := range 200 {
		files[fmt.Sprintf("d%d/f%03d.go", i%7, i)] = fmt.Sprintf("package p%d\n\nfunc F%d() string { return \"value %d of the tree %x\" }\n", i, i, i*7919, i*104729)
	}
	ts, e, _, commits, gen := movedRepo(t, files)
	if err := server.IndexSearch(searchServer(t, ts, nil, nil), context.Background(), repoText, "main", gen, commits[0]); err != nil {
		t.Fatal(err)
	}
	if named, _, _ := searchFiles(t, e); len(named) == 0 {
		t.Errorf("no index of a tree of 200 files")
	}
}

func scratchServer(t *testing.T, ts *testserver.Server, root string, bytes int64, b bucket.Store, m meta.Store) *server.Server {
	t.Helper()
	h := testhook.Of(ts)
	if b == nil {
		b = h.Bucket
	}
	if m == nil {
		m = h.Meta
	}
	srv := server.New(server.Config{Meta: m, Bucket: b, Verifier: h.Verifier, Search: true, SearchScratch: root, SearchScratchBytes: bytes})
	t.Cleanup(srv.Close)
	return srv
}

func scratchJobs(t *testing.T, root string) []string {
	t.Helper()
	jobs, _ := filepath.Glob(filepath.Join(root, "motte-search-*", "job-*"))
	return jobs
}

func manyFiles(n int) map[string]string {
	files := map[string]string{}
	for i := range n {
		files[fmt.Sprintf("d%d/f%03d.go", i%7, i)] = fmt.Sprintf("package p%d\n\nfunc F%d() string { return \"value %d of the tree %x %x\" }\n", i, i, i*7919, i*104729, i*1299709)
	}
	return files
}

func TestAJobThatSpillsManyRunsUnderItsBudgetPublishes(t *testing.T) {
	t.Parallel()
	ts, e, _, commits, gen := movedRepo(t, manyFiles(400))
	root := t.TempDir()
	var srv *server.Server
	var live, disk float64
	faults := searchFaults{Store: testhook.Of(ts).Bucket, created: func(context.Context, string) error {
		live = metricValue(t, srv, "motte_search_scratch_bytes")
		return filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() {
				info, err := d.Info()
				if err == nil {
					disk += float64(info.Size())
				}
			}
			return err
		})
	}}
	srv = scratchServer(t, ts, root, 0, faults, nil)
	server.SetSearchRunLimit(srv, 64<<10)
	if err := server.IndexSearch(srv, context.Background(), repoText, "main", gen, commits[0]); err != nil {
		t.Fatal(err)
	}
	if named, _, _ := searchFiles(t, e); len(named) == 0 {
		t.Fatal("no index after a build that spills")
	}
	if live <= 0 || live > disk {
		t.Errorf("during the upload the gauge showed %v scratch bytes and the scratch held %v", live, disk)
	}
	wantMetrics(t, srv, `motte_search_job_seconds_count{outcome="done"} 1`, "motte_search_scratch_bytes 0")
	if made := server.ScratchFilesMade(srv); made < 5 {
		t.Errorf("the build made %d scratch files, want spilled runs beside its 2 block files", made)
	}
	if left := scratchJobs(t, root); len(left) != 0 {
		t.Errorf("the job left its scratch %v", left)
	}
}

func TestAJobOverItsScratchCapFailsAndRemovesItsScratch(t *testing.T) {
	t.Parallel()
	ts, e, _, commits, gen := movedRepo(t, manyFiles(100))
	root := t.TempDir()
	h := testhook.Of(ts)
	var logs syncBuffer
	srv := server.New(server.Config{Meta: h.Meta, Bucket: h.Bucket, Verifier: h.Verifier, Search: true, SearchScratch: root, SearchScratchBytes: 4 << 10, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	t.Cleanup(srv.Close)
	if err := server.IndexSearch(srv, context.Background(), repoText, "main", gen, commits[0]); err != nil {
		t.Fatal(err)
	}
	if named, stored, _ := searchFiles(t, e); len(named) != 0 || len(stored) != 0 {
		t.Errorf("a job over its scratch cap left named %v and stored %v", named, stored)
	}
	if left := scratchJobs(t, root); len(left) != 0 {
		t.Errorf("the job left its scratch %v", left)
	}
	wantMetrics(t, srv, "motte_search_jobs_started_total 1", `motte_search_job_seconds_count{outcome="failed"} 1`, "motte_search_job_scratch_bytes_count 1", "motte_search_scratch_bytes 0")
	if sum := metricValue(t, srv, "motte_search_job_scratch_bytes_sum"); sum <= 0 || sum > 4<<10 {
		t.Errorf("the job counted %v scratch bytes, want the stored bytes under its cap of 4096", sum)
	}
	if out := logs.String(); !strings.Contains(out, "search index job failed") || strings.Contains(out, "than its cap") {
		t.Errorf("the failure log holds the error text or no line: %s", out)
	}
}

func metricValue(t *testing.T, srv *server.Server, name string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for l := range strings.SplitSeq(rec.Body.String(), "\n") {
		if v, ok := strings.CutPrefix(l, name+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
	}
	t.Fatalf("the metrics lack %s", name)
	return 0
}

func wantMetrics(t *testing.T, srv *server.Server, lines ...string) {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, l := range lines {
		if !strings.Contains(rec.Body.String(), "\n"+l+"\n") {
			t.Errorf("the metrics lack %q", l)
		}
	}
}

func TestAJobThatFindsTooLittleFreeSpaceIsSkipped(t *testing.T) {
	t.Parallel()
	ts, e, _, commits, gen := movedRepo(t, map[string]string{"a.go": "alpha\n"})
	srv := scratchServer(t, ts, t.TempDir(), 0, nil, nil)
	server.SetScratchFree(srv, func(string) (int64, error) { return 1 << 20, nil })
	if err := server.IndexSearch(srv, context.Background(), repoText, "main", gen, commits[0]); err != nil {
		t.Fatal(err)
	}
	if named, stored, retired := searchFiles(t, e); len(named)+len(stored)+len(retired) != 0 {
		t.Errorf("a skipped job left named %v, stored %v, retired %v", named, stored, retired)
	}
	wantMetrics(t, srv, `motte_search_job_seconds_count{outcome="skipped"} 1`, "motte_search_job_scratch_bytes_count 0")
}

func TestAJobSweepsTheScratchOfDeadProcessesAndKeepsALiveOne(t *testing.T) {
	t.Parallel()
	ts, _, _, commits, gen := movedRepo(t, map[string]string{"a.go": "alpha\n"})
	root := t.TempDir()
	dir := func(name string) (string, *os.File) {
		d := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Join(d, "job-x"), 0o700); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(filepath.Join(d, ".lock"))
		if err != nil {
			t.Fatal(err)
		}
		return d, f
	}
	dead, deadLock := dir("motte-search-dead")
	_ = deadLock.Close()
	live, liveLock := dir("motte-search-live")
	defer liveLock.Close()
	if err := unix.Flock(int(liveLock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if err := server.IndexSearch(scratchServer(t, ts, root, 0, nil, nil), context.Background(), repoText, "main", gen, commits[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dead); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the scratch of a dead process stays: %v", err)
	}
	if _, err := os.Stat(live); err != nil {
		t.Errorf("the scratch of a live process was removed: %v", err)
	}
}

type deletedRepo struct {
	meta.Store
	deleted atomic.Bool
}

func (m *deletedRepo) BeginDelete(ctx context.Context, repo string, keys []string, now, staleBefore, retiredBefore time.Time) ([]string, error) {
	if m.deleted.Load() {
		return nil, meta.ErrRepoDeleted
	}
	return m.Store.BeginDelete(ctx, repo, keys, now, staleBefore, retiredBefore)
}

func TestALayerThatLandsAfterARepositoryDeleteIsRemoved(t *testing.T) {
	t.Parallel()
	ts, e, _, commits, gen := movedRepo(t, map[string]string{"a.go": "alpha\n"})
	m := &deletedRepo{Store: testhook.Of(ts).Meta}
	landing := searchFaults{Store: testhook.Of(ts).Bucket, created: func(context.Context, string) error {
		m.deleted.Store(true)
		return nil
	}}
	if err := server.IndexSearch(scratchServer(t, ts, t.TempDir(), 0, landing, m), context.Background(), repoText, "main", gen, commits[0]); err != nil {
		t.Fatal(err)
	}
	if _, stored, _ := searchFiles(t, e); len(stored) != 0 {
		t.Errorf("a layer that landed after the delete stays: %v", stored)
	}
}

func TestAJobWhoseOldTreeIndexIsGoneWritesABaseAndBuildsNoTreeIndex(t *testing.T) {
	t.Parallel()
	ts, e, l, commits, gen := movedRepo(t, map[string]string{"a.go": "alpha\n", "b.go": "beta\n"}, map[string]string{"a.go": "alpha\n", "c.go": "gamma\n"})
	srv := searchServer(t, ts, nil, nil)
	ctx := context.Background()
	if err := server.IndexSearch(srv, ctx, repoText, "main", gen, commits[0]); err != nil {
		t.Fatal(err)
	}
	old := searchState(t, e).Tree
	prefix := repoPrefix(t, e) + "/"
	key := prefix + "trees/" + old + ".1"
	v, err := e.Bucket.Version(ctx, key)
	if err != nil {
		t.Fatalf("the kept index of the old tree: %v", err)
	}
	if err := e.Bucket.Delete(ctx, key, v); err != nil {
		t.Fatal(err)
	}
	moved, err := l.merge.SwapRef(ctx, "main", gen, commits[1])
	if err != nil {
		t.Fatal(err)
	}
	e.Settle()
	if err := server.IndexSearch(srv, ctx, repoText, "main", moved.Generation, commits[1]); err != nil {
		t.Fatal(err)
	}
	st := searchState(t, e)
	if st.Tree == old || len(st.Layers) != 1 {
		t.Errorf("after a move from a tree with no kept index: %+v, want a base of the new tree", st)
	}
	if _, err := e.Bucket.Version(ctx, key); !errors.Is(err, bucket.ErrNotFound) {
		t.Errorf("the job built the tree index of the old tree again: %v", err)
	}
}

type swapFails struct {
	meta.Store
	armed atomic.Bool
}

func (m *swapFails) SwapSearchManifest(ctx context.Context, repo, ref string, expect int64, body []byte, named, retired []string, at, notAfter time.Time) (int64, error) {
	if m.armed.CompareAndSwap(true, false) {
		return 0, errors.New("the job died before its swap")
	}
	return m.Store.SwapSearchManifest(ctx, repo, ref, expect, body, named, retired, at, notAfter)
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
