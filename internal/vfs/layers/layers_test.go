package layers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/layerpack"
	"github.com/majorcontext/motte/internal/vfs/store"
	"github.com/majorcontext/motte/testserver"
)

const repo = "gh:acme/widgets"

func newService(t *testing.T, fsys fs.FS) *Service {
	t.Helper()
	srv := testserver.Start(t, testserver.WithPostgres(""))
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)))
	if _, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: func(context.Context) (string, error) { return srv.NodeGrant(t, "w1", 1, repo), nil }}
	return newOn(t, fsys, st)
}

func newOn(t *testing.T, fsys fs.FS, st Store) *Service {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	s := New(ctx, fsys, st, layerpack.Limits{}, nil)
	t.Cleanup(func() { cancel(); s.Close() })
	return s
}

func decl() Declaration {
	return Declaration{Platform: "linux/amd64/glibc", Mount: "/work/app", Roots: []string{"node_modules"},
		Tools: []Tool{{Name: "node", Version: "22.1.0"}}, Files: []string{"pnpm-lock.yaml"}}
}

func tree(lock string) fstest.MapFS {
	return fstest.MapFS{
		"pnpm-lock.yaml":      {Data: []byte(lock)},
		"node_modules/a/x.js": {Data: []byte("a")},
		"node_modules/a/bin":  {Data: []byte("#!/bin/sh"), Mode: 0o755},
	}
}

func TestPackStoresTheRowAndAnotherServiceFindsIt(t *testing.T) {
	t.Parallel()
	s := newService(t, tree("lock v1"))
	key, err := s.Pack(t.Context(), decl())
	if err != nil {
		t.Fatal(err)
	}
	st := s.Wait(t.Context(), key)
	if st.State != Done || st.Files != 2 || len(st.Tree) != 40 {
		t.Fatalf("state = %+v", st)
	}
	again := newOn(t, fstest.MapFS{}, s.store)
	if got := again.State(t.Context(), key); got != st {
		t.Errorf("a service with no job reads %+v, want the stored %+v", got, st)
	}
	if got := again.State(t.Context(), key[:63]+"0"); got.State != None {
		t.Errorf("an unknown key is %+v, want none", got)
	}
	k2, err := s.Key(decl())
	if err != nil || k2 != key {
		t.Errorf("same inputs gave key %s, %v, want %s", k2, err, key)
	}
	if other, _ := newOn(t, tree("lock v2"), s.store).Key(decl()); other == key {
		t.Error("another lockfile gave the same key")
	}
}

type lockFlips struct {
	fstest.MapFS
	mu    sync.Mutex
	reads int
}

func (l *lockFlips) ReadFile(name string) ([]byte, error) {
	if name == "pnpm-lock.yaml" {
		l.mu.Lock()
		l.reads++
		n := l.reads
		l.mu.Unlock()
		if n > 1 {
			return []byte("lock v2"), nil
		}
	}
	return l.MapFS.ReadFile(name)
}

func TestAnInputThatChangesDuringThePackStoresNoRow(t *testing.T) {
	t.Parallel()
	s := newService(t, &lockFlips{MapFS: tree("lock v1")})
	key, err := s.Pack(t.Context(), decl())
	if err != nil {
		t.Fatal(err)
	}
	st := s.Wait(t.Context(), key)
	if st.State != Failed || !bytes.Contains([]byte(st.Err), []byte(layerpack.ErrChanged.Error())) {
		t.Fatalf("state = %+v, want a failure with ErrChanged", st)
	}
	if _, err := s.store.Layer(t.Context(), key); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("row after a failed pack: %v", err)
	}
}

func TestADeclarationWithAMissingInputIsRefused(t *testing.T) {
	t.Parallel()
	s := newOn(t, tree("x"), nil)
	d := decl()
	d.Files = []string{"missing.lock"}
	if _, err := s.Pack(t.Context(), d); !errors.Is(err, ErrInvalid) {
		t.Errorf("error = %v, want ErrInvalid", err)
	}
	d = decl()
	d.Roots = []string{"/abs"}
	if _, err := s.Pack(t.Context(), d); !errors.Is(err, ErrInvalid) {
		t.Errorf("error = %v, want ErrInvalid", err)
	}
}

type faulty struct {
	Store
	mu       sync.Mutex
	failPuts int
	lose     bool
	gate     chan struct{}
	lookup   error
}

func (f *faulty) PutLayer(ctx context.Context, key, tree string, files, bytes int64) (api.Layer, error) {
	f.mu.Lock()
	fail, lose := f.failPuts > 0, f.lose
	if fail {
		f.failPuts--
	}
	f.mu.Unlock()
	if fail && !lose {
		return api.Layer{}, errors.New("put failed")
	}
	row, err := f.Store.PutLayer(ctx, key, tree, files, bytes)
	if fail {
		return api.Layer{}, errors.New("the answer was lost")
	}
	return row, err
}

func (f *faulty) Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error) {
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return f.Store.Has(ctx, shas)
}

func (f *faulty) Layer(ctx context.Context, key string) (api.Layer, error) {
	if f.lookup != nil {
		return api.Layer{}, f.lookup
	}
	return f.Store.Layer(ctx, key)
}

func TestAFailedPackStartsAgainAndALostAnswerFindsTheRow(t *testing.T) {
	t.Parallel()
	base := newService(t, tree("lock v1"))
	f := &faulty{Store: base.store, failPuts: 1}
	s := newOn(t, tree("lock v1"), f)
	key, err := s.Pack(t.Context(), decl())
	if err != nil {
		t.Fatal(err)
	}
	if st := s.Wait(t.Context(), key); st.State != Failed {
		t.Fatalf("state = %+v, want a failed put", st)
	}
	if _, err := f.Store.Layer(t.Context(), key); !errors.Is(err, client.ErrNotFound) {
		t.Fatalf("row after a failed put: %v", err)
	}
	if _, err := s.Pack(t.Context(), decl()); err != nil {
		t.Fatal(err)
	}
	done := s.Wait(t.Context(), key)
	if done.State != Done {
		t.Fatalf("restart = %+v, want done", done)
	}
	f.failPuts, f.lose = 1, true
	d2 := decl()
	d2.Tools = []Tool{{Name: "node", Version: "22.2.0"}}
	k2, err := s.Pack(t.Context(), d2)
	if err != nil {
		t.Fatal(err)
	}
	if st := s.Wait(t.Context(), k2); st.State != Failed {
		t.Fatalf("lost answer = %+v, want failed", st)
	}
	if _, err := s.Pack(t.Context(), d2); err != nil {
		t.Fatal(err)
	}
	if st := s.Wait(t.Context(), k2); st.State != Done || st.Tree == "" {
		t.Errorf("after the lost answer = %+v, want done with the stored row", st)
	}
}

func TestPacksAreBoundedAndEndWithTheirContext(t *testing.T) {
	t.Parallel()
	base := newService(t, tree("lock v1"))
	f := &faulty{Store: base.store, gate: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	s := New(ctx, tree("lock v1"), f, layerpack.Limits{}, nil)
	for i, want := range []error{nil, nil, ErrBusy} {
		d := decl()
		d.Tools = []Tool{{Name: "node", Version: fmt.Sprint("22.", i)}}
		if _, err := s.Pack(t.Context(), d); !errors.Is(err, want) {
			t.Fatalf("pack %d: error = %v, want %v", i, err, want)
		}
	}
	cancel()
	s.Close()
	if _, err := s.Pack(t.Context(), decl()); !errors.Is(err, ErrClosed) {
		t.Errorf("pack after the end of the context: %v, want ErrClosed", err)
	}
}

func TestAFailedLookupStartsNoPack(t *testing.T) {
	t.Parallel()
	boom := errors.New("store down")
	s := newOn(t, tree("lock v1"), &faulty{lookup: boom})
	if _, err := s.Pack(t.Context(), decl()); !errors.Is(err, boom) {
		t.Fatalf("error = %v, want the lookup error", err)
	}
	if st := s.State(t.Context(), "x"); st.State != Failed {
		t.Errorf("state = %+v", st)
	}
	s.mu.Lock()
	n := len(s.jobs)
	s.mu.Unlock()
	if n != 0 {
		t.Errorf("%d jobs after a failed lookup, want none", n)
	}
}

func TestPackDeclaredStartsTheDeclaredLayers(t *testing.T) {
	t.Parallel()
	base := newService(t, tree("lock v1"))
	d2 := decl()
	d2.Roots = []string{"node_modules/a"}
	ctx, cancel := context.WithCancel(t.Context())
	s := New(ctx, tree("lock v1"), base.store, layerpack.Limits{}, []Declaration{decl(), d2})
	t.Cleanup(func() { cancel(); s.Close() })
	keys, err := s.PackDeclared(t.Context(), nil)
	if err != nil || len(keys) != 2 || keys[0] == keys[1] {
		t.Fatalf("keys = %v, %v, want two different keys in the order of the declarations", keys, err)
	}
	one := 1
	if got, err := s.PackDeclared(t.Context(), &one); err != nil || len(got) != 1 || got[0] != keys[1] {
		t.Errorf("index 1 = %v, %v, want %s", got, err, keys[1])
	}
	for _, bad := range []int{-1, 2} {
		if _, err := s.PackDeclared(t.Context(), &bad); !errors.Is(err, ErrIndex) {
			t.Errorf("index %d: %v, want ErrIndex", bad, err)
		}
	}
	none := newOn(t, tree("lock v1"), base.store)
	if keys, err := none.PackDeclared(t.Context(), nil); err != nil || keys == nil || len(keys) != 0 {
		t.Errorf("no layers = %v, %v, want an empty list", keys, err)
	}
	for _, k := range keys {
		if st := s.Wait(t.Context(), k); st.State != Done {
			t.Errorf("state of %s = %+v", k, st)
		}
	}
}

type slowLookup struct {
	Store
	entered chan struct{}
	release chan struct{}
}

func (s slowLookup) Layer(context.Context, string) (api.Layer, error) {
	close(s.entered)
	<-s.release
	return api.Layer{}, client.ErrNotFound
}

func TestCloseWaitsForARequestInItsLookupAndRefusesTheNext(t *testing.T) {
	t.Parallel()
	slow := slowLookup{entered: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	s := New(ctx, tree("lock v1"), slow, layerpack.Limits{}, []Declaration{decl()})
	answered := make(chan error, 1)
	go func() { _, err := s.PackDeclared(t.Context(), nil); answered <- err }()
	<-slow.entered
	cancel()
	closed := make(chan struct{})
	go func() { s.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while a request was in its lookup")
	default:
	}
	if _, err := s.PackDeclared(t.Context(), nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a request after the end of the context: %v, want ErrClosed", err)
	}
	close(slow.release)
	<-closed
	if err := <-answered; err == nil {
		t.Error("the admitted request started a pack after the service ended")
	}
	empty := New(ctx, tree("lock v1"), nil, layerpack.Limits{}, nil)
	if _, err := empty.PackDeclared(t.Context(), nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a service with no layer after the end of its context: %v, want ErrClosed", err)
	}
}
