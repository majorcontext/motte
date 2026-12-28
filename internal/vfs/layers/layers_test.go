package layers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/fstest"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerpack"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/testserver"
)

const repo = "gh:acme/widgets"

func newService(t *testing.T, fsys fs.FS) *Service {
	t.Helper()
	srv := testserver.Start(t, testserver.WithPostgres(""))
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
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
	if got := again.State(t.Context(), key); got.State != st.State || got.Tree != st.Tree || got.Files != st.Files || got.Bytes != st.Bytes {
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
	gone  bool
}

func (l *lockFlips) ReadFile(name string) ([]byte, error) {
	if name == "pnpm-lock.yaml" {
		l.mu.Lock()
		l.reads++
		n := l.reads
		l.mu.Unlock()
		if n > 1 && l.gone {
			return nil, &fs.PathError{Op: "open", Path: name, Err: syscall.ENOENT}
		}
		if n > 1 {
			return []byte("lock v2"), nil
		}
	}
	return l.MapFS.ReadFile(name)
}

// TestAnInputThatChangesDuringThePackStoresNoRow: layerstate answers on the machine, so its error keeps the path that the
// log line leaves out.
func TestAnInputThatChangesDuringThePackStoresNoRow(t *testing.T) {
	t.Parallel()
	base := newService(t, nil)
	for _, c := range []struct {
		gone     bool
		err, log string
	}{
		{false, "layerpack: file changed while it was read: the input files changed during the pack", `"error_class":"inputs_changed","error":"the input files changed during the pack"`},
		{true, "layers: invalid declaration: input file pnpm-lock.yaml: open pnpm-lock.yaml: no such file or directory", `"error_class":"inputs_unreadable","error":"the input files cannot be read after the pack: no such file or directory"`},
	} {
		var logs bytes.Buffer
		s := newOn(t, &lockFlips{MapFS: tree("lock v1"), gone: c.gone}, base.store)
		s.Tel = tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
		key, err := s.Pack(t.Context(), decl())
		if err != nil {
			t.Fatal(err)
		}
		if st := s.Wait(t.Context(), key); st.State != Failed || st.Err != c.err {
			t.Errorf("state = %+v, want a failure with %q", st, c.err)
		}
		if _, err := s.store.Layer(t.Context(), key); !errors.Is(err, layerrow.ErrNotFound) {
			t.Errorf("row after a failed pack: %v", err)
		}
		if got := logs.String(); !strings.Contains(got, c.log) || strings.Contains(got, "pnpm") {
			t.Errorf("log %s, want %s and no path", got, c.log)
		}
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

func (f *faulty) PutLayer(ctx context.Context, key, base, tree string, files, bytes int64) (layerrow.Row, error) {
	f.mu.Lock()
	fail, lose := f.failPuts > 0, f.lose
	if fail {
		f.failPuts--
	}
	f.mu.Unlock()
	if fail && !lose {
		return layerrow.Row{}, errors.New("put failed")
	}
	row, err := f.Store.PutLayer(ctx, key, base, tree, files, bytes)
	if fail {
		return layerrow.Row{}, errors.New("the answer was lost")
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

func (f *faulty) Layer(ctx context.Context, key string) (layerrow.Row, error) {
	if f.lookup != nil {
		return layerrow.Row{}, f.lookup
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
	if _, err := f.Store.Layer(t.Context(), key); !errors.Is(err, layerrow.ErrNotFound) {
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
	d2.Roots, d2.Index = []string{"node_modules/a"}, 1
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

func (s slowLookup) Layer(context.Context, string) (layerrow.Row, error) {
	close(s.entered)
	<-s.release
	return layerrow.Row{}, layerrow.ErrNotFound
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

type secondRead struct {
	fstest.MapFS
	mu    sync.Mutex
	opens map[string]int
	alter func([]byte) []byte
	path  string
}

func (f *secondRead) Open(name string) (fs.File, error) {
	f.mu.Lock()
	f.opens[name]++
	n := f.opens[name]
	f.mu.Unlock()
	if name == f.path && n >= 2 {
		return fstest.MapFS{name: {Data: f.alter(f.MapFS[name].Data)}}.Open(name)
	}
	return f.MapFS.Open(name)
}

func TestALargeFileThatChangesBetweenReadsIsErrChangedThroughTheRealStore(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("l"), gitpack.MaxObjectBytes+1)
	for name, alter := range map[string]func([]byte) []byte{
		"truncated":   func(b []byte) []byte { return b[:len(b)-10] },
		"same length": func(b []byte) []byte { c := bytes.Clone(b); c[len(c)/2] = 'x'; return c },
		"grown":       func(b []byte) []byte { return append(bytes.Clone(b), 'x') },
	} {
		base := newService(t, tree("lock v1"))
		fsys := &secondRead{MapFS: fstest.MapFS{"nm/big": {Data: big}, "pnpm-lock.yaml": {Data: []byte("l")}}, opens: map[string]int{}, alter: alter, path: "nm/big"}
		s := newOn(t, fsys, base.store)
		d := decl()
		d.Roots = []string{"nm"}
		key, err := s.Pack(t.Context(), d)
		if err != nil {
			t.Fatal(err)
		}
		st := s.Wait(t.Context(), key)
		if st.State != Failed || !strings.Contains(st.Err, layerpack.ErrChanged.Error()) {
			t.Errorf("%s: state %+v, want a failure with ErrChanged", name, st)
		}
	}
}

type failNthPut struct {
	next http.RoundTripper
	mu   sync.Mutex
	n    int
	at   int
}

func (f *failNthPut) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPost && r.URL.Path == "/v1/vcs/objects" {
		f.mu.Lock()
		f.n++
		hit := f.n == f.at
		f.mu.Unlock()
		if hit {
			return nil, errors.New("connection lost")
		}
	}
	return f.next.RoundTrip(r)
}

type recorder struct {
	layerpack.Store
	mu   sync.Mutex
	objs []gitpack.Object
}

func (r *recorder) PutObjects(ctx context.Context, o []gitpack.Object) error {
	r.mu.Lock()
	r.objs = append(r.objs, o...)
	r.mu.Unlock()
	return r.Store.PutObjects(ctx, o)
}

func treeChildren(data []byte) []gitpack.SHA {
	var out []gitpack.SHA
	for len(data) > 0 {
		nul := bytes.IndexByte(data, 0)
		var sha gitpack.SHA
		copy(sha[:], data[nul+1:nul+21])
		if !bytes.HasPrefix(data, []byte("160000 ")) {
			out = append(out, sha)
		}
		data = data[nul+21:]
	}
	return out
}

func TestAFailedPutLeavesOnlyClosedTreesInTheRealStore(t *testing.T) {
	t.Parallel()
	base := newService(t, nil)
	hs := base.store.(*store.HTTPStore)
	fsys := fstest.MapFS{"pnpm-lock.yaml": {Data: []byte("l")}}
	for i := range 3 {
		fsys[fmt.Sprintf("nm/d%d/f", i)] = &fstest.MapFile{Data: []byte{byte('a' + i)}}
	}
	checked := 0
	for at := 1; ; at++ {
		fsys["nm/seed"] = &fstest.MapFile{Data: []byte{byte(at)}}
		faulty := &store.HTTPStore{BaseURL: hs.BaseURL, Grant: hs.Grant, Client: &http.Client{Transport: &failNthPut{next: http.DefaultTransport, at: at}}}
		rec := &recorder{Store: faulty}
		_, err := layerpack.Pack(t.Context(), fsys, rec, layerpack.Options{Mount: "/w", Roots: []string{"nm"}, BatchObjects: 1})
		var shas []gitpack.SHA
		for _, o := range rec.objs {
			shas = append(shas, gitpack.Hash(o.Type, o.Data))
			if o.Type == gitpack.Tree {
				shas = append(shas, treeChildren(o.Data)...)
			}
		}
		have, herr := hs.Has(t.Context(), shas)
		if herr != nil {
			t.Fatal(herr)
		}
		held := map[gitpack.SHA]bool{}
		for i, h := range have {
			held[shas[i]] = h
		}
		for _, o := range rec.objs {
			sha := gitpack.Hash(o.Type, o.Data)
			if o.Type != gitpack.Tree || !held[sha] {
				continue
			}
			checked++
			for _, c := range treeChildren(o.Data) {
				if !held[c] {
					t.Fatalf("failure at request %d: the stored tree %s names the missing object %s", at, sha, c)
				}
			}
		}
		if err == nil {
			if checked < 4 {
				t.Fatalf("only %d stored trees were checked", checked)
			}
			if _, err := layerpack.Pack(t.Context(), fsys, hs, layerpack.Options{Mount: "/w", Roots: []string{"nm"}, BatchObjects: 1}); err != nil {
				t.Fatalf("a retry over the stored objects: %v", err)
			}
			return
		}
	}
}

func TestIndexNamesTheLayerOfTheFileAndASkippedLayerHasNone(t *testing.T) {
	t.Parallel()
	base := newService(t, tree("lock v1"))
	d0, d2 := decl(), decl()
	d2.Roots, d2.Index = []string{"node_modules/a"}, 2
	ctx, cancel := context.WithCancel(t.Context())
	s := New(ctx, tree("lock v1"), base.store, layerpack.Limits{}, []Declaration{d0, d2})
	t.Cleanup(func() { cancel(); s.Close() })
	two := 2
	keys, err := s.PackDeclared(t.Context(), &two)
	want, _ := s.Key(d2)
	if err != nil || len(keys) != 1 || keys[0] != want {
		t.Fatalf("index 2 = %v, %v, want the key of the third layer of the file", keys, err)
	}
	one := 1
	if _, err := s.PackDeclared(t.Context(), &one); !errors.Is(err, ErrIndex) {
		t.Errorf("index 1, a layer that was left out: %v, want ErrIndex", err)
	}
}

type everyRow struct{ Store }

func (everyRow) Layer(context.Context, string) (layerrow.Row, error) {
	return layerrow.Row{Tree: strings.Repeat("a", 40)}, nil
}

func TestTheStatesStayBoundedWhenTheRowsExist(t *testing.T) {
	t.Parallel()
	var decls []Declaration
	for i := range maxRetained + 4 {
		d := decl()
		d.Tools = []Tool{{Name: "node", Version: fmt.Sprint(i)}}
		decls = append(decls, d)
	}
	ctx, cancel := context.WithCancel(t.Context())
	s := New(ctx, tree("lock v1"), everyRow{}, layerpack.Limits{}, decls)
	t.Cleanup(func() { cancel(); s.Close() })
	if _, err := s.PackDeclared(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	n := len(s.jobs)
	s.mu.Unlock()
	if n > maxRetained {
		t.Errorf("%d states kept, want at most %d", n, maxRetained)
	}
}

func TestStateAndTheLogLineCarryTheProgressOfAPack(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	s := newService(t, tree("lock v1"))
	s.Tel = tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	key, err := s.Pack(t.Context(), decl())
	if err != nil {
		t.Fatal(err)
	}
	st := s.Wait(t.Context(), key)
	if st.State != Done || st.HashedFiles != 2 || st.HashedBytes != 10 || st.UploadedBytes < 10 || st.SkippedBytes != 0 {
		t.Fatalf("state = %+v", st)
	}
	for _, want := range []string{`"msg":"layer pack"`, `"files":2`, `"bytes":10`, `"skipped":0`, `"duration_ms"`, `"uploaded"`} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log %s lacks %s", logs.String(), want)
		}
	}
}

func spanAttrs(sp tracetest.SpanStub) map[string]string {
	out := map[string]string{}
	for _, a := range sp.Attributes {
		out[string(a.Key)] = a.Value.Emit()
	}
	return out
}

func TestAPackIsOneRootSpanWithPhasesAndNoErrorText(t *testing.T) {
	t.Parallel()
	exp := tracetest.NewInMemoryExporter()
	base := newService(t, tree("lock v1"))
	s := newOn(t, tree("lock v1"), base.store)
	s.Tel = tel.Telemetry{Tracer: sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)).Tracer("t")}
	key, err := s.Pack(t.Context(), decl())
	if err != nil {
		t.Fatal(err)
	}
	if st := s.Wait(t.Context(), key); st.State != Done {
		t.Fatalf("state %+v", st)
	}
	byName := map[string]tracetest.SpanStub{}
	for _, sp := range exp.GetSpans() {
		byName[sp.Name] = sp
	}
	root := byName["vfs.layer.pack"]
	a := spanAttrs(root)
	if root.Parent.IsValid() || a["key_prefix"] != key[:8] || a["outcome"] != "done" || a["hashed_files"] != "2" || a["objects_put"] == "" || a["batches"] == "" || a["uploaded_bytes"] == "" || a["skipped_bytes"] != "0" {
		t.Errorf("root span %+v attrs %v", root, a)
	}
	for _, name := range []string{"vfs.layer.walk", "vfs.layer.upload", "vfs.layer.trees"} {
		if sp, ok := byName[name]; !ok || sp.Parent.SpanID() != root.SpanContext.SpanID() {
			t.Errorf("span %s missing or not a child of the pack span: %+v", name, sp)
		}
	}
	if w := spanAttrs(byName["vfs.layer.walk"]); w["files"] != "2" || w["bytes"] != "10" {
		t.Errorf("walk span attrs %v", w)
	}
}

func TestAFailedPackSpanHoldsTheErrorTypeAndNoText(t *testing.T) {
	t.Parallel()
	exp := tracetest.NewInMemoryExporter()
	base := newService(t, tree("lock v1"))
	f := &faulty{Store: base.store, failPuts: 1}
	s := newOn(t, tree("lock v1"), f)
	s.Tel = tel.Telemetry{Tracer: sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)).Tracer("t")}
	key, _ := s.Pack(t.Context(), decl())
	if st := s.Wait(t.Context(), key); st.State != Failed {
		t.Fatalf("state %+v", st)
	}
	for _, sp := range exp.GetSpans() {
		if sp.Name != "vfs.layer.pack" {
			continue
		}
		if spanAttrs(sp)["outcome"] != "failed" || spanAttrs(sp)["error_class"] != "other" || len(sp.Events) != 1 || sp.Events[0].Name != "exception" {
			t.Fatalf("span %+v", sp)
		}
		for _, a := range sp.Events[0].Attributes {
			if string(a.Key) != "exception.type" || strings.Contains(a.Value.Emit(), "put failed") {
				t.Errorf("event attribute %v holds the error text or another key", a)
			}
		}
		return
	}
	t.Fatal("no pack span")
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// answer is the error of a store call that the server answers with status and code.
func answer(t *testing.T, status int, code string) error {
	st := &store.HTTPStore{BaseURL: "http://store.invalid", Grant: client.StaticGrant("g"), Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		body := fmt.Sprintf(`{"error":{"code":%q,"message":"secret"}}`, code)
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})}}
	_, err := st.PutLayer(t.Context(), strings.Repeat("a", 64), "", "", 0, 0)
	return err
}

// TestAFailureNamesItsCauseAndNoPath: the error of a pack can hold the path of a file of the user or a text of the
// server, and the log line leaves the machine.
func TestAFailureNamesItsCauseAndNoPath(t *testing.T) {
	t.Parallel()
	gone := &fs.PathError{Op: "open", Path: "secret", Err: syscall.ENOENT}
	for _, c := range []struct {
		err         error
		class, text string
	}{
		{&inputsReadError{fmt.Errorf("%w: input file secret: %w", ErrInvalid, gone)}, "inputs_unreadable", "the input files cannot be read after the pack: no such file or directory"},
		{fmt.Errorf("%w: secret", layerpack.ErrChanged), "file_changed", "layerpack: file changed while it was read"},
		{fmt.Errorf("%w: %w", layerpack.ErrChanged, gone), "file_changed", "layerpack: file changed while it was read: no such file or directory"},
		{fmt.Errorf("%w: secret has the mode p", layerpack.ErrUnsupported), "unsupported", "layerpack: entry cannot be stored in a tree"},
		{&fs.PathError{Op: "read", Path: "secret", Err: syscall.EIO}, "io", "input/output error"},
		{fmt.Errorf("put: %w", context.Canceled), "canceled", "context canceled"},
		{fmt.Errorf("put: %w", answer(t, 507, string(api.CodeLayerQuota))), "vcs_layer_quota", "the store answered 507 vcs_layer_quota"},
		{errors.Join(errors.New("secret"), answer(t, 507, "secret")), "other", "the store answered 507"},
		{&client.Error{Status: 507, Code: "secret"}, "other", "the store answered 507"},
		{errors.New("secret"), "other", "*errors.errorString"},
	} {
		if class, text := failure(c.err); class != c.class || text != c.text {
			t.Errorf("failure(%v) = %q, %q, want %q, %q", c.err, class, text, c.class, c.text)
		}
	}
}

func TestAPackStoresTheBaseKeyOfItsDeclaration(t *testing.T) {
	t.Parallel()
	s := newService(t, tree("lock v1"))
	key, err := s.Pack(t.Context(), decl())
	if err != nil {
		t.Fatal(err)
	}
	if st := s.Wait(t.Context(), key); st.State != Done {
		t.Fatalf("state = %+v", st)
	}
	base, err := BaseKeyOf(decl())
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.store.(interface {
		LayersByBase(context.Context, string) ([]layerrow.Row, error)
	}).LayersByBase(t.Context(), base)
	if err != nil || len(rows) != 1 || rows[0].Key != key || rows[0].Base != base {
		t.Errorf("rows by base = %+v, %v, want the packed key", rows, err)
	}
}
