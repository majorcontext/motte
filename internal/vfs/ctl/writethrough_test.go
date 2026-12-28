package ctl

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/layers"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type wtStore struct {
	store.Store
	held    map[gitpack.SHA][]byte
	refuse  bool
	objects atomic.Int64
	blobs   atomic.Int64
	bulk    atomic.Int64
	asked   atomic.Int64
	onHas   func()
	sent    []gitpack.SHA
}

func (s *wtStore) PutObjects(_ context.Context, objs []gitpack.Object) error {
	if s.refuse {
		return errors.New("refused")
	}
	for _, o := range objs {
		s.held[gitpack.Hash(o.Type, o.Data)] = o.Data
		s.sent = append(s.sent, gitpack.Hash(o.Type, o.Data))
	}
	return nil
}

func (s *wtStore) PutBlob(_ context.Context, sha gitpack.SHA, _ int64, _ io.Reader) error {
	s.sent = append(s.sent, sha)
	return nil
}

func (s *wtStore) Object(_ context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	s.objects.Add(1)
	return gitpack.Blob, s.held[sha], nil
}

func (s *wtStore) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	s.blobs.Add(1)
	out := make([][]byte, len(shas))
	for i, sha := range shas {
		out[i] = s.held[sha]
	}
	return out, nil
}

func (s *wtStore) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	s.bulk.Add(1)
	return nil, errors.New("absent")
}

func wtServer(t *testing.T) (*Server, *wtStore) {
	t.Helper()
	st := &wtStore{held: map[gitpack.SHA][]byte{}}
	return &Server{Store: st, Cache: store.NewCache(st, t.TempDir())}, st
}

func putWire(t *testing.T, s *Server, objs ...gitpack.Object) []string {
	t.Helper()
	in := make([]api.Object, len(objs))
	for i, o := range objs {
		in[i] = api.Object{Type: o.Type.String(), Data: base64.StdEncoding.EncodeToString(o.Data)}
	}
	names, f := s.putObjects(t.Context(), in)
	if f != nil {
		t.Fatal(f)
	}
	return names
}

func TestTreesOfARootThatThisDaemonStoredReadsNothingFromTheStore(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	blob := gitpack.Hash(gitpack.Blob, []byte("b"))
	other := []store.Entry{{Name: "f", Mode: 0o100644, SHA: blob, Size: 1}}
	otherSHA := gitpack.Hash(gitpack.Tree, store.EncodeTree(other))
	s.Cache.AddTree(store.NewTree(otherSHA, other))
	fresh := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{{Name: "g", Mode: 0o100644, SHA: blob}})}
	freshSHA := gitpack.Hash(gitpack.Tree, fresh.Data)
	root := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{
		{Name: "a", Mode: 0o40000, SHA: freshSHA}, {Name: "b", Mode: 0o40000, SHA: otherSHA}})}
	putWire(t, s, fresh, root)
	ans, ok := s.trees(t.Context(), request{Op: "trees", SHA: gitpack.Hash(gitpack.Tree, root.Data).String(), MaxSize: 64 << 10}).(treesAnswer)
	if !ok || len(ans.Objects) != 3 || st.bulk.Load() != 0 || s.Cache.CachedTree(t.Context(), freshSHA) != nil {
		t.Fatalf("trees = %+v (%v), store bulk reads %d, want the root and 2 trees from no store read and no put tree in the decoded trees", ans, ok, st.bulk.Load())
	}
	ans.release()
}

func TestTreesLeavesOutAnObjectCacheTreeThatDoesNotHashToItsName(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	entry := func(n string) []byte {
		return store.EncodeTree([]store.Entry{{Name: n, Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte("b"))}})
	}
	rootSHA := gitpack.Hash(gitpack.Tree, entry("f"))
	s.known.add(rootSHA, gitpack.Tree, entry("g"))
	got := s.trees(t.Context(), request{Op: "trees", SHA: rootSHA.String(), MaxSize: 64 << 10})
	if _, ok := got.(treesAnswer); ok || st.bulk.Load() != 1 {
		t.Errorf("trees = %+v after %d bulk reads, want a failure after one store read, not the wrong bytes", got, st.bulk.Load())
	}
}

func TestABlobThatThisDaemonStoredOrReceivedNeedsNoReadBack(t *testing.T) {
	t.Parallel()
	for _, n := range []int{10, 300 << 10} {
		s, st := wtServer(t)
		sent, got := bytes.Repeat([]byte("w"), n), bytes.Repeat([]byte("r"), n)
		names := putWire(t, s, gitpack.Object{Type: gitpack.Blob, Data: sent})
		recv := gitpack.Hash(gitpack.Blob, got)
		st.held[recv] = got
		for range 2 {
			if a, ok := s.getBlobs(t.Context(), append(names, recv.String()), 0).(datasAnswer); !ok || len(a.Datas) != 2 {
				t.Fatalf("getbatch of %d bytes = %+v", n, a)
			}
		}
		if a, _ := get(s, gitpack.Hash(gitpack.Blob, sent)).(objectAnswer); a.Type != "blob" || st.objects.Load() != 0 || st.blobs.Load() != 1 {
			t.Errorf("%d bytes: get = %+v, store reads %d objects and %d batches, want none and 1 for the blob that was not sent", n, a, st.objects.Load(), st.blobs.Load())
		}
	}
}

func TestAPutTheStoreRefusedKeepsNothing(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	st.refuse = true
	if _, f := s.putObjects(t.Context(), []api.Object{{Type: "blob", Data: "cmVmdXNlZA=="}}); f == nil {
		t.Fatal("put succeeded")
	}
	get(s, gitpack.Hash(gitpack.Blob, []byte("refused")))
	if n := st.objects.Load(); n != 1 {
		t.Errorf("get after a refused put made %d store reads, want 1", n)
	}
}

func (s *wtStore) Has(_ context.Context, shas []gitpack.SHA) ([]bool, error) {
	s.asked.Add(1)
	if s.onHas != nil {
		s.onHas()
	}
	out := make([]bool, len(shas))
	for i, sha := range shas {
		_, out[i] = s.held[sha]
	}
	return out, nil
}

func TestHasAnswersTheNamesThatThisDaemonKnowsToBePresentAndAsksTheStoreForTheRest(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	names := putWire(t, s, gitpack.Object{Type: gitpack.Blob, Data: []byte("sent")})
	absent := gitpack.Hash(gitpack.Blob, []byte("never sent")).String()
	for range 2 {
		got, _ := s.has(t.Context(), st, append(names, absent)).(presentAnswer)
		if len(got.Present) != 2 || !got.Present[0] || got.Present[1] {
			t.Fatalf("has = %+v, want the put blob present and the other absent", got)
		}
	}
	if n := st.asked.Load(); n != 2 {
		t.Errorf("two has made %d store calls, want 2: absent is never kept, and the put blob needs none", n)
	}
	st.held[gitpack.Hash(gitpack.Blob, []byte("late"))] = []byte("late")
	late := gitpack.Hash(gitpack.Blob, []byte("late")).String()
	for range 2 {
		s.has(t.Context(), st, []string{late})
	}
	if n := st.asked.Load(); n != 3 {
		t.Errorf("a name that the store answered present was asked again: %d store calls, want 3", n)
	}
}

func TestHasAsksTheStoreAfterAPutThatTheStoreRefused(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	st.refuse = true
	data := []byte("refused")
	if _, f := s.putObjects(t.Context(), []api.Object{{Type: "blob", Data: base64.StdEncoding.EncodeToString(data)}}); f == nil {
		t.Fatal("put succeeded")
	}
	got, _ := s.has(t.Context(), st, []string{gitpack.Hash(gitpack.Blob, data).String()}).(presentAnswer)
	if st.asked.Load() != 1 || len(got.Present) != 1 || got.Present[0] {
		t.Errorf("has = %+v after %d store calls, want one call and absent", got, st.asked.Load())
	}
}

func TestAPutSendsOnlyTheObjectsThatTheDaemonDoesNotKnowToBePresent(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	tree := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{{Name: "f", Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte("b"))}})}
	treeSHA := gitpack.Hash(gitpack.Tree, tree.Data)
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte("tree " + treeSHA.String() + "\nauthor a <a> 1 +0000\ncommitter a <a> 1 +0000\n\nm\n")}
	commitSHA := gitpack.Hash(gitpack.Commit, commit.Data)
	putWire(t, s, commit)
	names := putWire(t, s, commit, tree)
	if want := []string{commitSHA.String(), treeSHA.String()}; !slices.Equal(names, want) {
		t.Errorf("putbatch = %v, want %v", names, want)
	}
	large := make([]byte, gitpack.MaxObjectBytes+1)
	for _, blob := range [][]byte{tree.Data, tree.Data, large, large} {
		upload(t, s, blob)
	}
	s.ObserveRefusal(api.CodeClaimLost)
	putWire(t, s, commit)
	want := []gitpack.SHA{commitSHA, treeSHA, gitpack.Hash(gitpack.Blob, tree.Data), gitpack.Hash(gitpack.Blob, large), commitSHA}
	if !slices.Equal(st.sent, want) {
		t.Errorf("the store got %v, want %v: each object once, a tree although its commit is present, and the commit again after a refusal", st.sent, want)
	}
}

func upload(t *testing.T, s *Server, data []byte) {
	t.Helper()
	c, size := &conn{}, int64(len(data))
	h, _ := s.handle(t.Context(), c, request{Op: "blobopen", Size: &size}).(handleAnswer)
	for part := range slices.Chunk(data, maxBlobChunk) {
		s.handle(t.Context(), c, request{Op: "blobappend", Handle: h.Handle, Data: base64.StdEncoding.EncodeToString(part)})
	}
	if a, ok := s.handle(t.Context(), c, request{Op: "blobclose", Handle: h.Handle}).(shaAnswer); !ok || a.SHA != gitpack.Hash(gitpack.Blob, data).String() {
		t.Fatalf("upload = %+v", a)
	}
}

func TestPresenceKeepsTwoGenerationsAndMovesAHitToTheNewer(t *testing.T) {
	t.Parallel()
	name := func(i uint32) gitpack.SHA { return gitpack.SHA{byte(i), byte(i >> 8), byte(i >> 16), 1} }
	var p presence
	for i := range uint32(presentNames/2 + 1) {
		p.add(0, name(i))
	}
	if !p.has(name(0)) || !p.has(name(presentNames/2)) {
		t.Fatal("a name of the older generation or the newest name is not held after one turn")
	}
	for i := range uint32(presentNames / 2) {
		p.add(0, name(presentNames+i))
	}
	if p.has(name(1)) || !p.has(name(0)) {
		t.Error("a name that was not read since the second turn is held, or the name that was read is lost")
	}
}

func TestAStoreAnswerThatDoesNotHashToItsNameIsRefusedAndKeepsAndMarksNothing(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	good := gitpack.Hash(gitpack.Blob, []byte("good"))
	bad := gitpack.Hash(gitpack.Blob, []byte("wanted"))
	st.held[good], st.held[bad] = []byte("good"), []byte("other bytes")
	if f, ok := s.getBlobs(t.Context(), []string{good.String(), bad.String()}, 0).(failure); !ok || f.Code != CodeStoreUnavailable {
		t.Errorf("getbatch of a batch with a wrong blob = %+v, want store_unavailable", f)
	}
	if f, ok := get(s, bad).(failure); !ok || f.Code != CodeStoreUnavailable {
		t.Errorf("get of a wrong blob = %+v, want store_unavailable", f)
	}
	if s.Cache.HasBlob(good) {
		t.Error("the valid blob of a refused batch was kept")
	}
	for _, n := range []gitpack.SHA{good, bad} {
		s.has(t.Context(), st, []string{n.String()})
	}
	if n := st.asked.Load(); n != 2 {
		t.Errorf("has of each name made %d store calls after the refused answers, want 2: no name of them is known present", n)
	}
	st.held[bad] = []byte("wanted")
	if a, ok := get(s, bad).(objectAnswer); !ok || a.Data != base64.StdEncoding.EncodeToString([]byte("wanted")) {
		t.Errorf("get after the store answered the right bytes = %+v, want them: the refused read filled no cache", a)
	}
}

type wrongHistory struct{}

func (wrongHistory) Object(gitpack.SHA) (gitpack.Type, []byte, bool) {
	return gitpack.Blob, []byte("other bytes"), true
}

func (wrongHistory) Walk(gitpack.SHA, int) ([]gitpack.Object, bool) { return nil, false }

func TestAHistoryHitThatDoesNotHashToItsNameIsAMissAndIsNotKept(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	s.History = wrongHistory{}
	name := gitpack.Hash(gitpack.Blob, []byte("wanted"))
	st.held[name] = []byte("wanted")
	want := base64.StdEncoding.EncodeToString([]byte("wanted"))
	if a, ok := get(s, name).(objectAnswer); !ok || a.Data != want {
		t.Errorf("get = %+v, want the bytes of the store", a)
	}
	if a, ok := s.getBlobs(t.Context(), []string{name.String()}, 0).(datasAnswer); !ok || len(a.Datas) != 1 || a.Datas[0] != want {
		t.Errorf("getbatch = %+v, want the bytes of the store", a)
	}
}

func hasRequest(names ...gitpack.SHA) request {
	r := request{Op: "has"}
	for _, n := range names {
		r.SHAs = append(r.SHAs, n.String())
	}
	return r
}

type fenceHTTP struct {
	refuse    atomic.Value
	streamErr atomic.Value
	asked     atomic.Int64
}

func (f *fenceHTTP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if c, _ := f.refuse.Load().(api.Code); c != "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(c.Status())
		_ = json.NewEncoder(w).Encode(api.ErrorBody{Error: api.Error{Code: c, Message: "refused"}})
		return
	}
	if strings.HasSuffix(r.URL.Path, "/blobs/stream") {
		w.Header().Set("Content-Type", api.BlobStreamType)
		b := []byte("held")
		_ = api.WriteBlobFrame(w, gitpack.Hash(gitpack.Blob, b), b)
		if c, _ := f.streamErr.Load().(api.Code); c != "" {
			_ = api.WriteErrorFrame(w, api.Error{Code: c, Message: "refused"})
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if strings.HasSuffix(r.URL.Path, "/objects/has") {
		f.asked.Add(1)
		var rq api.HasRequest
		_ = json.NewDecoder(r.Body).Decode(&rq)
		out := api.Has{Present: make([]bool, len(rq.SHAs))}
		for i := range out.Present {
			out.Present[i] = true
		}
		_ = json.NewEncoder(w).Encode(out)
		return
	}
	_, _ = w.Write([]byte("{}"))
}

type refusedPacker struct {
	st   *store.HTTPStore
	done chan struct{}
}

func (p refusedPacker) PackDeclared(context.Context, *int) ([]string, error) {
	go func() {
		defer close(p.done)
		_, _ = p.st.Layer(context.Background(), strings.Repeat("a", 64))
	}()
	return []string{}, nil
}

func (refusedPacker) State(context.Context, string) layers.State { return layers.State{} }

func (refusedPacker) Mounts() []layers.MountInfo { return nil }

func TestABackgroundPackThatTheStoreRefusesClearsTheNamesKnownPresent(t *testing.T) {
	t.Parallel()
	s, f := fenceServer(t)
	x := gitpack.Hash(gitpack.Blob, []byte("x"))
	s.knownPresent.add(s.knownPresent.generation(), x)
	p := refusedPacker{s.Store.(*store.HTTPStore), make(chan struct{})}
	s.Layers = p
	f.refuse.Store(api.CodeClaimLost)
	if _, ok := s.handle(t.Context(), &conn{}, request{Op: "layerpack"}).(layerPackAnswer); !ok {
		t.Fatal("layerpack did not start")
	}
	<-p.done
	f.refuse.Store(api.Code(""))
	s.handle(t.Context(), &conn{}, hasRequest(x))
	if f.asked.Load() != 1 {
		t.Errorf("has made %d store calls after the pack was refused, want 1", f.asked.Load())
	}
}

func TestARefusalThatNoControlReplyCarriesStillClearsTheNamesKnownPresent(t *testing.T) {
	t.Parallel()
	x := gitpack.Hash(gitpack.Blob, []byte("x"))
	for _, via := range []string{"layer", "stream"} {
		s, f := fenceServer(t)
		st := s.Store.(*store.HTTPStore)
		var seen atomic.Int64
		st.OnRefusal(func(c api.Code) { seen.Add(1); s.ObserveRefusal(c) })
		s.knownPresent.add(s.knownPresent.generation(), x)
		var err error
		switch via {
		case "layer":
			f.refuse.Store(api.CodeClaimLost)
			_, err = st.Layer(t.Context(), strings.Repeat("a", 64))
		default:
			f.streamErr.Store(api.CodeRepoDeleted)
			got := 0
			err = st.StreamBlobs(t.Context(), []gitpack.SHA{gitpack.Hash(gitpack.Blob, []byte("held"))}, func(gitpack.SHA, []byte) error { got++; return nil })
			if got != 1 {
				t.Errorf("stream gave %d blobs before the error frame, want 1", got)
			}
		}
		var ce *client.Error
		if !errors.As(err, &ce) || ce.Code == "" {
			t.Fatalf("%s: caller error = %v, want the typed refusal", via, err)
		}
		if seen.Load() != 1 {
			t.Errorf("%s: the observer saw %d refusals, want 1", via, seen.Load())
		}
		f.refuse.Store(api.Code(""))
		s.handle(t.Context(), &conn{}, hasRequest(x))
		if f.asked.Load() != 1 {
			t.Errorf("%s: has made %d store calls after the refusal, want 1", via, f.asked.Load())
		}
	}
}

func fenceServer(t *testing.T) (*Server, *fenceHTTP) {
	t.Helper()
	f := &fenceHTTP{}
	ts := httptest.NewServer(f)
	t.Cleanup(ts.Close)
	st := &store.HTTPStore{BaseURL: ts.URL, Grant: func(context.Context) (string, error) { return "g", nil }}
	s := &Server{Store: st, Cache: store.NewCache(st, t.TempDir())}
	st.OnRefusal(s.ObserveRefusal)
	return s, f
}

func TestAnAnswerOfAFenceThatTheStoreRefusesClearsTheNamesKnownPresent(t *testing.T) {
	t.Parallel()
	x := gitpack.Hash(gitpack.Blob, []byte("x"))
	for _, code := range []api.Code{api.CodeClaimLost, api.CodeRepoDeleted, api.CodeWorkspaceDeleted, api.CodeRepoForbidden, api.CodeUnauthorized} {
		for _, via := range []string{"has", "put", "get"} {
			s, f := fenceServer(t)
			s.knownPresent.add(s.knownPresent.generation(), x)
			f.refuse.Store(code)
			switch via {
			case "has":
				s.handle(t.Context(), &conn{}, hasRequest(gitpack.Hash(gitpack.Blob, []byte("y"))))
			case "put":
				s.handle(t.Context(), &conn{}, request{Op: "put", Type: "blob", Data: "eQ=="})
			default:
				get(s, gitpack.Hash(gitpack.Blob, []byte("y")))
			}
			f.refuse.Store(api.Code(""))
			s.handle(t.Context(), &conn{}, hasRequest(x))
			if f.asked.Load() != 1 {
				t.Errorf("%s through %s: has of a name learned before the refusal made %d store calls, want 1", code, via, f.asked.Load())
			}
		}
	}
}

func TestANameThatAnAnswerLearnsWhileAFenceClearsTheSetIsNotKept(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	z := gitpack.Hash(gitpack.Blob, []byte("z"))
	st.held[z] = []byte("z")
	st.onHas = s.knownPresent.clear
	s.handle(t.Context(), &conn{}, hasRequest(z))
	st.onHas = nil
	before := st.asked.Load()
	s.handle(t.Context(), &conn{}, hasRequest(z))
	if st.asked.Load() != before+1 {
		t.Errorf("a name learned across a clear was answered from the set: %d store calls, want 1", st.asked.Load()-before)
	}
}

func TestARebindKeepsTheNamesKnownPresent(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	s.Epoch = NewEpoch(1)
	x := gitpack.Hash(gitpack.Blob, []byte("x"))
	putWire(t, s, gitpack.Object{Type: gitpack.Blob, Data: []byte("x")})
	if f, ok := s.handle(t.Context(), &conn{}, request{Op: "rebind", Epoch: 2}).(failure); ok {
		t.Fatalf("rebind failed: %+v", f)
	}
	s.handle(t.Context(), &conn{}, hasRequest(x))
	if st.asked.Load() != 0 {
		t.Errorf("has after a rebind made %d store calls, want none", st.asked.Load())
	}
}

func TestALowerRebindEpochClearsNothing(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	s.Epoch = NewEpoch(2)
	x := gitpack.Hash(gitpack.Blob, []byte("x"))
	putWire(t, s, gitpack.Object{Type: gitpack.Blob, Data: []byte("x")})
	if f, ok := s.handle(t.Context(), &conn{}, request{Op: "rebind", Epoch: 1}).(failure); !ok || f.Code != CodeClaimLost {
		t.Fatalf("rebind to a lower epoch = %+v, want vcs_claim_lost", f)
	}
	s.handle(t.Context(), &conn{}, hasRequest(x))
	if n := st.asked.Load(); n != 0 {
		t.Errorf("a refused local rebind cleared the set: has made %d store calls, want none", n)
	}
}

type cancelingHistory struct {
	wrongHistory
	cancel context.CancelFunc
	calls  atomic.Int32
}

func (h *cancelingHistory) Object(sha gitpack.SHA) (gitpack.Type, []byte, bool) {
	h.calls.Add(1)
	h.cancel()
	return gitpack.Blob, []byte("x"), gitpack.Hash(gitpack.Blob, []byte("x")) == sha
}

func TestACanceledBatchReadsNoMoreHistory(t *testing.T) {
	t.Parallel()
	s, st := wtServer(t)
	ctx, cancel := context.WithCancel(t.Context())
	h := &cancelingHistory{cancel: cancel}
	s.History = h
	x := gitpack.Hash(gitpack.Blob, []byte("x"))
	names := []string{x.String(), gitpack.Hash(gitpack.Blob, []byte("y")).String(), gitpack.Hash(gitpack.Blob, []byte("z")).String()}
	f, ok := s.getBlobs(ctx, names, 0).(failure)
	if !ok || f.Code != CodeStoreUnavailable || !strings.Contains(f.Err, context.Canceled.Error()) {
		t.Fatalf("getbatch of a canceled request = %+v, want the cancel error", f)
	}
	if n := h.calls.Load(); n != 1 {
		t.Errorf("history reads = %d, want 1: none after the cancel", n)
	}
	if n := st.blobs.Load(); n != 0 {
		t.Errorf("store reads = %d, want none", n)
	}
}

func TestABatchCanceledAtItsLastNameAnswersTheCancelError(t *testing.T) {
	t.Parallel()
	x, y := []byte("x"), []byte("y")
	for _, hit := range []bool{true, false} {
		s, st := wtServer(t)
		ctx, cancel := context.WithCancel(t.Context())
		h := &cancelingHistory{cancel: cancel}
		s.History = h
		name := gitpack.Hash(gitpack.Blob, x)
		if !hit {
			name = gitpack.Hash(gitpack.Blob, y)
		}
		f, ok := s.getBlobs(ctx, []string{name.String()}, 0).(failure)
		if !ok || f.Code != CodeStoreUnavailable || !strings.Contains(f.Err, context.Canceled.Error()) {
			t.Errorf("hit=%v: getbatch canceled at its last name = %+v, want the cancel error", hit, f)
		}
		if n := st.blobs.Load(); n != 0 {
			t.Errorf("hit=%v: store reads = %d, want none", hit, n)
		}
	}
}
