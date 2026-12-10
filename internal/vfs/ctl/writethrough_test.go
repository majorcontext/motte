package ctl

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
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
}

func (s *wtStore) PutObjects(_ context.Context, objs []gitpack.Object) error {
	if s.refuse {
		return errors.New("refused")
	}
	for _, o := range objs {
		s.held[gitpack.Hash(o.Type, o.Data)] = o.Data
	}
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
	if !ok || len(ans.Objects) != 3 || st.bulk.Load() != 0 || s.Cache.CachedTree(freshSHA) != nil {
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

func TestPresenceKeepsTwoGenerationsAndMovesAHitToTheNewer(t *testing.T) {
	t.Parallel()
	name := func(i uint32) gitpack.SHA { return gitpack.SHA{byte(i), byte(i >> 8), byte(i >> 16), 1} }
	var p presence
	for i := range uint32(presentNames/2 + 1) {
		p.add(name(i))
	}
	if !p.has(name(0)) || !p.has(name(presentNames/2)) {
		t.Fatal("a name of the older generation or the newest name is not held after one turn")
	}
	for i := range uint32(presentNames / 2) {
		p.add(name(presentNames + i))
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
	s.has(t.Context(), st, []string{good.String(), bad.String()})
	if n := st.asked.Load(); n != 1 {
		t.Errorf("has made %d store calls after the refused answers, want 1: no name of them is known present", n)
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
