package ctl

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type countStore struct {
	store.Store
	body    []byte
	objects atomic.Int64
	asked   atomic.Int64
	walks   atomic.Int64
	has     atomic.Int64
	release chan struct{}
	err     error
}

func (s *countStore) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	s.asked.Add(int64(len(shas)))
	return [][]byte{s.body}, nil
}

func (s *countStore) Has(_ context.Context, shas []gitpack.SHA) ([]bool, error) {
	s.has.Add(1)
	return slices.Repeat([]bool{true}, len(shas)), nil
}

func (s *countStore) CommitWalk(context.Context, gitpack.SHA, int) ([]gitpack.Object, error) {
	s.walks.Add(1)
	return nil, nil
}

func (s *countStore) Object(context.Context, gitpack.SHA) (gitpack.Type, []byte, error) {
	s.objects.Add(1)
	<-s.release
	return gitpack.Blob, s.body, s.err
}

func get(s *Server, sha gitpack.SHA) any {
	return s.objects(context.Background(), request{Op: "get", SHA: sha.String()})
}

// TestGetReadsTheNodeCachesBeforeTheStore: a held tree costs no store request and a held blob one question; one object asked for twice at once, one.
func TestGetReadsTheNodeCachesBeforeTheStore(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := &countStore{body: []byte("held"), release: make(chan struct{})}
		s := &Server{Store: st, Cache: store.NewCache(st, t.TempDir())}
		blob := gitpack.Hash(gitpack.Blob, st.body)
		_, _ = s.Cache.Blob(t.Context(), store.Entry{SHA: blob, Size: 4}, nil)
		es := []store.Entry{{Name: "f", Mode: 0o100644, SHA: blob, Size: 4}}
		tree := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		s.Cache.AddTree(store.NewTree(tree, es))
		if a := get(s, blob); a != (objectAnswer{"blob", "aGVsZA=="}) {
			t.Errorf("blob answer = %+v", a)
		}
		if a, _ := get(s, tree).(objectAnswer); a.Type != "tree" || st.has.Load() != 1 {
			t.Errorf("tree answer = %+v after %d questions, want one, of the blob", a, st.has.Load())
		}
		for range 2 {
			go get(s, gitpack.Hash(gitpack.Blob, []byte("elsewhere")))
		}
		synctest.Wait()
		close(st.release)
		synctest.Wait()
		if n := st.objects.Load(); n != 1 {
			t.Errorf("get made %d store reads, want 1 for the two gets of an object that the node lacks", n)
		}
	})
}

// TestGetReadsTheStoreWhenAHeldBlobDoesNotHashToItsName: the node cache does not check a blob that it holds.
func TestGetReadsTheStoreWhenAHeldBlobDoesNotHashToItsName(t *testing.T) {
	t.Parallel()
	st := &countStore{body: []byte("held"), release: make(chan struct{})}
	close(st.release)
	s := &Server{Store: st, Cache: store.NewCache(st, t.TempDir())}
	blob := gitpack.Hash(gitpack.Blob, st.body)
	if _, err := s.Cache.Blob(t.Context(), store.Entry{SHA: blob, Size: 4}, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.Cache.BlobPath(blob), []byte("oops"), 0o644); err != nil {
		t.Fatal(err)
	}
	if a := get(s, blob); a != (objectAnswer{"blob", "aGVsZA=="}) || st.objects.Load() != 1 {
		t.Errorf("answer = %+v after %d store requests, want the blob from one", a, st.objects.Load())
	}
}

// TestGetAsksOnceForABlobThatTheStoreRefusesAsTooLarge: a blob over the limit in the node cache can be one of another
// repository, so only the answer of the store ends the requests, and a lost claim ends that answer.
func TestGetAsksOnceForABlobThatTheStoreRefusesAsTooLarge(t *testing.T) {
	t.Parallel()
	absent, large := &client.Error{Code: api.CodeNotFound}, &client.Error{Code: api.CodeObjectTooLarge}
	st := &countStore{release: make(chan struct{})}
	close(st.release)
	s := &Server{Store: st, Cache: store.NewCache(st, t.TempDir())}
	blob := gitpack.Hash(gitpack.Blob, []byte("large"))
	p := s.Cache.BlobPath(blob)
	if err := errors.Join(os.MkdirAll(filepath.Dir(p), 0o755), os.WriteFile(p, nil, 0o644), os.Truncate(p, gitpack.MaxObjectBytes+1)); err != nil {
		t.Fatal(err)
	}
	for i, step := range []struct {
		err   error
		code  Code
		calls int64
	}{
		{absent, Code(api.CodeNotFound), 1},
		{large, CodeObjectTooLarge, 2},
		{absent, CodeObjectTooLarge, 2},
	} {
		st.err = step.err
		if a, _ := get(s, blob).(failure); a.Code != step.code || st.objects.Load() != step.calls {
			t.Errorf("get %d answered %q after %d store requests, want %q after %d", i, a.Code, st.objects.Load(), step.code, step.calls)
		}
	}
	s.ObserveRefusal(api.CodeClaimLost)
	if a, _ := get(s, blob).(failure); a.Code != Code(api.CodeNotFound) || st.objects.Load() != 3 {
		t.Errorf("after a lost claim get answered %q after %d store requests, want the answer of the store", a.Code, st.objects.Load())
	}
}

func historyOf(t *testing.T, n int) (*hist.Dir, []gitpack.SHA, gitpack.SHA, gitpack.SHA) {
	t.Helper()
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("in history")}
	bsha := gitpack.Hash(gitpack.Blob, blob.Data)
	tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 f\x00"), bsha[:]...)}
	tsha := gitpack.Hash(gitpack.Tree, tree.Data)
	objs := []gitpack.Object{blob, tree}
	var commits []gitpack.SHA
	parent := ""
	for i := range n {
		c := gitpack.Object{Type: gitpack.Commit, Data: []byte("tree " + tsha.String() + "\n" + parent + "\nc" + string(rune('a'+i)) + "\n")}
		objs = append(objs, c)
		commits = append([]gitpack.SHA{gitpack.Hash(gitpack.Commit, c.Data)}, commits...)
		parent = "parent " + commits[0].String() + "\n"
	}
	pack, _, _ := gitpack.Build(objs)
	d, err := hist.Open(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Publish(t.Context(), commits, [][]byte{pack}); err != nil {
		t.Fatal(err)
	}
	return d, commits, bsha, tsha
}

// TestHistoryAnswersGetGetbatchAndWalkBeforeTheStore: what the node holds as recent history costs no store request, and a
// walk that needs a commit that the node lacks is answered by the store whole.
func TestHistoryAnswersGetGetbatchAndWalkBeforeTheStore(t *testing.T) {
	t.Parallel()
	st := &countStore{body: []byte("from the store"), release: make(chan struct{})}
	close(st.release)
	d, commits, blob, tree := historyOf(t, 3)
	s := &Server{Store: st, Cache: store.NewCache(st, t.TempDir()), History: d}
	for sha, typ := range map[gitpack.SHA]string{commits[0]: "commit", tree: "tree", blob: "blob"} {
		if a, _ := get(s, sha).(objectAnswer); a.Type != typ {
			t.Errorf("get %s = %+v, want a %s", sha, a, typ)
		}
	}
	other := gitpack.Hash(gitpack.Blob, st.body)
	if got, ok := s.getBlobs(t.Context(), []string{blob.String(), other.String()}, 0).(datasAnswer); !ok || len(got.Datas) != 2 || st.asked.Load() != 1 {
		t.Errorf("getbatch asked the store for %d blobs, want only the one that history lacks", st.asked.Load())
	}
	if a, ok := s.walk(t.Context(), st, request{SHA: commits[0].String(), Limit: 10}).(walkAnswer); !ok || len(a.Objects) != 3 || st.walks.Load() != 0 {
		t.Errorf("walk = %+v after %d store walks, want the 3 commits from history", a, st.walks.Load())
	}
	empty, err := hist.Open(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	s.History = empty
	if _ = s.walk(t.Context(), st, request{SHA: commits[0].String(), Limit: 10}); st.walks.Load() != 1 {
		t.Errorf("a walk that history cannot answer made %d store walks, want 1", st.walks.Load())
	}
}
