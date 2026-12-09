package ctl

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type countStore struct {
	store.Store
	body    []byte
	objects atomic.Int64
	release chan struct{}
}

func (s *countStore) Blobs(context.Context, []gitpack.SHA) ([][]byte, error) {
	return [][]byte{s.body}, nil
}

func (s *countStore) Object(context.Context, gitpack.SHA) (gitpack.Type, []byte, error) {
	s.objects.Add(1)
	<-s.release
	return gitpack.Blob, s.body, nil
}

func get(s *Server, sha gitpack.SHA) any {
	return s.objects(context.Background(), request{Op: "get", SHA: sha.String()})
}

// TestGetReadsTheNodeCachesBeforeTheStore: a held blob or tree costs no store request; one object asked for twice at once, one.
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
		if a, _ := get(s, tree).(objectAnswer); a.Type != "tree" {
			t.Errorf("tree answer = %+v", a)
		}
		for range 2 {
			go get(s, gitpack.Hash(gitpack.Blob, []byte("elsewhere")))
		}
		synctest.Wait()
		close(st.release)
		synctest.Wait()
		if n := st.objects.Load(); n != 1 {
			t.Errorf("get made %d store requests, want 1 for the two gets of an object that the node lacks", n)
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
