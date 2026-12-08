//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

type blobStore struct {
	store.Store
	err   error
	calls int
}

func (b *blobStore) Blobs(context.Context, []gitpack.SHA) ([][]byte, error) {
	b.calls++
	return [][]byte{{1}}, b.err
}

func TestAFencedReferenceNeverServesAgain(t *testing.T) {
	t.Parallel()
	fenced := &blobStore{err: store.ErrGrantRefused}
	live := &blobStore{}
	s := &refStore{}
	s.add("a", fenced)
	s.add("b", live)
	for range 2 {
		if _, err := s.Blobs(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
	}
	if fenced.calls != 1 || live.calls != 2 {
		t.Errorf("fenced store called %d times, live %d, want 1 and 2", fenced.calls, live.calls)
	}
	s.remove(s.refs[0])
	s.remove(s.refs[0])
	if _, err := s.Blobs(t.Context(), nil); !errors.Is(err, errNoRefs) {
		t.Errorf("no reference: %v, want errNoRefs", err)
	}
}
