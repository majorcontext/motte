package store_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type failReads struct {
	bucket.Store
	fail func(key string) bool
}

func (b failReads) Get(ctx context.Context, key string) ([]byte, error) {
	if b.fail(key) {
		return nil, context.DeadlineExceeded
	}
	return b.Store.Get(ctx, key)
}

func (b failReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if b.fail(key) {
		return nil, context.DeadlineExceeded
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func historyAnswer(t *testing.T, svc *store.Service, tip gitpack.SHA) (string, error) {
	t.Helper()
	a, err := svc.HistoryPack(t.Context(), repo, tip, 4, nil)
	if err != nil {
		return "", err
	}
	defer a.Close()
	h, err := a.Window(t.Context())
	if err != nil {
		return "", err
	}
	var names []string
	for _, p := range h.Packs {
		for _, sha := range p {
			names = append(names, sha.String())
		}
	}
	slices.Sort(names)
	return fmt.Sprint(len(h.Commits), h.Complete, h.Bytes, len(h.Large), names), nil
}

func TestAHistoryBuildWhoseReadFailsReturnsTheErrorOrTheWholeAnswer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := flatChain(t, w, func(i int) [][]byte { return distinct(i, 3, 200) }, 4)
	var reads, failAt atomic.Int64
	b := failReads{w.mem, func(key string) bool {
		if strings.HasSuffix(key, ".pack") {
			return false
		}
		n := reads.Add(1)
		return failAt.Load() > 0 && n == failAt.Load()
	}}
	want, err := historyAnswer(t, store.New(b, w.meta), tip)
	if err != nil {
		t.Fatal(err)
	}
	total := reads.Load()
	for n := int64(1); n <= total; n++ {
		reads.Store(0)
		failAt.Store(n)
		if got, err := historyAnswer(t, store.New(b, w.meta), tip); err == nil && got != want {
			t.Errorf("read %d of %d failed and the build answered %s with no error, want the error or %s", n, total, got, want)
		}
	}
}
