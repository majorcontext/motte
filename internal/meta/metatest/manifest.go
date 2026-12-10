package metatest

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

func randomBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	_, _ = rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func largeManifest(t *testing.T, s meta.Store, repo string) {
	t.Helper()
	read := func(wantGen int64, want []byte) {
		t.Helper()
		m, err := s.Manifest(ctx, repo)
		if err != nil || m.Generation != wantGen || !bytes.Equal(m.Body, want) {
			t.Fatalf("manifest = generation %d, %d bytes, %v; want generation %d, %d bytes", m.Generation, len(m.Body), err, wantGen, len(want))
		}
	}
	first, second := randomBytes(1, 2_000_007), randomBytes(2, 1<<20+9)
	gen, err := s.SwapManifest(ctx, repo, 0, first)
	ok(t, err)
	if gen != 1 {
		t.Fatalf("first swap = generation %d, want 1", gen)
	}
	read(1, first)
	_, err = s.SwapManifest(ctx, repo, 0, []byte("stale"))
	is(t, err, meta.ErrManifestStale)
	read(1, first)
	_, err = s.SwapManifest(ctx, repo, 1, second)
	ok(t, err)
	read(2, second)
	_, err = s.SwapManifest(ctx, repo, 1, []byte("stale"))
	is(t, err, meta.ErrManifestStale)
	read(2, second)
	_, err = s.SwapManifest(ctx, repo, 2, []byte{})
	ok(t, err)
	read(3, nil)
	if r, has := s.(interface {
		ManifestSince(context.Context, string, int64) (meta.Manifest, error)
	}); has {
		_, err = s.SwapManifest(ctx, repo, 3, second)
		ok(t, err)
		for have, wantBody := range map[int64][]byte{4: nil, 3: second, 0: second} {
			if m, err := r.ManifestSince(ctx, repo, have); err != nil || m.Generation != 4 || !bytes.Equal(m.Body, wantBody) {
				t.Fatalf("ManifestSince(%d) = generation %d, %d bytes, %v; want generation 4, %d bytes", have, m.Generation, len(m.Body), err, len(wantBody))
			}
		}
	}
}

// manyRetiredFiles runs a pass of the size that maintenance makes: one call for each of 4096 keys, which a backend must
// not turn into one statement for each key.
func manyRetiredFiles(t *testing.T, s meta.Store, repo string) {
	t.Helper()
	const n = 4096
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("layer/%04d.pack", i)
	}
	at := time.Unix(2000, 0).UTC()
	ok(t, s.RetireFiles(ctx, repo, keys, at))
	due, err := s.RetiredFiles(ctx, repo, at, at, n+1)
	if err != nil || len(due) != n {
		t.Fatalf("retired = %d files, %v; want %d", len(due), err, n)
	}
	took, err := s.BeginDelete(ctx, repo, append([]string{"absent"}, keys...), at.Add(time.Second), at, at)
	slices.Sort(took)
	if err != nil || !slices.Equal(took, keys) {
		t.Fatalf("begin delete took %d keys, %v; want the %d keys", len(took), err, n)
	}
	ok(t, s.ForgetRetired(ctx, repo, keys))
	if due, err := s.RetiredFiles(ctx, repo, at.Add(time.Hour), at.Add(time.Hour), n+1); err != nil || len(due) != 0 {
		t.Fatalf("retired after forget = %d files, %v; want none", len(due), err)
	}
}
