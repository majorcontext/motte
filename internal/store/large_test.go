package store_test

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

// A blob over the in-memory limit must store as a layer of its own that a stream reads back whole and Get refuses.
// Maintenance merges the indexes of such layers and compacts none, and a put of a blob that a merged layer holds, or
// of other bytes under its name, adds nothing.
func TestALargeBlobStreamsInAndOutAndMaintenanceMergesOnlyItsIndex(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	w.push(3)
	big := [][]byte{bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1), bytes.Repeat([]byte("other "), gitpack.MaxObjectBytes/6+1)}
	put := func(b []byte, body []byte) error {
		return w.svc.PutBlob(ctx, repo, gitpack.Hash(gitpack.Blob, b), int64(len(b)), bytes.NewReader(body))
	}
	if err := put(big[0], append([]byte("x"), big[0][1:]...)); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("put of other bytes: %v, want ErrInvalid", err)
	}
	before := w.layers()
	for _, b := range [][]byte{big[0], big[0], big[1]} {
		if err := put(b, b); err != nil {
			t.Fatal(err)
		}
	}
	if got := w.layers(); got != before+1 {
		t.Errorf("%d layers after puts of two blobs, one twice, want %d: the large indexes merge", got, before+1)
	}
	if err := w.svc.Maintain(ctx, repo); err != nil {
		t.Fatal(err)
	}
	if err := put(big[0], big[0]); err != nil || w.layers() != before+1 {
		t.Errorf("a put of a blob of a merged layer: %v, %d layers, want %d", err, w.layers(), before+1)
	}
	for _, b := range big {
		size, rc, err := w.cold().OpenBlob(ctx, repo, gitpack.Hash(gitpack.Blob, b), nil)
		if err != nil {
			t.Fatal(err)
		}
		same, err := holds(rc, b)
		if err != nil || size != int64(len(b)) || !same {
			t.Errorf("stream: %v, size %d, equal %v", err, size, same)
		}
	}
	if _, _, err := w.svc.Get(ctx, repo, gitpack.Hash(gitpack.Blob, big[0])); !errors.Is(err, store.ErrTooLarge) {
		t.Errorf("get of a large blob: %v, want ErrTooLarge", err)
	}
	name := gitpack.Hash(gitpack.Blob, big[0])
	root := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 big.bin\x00"), name[:]...)}
	rootSHA, _ := w.svc.PutObjects(ctx, repo, []gitpack.Object{root})
	trees, err := w.cold().TreeBulk(ctx, repo, rootSHA[0], 100, func(int64) error { return nil })
	if err != nil || len(trees) != 1 || trees[0].Entries[0].Size != int64(len(big[0])) {
		t.Errorf("tree bulk of a tree that names a large blob: %v, %+v, want its size", err, trees)
	}
	w.reachable(w.cold())
}

// TestAStreamOfALargeBlobReadsItsRangesAtTheSameTime: a blob of 17 MiB is 17 ranges of the bucket, and a stream that
// reads them one after the other pays the latency of the bucket 17 times.
func TestAStreamOfALargeBlobReadsItsRangesAtTheSameTime(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	body := make([]byte, gitpack.MaxObjectBytes+1<<20)
	fillRandom(rand.New(rand.NewPCG(7, 8)), body)
	sha := gitpack.Hash(gitpack.Blob, body)
	if err := w.svc.PutBlob(t.Context(), repo, sha, int64(len(body)), bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		svc := store.New(slowBucket{w.mem, func() { time.Sleep(20 * time.Millisecond) }}, w.meta, store.WithGrace(grace))
		start := time.Now()
		_, rc, err := svc.OpenBlob(t.Context(), repo, sha, nil)
		if err != nil {
			t.Fatal(err)
		}
		same, err := holds(rc, body)
		if d := time.Since(start); err != nil || !same || d > 150*time.Millisecond {
			t.Errorf("a stream of 17 ranges of 20 ms took %v (err %v, equal %v), want under 150 ms: the ranges must be read at the same time", d, err, same)
		}
	})
}

// holds reads r to its end and says if it is exactly want. It keeps no copy of a large blob.
func holds(r io.Reader, want []byte) (bool, error) {
	buf := make([]byte, 64<<10)
	for {
		n, err := r.Read(buf)
		if !bytes.HasPrefix(want, buf[:n]) {
			return false, nil
		}
		want = want[n:]
		if errors.Is(err, io.EOF) {
			return len(want) == 0, nil
		}
		if err != nil {
			return false, err
		}
	}
}
