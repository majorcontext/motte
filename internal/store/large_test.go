package store_test

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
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
		got, err := io.ReadAll(rc)
		if err != nil || size != int64(len(b)) || !bytes.Equal(got, b) {
			t.Errorf("stream: %v, size %d, equal %v", err, size, bytes.Equal(got, b))
		}
	}
	if _, _, err := w.svc.Get(ctx, repo, gitpack.Hash(gitpack.Blob, big[0])); !errors.Is(err, store.ErrTooLarge) {
		t.Errorf("get of a large blob: %v, want ErrTooLarge", err)
	}
	w.reachable(w.cold())
}
