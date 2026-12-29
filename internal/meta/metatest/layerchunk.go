package metatest

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

func layerChunk(i int) meta.LayerChunk {
	return meta.LayerChunk{Name: fmt.Sprintf("%064x", 100+i), Object: fmt.Sprintf("layerchunks/c%d", i), Digest: fmt.Sprintf("%064x", 200+i), Stored: 7, Plain: 9, Blobs: 2}
}

func putLayers(t *testing.T, s meta.Store, ws string, n int) {
	t.Helper()
	claim(t, s, ws, 1)
	for i := range n {
		_, err := s.PutLayer(ctx, ws, 1, repoText, meta.Layer{Key: layerKey(i), Tree: treeA})
		ok(t, err)
	}
}

func putChunks(t *testing.T, s meta.Store, n int) (names []string) {
	t.Helper()
	for i := range n {
		ok(t, s.RetireFiles(ctx, repoText, []string{layerChunk(i).Object}, time.Now()))
		c, err := s.PutLayerChunk(ctx, "ws1", 1, repoText, layerChunk(i))
		if err != nil || c != layerChunk(i) {
			t.Fatalf("put of chunk %d = %+v, %v", i, c, err)
		}
		names = append(names, c.Name)
	}
	return names
}

// isRetired reports which objects of repoText a collector would find an hour from now.
func isRetired(t *testing.T, s meta.Store) (keys []string) {
	t.Helper()
	at := time.Now().Add(time.Hour)
	rs, err := s.RetiredFiles(ctx, repoText, at, at, 100)
	ok(t, err)
	for _, r := range rs {
		keys = append(keys, r.Key)
	}
	slices.Sort(keys)
	return keys
}

func layerChunkRules(t *testing.T, s meta.Store) {
	putLayers(t, s, "ws1", 1)
	c := layerChunk(0)
	_, err := s.LayerChunk(ctx, repoText, c.Name)
	is(t, err, meta.ErrNotFound)
	_, err = s.RenewLayerChunk(ctx, "ws1", 1, repoText, c.Name)
	is(t, err, meta.ErrNotFound)
	late := c
	late.Object, late.Digest = "layerchunks/late", c.Name
	ok(t, s.RetireFiles(ctx, repoText, []string{c.Object, late.Object}, time.Now()))
	putChunks(t, s, 1)
	if got, err := s.PutLayerChunk(ctx, "ws1", 1, repoText, late); err != nil || got != c {
		t.Errorf("a second put of a name = %+v, %v, want the first row %+v", got, err, c)
	}
	if got := isRetired(t, s); !slices.Equal(got, []string{late.Object}) {
		t.Errorf("retired = %v, want only the object that no row names", got)
	}
	if got, err := s.LayerChunk(ctx, repoText, c.Name); err != nil || got != c {
		t.Errorf("read = %+v, %v", got, err)
	}
	if got, err := s.RenewLayerChunk(ctx, "ws1", 1, repoText, c.Name); err != nil || got != c {
		t.Errorf("renew = %+v, %v", got, err)
	}
	_, err = s.LayerChunk(ctx, "gh:acme/other", c.Name)
	is(t, err, meta.ErrNotFound)

	gone := layerChunk(1)
	ok(t, s.RetireFiles(ctx, repoText, []string{gone.Object}, time.Now()))
	at := time.Now().Add(time.Hour)
	_, err = s.BeginDelete(ctx, repoText, []string{gone.Object}, at, at, at)
	ok(t, err)
	_, err = s.PutLayerChunk(ctx, "ws1", 1, repoText, gone)
	is(t, err, meta.ErrChunkGone)
	ok(t, s.ForgetRetired(ctx, repoText, []string{gone.Object}))
	_, err = s.PutLayerChunk(ctx, "ws1", 1, repoText, gone)
	is(t, err, meta.ErrChunkGone)
	late.Object = "layerchunks/collected"
	if got, err := s.PutLayerChunk(ctx, "ws1", 1, repoText, late); err != nil || got != c {
		t.Errorf("a put of a stored name whose own object is gone = %+v, %v, want the first row", got, err)
	}

	_, err = s.PutLayerChunk(ctx, "ws1", 2, repoText, layerChunk(2))
	is(t, err, meta.ErrClaimLost)
	_, err = s.RenewLayerChunk(ctx, "ws1", 2, repoText, c.Name)
	is(t, err, meta.ErrClaimLost)
	_, err = s.PutLayerChunkList(ctx, "ws1", 2, repoText, layerKey(0), "", []string{c.Name})
	is(t, err, meta.ErrClaimLost)
	_, err = s.ClaimLayerChunks(ctx, "ws1", 2, repoText, layerKey(0), time.Minute)
	is(t, err, meta.ErrClaimLost)
}

func layerChunkClaim(t *testing.T, s meta.Store) {
	putLayers(t, s, "ws1", 1)
	claim(t, s, "ws2", 1)
	want := func(ws string, hold time.Duration, want meta.ChunkClaim) {
		t.Helper()
		if got, err := s.ClaimLayerChunks(ctx, ws, 1, repoText, layerKey(0), hold); err != nil || got != want {
			t.Fatalf("claim of %s = %v, %v, want %v", ws, got, err, want)
		}
	}
	_, err := s.ClaimLayerChunks(ctx, "ws1", 1, repoText, layerKey(9), time.Hour)
	is(t, err, meta.ErrNotFound)
	want("ws1", time.Hour, meta.ChunksYours)
	want("ws2", time.Hour, meta.ChunksBusy)
	want("ws1", -time.Hour, meta.ChunksYours)
	want("ws2", time.Hour, meta.ChunksYours)
	want("ws1", time.Hour, meta.ChunksBusy)
	names := putChunks(t, s, 1)
	_, err = s.PutLayerChunkList(ctx, "ws1", 1, repoText, layerKey(0), "", names)
	ok(t, err)
	want("ws2", time.Hour, meta.ChunksStored)
}

func layerChunkLists(t *testing.T, s meta.Store) {
	putLayers(t, s, "ws1", 2)
	names := putChunks(t, s, 3)
	_, err := s.LayerChunkList(ctx, repoText, layerKey(0))
	is(t, err, meta.ErrNotFound)
	_, err = s.PutLayerChunkList(ctx, "ws1", 1, repoText, layerKey(9), "", names)
	is(t, err, meta.ErrNotFound)
	_, err = s.PutLayerChunkList(ctx, "ws1", 1, repoText, layerKey(0), "", append(names[:2:2], layerChunk(9).Name))
	is(t, err, meta.ErrChunkGone)
	_, err = s.LayerChunkList(ctx, repoText, layerKey(0))
	is(t, err, meta.ErrNotFound)

	otherTree := func(when string) {
		t.Helper()
		if _, err := s.PutLayerChunkList(ctx, "ws1", 1, repoText, layerKey(0), strings.Repeat("e", 40), names); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("a list of another tree %s = %v, want ErrNotFound", when, err)
		}
	}
	otherTree("before the first list")
	_, err = s.LayerChunkList(ctx, repoText, layerKey(0))
	is(t, err, meta.ErrNotFound)

	want := []meta.LayerChunk{layerChunk(2), layerChunk(0)}
	if got, err := s.PutLayerChunkList(ctx, "ws1", 1, repoText, layerKey(0), treeA, []string{names[2], names[0]}); err != nil || !slices.Equal(got, want) {
		t.Fatalf("put of a list = %+v, %v", got, err)
	}
	for _, tree := range []string{"", treeA} {
		if got, err := s.PutLayerChunkList(ctx, "ws1", 1, repoText, layerKey(0), tree, names[1:2]); err != nil || !slices.Equal(got, want) {
			t.Fatalf("put of a second list = %+v, %v, want the first one", got, err)
		}
	}
	otherTree("after the first list")
	if got, err := s.LayerChunkList(ctx, repoText, layerKey(0)); err != nil || !slices.Equal(got, want) {
		t.Errorf("list = %+v, %v", got, err)
	}

	drop := func(before time.Time, limit, want int) {
		t.Helper()
		if n, err := s.DropLayerChunks(ctx, repoText, before, time.Now(), limit); err != nil || n != want {
			t.Fatalf("drop = %d, %v, want %d", n, err, want)
		}
	}
	later := time.Now().Add(time.Hour)
	drop(later.Add(-2*time.Hour), 10, 0)
	drop(later, 10, 1)
	if got := isRetired(t, s); !slices.Equal(got, []string{layerChunk(1).Object}) {
		t.Errorf("retired = %v, want the object of the chunk that no list names", got)
	}
	ok(t, s.DeleteLayer(ctx, repoText, layerKey(0)))
	_, err = s.LayerChunkList(ctx, repoText, layerKey(0))
	is(t, err, meta.ErrNotFound)
	drop(later, 1, 1)
	drop(later, 1, 1)
	drop(later, 1, 0)
	if got := isRetired(t, s); len(got) != 3 {
		t.Errorf("retired = %v, want all three objects", got)
	}
	putChunks(t, s, 1)
	if got := isRetired(t, s); len(got) != 2 {
		t.Errorf("retired = %v after a new put of the first chunk, want two", got)
	}
}

// layerChunkListAgainstDrop: a stored list never names a chunk that has no row, whichever comes first.
func layerChunkListAgainstDrop(t *testing.T, s meta.Store) {
	putLayers(t, s, "ws1", racers)
	for range 10 {
		names := putChunks(t, s, 2)
		errs := race(func(i int) error {
			if i%2 == 0 {
				_, err := s.DropLayerChunks(ctx, repoText, time.Now().Add(time.Hour), time.Now(), 10)
				return err
			}
			got, err := s.PutLayerChunkList(ctx, "ws1", 1, repoText, layerKey(i), "", names)
			if errors.Is(err, meta.ErrChunkGone) {
				return nil
			}
			if err == nil && len(got) != len(names) {
				err = fmt.Errorf("a list of %d chunks, want %d", len(got), len(names))
			}
			return err
		})
		for _, err := range errs {
			ok(t, err)
		}
		listed := false
		for i := range racers {
			got, err := s.LayerChunkList(ctx, repoText, layerKey(i))
			if err == nil && len(got) != len(names) {
				t.Fatalf("layer %d lists %d chunks, want %d", i, len(got), len(names))
			}
			listed = listed || err == nil
			ok(t, s.DeleteLayer(ctx, repoText, layerKey(i)))
			_, err = s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: layerKey(i), Tree: treeA})
			ok(t, err)
		}
		for _, name := range names {
			if _, err := s.LayerChunk(ctx, repoText, name); listed && err != nil {
				t.Fatalf("a listed chunk: %v", err)
			}
		}
	}
}
