package metatest

import (
	"fmt"
	"testing"
	"time"

	"github.com/majorcontext/motte/meta"
)

const (
	treeA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	treeB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func layerKey(i int) string { return fmt.Sprintf("%064x", i+1) }

func layerRules(t *testing.T, s meta.Store) {
	_, err := s.Layer(ctx, repoText, layerKey(0))
	is(t, err, meta.ErrNotFound)
	claim(t, s, "ws1", 1)
	l := meta.Layer{Key: layerKey(0), Tree: treeA, Files: 3, Bytes: 9}
	first, err := s.PutLayer(ctx, "ws1", 1, repoText, l)
	if err != nil || first.Key != l.Key || first.Tree != treeA || first.Files != 3 || first.Bytes != 9 || first.CreatedAt.IsZero() || !first.LastUsedAt.Equal(first.CreatedAt) {
		t.Fatalf("put = %+v, %v", first, err)
	}
	again, err := s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: l.Key, Tree: treeB, Files: 1, Bytes: 1})
	if err != nil || again != first {
		t.Errorf("a second put of the key = %+v, %v, want the first row %+v", again, err, first)
	}
	if got, err := s.Layer(ctx, repoText, l.Key); err != nil || got != first {
		t.Errorf("read = %+v, %v, want %+v", got, err, first)
	}
	_, err = s.Layer(ctx, "gh:acme/other", l.Key)
	is(t, err, meta.ErrNotFound)

	other := meta.Layer{Key: layerKey(1), Tree: treeB}
	_, err = s.PutLayer(ctx, "ws1", 2, repoText, other)
	is(t, err, meta.ErrClaimLost)
	_, err = s.PutLayer(ctx, "ws1", 1, "gh:acme/other", other)
	is(t, err, meta.ErrClaimLost)
	_, err = s.PutLayer(ctx, "ghost", 1, repoText, other)
	is(t, err, meta.ErrClaimLost)
	_, err = s.Layer(ctx, repoText, other.Key)
	is(t, err, meta.ErrNotFound)

	claim(t, s, "ws1", 2)
	_, err = s.PutLayer(ctx, "ws1", 1, repoText, other)
	is(t, err, meta.ErrClaimLost)
	if _, err := s.PutLayer(ctx, "ws1", 2, repoText, other); err != nil {
		t.Errorf("put at the new epoch: %v", err)
	}
	ok(t, s.Delete(ctx, "ws1"))
	_, err = s.PutLayer(ctx, "ws1", 2, repoText, meta.Layer{Key: layerKey(2), Tree: treeA})
	is(t, err, meta.ErrClaimLost)
}

func layerListing(t *testing.T, s meta.Store) {
	claim(t, s, "ws1", 1)
	for i := range 3 {
		_, err := s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: layerKey(i), Tree: treeA, Files: 1, Bytes: int64(i + 1)})
		ok(t, err)
	}
	first, err := s.Layer(ctx, repoText, layerKey(0))
	ok(t, err)
	later := first.LastUsedAt.Add(time.Hour)
	ok(t, s.TouchLayer(ctx, repoText, layerKey(0), later))
	ok(t, s.TouchLayer(ctx, repoText, layerKey(0), first.LastUsedAt.Add(-time.Hour)))
	ok(t, s.TouchLayer(ctx, repoText, layerKey(9), later))
	got, err := s.Layers(ctx, repoText)
	ok(t, err)
	if len(got) != 3 || got[0].Key != layerKey(0) || !got[0].LastUsedAt.Equal(later) || !got[0].CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("layers = %+v, want the touched row first, never moved back", got)
	}
	ok(t, s.DeleteLayer(ctx, repoText, layerKey(0)))
	ok(t, s.DeleteLayer(ctx, repoText, layerKey(0)))
	if got, err := s.Layers(ctx, repoText); err != nil || len(got) != 2 {
		t.Errorf("after a delete: %+v, %v", got, err)
	}
	if other, err := s.Layers(ctx, "gh:acme/other"); err != nil || len(other) != 0 {
		t.Errorf("another repo lists %+v, %v", other, err)
	}
}

func oneLayerWins(t *testing.T, s meta.Store) {
	for i := range racers {
		claim(t, s, fmt.Sprintf("w%d", i), 1)
	}
	trees := race(func(i int) error {
		l, err := s.PutLayer(ctx, fmt.Sprintf("w%d", i), 1, repoText, meta.Layer{Key: layerKey(0), Tree: fmt.Sprintf("%040x", i)})
		if err == nil {
			err = fmt.Errorf("tree %s", l.Tree)
		}
		return err
	})
	seen := map[string]bool{}
	for _, e := range trees {
		seen[e.Error()] = true
	}
	if len(seen) != 1 {
		t.Errorf("racers saw the trees %v, want one", seen)
	}
	got, err := s.Layer(ctx, repoText, layerKey(0))
	ok(t, err)
	if !seen["tree "+got.Tree] {
		t.Errorf("stored tree %s is not the one every racer returned: %v", got.Tree, seen)
	}
}

func layerPutAgainstDelete(t *testing.T, s meta.Store) {
	for i := range racers {
		claim(t, s, fmt.Sprintf("w%d", i), 1)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_ = s.DeleteLayer(ctx, repoText, layerKey(0))
			}
		}
	}()
	errs := race(func(i int) error {
		for range 20 {
			want := fmt.Sprintf("%040x", i)
			got, err := s.PutLayer(ctx, fmt.Sprintf("w%d", i), 1, repoText, meta.Layer{Key: layerKey(0), Tree: want, Files: 1, Bytes: 1})
			if err != nil {
				return err
			}
			if got.Key != layerKey(0) || len(got.Tree) != 40 || got.CreatedAt.IsZero() {
				return fmt.Errorf("put returned %+v", got)
			}
		}
		return nil
	})
	close(stop)
	<-done
	for _, err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
}

func layersByBase(t *testing.T, s meta.Store) {
	claim(t, s, "ws1", 1)
	baseA, baseB := fmt.Sprintf("%064x", 100), fmt.Sprintf("%064x", 101)
	put := func(i int, base string) meta.Layer {
		l, err := s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: layerKey(i), BaseKey: base, Tree: treeA})
		ok(t, err)
		if l.BaseKey != base {
			t.Fatalf("put %d returned base %q, want %q", i, l.BaseKey, base)
		}
		return l
	}
	first, second := put(0, baseA), put(1, baseA)
	put(2, baseB)
	put(3, "")
	later := second.LastUsedAt.Add(time.Hour)
	ok(t, s.TouchLayer(ctx, repoText, layerKey(0), later))
	got, err := s.LayersByBase(ctx, repoText, baseA, 8)
	ok(t, err)
	if len(got) != 2 || got[0].Key != first.Key || got[1].Key != second.Key || got[0].BaseKey != baseA {
		t.Fatalf("by base = %+v, want the touched row first, then the other, both of the base", got)
	}
	if one, err := s.LayersByBase(ctx, repoText, baseA, 1); err != nil || len(one) != 1 || one[0].Key != first.Key {
		t.Errorf("limit 1 = %+v, %v", one, err)
	}
	if again, _ := s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: layerKey(0), BaseKey: baseB, Tree: treeB}); again.BaseKey != baseA {
		t.Errorf("a second put changed the base to %q", again.BaseKey)
	}
	all, err := s.Layers(ctx, repoText)
	ok(t, err)
	bases := map[string]string{}
	for _, l := range all {
		bases[l.Key] = l.BaseKey
	}
	if len(all) != 4 || bases[layerKey(1)] != baseA || bases[layerKey(2)] != baseB || bases[layerKey(3)] != "" {
		t.Errorf("Layers bases = %v, want each stored base", bases)
	}
	if rl, err := s.Layer(ctx, repoText, layerKey(1)); err != nil || rl.BaseKey != baseA {
		t.Errorf("Layer = %+v, %v, want the base", rl, err)
	}
	for name, c := range map[string][2]string{"another repo": {"gh:acme/other", baseA}, "empty base": {repoText, ""}, "unknown base": {repoText, fmt.Sprintf("%064x", 7)}} {
		if got, err := s.LayersByBase(ctx, c[0], c[1], 8); err != nil || len(got) != 0 {
			t.Errorf("%s: %+v, %v, want none", name, got, err)
		}
	}
}

func layerDeleteIfUnused(t *testing.T, s meta.Store) {
	claim(t, s, "ws1", 1)
	put := func(i int) meta.Layer {
		l, err := s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: layerKey(i), Tree: treeA})
		ok(t, err)
		return l
	}
	listed := put(0)
	ok(t, s.TouchLayer(ctx, repoText, layerKey(0), listed.LastUsedAt.Add(time.Hour)))
	ok(t, s.DeleteLayerIfUnused(ctx, repoText, layerKey(0), listed.LastUsedAt))
	if _, err := s.Layer(ctx, repoText, layerKey(0)); err != nil {
		t.Errorf("a row used after the listing was deleted: %v", err)
	}
	ok(t, s.DeleteLayerIfUnused(ctx, repoText, layerKey(0), listed.LastUsedAt.Add(time.Hour-time.Microsecond)))
	if _, err := s.Layer(ctx, repoText, layerKey(0)); err != nil {
		t.Errorf("a cutoff before the use deleted the row: %v", err)
	}
	ok(t, s.DeleteLayerIfUnused(ctx, repoText, layerKey(0), listed.LastUsedAt.Add(time.Hour+time.Microsecond)))
	_, err := s.Layer(ctx, repoText, layerKey(0))
	is(t, err, meta.ErrNotFound)
	ok(t, s.DeleteLayerIfUnused(ctx, repoText, layerKey(0), listed.LastUsedAt))
	other := put(1)
	ok(t, s.DeleteLayerIfUnused(ctx, "gh:acme/other", layerKey(1), other.LastUsedAt))
	if _, err := s.Layer(ctx, repoText, layerKey(1)); err != nil {
		t.Errorf("a delete for another repo removed the row: %v", err)
	}
}

func layerTouchAgainstConditionalDelete(t *testing.T, s meta.Store) {
	claim(t, s, "ws1", 1)
	for round := range 20 {
		key := layerKey(round)
		l, err := s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: key, Tree: treeA})
		ok(t, err)
		used := l.LastUsedAt.Add(time.Hour)
		errs := race(func(i int) error {
			if i%2 == 0 {
				return s.TouchLayer(ctx, repoText, key, used)
			}
			return s.DeleteLayerIfUnused(ctx, repoText, key, l.LastUsedAt)
		})
		for _, err := range errs {
			ok(t, err)
		}
		got, err := s.Layer(ctx, repoText, key)
		if err == nil && !got.LastUsedAt.Equal(used) {
			t.Fatalf("round %d: row survived without the touch: %+v", round, got)
		}
		if err != nil {
			is(t, err, meta.ErrNotFound)
		}
	}
}
