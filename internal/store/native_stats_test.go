package store_test

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
	"github.com/majorcontext/motte/internal/npack"
	"github.com/majorcontext/motte/internal/store"
)

func (w *world) editLayer(edit func(*midx.Entry)) {
	row, err := w.meta.Manifest(w.t.Context(), repo.String())
	m := w.manifest()
	edit(&m.Layers[0])
	body, _ := m.Encode()
	if _, serr := w.meta.SwapManifest(w.t.Context(), repo.String(), row.Generation, body); err != nil || serr != nil {
		w.t.Fatal(err, serr)
	}
}

func TestEachCorruptionOfANativeLayerCountsOnce(t *testing.T) {
	t.Parallel()
	c := fmt.Appendf(nil, "tree %s\nauthor a <a> 1 +0000\ncommitter a <a> 1 +0000\n\nm\n", gitpack.Hash(gitpack.Tree, nil))
	commit := []gitpack.Object{{Type: gitpack.Tree}, {Type: gitpack.Commit, Data: c}}
	cases := map[string]func(w *world){
		"record": func(w *world) { w.flip(".npack", c[:16]) },
		"graph": func(w *world) {
			e := w.manifest().Layers[0]
			sum, _ := hex.DecodeString(e.TrailerSum)
			var b []byte
			for k, v := range w.mem.m {
				if strings.HasSuffix(k, e.Key) {
					b = v
				}
			}
			p, _ := npack.Open(t.Context(), npack.Bytes(b), [32]byte(sum), npack.Options{})
			off, n := p.GraphRegion()
			b[off+n/2] ^= 1
		},
		"trailer sum": func(w *world) { w.editLayer(func(e *midx.Entry) { e.TrailerSum = "zz" }) },
		"size":        func(w *world) { w.editLayer(func(e *midx.Entry) { e.Size = 0 }) },
		"count":       func(w *world) { w.editLayer(func(e *midx.Entry) { e.Objects++ }) },
	}
	for name, damage := range cases {
		w := newWorld(t)
		w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
		if _, err := w.svc.PutObjects(t.Context(), repo, commit); err != nil {
			t.Fatal(err)
		}
		damage(w)
		svc := w.cold()
		rd, err := svc.Reader(t.Context(), repo)
		_, _, gerr := rd.Get(t.Context(), gitpack.Hash(gitpack.Commit, c))
		if name == "graph" {
			_, _, _, _, gerr = rd.GraphCommit(t.Context(), gitpack.Hash(gitpack.Commit, c))
		}
		if n := svc.NativeStats().Corruptions; n != 1 || err != nil || (gerr == nil) != (name == "graph") {
			t.Errorf("%s: one damaged read counted %d corruptions (%v, %v), want 1", name, n, err, gerr)
		}
	}
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	names, _ := nativeBlobs(t, w, 1)
	svc := w.cold()
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := svc.Get(t.Context(), repo, gitpack.Hash(gitpack.Blob, []byte("absent")))
	if _, _, err2 := svc.Get(cancelled, repo, names[0]); svc.NativeStats().Corruptions != 0 || err == nil || err2 == nil {
		t.Errorf("an absent object and a cancelled read counted %d corruptions (%v, %v), want 0", svc.NativeStats().Corruptions, err, err2)
	}
}
