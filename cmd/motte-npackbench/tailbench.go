package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta/sqlite"
)

func tailBench(ctx context.Context, buckets benchBuckets, rep StoreReport, name, repo, out string, tail, push int, seed uint64, n, walks int, only, skip map[string]bool, trace, keep bool) error {
	dir := filepath.Join(out, name+"-tail")
	w, err := newTailWorld(ctx, buckets, name, repo, dir, tail, push, seed)
	if err != nil {
		return err
	}
	defer w.meta.Close()
	w.n, w.only, w.trace = n, only, trace
	for _, phase := range []string{"before", "after"} {
		if phase == "after" {
			if w.cur, err = w.maintain(ctx); err != nil {
				return err
			}
		}
		st, err := w.storage(ctx, repo)
		if err != nil {
			return err
		}
		rep.Storage = append(rep.Storage, st)
		cells, sizes, err := w.run(ctx, walks, skip)
		rep.Cells = append(rep.Cells, cells...)
		rep.Trees[phase] = sizes
		if err != nil {
			return err
		}
		printCells(os.Stdout, cells)
		if err := save(out, name, rep, dir, true); err != nil {
			return err
		}
	}
	return save(out, name, rep, dir, keep)
}

// newTailWorld builds the shape of a repository in service: the history up to tail first-parent commits before HEAD
// imported as git packs into both repositories, and the last tail first-parent commits put on top of it in writes of
// push commits each, native on one side and git on the other.
func newTailWorld(ctx context.Context, buckets benchBuckets, name, repo, dir string, tail, push int, seed uint64) (*storeWorld, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	fp, err := gitOut(repo, "", "rev-list", "--first-parent", "-n", strconv.Itoa(tail+1), "HEAD")
	if err != nil {
		return nil, err
	}
	cs := strings.Fields(fp)
	if len(cs) <= tail {
		return nil, fmt.Errorf("store: %d first-parent commits for a tail of %d", len(cs), tail)
	}
	inner, model, err := buckets.open(ctx, dir, "bench")
	if err != nil {
		return nil, err
	}
	sim := NewSimBucket(inner, model)
	sim.Probe.Off(true)
	m, err := sqlite.Open(ctx, filepath.Join(dir, "meta.db"))
	if err != nil {
		return nil, err
	}
	layers := (tail + push - 1) / push
	w := &storeWorld{git: store.Repo{Prefix: "native", Path: "repo_tgit_" + buckets.run}, native: store.Repo{Prefix: "native", Path: "repo_tnat_" + buckets.run},
		name: name, layers: layers, cur: layers, sim: sim, meta: m, r: rand.New(rand.NewPCG(seed, 7)), seed: seed}
	packs, _, err := rangePacks(repo, filepath.Join(dir, "git"), cs[tail], 1, 60)
	if err != nil {
		return nil, err
	}
	w.d = &Dataset{Name: name, Layers: layers, GitPack: packs, Repo: repo, First: []int{0}}
	base := store.New(sim, m)
	for _, side := range []store.Repo{w.git, w.native} {
		if err := w.d.Import(ctx, base, side); err != nil {
			base.StopKept()
			return nil, err
		}
	}
	base.StopKept()
	svc := store.New(sim, m, store.WithNativeWrites(func(r store.Repo) bool { return r == w.native }))
	defer svc.StopKept()
	var native []Ref
	lands, err := landObjects(repo, tail)
	if err != nil {
		return nil, err
	}
	for i := 0; i < len(lands); i += push {
		var put []gitpack.Object
		for _, l := range lands[i:min(i+push, len(lands))] {
			put = append(put, l...)
		}
		first := len(w.d.Objects)
		for _, o := range put {
			w.d.Objects = append(w.d.Objects, Ref{OID: gitpack.Hash(o.Type, o.Data), Kind: o.Type, Size: int64(len(o.Data))})
		}
		before := svc.NativeStats().Writes
		for _, side := range []store.Repo{w.git, w.native} {
			for _, part := range putParts(put) {
				if _, err := svc.PutObjects(ctx, side, part); err != nil {
					return nil, err
				}
			}
		}
		if svc.NativeStats().Writes > before {
			native = append(native, w.d.Objects[first:]...)
		}
	}
	st := svc.NativeStats()
	if st.Writes == 0 {
		return nil, errors.New("store: the tail wrote no native layer")
	}
	fmt.Printf("tail: %d native writes", st.Writes)
	for i, r := range store.NativeFallbackReasons {
		if st.Fallbacks[i] > 0 {
			fmt.Printf(", %d to git (%s)", st.Fallbacks[i], r)
		}
	}
	fmt.Println()
	if w.d.Tip, err = gitpack.ParseSHA(cs[0]); err != nil {
		return nil, err
	}
	for _, c := range cs[:tail] {
		s, err := gitpack.ParseSHA(c)
		if err != nil {
			return nil, err
		}
		w.starts = append(w.starts, s)
	}
	merges, err := gitOut(repo, "", "rev-list", "--first-parent", "--merges", "--parents", "^"+cs[tail], cs[0])
	if err != nil {
		return nil, err
	}
	for line := range strings.SplitSeq(merges, "\n") {
		if f := strings.Fields(line); len(f) > 2 {
			if s, err := gitpack.ParseSHA(f[2]); err == nil {
				w.sides = append(w.sides, s)
			}
		}
	}
	if err := w.checkTail(ctx, native); err != nil {
		return nil, err
	}
	w.big = w.largest(8)
	if w.root, w.trees1k, err = listTrees(repo, w.d.Tip); err != nil {
		return nil, err
	}
	sim.Probe.Off(false)
	return w, nil
}

// maintain runs maintenance on both repositories until a pass leaves the manifest as it was, then drops the kept
// walks, so the walks after it read the layers again and not the answers of the walks before it.
func (w *storeWorld) maintain(ctx context.Context) (int, error) {
	w.sim.Probe.Off(true)
	defer w.sim.Probe.Off(false)
	svc := store.New(w.sim, w.meta)
	defer svc.StopKept()
	for _, side := range []store.Repo{w.git, w.native} {
		for range 200 {
			before, err := w.meta.Manifest(ctx, side.String())
			if err != nil {
				return 0, err
			}
			if err := svc.Maintain(ctx, side); err != nil {
				return 0, err
			}
			after, err := w.meta.Manifest(ctx, side.String())
			if err != nil {
				return 0, err
			}
			if after.Generation == before.Generation {
				break
			}
		}
		rb, err := svc.RepoBucket(side)
		if err != nil {
			return 0, err
		}
		keys, err := rb.List(ctx, "walks/", "", 100000)
		if err != nil {
			return 0, err
		}
		for _, k := range keys {
			v, err := rb.Version(ctx, k)
			if err == nil {
				err = rb.Delete(ctx, k, v)
			}
			if err != nil {
				return 0, err
			}
		}
	}
	return w.nativeLayers(ctx)
}

func (w *storeWorld) nativeLayers(ctx context.Context) (int, error) {
	man, err := w.meta.Manifest(ctx, w.native.String())
	if err != nil {
		return 0, err
	}
	mf, err := midx.DecodeManifest(man.Body)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, l := range mf.Layers {
		if l.IsNative() {
			n++
		}
	}
	return n, nil
}

// checkTail reads objects of the native writes from both sides: the lands after the native layer cap go to git, and
// in a history of large merges they hold nearly every object, so a random pick of the tail can miss the native files.
func (w *storeWorld) checkTail(ctx context.Context, native []Ref) error {
	if len(native) == 0 {
		return errors.New("store: the tail wrote no native object")
	}
	svc := store.New(w.sim, w.meta)
	defer svc.StopKept()
	for range 50 {
		o := native[w.r.IntN(len(native))]
		if o.Size > gitpack.MaxObjectBytes {
			continue
		}
		for _, side := range []store.Repo{w.git, w.native} {
			k, b, err := svc.Get(ctx, side, o.OID)
			if err != nil || k != o.Kind || gitpack.Hash(k, b) != o.OID {
				return fmt.Errorf("store: check of %s on %s: %v", o.OID, side, err)
			}
		}
	}
	if st := svc.NativeStats(); st.AheadReads+st.BodyReads == 0 {
		return errors.New("store: the native side read no native record")
	}
	fmt.Printf("tail: %d of %d objects in native writes\n", len(native), len(w.d.Objects))
	return nil
}
