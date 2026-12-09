package store_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

var le = binary.LittleEndian

type pageReads struct {
	bucket.Store
	w     *world
	pages atomic.Int64
	only  map[string]bool
	fail  func(off, end, graph, graphEnd int64) error
}

func (b *pageReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".npack") {
		g, ge, pages, dir := regions(file(b.w, key))
		if b.fail != nil {
			if err := b.fail(off, off+n, g, ge); err != nil {
				return nil, err
			}
		}
		if off >= pages && off+n <= dir && (b.only == nil || b.only[key]) {
			b.pages.Add(1)
		}
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func regions(b []byte) (gOff, gEnd, pages, dir int64) {
	t := b[len(b)-112:]
	g, gl, f, fl := int64(le.Uint64(t[96:])), int64(le.Uint64(t[104:])), int64(le.Uint64(t[80:])), int64(le.Uint64(t[88:]))
	return g, g + gl, max(f+fl, g+gl), int64(le.Uint64(t[16:]))
}

func file(w *world, key string) []byte {
	w.mem.mu.Lock()
	defer w.mem.mu.Unlock()
	return w.mem.m[key]
}

func TestACommitWalkReadsNativeCommitsWithoutTheirDirectory(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	history, shas := commitObjects("d", 600)
	side, sides := []gitpack.Object(nil), []gitpack.SHA{shas[100]}
	for i := range 2 {
		o := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nparent %s\nauthor a <a@x> 1 +0000\ncommitter a <a@x> 1 +0000\n\nside %d\n", gitpack.Hash(gitpack.Tree, nil), sides[i], i)}
		side, sides = append(side, o), append(sides, gitpack.Hash(o.Type, o.Data))
	}
	exact := map[string]bool{}
	for i, objs := range [][]gitpack.Object{append(history[300:], gitpack.Object{Type: gitpack.Tree}), history[:300], side} {
		if _, err := native.PutObjects(t.Context(), repo, objs); err != nil {
			t.Fatal(err)
		}
		w.mem.mu.Lock()
		for k := range w.mem.m {
			if _, seen := exact[k]; !seen && strings.HasSuffix(k, ".npack") {
				exact[k] = i == 0
			}
		}
		w.mem.mu.Unlock()
	}
	main := slices.Clone(shas)
	slices.Reverse(main)
	for _, want := range [][]gitpack.SHA{main, append([]gitpack.SHA{sides[2], sides[1]}, main[499:]...)} {
		reads := &pageReads{Store: w.mem, w: w, only: exact}
		svc := store.New(reads, w.meta)
		got, err := svc.CommitWalk(t.Context(), repo, want[0], len(want), 4<<20, nil)
		if err != nil || len(got) != len(want) {
			t.Fatalf("walk from %s: %d commits, %v", want[0], len(got), err)
		}
		for i, cm := range got {
			if cm.SHA != want[i] {
				t.Fatalf("commit %d of the walk from %s is %s, want %s", i, want[0], cm.SHA, want[i])
			}
		}
		if st := svc.NativeStats(); st.BodyReads != 0 || st.AheadReads < int64(len(want))-1 {
			t.Errorf("the walk from %s read %d records alone and %d from its read ahead: located commits read in runs", want[0], st.BodyReads, st.AheadReads)
		}
		if reads.pages.Load() != 0 || svc.NativeStats().Corruptions != 0 {
			t.Errorf("the walk from %s read a directory page of a native layer, or counted %d corruptions: a graph that locates its commits is the cost", want[0], svc.NativeStats().Corruptions)
		}
	}
}

func editRows(t *testing.T, w *world, edit func(rows []byte)) {
	t.Helper()
	w.mem.mu.Lock()
	defer w.mem.mu.Unlock()
	var b []byte
	for k, f := range w.mem.m {
		if strings.HasSuffix(k, ".npack") {
			b = f
		}
	}
	gOff, gEnd, _, _ := regions(b)
	n := int64(le.Uint32(b[gOff:]))
	edit(b[gEnd-32-16*n : gEnd-32])
	sum := sha256.Sum256(b[gOff : gEnd-32])
	copy(b[gEnd-32:], sum[:])
}

func TestDamagedCommitLocationsFallBackToTheDirectory(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		edit   func(rows []byte)
		counts int64
		cancel bool
	}{
		"rows of other commits":  {func(rows []byte) { copy(rows, append(rows[16:16*21:16*21], rows[:16]...)) }, 8, false},
		"a row past the records": {func(rows []byte) { le.PutUint64(rows, 1<<40) }, 1, false},
		"cancelled":              {func([]byte) {}, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			history, shas := commitObjects("x", 600)
			native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
			if _, err := native.PutObjects(t.Context(), repo, append(history, gitpack.Object{Type: gitpack.Tree})); err != nil {
				t.Fatal(err)
			}
			editRows(t, w, c.edit)
			reads := &pageReads{Store: w.mem, w: w}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			if c.cancel {
				reads.fail = func(_, end, graph, _ int64) error {
					if end <= graph {
						stop()
					}
					return ctx.Err()
				}
			}
			svc := store.New(reads, w.meta)
			got, err := svc.CommitWalk(ctx, repo, shas[599], 600, 4<<20, nil)
			if c.cancel {
				if !errors.Is(err, context.Canceled) || svc.NativeStats().Corruptions != 0 {
					t.Fatalf("a cancelled walk: %v with %d corruptions, want the cancellation and none", err, svc.NativeStats().Corruptions)
				}
				return
			}
			if err != nil || len(got) != 600 || got[599].SHA != shas[0] {
				t.Fatalf("walk: %d commits, %v", len(got), err)
			}
			if n := svc.NativeStats().Corruptions; n != c.counts {
				t.Errorf("the walk counted %d corruptions, want %d: a walk stops after 8 rows of a layer, a load counts once", n, c.counts)
			}
			rd, err := svc.Reader(t.Context(), repo)
			if err != nil {
				t.Fatal(err)
			}
			before := svc.NativeStats().Corruptions
			if err := rd.Copy(t.Context(), shas, 0, nil, func(gitpack.SHA, *gitpack.Raw) error { return nil }); err != nil || svc.NativeStats().Corruptions != before {
				t.Errorf("a copy over the damaged rows: %v, %d new corruptions, want none: only walks read the rows", err, svc.NativeStats().Corruptions-before)
			}
		})
	}
}

func TestAWrongRowReservesTheLengthOfTheCommitItReads(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	history, shas := commitObjects("r", 3)
	big := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nparent %s\n\n%s\n", gitpack.Hash(gitpack.Tree, nil), shas[2], strings.Repeat("big", 30000))}
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	if _, err := native.PutObjects(t.Context(), repo, append(history, big, gitpack.Object{Type: gitpack.Tree})); err != nil {
		t.Fatal(err)
	}
	tip := gitpack.Hash(big.Type, big.Data)
	names := append(slices.Clone(shas), tip)
	slices.SortFunc(names, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	at, small := slices.Index(names, tip), (slices.Index(names, tip)+1)%len(names)
	editRows(t, w, func(rows []byte) { copy(rows[16*at:16*at+16], rows[16*small:]) })
	refuse := func(_, footprint int64) error {
		if footprint > store.WalkAheadCharge+50000 {
			return errors.New("refused")
		}
		return nil
	}
	if _, err := store.New(w.mem, w.meta).CommitWalk(t.Context(), repo, tip, 4, 4<<20, refuse); err == nil {
		t.Error("a walk read a commit of 90,000 bytes whose row gave a small record, though grow refused that length: the read through the directory must reserve it again")
	}
}

func TestAWalkFromANewerGitLayerDoesNotNeedAnOlderNativeGraph(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	history, shas := commitObjects("p", 300)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	if _, err := native.PutObjects(t.Context(), repo, append(history[1:], gitpack.Object{Type: gitpack.Tree})); err != nil {
		t.Fatal(err)
	}
	if _, err := w.svc.PutObjects(t.Context(), repo, history[:1]); err != nil {
		t.Fatal(err)
	}
	reads := &pageReads{Store: w.mem, w: w, fail: func(off, end, graph, graphEnd int64) error {
		if off >= graph && end <= graphEnd {
			return errors.New("the graph does not read")
		}
		return nil
	}}
	got, err := store.New(reads, w.meta).CommitWalk(t.Context(), repo, shas[299], 1, 4<<20, nil)
	if err != nil || len(got) != 1 || got[0].SHA != shas[299] {
		t.Fatalf("a walk of one commit of the newest git layer: %d commits, %v; want it without the graph of the older native layer", len(got), err)
	}
}

type failKeys struct {
	bucket.Store
	keys map[string]bool
}

func (b failKeys) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if b.keys[key] {
		return nil, errors.New("the older layer does not read")
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestAWalkFindsALargeCommitInItsNewestNativeLayer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	history, shas := commitObjects("o", 20)
	if _, err := native.PutObjects(t.Context(), repo, append(history, gitpack.Object{Type: gitpack.Tree})); err != nil {
		t.Fatal(err)
	}
	old := map[string]bool{}
	w.mem.mu.Lock()
	for k := range w.mem.m {
		old[k] = strings.HasSuffix(k, ".npack")
	}
	w.mem.mu.Unlock()
	tree := gitpack.Hash(gitpack.Tree, nil)
	big := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nparent %s\ncommitter a <a@x> 1 +0000\n\n%s", tree, shas[19], strings.Repeat("y", 1200<<10))}
	small := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nparent %s\ncommitter a <a@x> 2 +0000\n\ns", tree, shas[19])}
	if _, err := native.PutObjects(t.Context(), repo, []gitpack.Object{big, small}); err != nil {
		t.Fatal(err)
	}
	sha := gitpack.Hash(big.Type, big.Data)
	got, err := store.New(failKeys{w.mem, old}, w.meta).CommitWalk(t.Context(), repo, sha, 1, 4<<20, nil)
	if err != nil || len(got) != 1 || got[0].SHA != sha {
		t.Fatalf("a walk of a large commit of the newest native layer: %d commits, %v; want it without the older layer", len(got), err)
	}
}
