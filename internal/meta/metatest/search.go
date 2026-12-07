package metatest

import (
	"bytes"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/majorcontext/motte/meta"
)

func searchManifest(t *testing.T, s meta.Store) {
	const repo = "gh:acme/search"
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: "search", Name: "search", Owner: "o"}, repo, commitA))
	at, later := time.Unix(3000, 0).UTC(), time.Unix(4000, 0).UTC()
	open, closed := time.Now().Add(time.Hour), time.Now().Add(-time.Second)
	read := func(ref string, gen int64, body string) {
		t.Helper()
		m, err := s.SearchManifest(ctx, repo, ref)
		if err != nil || m.Generation != gen || !bytes.Equal(m.Body, []byte(body)) {
			t.Fatalf("search manifest of %s = %d %q %v; want %d %q", ref, m.Generation, m.Body, err, gen, body)
		}
	}
	retired := func(want ...string) {
		t.Helper()
		rs, err := s.RetiredFiles(ctx, repo, later.Add(time.Hour), later.Add(time.Hour), 100)
		ok(t, err)
		var got []string
		for _, r := range rs {
			got = append(got, r.Key)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("retired files = %v, want %v", got, want)
		}
	}
	swap := func(ref string, expect int64, body string, named, freed []string, when, notAfter time.Time) error {
		_, err := s.SwapSearchManifest(ctx, repo, ref, expect, []byte(body), named, freed, when, notAfter)
		return err
	}
	_, err := s.SearchManifest(ctx, repo, "main")
	is(t, err, meta.ErrNotFound)
	ok(t, s.RetireFiles(ctx, repo, []string{"search/a", "search/b", "search/c"}, at))
	ok(t, swap("main", 0, "one", []string{"search/a"}, nil, at, open))
	read("main", 1, "one")
	retired("search/b", "search/c")
	ok(t, swap("dev", 0, "dev", nil, nil, at, open))
	read("dev", 1, "dev")
	is(t, swap("main", 0, "x", nil, nil, at, open), meta.ErrManifestStale)
	is(t, swap("main", 1, "x", []string{"search/c"}, []string{"search/a"}, later, closed), meta.ErrSearchLate)
	claimed, err := s.BeginDelete(ctx, repo, []string{"search/b"}, later, later, later)
	ok(t, err)
	if !slices.Equal(claimed, []string{"search/b"}) {
		t.Fatalf("claimed %v", claimed)
	}
	is(t, swap("main", 1, "x", []string{"search/b"}, []string{"search/a"}, later, open), meta.ErrSearchLate)
	read("main", 1, "one")
	retired("search/b", "search/c")
	ok(t, swap("main", 1, "two", []string{"search/c"}, []string{"search/a"}, later, open))
	read("main", 2, "two")
	retired("search/a", "search/b")
	if err := swap("main", 2, string(make([]byte, meta.MaxSearchManifest+1)), nil, nil, later, open); err == nil {
		t.Error("a search manifest over MaxSearchManifest was stored")
	}
	var wins int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if swap("main", 2, "three", nil, nil, later, open) == nil {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if wins != 1 {
		t.Errorf("%d of 8 racing swaps won, want 1", wins)
	}
}

func searchSwapAgainstCollector(t *testing.T, s meta.Store) {
	const repo = "gh:acme/search-race"
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: "search-race", Name: "search-race", Owner: "o"}, repo, commitA))
	at, claimAt := time.Unix(3000, 0).UTC(), time.Unix(5000, 0).UTC()
	open := time.Now().Add(time.Hour)
	gen := int64(0)
	for i := range 40 {
		key := fmt.Sprintf("search/r%d", i)
		ok(t, s.RetireFiles(ctx, repo, []string{key}, at))
		var claimed []string
		var swapErr error
		var wg sync.WaitGroup
		wg.Go(func() { claimed, _ = s.BeginDelete(ctx, repo, []string{key}, claimAt, claimAt, claimAt) })
		wg.Go(func() {
			_, swapErr = s.SwapSearchManifest(ctx, repo, "main", gen, []byte(key), []string{key}, nil, at, open)
		})
		wg.Wait()
		if swapErr == nil && len(claimed) > 0 {
			t.Fatalf("round %d: a collector claimed %s and a swap named it", i, key)
		}
		if swapErr == nil {
			gen++
		}
	}
}
