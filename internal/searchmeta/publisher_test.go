package searchmeta_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/mtsx"
	"github.com/majorcontext/motte/internal/search/trigram"
	"github.com/majorcontext/motte/internal/searchmeta"
	"github.com/majorcontext/motte/internal/searchmeta/pubtest"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/meta/sqlite"
)

type retired struct {
	store meta.Store
	repo  string
}

func (r retired) Retired() []string {
	rs, err := r.store.RetiredFiles(context.Background(), r.repo, time.Now().Add(100*365*24*time.Hour), time.Now(), 1000)
	if err != nil {
		return []string{err.Error()}
	}
	var out []string
	for _, x := range rs {
		out = append(out, x.Key)
	}
	slices.Sort(out)
	return out
}

func TestPublisher(t *testing.T) {
	t.Parallel()
	pubtest.Run(t, func(t *testing.T, clk *quartz.Mock) (trigram.Publisher, pubtest.Retired) {
		s, err := sqlite.Open(t.Context(), sqlite.Memory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		const repo = "gh:acme/search"
		if err := s.CreateRepo(t.Context(), meta.Repo{Path: "search", Name: "search", Owner: "o"}, repo, "0000000000000000000000000000000000000001"); err != nil {
			t.Fatal(err)
		}
		return &searchmeta.Publisher{Meta: s, Repo: repo, Clock: clk}, retired{s, repo}
	})
}

func TestAMalformedStoredStateIsDamageAndNoPanic(t *testing.T) {
	t.Parallel()
	s, err := sqlite.Open(t.Context(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	const repo = "gh:acme/search"
	if err := s.CreateRepo(t.Context(), meta.Repo{Path: "search", Name: "search", Owner: "o"}, repo, "0000000000000000000000000000000000000001"); err != nil {
		t.Fatal(err)
	}
	p := &searchmeta.Publisher{Meta: s, Repo: repo}
	layer := func(root string) string {
		return `{"layers":[{"key":"search/a","root":"` + root + `","size":1,"checksum":2,"names":1}]}`
	}
	for i, body := range []string{"{", `{"layers":[{"key":"","root":"` + strings.Repeat("ab", 20) + `"}]}`, layer(strings.Repeat("ab", 21)), layer(strings.Repeat("zz", 20)), layer("ab"), `{"layers":[{"key":"k","root":"` + strings.Repeat("ab", 20) + `","size":-1}]}`} {
		ref := fmt.Sprintf("r%d", i)
		if _, err := s.SwapSearchManifest(t.Context(), repo, ref, 0, []byte(body), nil, nil, time.Now(), time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Load(t.Context(), ref); !errors.Is(err, mtsx.ErrCorrupt) {
			t.Errorf("state %q: %v, want mtsx.ErrCorrupt", body, err)
		}
	}
}

type recording struct {
	meta.Store
	notAfter time.Time
}

func (r *recording) SwapSearchManifest(_ context.Context, _, _ string, _ int64, _ []byte, _, _ []string, _, notAfter time.Time) (int64, error) {
	r.notAfter = notAfter
	return 1, nil
}

func TestTheDeadlineOnTheWallClockNeverGrowsWithAPauseBetweenTheClocks(t *testing.T) {
	t.Parallel()
	clk := quartz.NewMock(t)
	wall := time.Unix(1_800_000_000, 0)
	notAfter := clk.Now().Add(10 * time.Minute)
	trap := clk.Trap().Now()
	defer trap.Close()
	rec := &recording{}
	p := &searchmeta.Publisher{Meta: rec, Repo: "r", Clock: clk, Wall: func() time.Time { return wall }}
	done := make(chan error, 1)
	go func() { done <- p.Swap(context.Background(), "main", 0, trigram.State{}, nil, notAfter) }()
	call := trap.MustWait(context.Background())
	start := wall
	wall = wall.Add(5 * time.Minute)
	call.MustRelease(context.Background())
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if want := start.Add(10 * time.Minute); !rec.notAfter.Equal(want) {
		t.Errorf("wall deadline %v, want %v: the wall clock read before the clock of the job", rec.notAfter, want)
	}
}
