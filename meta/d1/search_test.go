package d1_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/meta/d1test"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/meta/d1"
)

func TestALosingSearchSwapChangesNothingWhenItsTimeAndBodyMatchTheWinner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, err := d1.Open(ctx, d1test.Start(t), d1test.Token)
	if err != nil {
		t.Fatal(err)
	}
	const repo = "gh:acme/collide"
	if err := s.CreateRepo(ctx, meta.Repo{Path: "collide", Name: "collide", Owner: "o"}, repo, "0000000000000000000000000000000000000001"); err != nil {
		t.Fatal(err)
	}
	at, open, now := time.Unix(3000, 0), time.Now().Add(time.Hour), time.Now().UnixMicro()
	if _, err := d1.SwapSearchAt(s, ctx, repo, "main", 0, []byte("same"), nil, nil, at, open, now); err != nil {
		t.Fatal(err)
	}
	if _, err := d1.SwapSearchAt(s, ctx, repo, "main", 0, []byte("same"), nil, []string{"search/k"}, at, open, now); !errors.Is(err, meta.ErrManifestStale) {
		t.Fatalf("the losing swap: %v, want ErrManifestStale", err)
	}
	if r, err := s.RetiredFiles(ctx, repo, at.Add(time.Hour), at.Add(time.Hour), 10); err != nil || len(r) != 0 {
		t.Errorf("the losing swap retired %v (%v)", r, err)
	}
}

func TestASearchSwapThatPassesItsDeadlineMidBatchIsAllOrNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url, pauseAt := d1test.StartPausableAt(t)
	s, err := d1.Open(ctx, url, d1test.Token)
	if err != nil {
		t.Fatal(err)
	}
	const repo = "gh:acme/midbatch"
	if err := s.CreateRepo(ctx, meta.Repo{Path: "midbatch", Name: "midbatch", Owner: "o"}, repo, "0000000000000000000000000000000000000001"); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(3000, 0)
	if err := s.RetireFiles(ctx, repo, []string{"search/named"}, at); err != nil {
		t.Fatal(err)
	}
	notAfter := time.Now().Add(300 * time.Millisecond)
	reached, release := pauseAt(1)
	done := make(chan error, 1)
	go func() {
		_, err := s.SwapSearchManifest(ctx, repo, "main", 0, []byte("one"), []string{"search/named"}, []string{"search/freed"}, at, notAfter)
		done <- err
	}()
	<-reached
	time.Sleep(time.Until(notAfter) + 50*time.Millisecond) //lint:allow wallclock the deadline is checked against the clock of the database, which a test cannot move
	release()
	err = <-done
	var keys []string
	rs, rerr := s.RetiredFiles(ctx, repo, at.Add(time.Hour), at.Add(time.Hour), 10)
	if rerr != nil {
		t.Fatal(rerr)
	}
	for _, r := range rs {
		keys = append(keys, r.Key)
	}
	_, merr := s.SearchManifest(ctx, repo, "main")
	switch {
	case err == nil && (merr != nil || len(keys) != 1 || keys[0] != "search/freed"):
		t.Errorf("a published swap left retired %v and manifest error %v", keys, merr)
	case err != nil && (merr == nil || len(keys) != 1 || keys[0] != "search/named"):
		t.Errorf("a refused swap (%v) left retired %v and manifest error %v", err, keys, merr)
	}
}
