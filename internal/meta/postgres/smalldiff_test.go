package postgres_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/pgtest"
	"go.majorcontext.com/motte/meta"
)

type tripConn struct {
	net.Conn
	mu    *sync.Mutex
	trips *int
	wrote bool
}

func (c *tripConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if !c.wrote {
		*c.trips++
	}
	c.wrote = true
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func (c *tripConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	c.wrote = false
	c.mu.Unlock()
	return c.Conn.Read(p)
}

func smallKind(err error) string {
	var conflict *meta.OpHeadsConflict
	for _, e := range []error{meta.ErrClaimLost, meta.ErrGone, meta.ErrWrongRepo, meta.ErrRepoDeleted, smallstore.ErrRefused, smallstore.ErrExpired, smallstore.ErrFull} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	switch {
	case err == nil:
		return "ok"
	case errors.As(err, &conflict):
		return "conflict"
	}
	return "other: " + err.Error()
}

type smallStep struct {
	name string
	prep string
	c    smallstore.Commit
	want string
}

func smallSteps(now time.Time) []smallStep {
	const rt = "native:diff"
	items := []smallstore.Item{{Key: smallstore.Key{Kind: "git", ID: "a"}, Offset: 0, Length: 1}}
	lim := smallstore.Limits{WorkspaceBodies: 3, WorkspaceBytes: 99, RepoBodies: 9, RepoBytes: 99}
	mk := func(ws, id string, epoch uint64, expect int64, edit func(*smallstore.Commit)) smallstore.Commit {
		c := smallstore.Commit{Workspace: ws, Epoch: epoch, Repo: rt, ID: id, Digest: "d", Expect: expect, Heads: []string{"h"}, Body: []byte("x"), Items: items, Limits: lim, Now: now, Expires: now.Add(time.Hour)}
		if edit != nil {
			edit(&c)
		}
		return c
	}
	return []smallStep{
		{"stored", "", mk("w1", "i0", 1, 0, nil), "ok"},
		{"repeat", "", mk("w1", "i0", 1, 0, nil), "ok"},
		{"refused digest", "", mk("w1", "i0", 1, 0, func(c *smallstore.Commit) { c.Digest = "x" }), smallstore.ErrRefused.Error()},
		{"refused epoch", "", mk("w1", "i0", 2, 0, nil), smallstore.ErrRefused.Error()},
		{"expired", "", mk("w1", "i0", 1, 0, func(c *smallstore.Commit) { c.Now = now.Add(2 * time.Hour) }), smallstore.ErrExpired.Error()},
		{"conflict", "", mk("w1", "i1", 1, 0, nil), "conflict"},
		{"conflict stale", "", mk("w1", "i1", 1, 5, nil), "conflict"},
		{"claim lost", "", mk("w1", "i2", 2, 1, nil), meta.ErrClaimLost.Error()},
		{"unknown workspace", "", mk("nope", "i3", 1, 0, nil), meta.ErrClaimLost.Error()},
		{"wrong repo", "", mk("w1", "i4", 1, 1, func(c *smallstore.Commit) { c.Repo = "native:other" }), meta.ErrWrongRepo.Error()},
		{"stored again", "", mk("w1", "i5", 1, 1, nil), "ok"},
		{"stored third", "", mk("w1", "i6", 1, 2, nil), "ok"},
		{"workspace full", "", mk("w1", "i7", 1, 3, nil), smallstore.ErrFull.Error()},
		{"conflict beats full", "", mk("w1", "i7", 1, 0, nil), "conflict"},
		{"repeat beats full", "", mk("w1", "i0", 1, 0, nil), "ok"},
		{"repo full", "", mk("w2", "j0", 1, 0, func(c *smallstore.Commit) { c.Limits.RepoBodies = 3 }), smallstore.ErrFull.Error()},
		{"heads epoch ahead", "UPDATE op_heads SET epoch = 2 WHERE workspace_id = 'w1'", mk("w1", "i8", 1, 3, nil), meta.ErrClaimLost.Error()},
		{"gone", "UPDATE workspaces SET deleted_at = now() WHERE id = 'w1'", mk("w1", "i9", 1, 3, nil), meta.ErrGone.Error()},
		{"repo deleted and gone", "DELETE FROM repos WHERE path = 'diff'; INSERT INTO repo_deletions (repo, deleted_at) VALUES ('native:diff', now())", mk("w1", "i9", 1, 3, nil), meta.ErrRepoDeleted.Error()},
		{"repo deleted", "", mk("w2", "j1", 1, 0, nil), meta.ErrRepoDeleted.Error()},
	}
}

// Each outcome of a small commit has its answer, and costs two round trips on the wire.
func TestCommitSmallOutcomesAndRoundTrips(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := pgtest.Pool(t, "")
	var mu sync.Mutex
	trips := 0
	cfg := base.Config()
	cfg.AfterConnect = postgres.PrepareConn
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		return &tripConn{Conn: c, mu: &mu, trips: &trips}, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := &postgres.Store{Pool: pool}
	if err := s.CreateRepo(ctx, meta.Repo{Path: "diff", Name: "n", Owner: "o"}, "native:diff", "1111111111111111111111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	for _, w := range []string{"w1", "w2"} {
		if _, err := s.Claim(ctx, w, 1, "o"+w, "native:diff"); err != nil {
			t.Fatal(err)
		}
	}
	for _, st := range smallSteps(time.Now()) {
		if st.prep != "" {
			if _, err := pool.Exec(ctx, st.prep); err != nil {
				t.Fatal(err)
			}
		}
		mu.Lock()
		trips = 0
		mu.Unlock()
		_, err := s.CommitSmall(ctx, st.c)
		mu.Lock()
		n := trips
		mu.Unlock()
		if got := smallKind(err); got != st.want {
			t.Errorf("%s: %s (%v), want %s", st.name, got, err, st.want)
		}
		if n > 2 {
			t.Errorf("%s: %d round trips, want at most 2", st.name, n)
		}
	}
}

// A commit into a deleted repo, or of another repo, stops before it takes a decision or op-heads row that PurgeRepo
// holds while it waits for the workspace row.
func TestCommitSmallIntoADeletedRepoWaitsForNoPurgeLock(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := &postgres.Store{Pool: pgtest.Pool(t, "")}
	const rt = "native:purge"
	if err := s.CreateRepo(ctx, meta.Repo{Path: "purge", Name: "n", Owner: "o"}, rt, "1111111111111111111111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, "w1", 1, "o", rt); err != nil {
		t.Fatal(err)
	}
	c := smallSteps(time.Now())[0].c
	c.Repo = rt
	if _, err := s.CommitSmall(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteRepo(ctx, "purge", rt, time.Now()); err != nil {
		t.Fatal(err)
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `DELETE FROM op_heads WHERE workspace_id = 'w1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM write_decisions FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	if _, err := s.CommitSmall(short, c); !errors.Is(err, meta.ErrRepoDeleted) {
		t.Fatalf("commit into a deleted repo = %v, want ErrRepoDeleted without waiting for the purge", err)
	}
	c.Repo = "native:other"
	if _, err := s.CommitSmall(short, c); !errors.Is(err, meta.ErrWrongRepo) {
		t.Fatalf("commit of another repo with the workspace of a deleted one = %v, want ErrWrongRepo without waiting", err)
	}
}

// A repeat and a body that exceeds the repo byte limit by itself answer without waiting for a usage row.
func TestCommitSmallAnswersWithoutWaitingForUsageRows(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := &postgres.Store{Pool: pgtest.Pool(t, "")}
	const rt = "native:locks"
	if err := s.CreateRepo(ctx, meta.Repo{Path: "locks", Name: "n", Owner: "o"}, rt, "1111111111111111111111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, "w1", 1, "o", rt); err != nil {
		t.Fatal(err)
	}
	c := smallSteps(time.Now())[0].c
	c.Repo = rt
	if _, err := s.CommitSmall(ctx, c); err != nil {
		t.Fatal(err)
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `SELECT scope FROM small_usage FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	if _, err := s.CommitSmall(short, c); err != nil {
		t.Errorf("repeat with locked usage rows = %v, want the receipt", err)
	}
	c.ID, c.Expect, c.Body, c.Limits.RepoBytes = "next", 1, []byte("xx"), 1
	if _, err := s.CommitSmall(short, c); !errors.Is(err, smallstore.ErrFull) {
		t.Errorf("commit over the repo byte limit with locked usage rows = %v, want ErrFull", err)
	}
}
