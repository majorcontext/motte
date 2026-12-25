package postgres_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/pgtest"
	"go.majorcontext.com/motte/meta"
)

type roundTrips struct{ n atomic.Int64 }

func (c *roundTrips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	return ctx
}

func (c *roundTrips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (c *roundTrips) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.n.Add(1)
	return ctx
}

func (c *roundTrips) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (c *roundTrips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

func TestANormalWriteTakesAFixedNumberOfRoundTrips(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := pgtest.Pool(t, "").Config()
	count := &roundTrips{}
	cfg.ConnConfig.Tracer = count
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := &postgres.Store{Pool: pool}
	const path, repo = "repo_A", "native:repo_A"
	a, b, op := strings.Repeat("1", 40), strings.Repeat("2", 40), strings.Repeat("a", 16)
	var ref meta.Ref
	for _, c := range []struct {
		name string
		want int64
		do   func() error
	}{
		{"create", 6, func() error { return s.CreateRepo(ctx, meta.Repo{Path: path, Name: "n", Owner: "o"}, repo, a) }},
		{"claim", 4, func() error { _, err := s.Claim(ctx, "ws", 1, "o", repo); return err }},
		{"node creates a ref", 5, func() error { ref, err = s.SwapRef(ctx, "ws", 1, repo, "topic", 0, a); return err }},
		{"node swaps a ref", 5, func() error { ref, err = s.SwapRef(ctx, "ws", 1, repo, "topic", ref.Generation, b); return err }},
		{"merge swaps a ref", 5, func() error { ref, err = s.MergeRef(ctx, repo, "topic", ref.Generation, a); return err }},
		{"push updates a ref", 5, func() error { ref, err = s.UpdateRef(ctx, repo, "topic", a, b, meta.WriterWrite, nil); return err }},
		{"ref read", 1, func() error { _, err := s.Ref(ctx, repo, "topic"); return err }},
		{"refs list", 1, func() error { _, err := s.Refs(ctx, repo); return err }},
		{"protect", 5, func() error { return s.SetProtectedRefs(ctx, repo, []string{"main"}, time.Now().Add(time.Hour)) }},
		{"fix", 6, func() error {
			return s.SetFixedRefs(ctx, repo, []string{"v*"}, time.Now().Add(time.Hour), meta.AuditEntry{ID: "e1", Repo: repo})
		}},
		{"swap of an upstream repository", 5, func() error { _, err := s.MergeRef(ctx, "gh:acme/app", "topic", 0, a); return err }},
		{"op heads", 4, func() error { _, err := s.SwapOpHeads(ctx, "ws", 1, repo, 0, []string{op}); return err }},
		{"flush", 5, func() error { return s.Flush(ctx, "ws", 1, 1, "", op, a) }},
	} {
		before := count.n.Load()
		if err := c.do(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := count.n.Load() - before; got != c.want {
			t.Errorf("%s took %d round trips, want %d", c.name, got, c.want)
		}
	}
}
